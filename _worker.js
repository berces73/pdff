// ============================================================
// PDF PLATFORM V4 — PRODUCTION PACKAGE (_worker.js)
// Cloudflare Worker Orchestrator
// Features:
// - Upload to R2 (multipart/form-data)
// - Job creation + status in D1
// - Processor dispatch (Node server) with Bearer token
// - Polling endpoints: /api/jobs/:id/status + /api/jobs/:id/result
// - Processor callback: /api/jobs/callback
// - Credit + opId lock via Durable Object (CreditCounter)
// - Content-Length precheck to avoid wasting CPU/RAM
// ============================================================

import { CreditCounter } from "./src/CreditCounter.js";
export { CreditCounter };

// ─────────────────────────────────────────────────────────────
// Constants / Config
// ─────────────────────────────────────────────────────────────
const JSON_HEADERS = { "content-type": "application/json; charset=utf-8" };

const ALLOWED_JOB_TOOLS = new Set([
  "compress-strong",
  "pdf-to-word",
  "ocr",
]);

const TOOL_COSTS = {
  "compress-strong": 3,
  "pdf-to-word": 4,
  "ocr": 4,
};

const DEFAULT_JOB_TTL_SECONDS = 3600;

// ─────────────────────────────────────────────────────────────
// Entry
// ─────────────────────────────────────────────────────────────
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const path = url.pathname;

    // CORS preflight
    if (request.method === "OPTIONS") {
      return corsPreflight(request, env);
    }

    try {
      if (path === "/health") {
        return json({ ok: true, service: "pdf-platform-worker", ts: Date.now() }, 200, env);
      }

      // Tools — convenience endpoints that create jobs
      if (path === "/api/compress" && request.method === "POST") {
        return handleToolUpload(request, env, ctx, {
          tool: "compress-strong",
          processorPath: "/process/compress",
          mapOptions: (form) => ({
            compression_level: form.get("level") || "recommended",
          }),
        });
      }
      if (path === "/api/pdf-to-word" && request.method === "POST") {
        return handleToolUpload(request, env, ctx, {
          tool: "pdf-to-word",
          processorPath: "/process/pdf-to-word",
          mapOptions: (form) => ({
            format: form.get("format") || "docx",
          }),
        });
      }
      if (path === "/api/ocr" && request.method === "POST") {
        return handleToolUpload(request, env, ctx, {
          tool: "ocr",
          processorPath: "/process/ocr",
          mapOptions: (form) => ({
            lang: form.get("lang") || "tur+eng",
          }),
        });
      }

      // Generic job submit (JSON): { tool, inputKey, outputKey, options, opId }
      if (path === "/api/jobs/submit" && request.method === "POST") {
        return handleJobSubmit(request, env, ctx);
      }

      // Callback from processor
      if (path === "/api/jobs/callback" && request.method === "POST") {
        return handleProcessorCallback(request, env);
      }

      // Job status / result
      const mStatus = path.match(/^\/api\/jobs\/([0-9a-f-]{36})\/status$/);
      if (mStatus && request.method === "GET") {
        return handleJobStatus(request, env, mStatus[1]);
      }
      const mResult = path.match(/^\/api\/jobs\/([0-9a-f-]{36})\/result$/);
      if (mResult && request.method === "GET") {
        return handleJobResult(request, env, mResult[1]);
      }

      return json({ ok: false, error: "NOT_FOUND" }, 404, env);
    } catch (err) {
      return json({ ok: false, error: "INTERNAL_ERROR", message: String(err?.message || err) }, 500, env);
    }
  },
};

// ─────────────────────────────────────────────────────────────
// CORS
// ─────────────────────────────────────────────────────────────
function corsHeaders(env) {
  const origin = env.ALLOWED_ORIGIN || "*";
  return {
    "access-control-allow-origin": origin,
    "access-control-allow-methods": "GET,POST,OPTIONS",
    "access-control-allow-headers": "content-type,authorization,x-client-id",
    "access-control-max-age": "86400",
    "vary": "origin",
  };
}

function corsPreflight(request, env) {
  return new Response(null, { status: 204, headers: corsHeaders(env) });
}

function json(obj, status = 200, env) {
  const body = JSON.stringify(obj);
  return new Response(body, {
    status,
    headers: { ...JSON_HEADERS, ...corsHeaders(env), "cache-control": "no-store" },
  });
}

// ─────────────────────────────────────────────────────────────
// Utilities
// ─────────────────────────────────────────────────────────────
function getContentLength(request) {
  const v = request.headers.get("content-length");
  if (!v) return null;
  const n = Number(v);
  return Number.isFinite(n) && n >= 0 ? n : null;
}

function mustAuthProcessorRequest(env, request) {
  // Optional: allow internal calls without auth by setting env.INTERNAL_BYPASS=true
  const secret = env.PROCESSOR_SECRET;
  if (!secret) throw new Error("PROCESSOR_SECRET missing");
  // For public endpoints, you likely want client auth too. Here we only protect callback & processor link.
  return secret;
}

function uuid() {
  return crypto.randomUUID();
}

function safeClientId(request) {
  const raw = (request.headers.get("x-client-id") || "").trim();
  if (!raw) return "anon";
  if (raw.length > 128) return raw.slice(0, 128);
  return raw;
}

// ─────────────────────────────────────────────────────────────
// Durable Object helpers
// ─────────────────────────────────────────────────────────────
function creditDO(env, clientId) {
  const id = env.CREDIT_COUNTER.idFromName(clientId);
  return env.CREDIT_COUNTER.get(id);
}

// ─────────────────────────────────────────────────────────────
// Job + R2 upload convenience handler
// multipart/form-data: file=@... + opId + other fields
// ─────────────────────────────────────────────────────────────
async function handleToolUpload(request, env, ctx, { tool, processorPath, mapOptions }) {
  // Content-Length precheck to avoid parsing huge multipart bodies
  const maxUploadMb = Number(env.MAX_UPLOAD_MB || "50");
  const maxBytes = Math.max(1, maxUploadMb) * 1024 * 1024;
  const cl = getContentLength(request);
  if (cl !== null && cl > maxBytes) {
    return json({ ok: false, error: "PAYLOAD_TOO_LARGE", maxMb: maxUploadMb }, 413, env);
  }

  const form = await request.formData();
  const file = form.get("file");
  if (!(file instanceof File)) {
    return json({ ok: false, error: "MISSING_FILE" }, 400, env);
  }
  if (file.size > maxBytes) {
    return json({ ok: false, error: "FILE_TOO_LARGE", maxMb: maxUploadMb }, 413, env);
  }

  const opId = String(form.get("opId") || "").trim() || null;
  const clientId = safeClientId(request);
  const options = mapOptions(form) || {};

  // Credits + op lock
  const cost = TOOL_COSTS[tool] || 1;
  const dObj = creditDO(env, clientId);

  if (opId) {
    const lockRes = await dObj.fetch("https://do/lock-op", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ opId, ttlMs: 10 * 60_000 }),
    });
    const lockJson = await lockRes.json().catch(() => ({}));
    if (!lockRes.ok || !lockJson.ok) {
      return json({ ok: false, error: "OP_LOCK_FAILED", message: lockJson.error || "locked" }, 409, env);
    }
  }

  const consumeRes = await dObj.fetch("https://do/consume", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ tool, cost, opId }),
  });
  const consumeJson = await consumeRes.json().catch(() => ({}));
  if (!consumeRes.ok || !consumeJson.ok) {
    // Release lock if any
    if (opId) {
      ctx.waitUntil(dObj.fetch("https://do/finalize-op", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ opId, ok: false }),
      }));
    }
    return json({ ok: false, error: "NO_CREDITS", message: consumeJson.error || "insufficient credits" }, 402, env);
  }

  // Upload to R2
  const jobId = uuid();
  const inputKey = `jobs/${jobId}/input.pdf`;
  const outputKey = `jobs/${jobId}/output.pdf`;

  await env.PDF_R2.put(inputKey, file.stream(), {
    httpMetadata: { contentType: "application/pdf" },
    customMetadata: { jobId, tool, clientId, filename: file.name || "input.pdf" },
  });

  // Create job row
  const ttl = Number(env.JOB_TTL_SECONDS || DEFAULT_JOB_TTL_SECONDS);
  await env.DB.prepare(
    `INSERT INTO jobs (job_id, tool, status, input_key, output_key, created_at, updated_at, client_id, ttl_seconds)
     VALUES (?1, ?2, 'pending', ?3, ?4, unixepoch(), unixepoch(), ?5, ?6)`
  ).bind(jobId, tool, inputKey, outputKey, clientId, ttl).run();

  // Dispatch to processor (async)
  ctx.waitUntil(dispatchToProcessor(env, { jobId, tool, inputKey, outputKey, options, processorPath }));

  return json({
    ok: true,
    data: {
      jobId,
      status: "pending",
      pollUrl: `/api/jobs/${jobId}/status`,
      resultUrl: `/api/jobs/${jobId}/result`,
    },
  }, 202, env);
}

// ─────────────────────────────────────────────────────────────
// Generic job submit (JSON). Useful for server-to-server submission.
// Body: { tool, inputKey, outputKey, options, opId, clientId? }
// ─────────────────────────────────────────────────────────────
async function handleJobSubmit(request, env, ctx) {
  const maxUploadMb = Number(env.MAX_UPLOAD_MB || "50");
  const maxBytes = Math.max(1, maxUploadMb) * 1024 * 1024;

  // Precheck Content-Length to avoid JSON parse for insane payloads
  const cl = getContentLength(request);
  if (cl !== null && cl > 256_000) {
    return json({ ok: false, error: "BODY_TOO_LARGE" }, 413, env);
  }

  const body = await request.json().catch(() => null);
  if (!body) return json({ ok: false, error: "BAD_JSON" }, 400, env);

  const toolRaw = String(body.tool || "").trim();
  const tool = toolRaw;
  if (!ALLOWED_JOB_TOOLS.has(tool)) {
    return json({ ok: false, error: "TOOL_NOT_ALLOWED" }, 400, env);
  }

  const inputKey = String(body.inputKey || "").trim();
  const outputKey = String(body.outputKey || "").trim();
  if (!inputKey || !outputKey) return json({ ok: false, error: "MISSING_KEYS" }, 400, env);

  const options = body.options || {};
  const opId = body.opId ? String(body.opId).trim() : null;

  const clientId = body.clientId ? String(body.clientId).trim() : safeClientId(request);
  const dObj = creditDO(env, clientId);
  const cost = TOOL_COSTS[tool] || 1;

  if (opId) {
    const lockRes = await dObj.fetch("https://do/lock-op", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ opId, ttlMs: 10 * 60_000 }),
    });
    const lockJson = await lockRes.json().catch(() => ({}));
    if (!lockRes.ok || !lockJson.ok) {
      return json({ ok: false, error: "OP_LOCK_FAILED", message: lockJson.error || "locked" }, 409, env);
    }
  }

  const consumeRes = await dObj.fetch("https://do/consume", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ tool, cost, opId }),
  });
  const consumeJson = await consumeRes.json().catch(() => ({}));
  if (!consumeRes.ok || !consumeJson.ok) {
    if (opId) {
      ctx.waitUntil(dObj.fetch("https://do/finalize-op", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ opId, ok: false }),
      }));
    }
    return json({ ok: false, error: "NO_CREDITS", message: consumeJson.error || "insufficient credits" }, 402, env);
  }

  const jobId = uuid();
  const ttl = Number(env.JOB_TTL_SECONDS || DEFAULT_JOB_TTL_SECONDS);
  await env.DB.prepare(
    `INSERT INTO jobs (job_id, tool, status, input_key, output_key, created_at, updated_at, client_id, ttl_seconds)
     VALUES (?1, ?2, 'pending', ?3, ?4, unixepoch(), unixepoch(), ?5, ?6)`
  ).bind(jobId, tool, inputKey, outputKey, clientId, ttl).run();

  // Dispatch - choose processor endpoint by tool
  const processorPath =
    tool === "compress-strong" ? "/process/compress" :
    tool === "pdf-to-word"     ? "/process/pdf-to-word" :
    tool === "ocr"             ? "/process/ocr" :
    "/process/compress";

  ctx.waitUntil(dispatchToProcessor(env, { jobId, tool, inputKey, outputKey, options, processorPath }));

  return json({
    ok: true,
    data: { jobId, status: "pending", pollUrl: `/api/jobs/${jobId}/status`, resultUrl: `/api/jobs/${jobId}/result` },
  }, 202, env);
}

// ─────────────────────────────────────────────────────────────
// Processor dispatch
// ─────────────────────────────────────────────────────────────
async function dispatchToProcessor(env, { jobId, tool, inputKey, outputKey, options, processorPath }) {
  const processorUrl = env.PROCESSOR_URL;
  if (!processorUrl) throw new Error("PROCESSOR_URL missing");

  // Update job state to running
  await env.DB.prepare("UPDATE jobs SET status='running', updated_at=unixepoch() WHERE job_id=?1")
    .bind(jobId).run();

  const secret = mustAuthProcessorRequest(env);
  const payload = { jobId, inputKey, outputKey, tool, options };

  const resp = await fetch(`${processorUrl}${processorPath}`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "authorization": `Bearer ${secret}`,
    },
    body: JSON.stringify(payload),
  });

  if (!resp.ok) {
    const txt = await resp.text().catch(() => "");
    await env.DB.prepare("UPDATE jobs SET status='failed', error_message=?2, updated_at=unixepoch() WHERE job_id=?1")
      .bind(jobId, `processor_http_${resp.status}: ${txt.slice(0, 300)}`).run();
    throw new Error(`processor dispatch failed: ${resp.status}`);
  }
}

// ─────────────────────────────────────────────────────────────
// Processor callback handler
// Body: { jobId, status: "done"|"failed", outputKey?, outputBytes?, errorMessage? }
// Must be protected by Bearer PROCESSOR_SECRET.
// ─────────────────────────────────────────────────────────────
async function handleProcessorCallback(request, env) {
  const auth = (request.headers.get("authorization") || "").replace("Bearer ", "").trim();
  if (!timingSafeEq(auth, env.PROCESSOR_SECRET || "")) {
    return json({ ok: false, error: "UNAUTHORIZED" }, 401, env);
  }

  const body = await request.json().catch(() => null);
  if (!body || !body.jobId) return json({ ok: false, error: "BAD_JSON" }, 400, env);

  const jobId = String(body.jobId);
  const status = String(body.status || "");

  if (status === "done") {
    const outKey = String(body.outputKey || "");
    const outBytes = Number(body.outputBytes || 0);
    await env.DB.prepare(
      "UPDATE jobs SET status='done', output_key=?2, output_bytes=?3, updated_at=unixepoch() WHERE job_id=?1"
    ).bind(jobId, outKey, outBytes).run();
  } else if (status === "failed") {
    const msg = String(body.errorMessage || "failed").slice(0, 500);
    await env.DB.prepare(
      "UPDATE jobs SET status='failed', error_message=?2, updated_at=unixepoch() WHERE job_id=?1"
    ).bind(jobId, msg).run();
  } else {
    return json({ ok: false, error: "BAD_STATUS" }, 400, env);
  }

  return json({ ok: true }, 200, env);
}

// ─────────────────────────────────────────────────────────────
// Job status / result
// ─────────────────────────────────────────────────────────────
async function handleJobStatus(request, env, jobId) {
  const row = await env.DB.prepare("SELECT job_id, tool, status, output_key, output_bytes, error_message, created_at, updated_at FROM jobs WHERE job_id=?1")
    .bind(jobId).first();

  if (!row) return json({ ok: false, error: "NOT_FOUND" }, 404, env);

  return json({ ok: true, data: row }, 200, env);
}

async function handleJobResult(request, env, jobId) {
  const row = await env.DB.prepare("SELECT status, output_key FROM jobs WHERE job_id=?1").bind(jobId).first();
  if (!row) return json({ ok: false, error: "NOT_FOUND" }, 404, env);
  if (row.status !== "done") return json({ ok: false, error: "NOT_READY", status: row.status }, 409, env);

  const key = row.output_key;
  const obj = await env.PDF_R2.get(key);
  if (!obj) return json({ ok: false, error: "OUTPUT_NOT_FOUND" }, 404, env);

  const headers = new Headers(corsHeaders(env));
  obj.writeHttpMetadata(headers);
  headers.set("etag", obj.httpEtag);
  headers.set("cache-control", "no-store");
  // If you want download: headers.set("content-disposition", "attachment; filename=\"result\"")
  return new Response(obj.body, { headers });
}

function timingSafeEq(a, b) {
  if (!a || !b) return false;
  try {
    const A = new TextEncoder().encode(String(a));
    const B = new TextEncoder().encode(String(b));
    if (A.length !== B.length) {
      crypto.timingSafeEqual(new Uint8Array([1]), new Uint8Array([1]));
      return false;
    }
    return crypto.timingSafeEqual(A, B);
  } catch {
    return false;
  }
}
