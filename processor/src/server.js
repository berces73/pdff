/**
 * processor/src/server.js — PDF Processor Service
 *
 * ── FIX LOG ──────────────────────────────────────────────────
 * [FIX-3] Job Isolation — her tool çağrısı ayrı child process'te çalışır
 * [FIX-4] Structured JSON Logging — console.log → logger
 * [BUG-FIX] executeJob'a tool doğru geçiriliyor
 * [BUG-FIX] outputStat stale değer fix
 * [BUG-FIX] AWS SDK NodeHttpHandler
 * [V6] Tool-bazlı semafor + memory limit (FIXED)
 *
 * Env vars:
 *   PORT                  3001
 *   PROCESSOR_SECRET      Worker ile paylaşılan Bearer token
 *   R2_ACCOUNT_ID / R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY
 *   R2_BUCKET_NAME        pdf-platform-files
 *   R2_ENDPOINT           https://<account_id>.r2.cloudflarestorage.com
 *   WORKER_CALLBACK_URL   https://yourdomain.com/api/jobs/callback
 *   MAX_CONCURRENT_JOBS   2
 *   MAX_FILE_MB           50
 *   MAX_QUEUE_SIZE        20
 *   LOG_LEVEL             info
 *   CHILD_MEM_MB          512   (child Node heap limiti; 128..2048 clamp)
 */

"use strict";

const http         = require("http");
const { spawn }    = require("child_process");
const fs           = require("fs");
const fsp          = require("fs/promises");
const path         = require("path");
const os           = require("os");
const crypto       = require("crypto");
const { pipeline } = require("stream/promises");

const {
  S3Client,
  GetObjectCommand,
  PutObjectCommand,
  HeadObjectCommand,
} = require("@aws-sdk/client-s3");
const { NodeHttpHandler } = require("@aws-sdk/node-http-handler");

// ─────────────────────────────────────────────────────────────
// Structured Logger
// ─────────────────────────────────────────────────────────────
const LOG_LEVELS = { debug: 0, info: 1, warn: 2, error: 3 };
const MIN_LEVEL  = LOG_LEVELS[process.env.LOG_LEVEL || "info"] ?? 1;

function _logEmit(level, event, data = {}) {
  if ((LOG_LEVELS[level] ?? 0) < MIN_LEVEL) return;

  const entry = {
    ts:         new Date().toISOString(),
    level,
    event,
    pid:        process.pid,
    activeJobs,
    queuedJobs: Object.values(TOOL_SEMAPHORES).reduce((s, t) => s + t.queue.length, 0),
  };

  if (data.durationMs   !== undefined) data.durationMs   = Math.round(data.durationMs);
  if (data.fileSizeMB   !== undefined) data.fileSizeMB   = +data.fileSizeMB.toFixed(2);
  if (data.reductionPct !== undefined) data.reductionPct = +data.reductionPct.toFixed(1);
  if (data.stack) data.stack = String(data.stack).slice(0, 400);

  Object.assign(entry, data);
  const line = JSON.stringify(entry);
  if (level === "error") process.stderr.write(line + "\n");
  else                   process.stdout.write(line + "\n");
}

const logger = {
  debug: (ev, d) => _logEmit("debug", ev, d),
  info:  (ev, d) => _logEmit("info",  ev, d),
  warn:  (ev, d) => _logEmit("warn",  ev, d),
  error: (ev, d) => _logEmit("error", ev, d),
  fromErr: (err) => ({
    errorCode: err.code || "UNKNOWN",
    errorMsg:  err.message?.slice(0, 300),
    stack:     err.stack,
  }),
};

// ─────────────────────────────────────────────────────────────
// Config
// ─────────────────────────────────────────────────────────────
const PORT             = parseInt(process.env.PORT                || "3001", 10);
const PROCESSOR_SECRET = process.env.PROCESSOR_SECRET             || "";
const WORKER_CALLBACK  = process.env.WORKER_CALLBACK_URL          || "";
const MAX_CONCURRENT   = parseInt(process.env.MAX_CONCURRENT_JOBS || "2",    10);
const MAX_FILE_BYTES   = parseInt(process.env.MAX_FILE_MB         || "50",   10) * 1024 * 1024;
const MAX_QUEUE        = parseInt(process.env.MAX_QUEUE_SIZE      || "20",   10);
const BUCKET           = process.env.R2_BUCKET_NAME               || "pdf-platform-files";

// Child heap limiti (MB) — 128..2048 arası clamp
const CHILD_MEM_MB = (() => {
  const n = parseInt(process.env.CHILD_MEM_MB || "512", 10);
  const v = Number.isFinite(n) && n > 0 ? n : 512;
  return Math.max(128, Math.min(v, 2048));
})();

if (!PROCESSOR_SECRET) throw new Error("PROCESSOR_SECRET env eksik");
if (!WORKER_CALLBACK)  throw new Error("WORKER_CALLBACK_URL env eksik");

const r2 = new S3Client({
  region:   "auto",
  endpoint: process.env.R2_ENDPOINT ||
    `https://${process.env.R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
  credentials: {
    accessKeyId:     process.env.R2_ACCESS_KEY_ID     || "",
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY || "",
  },
  requestHandler: new NodeHttpHandler({ requestTimeout: 30_000 }),
});

const GS_SETTINGS = {
  low:         "/printer",
  recommended: "/ebook",
  extreme:     "/screen",
};

// ─────────────────────────────────────────────────────────────
// Concurrency — Tool-bazlı Semafor (FIXED: normalize tool keys)
// ─────────────────────────────────────────────────────────────
let activeJobs     = 0;
const activeJobIds = new Set();
let isShuttingDown = false;

const TOOL_SEMAPHORES = {
  "libreoffice":     { max: 1,              current: 0, queue: [] },
  "tesseract":       { max: 2,              current: 0, queue: [] },
  "compress":        { max: MAX_CONCURRENT, current: 0, queue: [] },
  "compress-strong": { max: MAX_CONCURRENT, current: 0, queue: [] },
};

function normalizeTool(tool) {
  const t = String(tool || "").toLowerCase();
  if (t === "pdf-to-word" || t === "libreoffice") return "libreoffice";
  if (t === "ocr" || t === "tesseract") return "tesseract";
  if (t === "compress-strong") return "compress-strong";
  return "compress";
}

function getSemaphore(toolOrKey) {
  const key = normalizeTool(toolOrKey);
  return TOOL_SEMAPHORES[key] || TOOL_SEMAPHORES["compress"];
}

const metrics = {
  totalProcessed: 0,
  totalFailed:    0,
  totalBytes:     0,
  peakConcurrent: 0,
  avgProcessMs:   0,
  _count:         0,
  record(ok, ms, bytes = 0) {
    if (ok) this.totalProcessed++; else this.totalFailed++;
    this.totalBytes += bytes;
    this._count++;
    this.avgProcessMs = this._count === 1 ? ms
      : Math.round(this.avgProcessMs * 0.9 + ms * 0.1);
  },
};

function drainSemaphore(toolKey) {
  const sem = getSemaphore(toolKey);
  while (sem.current < sem.max && sem.queue.length > 0) {
    const { payload, resolve, reject, semKey } = sem.queue.shift();
    // semKey garanti olsun diye tekrar normalize:
    const key = semKey || normalizeTool(payload.tool);

    sem.current++;
    activeJobs++;
    if (activeJobs > metrics.peakConcurrent) metrics.peakConcurrent = activeJobs;

    const t0 = Date.now();
    executeJob(payload)
      .then(r  => { metrics.record(true,  Date.now()-t0, r?.inputBytes); resolve(r); })
      .catch(e => { metrics.record(false, Date.now()-t0); reject(e); })
      .finally(() => {
        sem.current--;
        activeJobs--;
        activeJobIds.delete(payload.jobId);
        drainSemaphore(key);
      });
  }
}

function enqueueJob(payload) {
  return new Promise((resolve, reject) => {
    const semKey = normalizeTool(payload.tool || "compress");

    if (activeJobIds.has(payload.jobId)) {
      logger.warn("queue.duplicate_rejected", { jobId: payload.jobId, tool: payload.tool, semKey });
      return reject(new Error("Job zaten işleniyor: " + payload.jobId));
    }

    const sem        = getSemaphore(semKey);
    const totalQueue = Object.values(TOOL_SEMAPHORES).reduce((s, t) => s + t.queue.length, 0);

    if (totalQueue >= MAX_QUEUE) {
      logger.warn("queue.full", { jobId: payload.jobId, tool: payload.tool, semKey, queueSize: totalQueue });
      return reject(new Error(`Kuyruk dolu (max ${MAX_QUEUE}). Lütfen bekleyin.`));
    }

    activeJobIds.add(payload.jobId);

    if (sem.current < sem.max) {
      sem.current++;
      activeJobs++;
      if (activeJobs > metrics.peakConcurrent) metrics.peakConcurrent = activeJobs;
      logger.debug("queue.immediate", { jobId: payload.jobId, tool: payload.tool, semKey, semCurrent: sem.current });

      const t0 = Date.now();
      executeJob(payload)
        .then(r  => { metrics.record(true,  Date.now()-t0, r?.inputBytes); resolve(r); })
        .catch(e => { metrics.record(false, Date.now()-t0); reject(e); })
        .finally(() => {
          sem.current--;
          activeJobs--;
          activeJobIds.delete(payload.jobId);
          drainSemaphore(semKey);
        });
    } else {
      logger.debug("queue.enqueued", { jobId: payload.jobId, tool: payload.tool, semKey, position: sem.queue.length + 1 });
      sem.queue.push({ payload, resolve, reject, semKey });
    }
  });
}

// ─────────────────────────────────────────────────────────────
// Job Isolation — Child process wrapper (FIXED: memory arg)
// ─────────────────────────────────────────────────────────────
const ISOLATED_RUNNER = path.join(__dirname, "run-isolated.js");

function runIsolated(toolName, payload, timeoutMs = 5 * 60_000) {
  return new Promise((resolve, reject) => {
    if (!fs.existsSync(ISOLATED_RUNNER)) {
      return reject(new Error(`run-isolated.js bulunamadı: ${ISOLATED_RUNNER}`));
    }

    // ✅ Doğru: Node argümanı argv’ye eklenir (spawn options'a execArgv diye bir şey yok)
    const child = spawn(
      process.execPath,
      [`--max-old-space-size=${CHILD_MEM_MB}`, ISOLATED_RUNNER],
      {
        stdio: ["pipe", "pipe", "pipe"],
        env:   { ...process.env, ISOLATED_TOOL: toolName },
        windowsHide: true,
      }
    );

    let stdout = "";
    let stderr = "";
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGKILL");
      reject(new Error(`runIsolated(${toolName}) zaman aşımı (${timeoutMs / 1000}s)`));
    }, timeoutMs);

    child.stdout.on("data", chunk => {
      stdout += chunk.toString();
      if (stdout.length > 1_000_000) stdout = stdout.slice(-500_000);
    });
    child.stderr.on("data", chunk => {
      stderr += chunk.toString();
      if (stderr.length > 50_000) stderr = stderr.slice(-50_000);
    });

    child.on("close", code => {
      clearTimeout(timer);
      if (timedOut) return;

      if (stderr.trim())
        logger.debug("isolated.child_stderr", { toolName, stderr: stderr.slice(-500) });

      if (code !== 0) {
        const msg = stderr.replace(/\/tmp\/[^\s]+/g, "<tmpdir>").slice(-300) || `exit ${code}`;
        return reject(new Error(`runIsolated(${toolName}) başarısız (exit ${code}): ${msg}`));
      }

      const lastLine = stdout.trim().split("\n").filter(Boolean).pop() || "";
      let result;
      try {
        result = JSON.parse(lastLine);
      } catch {
        return reject(new Error(`runIsolated(${toolName}) geçersiz JSON: ${lastLine.slice(0, 200)}`));
      }

      if (!result.ok)
        return reject(new Error(result.error || `runIsolated(${toolName}) ok:false`));

      resolve(result.result);
    });

    child.on("error", err => {
      clearTimeout(timer);
      reject(new Error(`runIsolated spawn hatası: ${err.message}`));
    });

    child.stdin.write(JSON.stringify(payload) + "\n");
    child.stdin.end();
  });
}

// ─────────────────────────────────────────────────────────────
// HTTP Server
// ─────────────────────────────────────────────────────────────
const server = http.createServer(async (req, res) => {
  const url    = new URL(req.url, `http://localhost:${PORT}`);
  const method = req.method;

  if (method === "GET" && url.pathname === "/health") {
    const mem = process.memoryUsage();
    return send(res, 200, {
      ok:            true,
      uptime:        Math.floor(process.uptime()),
      activeJobs,
      queuedJobs:    Object.values(TOOL_SEMAPHORES).reduce((s, t) => s + t.queue.length, 0),
      maxConcurrent: MAX_CONCURRENT,
      maxQueue:      MAX_QUEUE,
      semaphores:    Object.fromEntries(
        Object.entries(TOOL_SEMAPHORES).map(([k, v]) => [k, { max: v.max, current: v.current, queued: v.queue.length }])
      ),
      metrics: {
        totalProcessed: metrics.totalProcessed,
        totalFailed:    metrics.totalFailed,
        totalBytesMB:   Math.round(metrics.totalBytes / 1024 / 1024),
        peakConcurrent: metrics.peakConcurrent,
        avgProcessMs:   metrics.avgProcessMs,
      },
      memory: {
        heapUsedMB:  Math.round(mem.heapUsed  / 1024 / 1024),
        heapTotalMB: Math.round(mem.heapTotal / 1024 / 1024),
        rssMB:       Math.round(mem.rss       / 1024 / 1024),
      },
      childHeapLimitMB: CHILD_MEM_MB,
    });
  }

  const auth = (req.headers["authorization"] || "").replace("Bearer ", "").trim();
  if (!timingSafeEq(auth, PROCESSOR_SECRET)) {
    logger.warn("http.unauthorized", { ip: req.socket.remoteAddress, path: url.pathname });
    return send(res, 401, { ok: false, error: "Unauthorized" });
  }

  if (isShuttingDown)
    return send(res, 503, { ok: false, error: "Servis kapatılıyor." });

  if (method === "POST" && url.pathname === "/process/compress") {
    let body;
    try { body = await readJson(req); }
    catch { return send(res, 400, { ok: false, error: "Geçersiz JSON" }); }

    const { jobId, inputKey, outputKey, tool, options = {} } = body || {};
    if (!jobId || !inputKey || !outputKey)
      return send(res, 400, { ok: false, error: "jobId, inputKey, outputKey zorunlu" });
    if (!/^[0-9a-f-]{36}$/.test(jobId))
      return send(res, 400, { ok: false, error: "Geçersiz jobId formatı" });

    logger.info("job.received", { jobId, inputKey, tool: tool || "compress", level: options.compression_level });
    send(res, 202, { ok: true, jobId, message: "Kuyruğa alındı" });

    enqueueJob({ jobId, inputKey, outputKey, tool: tool || "compress", options })
      .catch(err => {
        logger.error("queue.error", { jobId, ...logger.fromErr(err) });
        notifyWorker(jobId, { status: "failed", errorMessage: err.message }).catch(() => {});
      });
    return;
  }

  if (method === "POST" && url.pathname === "/process/pdf-to-word") {
    let body;
    try { body = await readJson(req); }
    catch { return send(res, 400, { ok: false, error: "Geçersiz JSON" }); }

    const { jobId, inputKey, outputKey, options = {} } = body || {};
    if (!jobId || !inputKey || !outputKey)
      return send(res, 400, { ok: false, error: "jobId, inputKey, outputKey zorunlu" });

    logger.info("job.received", { jobId, inputKey, tool: "pdf-to-word" });
    send(res, 202, { ok: true, jobId, message: "Kuyruğa alındı" });

    enqueueJob({ jobId, inputKey, outputKey, tool: "pdf-to-word", options })
      .catch(err => {
        logger.error("queue.error", { jobId, ...logger.fromErr(err) });
        notifyWorker(jobId, { status: "failed", errorMessage: err.message }).catch(() => {});
      });
    return;
  }

  if (method === "POST" && url.pathname === "/process/ocr") {
    let body;
    try { body = await readJson(req); }
    catch { return send(res, 400, { ok: false, error: "Geçersiz JSON" }); }

    const { jobId, inputKey, outputKey, options = {} } = body || {};
    if (!jobId || !inputKey || !outputKey)
      return send(res, 400, { ok: false, error: "jobId, inputKey, outputKey zorunlu" });

    logger.info("job.received", { jobId, inputKey, tool: "ocr" });
    send(res, 202, { ok: true, jobId, message: "Kuyruğa alındı" });

    enqueueJob({ jobId, inputKey, outputKey, tool: "ocr", options })
      .catch(err => {
        logger.error("queue.error", { jobId, ...logger.fromErr(err) });
        notifyWorker(jobId, { status: "failed", errorMessage: err.message }).catch(() => {});
      });
    return;
  }

  send(res, 404, { ok: false, error: "Endpoint bulunamadı" });
});

// ─────────────────────────────────────────────────────────────
// executeJob
// ─────────────────────────────────────────────────────────────
async function executeJob({ jobId, inputKey, outputKey, tool, options }) {
  switch (tool || "compress") {
    case "compress":
    case "compress-strong":
      return executeCompress({ jobId, inputKey, outputKey, options });
    case "pdf-to-word":
      return executePdfToWord({ jobId, inputKey, outputKey, options });
    case "ocr":
      return executeOcr({ jobId, inputKey, outputKey, options });
    default:
      throw new Error(`Bilinmeyen araç: ${tool}`);
  }
}

// ─────────────────────────────────────────────────────────────
// Compress — Ghostscript
// ─────────────────────────────────────────────────────────────
async function executeCompress({ jobId, inputKey, outputKey, options }) {
  let tmpDir;
  const t0 = Date.now();
  try {
    const head = await r2.send(new HeadObjectCommand({ Bucket: BUCKET, Key: inputKey })).catch(() => null);
    if (head?.ContentLength && head.ContentLength > MAX_FILE_BYTES)
      throw new Error(`Dosya çok büyük: ${(head.ContentLength/1024/1024).toFixed(1)}MB`);

    tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), `pdf-${jobId.slice(0,8)}-`));
    const inputPath  = path.join(tmpDir, "input.pdf");
    const outputPath = path.join(tmpDir, "output.pdf");

    logger.info("job.compress.downloading", { jobId, inputKey });
    const t_dl = Date.now();
    const obj  = await r2.send(new GetObjectCommand({ Bucket: BUCKET, Key: inputKey }));
    await pipeline(obj.Body, fs.createWriteStream(inputPath));

    const inputStat  = await fsp.stat(inputPath);
    const fileSizeMB = inputStat.size / 1024 / 1024;
    logger.info("job.compress.downloaded", { jobId, fileSizeMB, durationMs: Date.now()-t_dl });

    const level = GS_SETTINGS[options.compression_level] || GS_SETTINGS.recommended;
    logger.info("job.compress.gs_start", { jobId, level: options.compression_level || "recommended", fileSizeMB });

    const t_gs = Date.now();
    await runGhostscript(inputPath, outputPath, level, inputStat.size);
    const gsMs = Date.now() - t_gs;

    const outputStat = await fsp.stat(outputPath).catch(() => null);
    if (!outputStat || outputStat.size < 100) {
      logger.warn("job.compress.gs_invalid_output", { jobId, outputSize: outputStat?.size });
      await fsp.copyFile(inputPath, outputPath);
    }

    // [BUG-FIX] copyFile sonrası tekrar stat al — stale değer riski yok
    const outputStatFinal = await fsp.stat(outputPath).catch(() => null);
    const finalPath  = outputStatFinal && outputStatFinal.size < inputStat.size ? outputPath : inputPath;
    const finalSize  = outputStatFinal && outputStatFinal.size < inputStat.size ? outputStatFinal.size : inputStat.size;
    const reductionPct = (1 - finalSize / inputStat.size) * 100;

    logger.info("job.compress.gs_done", { jobId, gsMs, fileSizeMB, outputMB: finalSize/1024/1024, reductionPct, usedOriginal: finalPath === inputPath });

    const t_ul = Date.now();
    await r2.send(new PutObjectCommand({
      Bucket: BUCKET, Key: outputKey,
      Body:          fs.createReadStream(finalPath),
      ContentType:   "application/pdf",
      ContentLength: finalSize,
      Metadata: { jobId, compressedAt: String(Date.now()), originalBytes: String(inputStat.size), outputBytes: String(finalSize) },
    }));
    logger.info("job.compress.uploaded", { jobId, outputKey, outputBytes: finalSize, durationMs: Date.now()-t_ul });

    await notifyWorker(jobId, { status: "done", outputKey, outputBytes: finalSize });
    logger.info("job.compress.complete", { jobId, fileSizeMB, outputMB: finalSize/1024/1024, reductionPct, durationMs: Date.now()-t0 });

    return { inputBytes: inputStat.size };
  } catch (err) {
    logger.error("job.compress.failed", { jobId, durationMs: Date.now()-t0, ...logger.fromErr(err) });
    await notifyWorker(jobId, { status: "failed", errorMessage: err.message.slice(0, 500) }).catch(() => {});
  } finally {
    if (tmpDir) await fsp.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
  }
}

// ─────────────────────────────────────────────────────────────
// PDF → Word
// ─────────────────────────────────────────────────────────────
async function executePdfToWord({ jobId, inputKey, outputKey, options }) {
  const t0 = Date.now();
  logger.info("job.pdf_to_word.start", { jobId, inputKey });
  let tmpDir;
  try {
    const head = await r2.send(new HeadObjectCommand({ Bucket: BUCKET, Key: inputKey })).catch(() => null);
    if (head?.ContentLength && head.ContentLength > MAX_FILE_BYTES)
      throw new Error(`Dosya çok büyük: ${(head.ContentLength/1024/1024).toFixed(1)}MB`);

    tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), `pdf-word-${jobId.slice(0,8)}-`));
    const inputPath = path.join(tmpDir, "input.pdf");
    const outputDir = path.join(tmpDir, "out");
    await fsp.mkdir(outputDir, { recursive: true });

    const obj = await r2.send(new GetObjectCommand({ Bucket: BUCKET, Key: inputKey }));
    await pipeline(obj.Body, fs.createWriteStream(inputPath));
    const inputStat = await fsp.stat(inputPath);

    logger.info("job.pdf_to_word.isolated_start", { jobId });
    const result = await runIsolated("libreoffice", { inputPath, outputDir, format: options.format || "docx" }, 5 * 60_000);

    const outputFile = result.outputFile;
    if (!outputFile || !fs.existsSync(outputFile))
      throw new Error("LibreOffice çıktı dosyası bulunamadı");

    const outputStat = await fsp.stat(outputFile);
    const ext    = path.extname(outputFile) || ".docx";
    const outKey = outputKey.replace(/\.pdf$/, ext);

    await r2.send(new PutObjectCommand({
      Bucket: BUCKET, Key: outKey,
      Body:          fs.createReadStream(outputFile),
      ContentType:   ext === ".docx" ? "application/vnd.openxmlformats-officedocument.wordprocessingml.document" : "application/octet-stream",
      ContentLength: outputStat.size,
      Metadata:      { jobId, convertedAt: String(Date.now()) },
    }));

    await notifyWorker(jobId, { status: "done", outputKey: outKey, outputBytes: outputStat.size });
    logger.info("job.pdf_to_word.complete", { jobId, durationMs: Date.now()-t0 });
    return { inputBytes: inputStat.size };
  } catch (err) {
    logger.error("job.pdf_to_word.failed", { jobId, durationMs: Date.now()-t0, ...logger.fromErr(err) });
    await notifyWorker(jobId, { status: "failed", errorMessage: err.message.slice(0, 500) }).catch(() => {});
  } finally {
    if (tmpDir) await fsp.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
  }
}

// ─────────────────────────────────────────────────────────────
// OCR
// ─────────────────────────────────────────────────────────────
async function executeOcr({ jobId, inputKey, outputKey, options }) {
  const t0 = Date.now();
  logger.info("job.ocr.start", { jobId, inputKey });
  let tmpDir;
  try {
    const head = await r2.send(new HeadObjectCommand({ Bucket: BUCKET, Key: inputKey })).catch(() => null);
    if (head?.ContentLength && head.ContentLength > MAX_FILE_BYTES)
      throw new Error(`Dosya çok büyük: ${(head.ContentLength/1024/1024).toFixed(1)}MB`);

    tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), `pdf-ocr-${jobId.slice(0,8)}-`));
    const inputPath = path.join(tmpDir, "input.pdf");

    const obj = await r2.send(new GetObjectCommand({ Bucket: BUCKET, Key: inputKey }));
    await pipeline(obj.Body, fs.createWriteStream(inputPath));
    const inputStat = await fsp.stat(inputPath);

    logger.info("job.ocr.isolated_start", { jobId });
    const result = await runIsolated("tesseract", { inputPath, outputDir: tmpDir, lang: options.lang || "tur+eng" }, 10 * 60_000);

    const text    = result.text || "";
    const textBuf = Buffer.from(text, "utf8");
    const outKey  = outputKey.replace(/\.pdf$/, ".txt");

    await r2.send(new PutObjectCommand({
      Bucket: BUCKET, Key: outKey,
      Body:          textBuf,
      ContentType:   "text/plain; charset=utf-8",
      ContentLength: textBuf.length,
      Metadata:      { jobId, ocrAt: String(Date.now()), lang: options.lang || "tur+eng" },
    }));

    await notifyWorker(jobId, { status: "done", outputKey: outKey, outputBytes: textBuf.length });
    logger.info("job.ocr.complete", { jobId, chars: text.length, durationMs: Date.now()-t0 });
    return { inputBytes: inputStat.size };
  } catch (err) {
    logger.error("job.ocr.failed", { jobId, durationMs: Date.now()-t0, ...logger.fromErr(err) });
    await notifyWorker(jobId, { status: "failed", errorMessage: err.message.slice(0, 500) }).catch(() => {});
  } finally {
    if (tmpDir) await fsp.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
  }
}

// ─────────────────────────────────────────────────────────────
// Ghostscript
// ─────────────────────────────────────────────────────────────
function runGhostscript(inputPath, outputPath, pdfSettings, inputBytes) {
  return new Promise((resolve, reject) => {
    const maxBitmapMB = Math.min(Math.max(Math.ceil(inputBytes / 1024 / 1024) * 4, 64), 400);
    const args = [
      "-sDEVICE=pdfwrite", "-dCompatibilityLevel=1.4",
      `-dPDFSETTINGS=${pdfSettings}`,
      `-dMaxBitmap=${maxBitmapMB * 1024 * 1024}`,
      "-dNOPAUSE", "-dQUIET", "-dBATCH", "-dSAFER", "-dNOPROMPT", "-dFastWebView=false",
      `-sOutputFile=${outputPath}`, inputPath,
    ];

    const gs = spawn("gs", args, { stdio: ["ignore", "pipe", "pipe"] });
    let stderr = "";
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      gs.kill("SIGKILL");
      reject(new Error("Ghostscript zaman aşımı (5 dakika)"));
    }, 5 * 60_000);

    gs.stderr.on("data", chunk => {
      stderr += chunk.toString();
      if (stderr.length > 10_000) stderr = stderr.slice(-10_000);
    });
    gs.on("close", code => {
      clearTimeout(timer);
      if (timedOut) return;
      if (code === 0) return resolve();
      const msg = stderr.replace(/\/tmp\/pdf-[^/]+\//g, "").slice(-300);
      reject(new Error(`Ghostscript hata (exit ${code}): ${msg || "bilinmeyen hata"}`));
    });
    gs.on("error", err => {
      clearTimeout(timer);
      if (err.code === "ENOENT") reject(new Error("Ghostscript bulunamadı. apt install ghostscript"));
      else reject(new Error(`GS spawn: ${err.message}`));
    });
  });
}

// ─────────────────────────────────────────────────────────────
// Worker Callback — 3 retry, exponential backoff
// ─────────────────────────────────────────────────────────────
async function notifyWorker(jobId, payload) {
  const body = JSON.stringify({ jobId, ...payload });
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const ctrl = new AbortController();
      const t    = setTimeout(() => ctrl.abort(), 10_000);
      const resp = await fetch(WORKER_CALLBACK, {
        method:  "POST",
        headers: { "Content-Type": "application/json", "Authorization": `Bearer ${PROCESSOR_SECRET}` },
        body,
        signal: ctrl.signal,
      }).finally(() => clearTimeout(t));

      if (resp.ok) { logger.info("callback.ok", { jobId, status: payload.status }); return; }
      const txt = await resp.text().catch(() => "");
      logger.warn("callback.http_error", { jobId, attempt: attempt+1, httpStatus: resp.status, body: txt.slice(0,100) });
    } catch (err) {
      logger.warn("callback.attempt_failed", { jobId, attempt: attempt+1, ...logger.fromErr(err) });
    }
    if (attempt < 2) await sleep(1500 * Math.pow(2, attempt));
  }
  logger.error("callback.all_retries_failed", { jobId });
}

// ─────────────────────────────────────────────────────────────
// Graceful Shutdown
// ─────────────────────────────────────────────────────────────
async function shutdown(signal) {
  const totalQueued = Object.values(TOOL_SEMAPHORES).reduce((s, t) => s + t.queue.length, 0);
  logger.info("process.shutdown_start", { signal, activeJobs, queuedJobs: totalQueued });
  isShuttingDown = true;
  server.close();

  const deadline = Date.now() + 5 * 60_000;
  while (activeJobs > 0 && Date.now() < deadline) {
    logger.info("process.waiting", { activeJobs });
    await sleep(2000);
  }

  if (activeJobs > 0) logger.warn("process.shutdown_timeout", { remainingJobs: activeJobs });
  else                logger.info("process.shutdown_clean", {});
  process.exit(0);
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT",  () => shutdown("SIGINT"));
process.on("unhandledRejection", reason => {
  logger.error("process.unhandled_rejection", {
    errorMsg: reason instanceof Error ? reason.message : String(reason),
    stack:    reason instanceof Error ? reason.stack?.slice(0, 400) : undefined,
  });
});

// ─────────────────────────────────────────────────────────────
// Yardımcılar
// ─────────────────────────────────────────────────────────────
function send(res, status, obj) {
  if (res.headersSent) return;
  const body = JSON.stringify(obj);
  res.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body), "Cache-Control": "no-store" });
  res.end(body);
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    let data = "";
    req.on("data", c => { data += c; if (data.length > 64_000) reject(new Error("Body çok büyük")); });
    req.on("end",  () => { try { resolve(JSON.parse(data)); } catch(e) { reject(e); } });
    req.on("error", reject);
  });
}

function timingSafeEq(a, b) {
  if (!a || !b) return false;
  try {
    const A = Buffer.from(String(a)), B = Buffer.from(String(b));
    if (A.length !== B.length) { crypto.timingSafeEqual(Buffer.alloc(1), Buffer.alloc(1)); return false; }
    return crypto.timingSafeEqual(A, B);
  } catch { return false; }
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

// ─────────────────────────────────────────────────────────────
// Start
// ─────────────────────────────────────────────────────────────
server.listen(PORT, "0.0.0.0", () => {
  logger.info("process.started", {
    port: PORT, maxConcurrent: MAX_CONCURRENT, maxQueue: MAX_QUEUE,
    maxFileMB: MAX_FILE_BYTES / 1024 / 1024,
    callback:  WORKER_CALLBACK,
    logLevel:  process.env.LOG_LEVEL || "info",
    nodeVersion: process.version,
    isolationEnabled: fs.existsSync(ISOLATED_RUNNER),
    childHeapLimitMB: CHILD_MEM_MB,
  });
});

server.on("error", err => {
  logger.error("server.start_failed", logger.fromErr(err));
  process.exit(1);
});
