// ============================================================
// src/CreditCounter.js — Durable Object (Credits + opId lock)
// ============================================================
export class CreditCounter {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }

  static COSTS = {
    merge: 1, compress: 1, split: 1, rotate: 1,
    extract: 1, reorder: 1, watermark: 1,
    convert: 2, protect: 2, unlock: 3,
    "pdf-to-word": 4,
    "ocr": 4,
    "compress-strong": 3,
  };

  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;

    if (request.method !== "POST" && request.method !== "GET") {
      return new Response("Method Not Allowed", { status: 405 });
    }

    if (path === "/status" && request.method === "GET") {
      const s = await this._getState();
      return this._json({ ok: true, data: s });
    }

    if (path === "/consume" && request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      const tool = String(body.tool || "");
      const cost = Number(body.cost || CreditCounter.COSTS[tool] || 1);
      const opId = body.opId ? String(body.opId) : null;

      // Enforce server-side cost
      const trueCost = CreditCounter.COSTS[tool] ?? cost;

      // If opId present, require lock exists
      if (opId) {
        const locked = await this._isOpLocked(opId);
        if (!locked) return this._json({ ok: false, error: "OP_NOT_LOCKED" }, 409);
      }

      const ok = await this._consume(trueCost);
      if (!ok) return this._json({ ok: false, error: "INSUFFICIENT_CREDITS" }, 402);
      return this._json({ ok: true, cost: trueCost });
    }

    if (path === "/lock-op" && request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      const opId = String(body.opId || "").trim();
      const ttlMs = Math.min(Math.max(Number(body.ttlMs || 600_000), 10_000), 3_600_000);
      if (!opId || opId.length > 128) return this._json({ ok: false, error: "BAD_OPID" }, 400);

      const key = `op:${opId}`;
      const now = Date.now();
      const existing = await this.state.storage.get(key);
      if (existing && existing.expiresAt && existing.expiresAt > now) {
        return this._json({ ok: false, error: "OP_ALREADY_LOCKED" }, 409);
      }
      await this.state.storage.put(key, { expiresAt: now + ttlMs });
      return this._json({ ok: true, ttlMs });
    }

    if (path === "/finalize-op" && request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      const opId = String(body.opId || "").trim();
      if (!opId || opId.length > 128) return this._json({ ok: false, error: "BAD_OPID" }, 400);
      await this.state.storage.delete(`op:${opId}`);
      return this._json({ ok: true });
    }

    return this._json({ ok: false, error: "NOT_FOUND" }, 404);
  }

  async _getState() {
    const credits = (await this.state.storage.get("credits")) ?? 0;
    return { credits };
  }

  async _consume(cost) {
    return await this.state.storage.transaction(async (tx) => {
      const cur = (await tx.get("credits")) ?? 0;
      if (cur < cost) return false;
      await tx.put("credits", cur - cost);
      return true;
    });
  }

  async _isOpLocked(opId) {
    const v = await this.state.storage.get(`op:${opId}`);
    if (!v || !v.expiresAt) return false;
    if (v.expiresAt <= Date.now()) {
      await this.state.storage.delete(`op:${opId}`);
      return false;
    }
    return true;
  }

  _json(obj, status = 200) {
    return new Response(JSON.stringify(obj), {
      status,
      headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
    });
  }
}
