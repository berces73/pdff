/**
 * processor/src/run-isolated.js
 *
 * Bu dosya SADECE child process olarak çalışır.
 * Doğrudan çalıştırılmaz: parent server.js → runIsolated() → bu dosya
 *
 * Protokol:
 *   stdin  → JSON payload
 *   stdout → JSON result { ok: true, result: {...} } veya { ok: false, error: "..." }
 *   exit 0 = başarı, exit 1 = hata
 */

"use strict";

const path = require("path");
const fs   = require("fs");

const TOOLS = {
  libreoffice: path.join(__dirname, "tools", "libreoffice.js"),
  tesseract:   path.join(__dirname, "tools", "tesseract.js"),
};

async function main() {
  const toolName = process.env.ISOLATED_TOOL;
  if (!toolName) {
    process.stderr.write("ISOLATED_TOOL env eksik\n");
    process.exit(1);
  }

  const toolPath = TOOLS[toolName];
  if (!toolPath) {
    process.stderr.write(`Bilinmeyen araç: ${toolName}. Kayıtlı: ${Object.keys(TOOLS).join(", ")}\n`);
    process.exit(1);
  }

  if (!fs.existsSync(toolPath)) {
    process.stderr.write(`Araç dosyası bulunamadı: ${toolPath}\n`);
    process.exit(1);
  }

  let raw = "";
  process.stdin.setEncoding("utf8");
  for await (const chunk of process.stdin) {
    raw += chunk;
    if (raw.length > 10_000_000) {
      process.stderr.write("Payload çok büyük (>10MB)\n");
      process.exit(1);
    }
  }

  let payload;
  try {
    payload = JSON.parse(raw.trim());
  } catch {
    process.stderr.write(`Payload JSON parse hatası: ${raw.slice(0, 200)}\n`);
    process.exit(1);
  }

  let toolFn;
  try {
    toolFn = require(toolPath);
  } catch (err) {
    process.stderr.write(`Araç yükleme hatası (${toolName}): ${err.message}\n`);
    process.exit(1);
  }

  if (typeof toolFn !== "function") {
    process.stderr.write(`Araç module.exports bir function olmalı (${toolName})\n`);
    process.exit(1);
  }

  let result;
  try {
    result = await toolFn(payload);
  } catch (err) {
    process.stderr.write(`Araç çalışma hatası (${toolName}): ${err.stack || err.message}\n`);
    process.stdout.write(JSON.stringify({ ok: false, error: err.message?.slice(0, 300) || "Bilinmeyen hata" }) + "\n");
    process.exit(1);
  }

  process.stdout.write(JSON.stringify({ ok: true, result }) + "\n");
  process.exit(0);
}

main().catch(err => {
  process.stderr.write(`run-isolated ana hata: ${err.stack || err.message}\n`);
  process.stdout.write(JSON.stringify({ ok: false, error: err.message }) + "\n");
  process.exit(1);
});
