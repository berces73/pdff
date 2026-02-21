// ============================================================
// processor/src/tools/libreoffice.js — V4 PATCH (spawn + timeout + whitelist)
// ============================================================
// PDF → Word dönüşümü (LibreOffice / unoconv)
// Güvenlik: exec YOK, spawn VAR. Parametre whitelisting var.
// Not: unoconv/soffice çıktı adını input basename'e göre üretir.
// ============================================================
"use strict";

const { spawn } = require("child_process");
const path = require("path");
const fs = require("fs/promises");

const ALLOWED_FORMATS = new Set(["docx"]); // İstersen "odt" eklenebilir.

module.exports = async function run(payload) {
  const inputPath = String(payload?.inputPath || "");
  const outputDir = String(payload?.outputDir || "");
  const formatRaw = String(payload?.format || "docx").toLowerCase();

  if (!inputPath || !outputDir) {
    throw new Error("libreoffice: missing inputPath/outputDir");
  }
  if (!ALLOWED_FORMATS.has(formatRaw)) {
    throw new Error(`libreoffice: unsupported format "${formatRaw}"`);
  }

  await fs.mkdir(outputDir, { recursive: true });

  const baseName = path.basename(inputPath, path.extname(inputPath));
  const outputFile = path.join(outputDir, `${baseName}.${formatRaw}`);

  // 1) unoconv dene (genelde daha stabil)
  try {
    await spawnPromise("unoconv", ["-f", formatRaw, "-o", outputDir, inputPath], 120_000);
  } catch (e) {
    // 2) fallback: soffice
    await spawnPromise(
      "soffice",
      ["--headless", "--convert-to", formatRaw, "--outdir", outputDir, inputPath],
      180_000
    );
  }

  // Çıktı gerçekten oluştu mu?
  try {
    await fs.stat(outputFile);
  } catch {
    // Bazı LO sürümlerinde çıktı adı farklılaşabiliyor; outputDir içinde format uzantılı tek dosyayı bulmaya çalış.
    const files = await fs.readdir(outputDir);
    const candidates = files.filter(f => f.toLowerCase().endsWith(`.${formatRaw}`));
    if (candidates.length === 1) {
      return { outputFile: path.join(outputDir, candidates[0]) };
    }
    throw new Error("libreoffice: output file not found after conversion");
  }

  return { outputFile };
};

function spawnPromise(cmd, args, timeoutMs = 120_000) {
  return new Promise((resolve, reject) => {
    const proc = spawn(cmd, args, {
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });

    let stderr = "";
    let stdout = "";

    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
      reject(new Error(`${cmd} timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    proc.stdout.on("data", (c) => (stdout += c.toString()));
    proc.stderr.on("data", (c) => (stderr += c.toString()));

    proc.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });

    proc.on("close", (code) => {
      clearTimeout(timer);
      if (code === 0) return resolve({ stdout, stderr });
      reject(new Error(`${cmd} failed (code=${code}): ${stderr.slice(0, 400)}`));
    });
  });
}
