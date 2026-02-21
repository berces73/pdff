// ============================================================
// processor/src/tools/tesseract.js — V4 PATCH (PDF→PNG→OCR + timeout + cleanup)
// ============================================================
// OCR (Tesseract) – PDF'den metin çıkarma
// Sağlam yöntem: Ghostscript ile sayfa sayfa PNG üret, sonra Tesseract çalıştır.
// Güvenlik: spawn + arg whitelist.
// ============================================================
"use strict";

const { spawn } = require("child_process");
const fs = require("fs/promises");
const path = require("path");

const ALLOWED_LANG = new Set([
  "tur",
  "eng",
  "tur+eng",
  "eng+tur",
]);

module.exports = async function run(payload) {
  const inputPath = String(payload?.inputPath || "");
  const outputDir = String(payload?.outputDir || "");
  const langRaw = String(payload?.lang || "tur+eng").toLowerCase();

  if (!inputPath || !outputDir) {
    throw new Error("tesseract: missing inputPath/outputDir");
  }
  const lang = ALLOWED_LANG.has(langRaw) ? langRaw : "tur+eng";

  await fs.mkdir(outputDir, { recursive: true });

  // Her job için benzersiz temp klasör (çakışma olmasın)
  const jobId = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
  const imageDir = path.join(outputDir, `ocr-images-${jobId}`);

  await fs.mkdir(imageDir, { recursive: true });

  try {
    // 1) PDF → PNG (Ghostscript)
    // Not: 300 DPI iyi kalite ama ağır olabilir. İstersen 200'e çek.
    const outPattern = path.join(imageDir, "page-%04d.png");
    await spawnPromise(
      "gs",
      [
        "-dSAFER",
        "-dNOPAUSE",
        "-dBATCH",
        "-sDEVICE=png16m",
        "-r300",
        "-dTextAlphaBits=4",
        `-sOutputFile=${outPattern}`,
        inputPath,
      ],
      180_000
    );

    // 2) PNG dosyalarını sırala (page-0001.png ...)
    const files = await fs.readdir(imageDir);
    const pngFiles = files
      .filter((f) => f.toLowerCase().endsWith(".png"))
      .sort((a, b) => a.localeCompare(b));

    if (pngFiles.length === 0) {
      throw new Error("tesseract: no images produced by ghostscript");
    }

    // Basit DoS freni: çok sayfalı PDF'lerde limit koy (istersen env ile yönet)
    const MAX_PAGES = 80;
    if (pngFiles.length > MAX_PAGES) {
      throw new Error(`tesseract: too many pages (${pngFiles.length}) > ${MAX_PAGES}`);
    }

    let fullText = "";

    for (const png of pngFiles) {
      const pngPath = path.join(imageDir, png);
      const outBase = path.join(imageDir, `${png}`); // page-0001.png  -> tesseract page-0001.png.txt üretir
      await spawnPromise("tesseract", [pngPath, outBase, "-l", lang], 120_000);

      const txtPath = `${outBase}.txt`;
      const text = await fs.readFile(txtPath, "utf-8");
      fullText += text + "\n";
    }

    return { text: fullText.trim() };
  } finally {
    // Temp cleanup (disk dolmasın)
    await fs.rm(imageDir, { recursive: true, force: true });
  }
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
