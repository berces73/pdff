# PDF Platform V4 — Full Production Package

Bu paket iki parçadan oluşur:
- **Cloudflare Worker (orchestrator)**: upload, job yönetimi, R2/D1, credit + op lock (Durable Object)
- **Processor (Node.js)**: Ghostscript + LibreOffice + Tesseract motorları (child isolation + semaphore + memory limit)

## 1) Cloudflare D1 Schema
D1 içinde aşağıdaki tabloyu oluştur:

```sql
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY,
  tool TEXT NOT NULL,
  status TEXT NOT NULL,         -- pending|running|done|failed
  input_key TEXT NOT NULL,
  output_key TEXT NOT NULL,
  output_bytes INTEGER,
  error_message TEXT,
  client_id TEXT,
  ttl_seconds INTEGER DEFAULT 3600,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_updated_at ON jobs(updated_at);
```

## 2) Worker Kurulum
1. `wrangler.toml` içindeki `database_id` ve secret değerleri doldur.
2. Cloudflare'de D1 + R2 oluştur.
3. Deploy:

```bash
wrangler deploy
```

## 3) Processor Kurulum (Ubuntu 22.04)
```bash
sudo apt update
sudo apt install -y ghostscript tesseract-ocr tesseract-ocr-tur tesseract-ocr-eng libreoffice unoconv

# Node 18+ kur
curl -fsSL https://deb.nodesource.com/setup_18.x | sudo -E bash -
sudo apt install -y nodejs

cd processor
npm install
cp .env.example .env
nano .env  # secret + callback + R2 bilgileri

# pm2 ile çalıştır
sudo npm i -g pm2
pm2 start ecosystem.config.js
pm2 save
pm2 startup
```

## 4) Endpointler
### Upload ile tool çalıştırma (multipart)
- `POST /api/compress` (file, level, opId)
- `POST /api/pdf-to-word` (file, format, opId)
- `POST /api/ocr` (file, lang, opId)

Yanıt: jobId + pollUrl + resultUrl

### Job polling
- `GET /api/jobs/:jobId/status`
- `GET /api/jobs/:jobId/result` (done olunca binary/text döner)

## 5) Önemli Production Notları
- Processor'u **public IP** ile açma: Cloudflare Tunnel önerilir.
- `PROCESSOR_SECRET` güçlü ve uzun olsun, düzenli rotate et.
- `CHILD_MEM_MB` ile child heap limitini ayarla.
- OCR sayfa limiti `tesseract.js` içinde var (MAX_PAGES).

## 6) Hızlı Test
```bash
curl -X POST https://YOUR_WORKER_DOMAIN/api/compress \
  -F "file=@test.pdf" \
  -F "level=recommended" \
  -F "opId=test123"
```

Durumu:
```bash
curl https://YOUR_WORKER_DOMAIN/api/jobs/JOB_UUID/status
```
Sonuç:
```bash
curl -L https://YOUR_WORKER_DOMAIN/api/jobs/JOB_UUID/result -o out.pdf
```
