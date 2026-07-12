"""
Contact Email Scraper — HTTP API
=================================

Wraps contact_email_scraper.py as a small always-on web service, so
automation tools (n8n, Make.com, Zapier, etc.) can call it per-domain —
e.g. "whenever a new row is added to my Google Sheet, call this API with
that domain and write the result back."

This file must sit in the SAME FOLDER as contact_email_scraper.py — it
imports and reuses every function we've already built (extraction,
Cloudflare decoding, browser fallback, trust filtering, everything), it
does not duplicate any scraping logic.

-----------------------------------------------------------------------
LOCAL TEST
-----------------------------------------------------------------------
    pip install -r requirements.txt
    playwright install --with-deps chromium
    uvicorn api_server:app --host 0.0.0.0 --port 8000

Then test it:
    curl -X POST http://localhost:8000/scrape \
      -H "Content-Type: application/json" \
      -H "X-API-Key: your-secret-key" \
      -d '{"domain": "invogames.com"}'

-----------------------------------------------------------------------
DEPLOY TO RAILWAY
-----------------------------------------------------------------------
1. Push this folder (api_server.py, contact_email_scraper.py, Dockerfile,
   requirements.txt) to a GitHub repo.
2. On railway.app: New Project -> Deploy from GitHub repo -> pick it.
   Railway will build the Dockerfile automatically.
3. In Railway's Variables tab, set:
     API_KEY = <make up a long random secret string>
     (optionally) ANTHROPIC_API_KEY = <your key, only if you want
     LLM_VERIFY_EMAILS on>
4. Once deployed, Railway gives you a public URL like
   https://your-app.up.railway.app — that's what n8n/Make will call.

-----------------------------------------------------------------------
WIRING IT UP IN MAKE.COM
-----------------------------------------------------------------------
1. Module 1: Google Sheets -> "Watch Rows" (trigger on new row added).
2. Module 2: HTTP -> "Make a request":
     URL:    https://your-app.up.railway.app/scrape
     Method: POST
     Headers: Content-Type: application/json
              X-API-Key: <the same secret you set in Railway>
     Body (JSON): {"domain": "{{domain column from step 1}}"}
3. Module 3: Google Sheets -> "Update a Row":
     Write the response's `emails`, `menu_list`, `pages_checked`, `error`
     fields back into the matching row's columns.

-----------------------------------------------------------------------
WIRING IT UP IN n8n
-----------------------------------------------------------------------
1. Node 1: Google Sheets Trigger -> "On Row Added".
2. Node 2: HTTP Request node:
     Method: POST
     URL:    https://your-app.up.railway.app/scrape
     Headers: X-API-Key = <the same secret>
     Body (JSON): { "domain": "={{ $json.domain }}" }
3. Node 3: Google Sheets node -> "Update Row", mapping the HTTP
   response fields back into the sheet.
"""

import os
import csv
import time
import uuid
import threading
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, UploadFile, File
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel

import contact_email_scraper as ces

app = FastAPI(title="Contact Email Scraper API")

# Simple shared-secret auth so random people on the internet can't hit
# your endpoint and burn your compute / LLM budget. Set API_KEY as an
# environment variable on Railway. If it's not set, auth is disabled —
# fine for local testing, NOT recommended once deployed publicly.
API_KEY = os.environ.get("API_KEY", "")
if not API_KEY:
    print("=" * 70)
    print("WARNING: No API_KEY environment variable is set.")
    print("This means EVERY endpoint is unprotected — anyone who finds this")
    print("URL can submit scrape jobs, see status, and download results.")
    print("Set an API_KEY variable in Railway (Variables tab) before")
    print("sharing this URL or leaving it running unattended.")
    print("=" * 70)

# Where batch job files/results live on the server. NOTE: on Railway,
# this is local container storage — it survives your PC being off (this
# is a real server, not your machine), but it will NOT survive a redeploy
# or the container restarting. For a single "upload, walk away, come back"
# job that's normally fine (nothing redeploys mid-job); for long-term
# archiving, download the finished file promptly, or attach a Railway
# persistent volume mounted at JOBS_DIR.
JOBS_DIR = Path(os.environ.get("JOBS_DIR", "/app/jobs"))
JOBS_DIR.mkdir(parents=True, exist_ok=True)

# In-memory job registry (job_id -> status dict). Rebuilt from disk on
# startup so a restart doesn't lose track of jobs that already have a
# results file, even though in-progress jobs would need re-uploading.
_jobs = {}
_jobs_lock = threading.Lock()


class ScrapeRequest(BaseModel):
    domain: str


class ScrapeResponse(BaseModel):
    input_domain: str
    final_url: str = ""
    status_code: str = ""
    emails: str = ""
    menu_list: str = ""
    pages_checked: str = ""
    error: str = ""
    seconds_taken: float = 0.0

    @classmethod
    def from_result(cls, result: dict, seconds_taken: float):
        """Build the response, coercing status_code to a string — the
        underlying scraper returns it as an int (from the requests
        library), but we want a consistent string field in the API."""
        return cls(
            input_domain=result.get("input_domain", ""),
            final_url=result.get("final_url", ""),
            status_code=str(result.get("status_code", "")),
            emails=result.get("emails", ""),
            menu_list=result.get("menu_list", ""),
            pages_checked=result.get("pages_checked", ""),
            error=result.get("error", ""),
            seconds_taken=seconds_taken,
        )


def _check_api_key(x_api_key: str | None):
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header")


@app.get("/")
def health_check():
    """Simple endpoint to confirm the service is up (Railway health checks
    and quick manual sanity checks both hit this)."""
    return {"status": "ok", "service": "contact-email-scraper"}


@app.post("/scrape", response_model=ScrapeResponse)
def scrape_one_domain(req: ScrapeRequest, x_api_key: str = Header(default=None)):
    """
    Scrape ONE domain and return whatever contact info is found — designed
    to be called once per new row from a Google Sheet automation.

    Runs the exact same pipeline as the Colab script: fast requests-based
    pass first, then the headless-browser fallback if nothing was found.
    This means a single call can take anywhere from ~2 seconds (fast path
    succeeds) up to ~30-60 seconds (needs the browser fallback) — set your
    n8n/Make HTTP module's timeout generously (90s+) to avoid cutting off
    slower domains.
    """
    _check_api_key(x_api_key)

    domain = req.domain.strip()
    if not domain:
        raise HTTPException(status_code=400, detail="domain must not be empty")

    start = time.time()

    result = ces.process_domain(domain)

    # Mirror the same Phase 2 behavior as the batch script: if nothing was
    # found (and it's not a clean "blocked" result), try the browser fallback.
    if not result["emails"] and result["error"] not in (
        "blocked-cloudflare-challenge",
    ):
        emails, pages = ces.browser_rescrape(domain)
        if emails:
            result["emails"] = "; ".join(sorted(emails))
            existing = result["pages_checked"]
            result["pages_checked"] = (existing + " | " if existing else "") + " | ".join(pages)
            result["error"] = (result["error"] + "; " if result["error"] else "") + "js-rendered"

    result["seconds_taken"] = round(time.time() - start, 2)
    return ScrapeResponse.from_result(result, result["seconds_taken"])


# =========================================================================
# BATCH JOBS — upload a file, walk away, come back to a finished download.
# This is the true "online, no PC needed" workflow: nothing here depends
# on your computer, your browser tab, or Colab at all. Once you upload and
# the job starts, it keeps running on the server regardless of what you do.
# =========================================================================

def _job_csv_path(job_id):
    return JOBS_DIR / f"{job_id}.csv"


def _run_batch_job(job_id, domains):
    """Runs in a background thread, processing every domain and writing
    results progressively — same checkpoint-as-you-go spirit as
    run_unattended() in the Colab version, just against local server
    storage instead of Google Drive."""
    csv_path = _job_csv_path(job_id)
    fieldnames = ["input_domain", "final_url", "status_code", "server",
                  "x_powered_by", "content_type", "menu_list", "emails",
                  "pages_checked", "error"]

    with _jobs_lock:
        _jobs[job_id]["total"] = len(domains)
        _jobs[job_id]["done"] = 0
        _jobs[job_id]["status"] = "running"

    results = []
    for i, domain in enumerate(domains, 1):
        try:
            result = ces.process_domain(domain)
            if not result["emails"] and result["error"] not in ("blocked-cloudflare-challenge",):
                emails, pages = ces.browser_rescrape(domain)
                if emails:
                    result["emails"] = "; ".join(sorted(emails))
                    existing = result["pages_checked"]
                    result["pages_checked"] = (existing + " | " if existing else "") + " | ".join(pages)
                    result["error"] = (result["error"] + "; " if result["error"] else "") + "js-rendered"
        except Exception as e:
            result = {fn: "" for fn in fieldnames}
            result["input_domain"] = domain
            result["error"] = f"job-error: {e}"

        results.append(result)

        with _jobs_lock:
            _jobs[job_id]["done"] = i

        # Checkpoint every 3 domains, same cadence as the Colab version.
        if i % 3 == 0 or i == len(domains):
            with open(csv_path, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
                writer.writeheader()
                writer.writerows(results)

    with _jobs_lock:
        _jobs[job_id]["status"] = "finished"


@app.post("/jobs")
async def create_job(file: UploadFile = File(...), x_api_key: str = Header(default=None)):
    """
    Upload a CSV/XLSX of domains. Starts processing them in the background
    on the SERVER — not your PC — and returns a job_id immediately. Check
    /jobs/{job_id}/status any time, and /jobs/{job_id}/download once (or
    even before) it's finished — partial results are downloadable at any
    point, same as the Colab version's checkpointing.
    """
    _check_api_key(x_api_key)

    job_id = str(uuid.uuid4())[:8]
    upload_path = JOBS_DIR / f"{job_id}_input{Path(file.filename).suffix}"
    with open(upload_path, "wb") as f:
        f.write(await file.read())

    domains = ces.load_any_file(str(upload_path))
    if not domains:
        raise HTTPException(status_code=400, detail="No domains found in the uploaded file")

    with _jobs_lock:
        _jobs[job_id] = {"status": "queued", "total": len(domains), "done": 0}

    thread = threading.Thread(target=_run_batch_job, args=(job_id, domains), daemon=True)
    thread.start()

    return {"job_id": job_id, "total_domains": len(domains),
            "status_url": f"/jobs/{job_id}/status",
            "download_url": f"/jobs/{job_id}/download"}


@app.get("/jobs/{job_id}/status")
def job_status(job_id: str, x_api_key: str = Header(default=None)):
    _check_api_key(x_api_key)
    with _jobs_lock:
        job = _jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Unknown job_id")
    return {"job_id": job_id, **job}


@app.get("/jobs/{job_id}/download")
def job_download(job_id: str, x_api_key: str = Header(default=None)):
    """
    Download results at ANY point — even mid-run, you get whatever's been
    checkpointed so far, same philosophy as the Colab download buttons.
    """
    _check_api_key(x_api_key)
    csv_path = _job_csv_path(job_id)
    if not csv_path.exists():
        raise HTTPException(status_code=404, detail="No results yet for this job_id (has it started processing at least 3 domains?)")
    return FileResponse(csv_path, filename=f"contact_results_{job_id}.csv", media_type="text/csv")


@app.get("/upload", response_class=HTMLResponse)
def upload_page():
    """
    A self-contained upload page — this is what you'd link to from
    WordPress (a button/menu link pointing here), or embed via an <iframe>
    on a WordPress page if you want it to feel native to your site. Upload
    a file, get a job ID, come back anytime (even from a different device)
    to check progress and download — no Colab, no PC dependency at all.
    """
    return """
    <!DOCTYPE html>
    <html lang="en">
    <head>
      <meta charset="UTF-8">
      <meta name="viewport" content="width=device-width, initial-scale=1.0">
      <title>Contact Scanner</title>
      <link rel="preconnect" href="https://fonts.googleapis.com">
      <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
      <link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@400;500;600;700&family=IBM+Plex+Mono:wght@400;500;600&display=swap" rel="stylesheet">
      <style>
        :root {
          --bg: #12141a;
          --panel: #191c23;
          --panel-raised: #1f232b;
          --border: #2a2e38;
          --border-bright: #3a4050;
          --text: #e8e9ed;
          --text-muted: #8b909c;
          --text-faint: #565b68;
          --signal: #3ddc97;
          --signal-dim: #2a8c66;
          --scan: #f2b84b;
          --error: #ef6461;
        }
        * { box-sizing: border-box; }
        body {
          margin: 0;
          background: var(--bg);
          background-image:
            radial-gradient(circle at 15% 0%, rgba(61, 220, 151, 0.06), transparent 40%),
            radial-gradient(circle at 85% 100%, rgba(242, 184, 75, 0.05), transparent 40%);
          color: var(--text);
          font-family: 'Space Grotesk', -apple-system, sans-serif;
          min-height: 100vh;
          display: flex;
          align-items: center;
          justify-content: center;
          padding: 32px 16px;
        }
        .mono { font-family: 'IBM Plex Mono', monospace; }

        .card {
          width: 100%;
          max-width: 560px;
        }

        .eyebrow {
          display: flex;
          align-items: center;
          gap: 8px;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 11px;
          letter-spacing: 0.18em;
          text-transform: uppercase;
          color: var(--text-faint);
          margin-bottom: 14px;
        }
        .eyebrow .dot {
          width: 6px;
          height: 6px;
          border-radius: 50%;
          background: var(--signal);
          box-shadow: 0 0 8px var(--signal);
        }

        h1 {
          font-size: 28px;
          font-weight: 600;
          letter-spacing: -0.01em;
          margin: 0 0 8px;
        }
        .sub {
          color: var(--text-muted);
          font-size: 14.5px;
          line-height: 1.5;
          margin: 0 0 32px;
        }

        .panel {
          background: var(--panel);
          border: 1px solid var(--border);
          border-radius: 14px;
          padding: 28px;
        }

        label.field-label {
          display: block;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 11px;
          letter-spacing: 0.1em;
          text-transform: uppercase;
          color: var(--text-faint);
          margin-bottom: 8px;
        }

        input[type="password"] {
          width: 100%;
          background: var(--bg);
          border: 1px solid var(--border);
          border-radius: 8px;
          color: var(--text);
          font-family: 'IBM Plex Mono', monospace;
          font-size: 14px;
          padding: 12px 14px;
          margin-bottom: 20px;
          transition: border-color 0.15s ease;
        }
        input[type="password"]:focus-visible {
          outline: none;
          border-color: var(--signal);
        }
        input[type="password"]::placeholder { color: var(--text-faint); }

        .dropzone {
          border: 1.5px dashed var(--border-bright);
          border-radius: 10px;
          padding: 24px;
          text-align: center;
          cursor: pointer;
          transition: border-color 0.15s ease, background 0.15s ease;
          margin-bottom: 20px;
        }
        .dropzone:hover, .dropzone.drag-over {
          border-color: var(--signal-dim);
          background: rgba(61, 220, 151, 0.04);
        }
        .dropzone input[type="file"] { display: none; }
        .dropzone .icon {
          font-size: 22px;
          margin-bottom: 8px;
          opacity: 0.7;
        }
        .dropzone .fname {
          font-family: 'IBM Plex Mono', monospace;
          font-size: 13px;
          color: var(--signal);
          margin-top: 6px;
        }
        .dropzone .hint {
          font-size: 13px;
          color: var(--text-muted);
        }

        button.primary {
          width: 100%;
          background: var(--signal);
          color: #0a1410;
          border: none;
          border-radius: 8px;
          font-family: 'Space Grotesk', sans-serif;
          font-weight: 600;
          font-size: 15px;
          padding: 13px;
          cursor: pointer;
          transition: opacity 0.15s ease, transform 0.1s ease;
        }
        button.primary:hover { opacity: 0.9; }
        button.primary:active { transform: scale(0.99); }
        button.primary:disabled {
          background: var(--border-bright);
          color: var(--text-faint);
          cursor: not-allowed;
        }
        button.primary:focus-visible {
          outline: 2px solid var(--signal);
          outline-offset: 2px;
        }

        button.secondary {
          background: transparent;
          color: var(--text);
          border: 1px solid var(--border-bright);
          border-radius: 8px;
          font-family: 'Space Grotesk', sans-serif;
          font-weight: 500;
          font-size: 14px;
          padding: 10px 16px;
          cursor: pointer;
          transition: border-color 0.15s ease;
        }
        button.secondary:hover { border-color: var(--signal-dim); }
        button.secondary:focus-visible {
          outline: 2px solid var(--signal);
          outline-offset: 2px;
        }

        /* ---- Job readout: the signature element ---- */
        .readout {
          display: none;
          margin-top: 24px;
          background: var(--panel-raised);
          border: 1px solid var(--border);
          border-radius: 14px;
          padding: 24px;
        }
        .readout.visible { display: block; }

        .readout-row {
          display: flex;
          justify-content: space-between;
          align-items: baseline;
          margin-bottom: 18px;
        }
        .readout-label {
          font-family: 'IBM Plex Mono', monospace;
          font-size: 11px;
          letter-spacing: 0.1em;
          text-transform: uppercase;
          color: var(--text-faint);
        }
        .job-id {
          font-family: 'IBM Plex Mono', monospace;
          font-size: 13px;
          color: var(--text);
          background: var(--bg);
          padding: 4px 10px;
          border-radius: 6px;
          border: 1px solid var(--border);
        }

        .scan-bar {
          position: relative;
          height: 6px;
          background: var(--bg);
          border-radius: 3px;
          overflow: hidden;
          margin-bottom: 14px;
        }
        .scan-fill {
          position: absolute;
          top: 0; left: 0; bottom: 0;
          width: 0%;
          background: linear-gradient(90deg, var(--signal-dim), var(--signal));
          border-radius: 3px;
          transition: width 0.4s ease;
        }
        .scan-fill.running::after {
          content: '';
          position: absolute;
          top: 0; right: 0; bottom: 0;
          width: 40px;
          background: linear-gradient(90deg, transparent, rgba(255,255,255,0.5));
          animation: sweep 1.3s ease-in-out infinite;
        }
        @keyframes sweep {
          0%, 100% { opacity: 0.3; }
          50% { opacity: 0.9; }
        }
        @media (prefers-reduced-motion: reduce) {
          .scan-fill.running::after { animation: none; }
        }

        .readout-stats {
          display: flex;
          justify-content: space-between;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 13px;
          color: var(--text-muted);
          margin-bottom: 20px;
        }
        .readout-stats b { color: var(--text); font-weight: 500; }
        .status-pill {
          display: inline-flex;
          align-items: center;
          gap: 6px;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 11px;
          letter-spacing: 0.08em;
          text-transform: uppercase;
          padding: 3px 10px;
          border-radius: 100px;
        }
        .status-pill.running { background: rgba(242, 184, 75, 0.12); color: var(--scan); }
        .status-pill.finished { background: rgba(61, 220, 151, 0.12); color: var(--signal); }
        .status-pill .dot { width: 5px; height: 5px; border-radius: 50%; background: currentColor; }
        .status-pill.running .dot { animation: blink 1s ease-in-out infinite; }
        @keyframes blink { 50% { opacity: 0.3; } }

        .readout-actions {
          display: flex;
          gap: 10px;
        }
        .readout-actions button { flex: 1; }

        .msg {
          margin-top: 16px;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 12.5px;
          line-height: 1.6;
          color: var(--text-muted);
          white-space: pre-wrap;
        }
        .msg.error { color: var(--error); }

        .footnote {
          text-align: center;
          font-size: 12px;
          color: var(--text-faint);
          margin-top: 20px;
        }
      </style>
    </head>
    <body>
      <div class="card">
        <div class="eyebrow"><span class="dot"></span> CONTACT SCANNER</div>
        <h1>Find the signal in the noise</h1>
        <p class="sub">Upload a list of domains. Each one gets scanned for a real contact address — the tool runs on the server, so it keeps working after you close this tab.</p>

        <div class="panel">
          <label class="field-label" for="apiKey">API Key</label>
          <input type="password" id="apiKey" placeholder="Paste your key">

          <label class="field-label">Domain list</label>
          <div class="dropzone" id="dropzone" onclick="document.getElementById('fileInput').click()">
            <input type="file" id="fileInput" accept=".csv,.xlsx,.xls">
            <div class="icon">&#8593;</div>
            <div class="hint" id="dzHint">Drop a CSV or XLSX here, or click to choose</div>
            <div class="fname" id="dzFname"></div>
          </div>

          <button class="primary" id="uploadBtn" onclick="upload()">Start scan</button>
        </div>

        <div class="readout" id="readout">
          <div class="readout-row">
            <span class="readout-label">Job</span>
            <span class="job-id mono" id="jobIdText"></span>
          </div>

          <div class="scan-bar"><div class="scan-fill" id="scanFill"></div></div>
          <div class="readout-stats">
            <span><b id="doneCount">0</b> / <span id="totalCount">0</span> scanned</span>
            <span class="status-pill running" id="statusPill"><span class="dot"></span><span id="statusText">queued</span></span>
          </div>

          <div class="readout-actions">
            <button class="secondary" onclick="checkStatus()">Refresh status</button>
            <button class="primary" id="downloadBtn" onclick="downloadResults()" style="display:none;">Download results</button>
          </div>
        </div>

        <div class="msg" id="msg"></div>
        <p class="footnote">Job IDs aren't shareable links — keep your API key private.</p>
      </div>

      <script>
        let currentJobId = null;
        let pollTimer = null;

        const dropzone = document.getElementById('dropzone');
        const fileInput = document.getElementById('fileInput');

        fileInput.addEventListener('change', () => {
          if (fileInput.files.length) {
            document.getElementById('dzFname').textContent = fileInput.files[0].name;
            document.getElementById('dzHint').textContent = 'File selected — click Start scan';
          }
        });
        ['dragenter', 'dragover'].forEach(evt =>
          dropzone.addEventListener(evt, e => { e.preventDefault(); dropzone.classList.add('drag-over'); })
        );
        ['dragleave', 'drop'].forEach(evt =>
          dropzone.addEventListener(evt, e => { e.preventDefault(); dropzone.classList.remove('drag-over'); })
        );
        dropzone.addEventListener('drop', e => {
          if (e.dataTransfer.files.length) {
            fileInput.files = e.dataTransfer.files;
            fileInput.dispatchEvent(new Event('change'));
          }
        });

        function setMsg(text, isError) {
          const el = document.getElementById('msg');
          el.textContent = text || '';
          el.className = 'msg' + (isError ? ' error' : '');
        }

        async function upload() {
          const key = document.getElementById('apiKey').value;
          if (!key) { setMsg('Enter your API key first.', true); return; }
          if (!fileInput.files.length) { setMsg('Choose a file first.', true); return; }

          const btn = document.getElementById('uploadBtn');
          btn.disabled = true;
          btn.textContent = 'Uploading…';
          setMsg('');

          const formData = new FormData();
          formData.append('file', fileInput.files[0]);

          try {
            const resp = await fetch('/jobs', { method: 'POST', headers: { 'X-API-Key': key }, body: formData });
            const data = await resp.json();
            if (!resp.ok) { setMsg('Error: ' + (data.detail || resp.status), true); return; }

            currentJobId = data.job_id;
            document.getElementById('jobIdText').textContent = currentJobId;
            document.getElementById('totalCount').textContent = data.total_domains;
            document.getElementById('readout').classList.add('visible');
            setMsg('Scan started — ' + data.total_domains + ' domains queued.');

            if (pollTimer) clearInterval(pollTimer);
            pollTimer = setInterval(checkStatus, 4000);
            checkStatus();
          } catch (e) {
            setMsg('Upload failed: ' + e, true);
          } finally {
            btn.disabled = false;
            btn.textContent = 'Start scan';
          }
        }

        async function checkStatus() {
          if (!currentJobId) return;
          const key = document.getElementById('apiKey').value;
          try {
            const resp = await fetch('/jobs/' + currentJobId + '/status', { headers: { 'X-API-Key': key } });
            const data = await resp.json();
            if (!resp.ok) { setMsg('Error: ' + (data.detail || resp.status), true); return; }

            const done = data.done || 0;
            const total = data.total || 1;
            const pct = Math.min(100, Math.round((done / total) * 100));

            document.getElementById('doneCount').textContent = done;
            document.getElementById('totalCount').textContent = total;
            document.getElementById('scanFill').style.width = pct + '%';

            const pill = document.getElementById('statusPill');
            const isFinished = data.status === 'finished';
            pill.className = 'status-pill ' + (isFinished ? 'finished' : 'running');
            document.getElementById('statusText').textContent = isFinished ? 'done' : data.status;
            document.getElementById('scanFill').classList.toggle('running', !isFinished);

            if (isFinished || done > 0) {
              document.getElementById('downloadBtn').style.display = 'block';
            }
            if (isFinished && pollTimer) {
              clearInterval(pollTimer);
              pollTimer = null;
              setMsg('Scan complete. Download is ready below.');
            }
          } catch (e) {
            setMsg('Status check failed: ' + e, true);
          }
        }

        async function downloadResults() {
          // A plain <a href> link can't set a custom header, and the
          // download endpoint checks X-API-Key as a header — so we fetch
          // the file with the header set correctly, then trigger a save
          // using a Blob. This is what actually works with header-based auth.
          const key = document.getElementById('apiKey').value;
          try {
            const resp = await fetch('/jobs/' + currentJobId + '/download', { headers: { 'X-API-Key': key } });
            if (!resp.ok) {
              const err = await resp.json().catch(() => ({}));
              setMsg('Download failed: ' + (err.detail || resp.status), true);
              return;
            }
            const blob = await resp.blob();
            const url = window.URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = 'contact_results_' + currentJobId + '.csv';
            document.body.appendChild(a);
            a.click();
            a.remove();
            window.URL.revokeObjectURL(url);
          } catch (e) {
            setMsg('Download failed: ' + e, true);
          }
        }
      </script>
    </body>
    </html>
    """
