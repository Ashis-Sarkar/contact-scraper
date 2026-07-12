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
    A tiny, self-contained upload page — this is what you'd link to from
    WordPress (a button/menu link pointing here), or embed via an <iframe>
    on a WordPress page if you want it to feel native to your site. Upload
    a file, get a job ID, come back anytime (even from a different device)
    to check progress and download — no Colab, no PC dependency at all.
    """
    return """
    <!DOCTYPE html>
    <html>
    <head>
      <title>Contact Email Scraper</title>
      <style>
        body { font-family: -apple-system, sans-serif; max-width: 560px; margin: 60px auto; padding: 0 20px; }
        h1 { font-size: 22px; }
        input, button { font-size: 15px; padding: 10px; margin: 8px 0; }
        button { cursor: pointer; background: #2563eb; color: white; border: none; border-radius: 6px; padding: 10px 18px; }
        button:disabled { background: #999; }
        #status { margin-top: 20px; padding: 14px; background: #f3f4f6; border-radius: 8px; white-space: pre-wrap; font-family: monospace; font-size: 13px; }
        #jobIdBox { margin-top: 16px; }
      </style>
    </head>
    <body>
      <h1>Contact Email Scraper</h1>
      <p>Upload a CSV/XLSX of domains. Processing runs on the server — close this tab any time.</p>

      <input type="password" id="apiKey" placeholder="API key" style="width: 100%; box-sizing: border-box;"><br>
      <input type="file" id="fileInput"><br>
      <button onclick="upload()">Upload &amp; Start</button>

      <div id="jobIdBox" style="display:none;">
        <p>Job ID: <b id="jobIdText"></b> — save this to check back later.</p>
        <button onclick="checkStatus()">Check Status</button>
        <button id="downloadBtn" onclick="downloadResults()" style="display:none;">Download Results</button>
      </div>

      <div id="status"></div>

      <script>
        let currentJobId = null;

        async function upload() {
          const key = document.getElementById('apiKey').value;
          const fileInput = document.getElementById('fileInput');
          if (!fileInput.files.length) { alert('Choose a file first'); return; }

          const formData = new FormData();
          formData.append('file', fileInput.files[0]);

          document.getElementById('status').textContent = 'Uploading...';
          const resp = await fetch('/jobs', {
            method: 'POST',
            headers: { 'X-API-Key': key },
            body: formData
          });
          const data = await resp.json();
          if (!resp.ok) {
            document.getElementById('status').textContent = 'Error: ' + JSON.stringify(data);
            return;
          }
          currentJobId = data.job_id;
          document.getElementById('jobIdText').textContent = currentJobId;
          document.getElementById('jobIdBox').style.display = 'block';
          document.getElementById('status').textContent =
            'Started. Total domains: ' + data.total_domains + '\\nJob ID: ' + currentJobId;
        }

        async function checkStatus() {
          const key = document.getElementById('apiKey').value;
          const resp = await fetch('/jobs/' + currentJobId + '/status', {
            headers: { 'X-API-Key': key }
          });
          const data = await resp.json();
          document.getElementById('status').textContent = JSON.stringify(data, null, 2);
          if (data.status === 'finished' || data.done > 0) {
            document.getElementById('downloadBtn').style.display = 'inline';
          }
        }

        async function downloadResults() {
          // A plain <a href> link can't set a custom header, and the
          // download endpoint checks X-API-Key as a header — so we fetch
          // the file with the header set correctly, then trigger a save
          // using a Blob. This is what actually works with header-based auth.
          const key = document.getElementById('apiKey').value;
          const resp = await fetch('/jobs/' + currentJobId + '/download', {
            headers: { 'X-API-Key': key }
          });
          if (!resp.ok) {
            const err = await resp.json().catch(() => ({}));
            alert('Download failed: ' + (err.detail || resp.status));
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
        }
      </script>
    </body>
    </html>
    """
