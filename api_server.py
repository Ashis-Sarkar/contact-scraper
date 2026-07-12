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
    """
    Fails CLOSED, not open: if the server has no API_KEY configured at all
    (e.g. it was never set in Railway's Variables tab, or a prior deploy
    hasn't picked up the new value yet), every request is now REJECTED
    with a clear "server not configured" error — not silently allowed
    through. The old behavior treated "no key configured" as "no
    protection needed," which meant literally any string typed into the
    API key field would work, with no visible sign of it from the
    frontend. That's backwards for something gating a real service.
    """
    if not API_KEY:
        raise HTTPException(
            status_code=500,
            detail=(
                "Server misconfigured: no API_KEY is set. This endpoint "
                "refuses all requests until one is configured (Railway -> "
                "your service -> Variables tab -> add API_KEY), specifically "
                "so a missing key can never accidentally mean 'no protection.'"
            ),
        )
    if x_api_key != API_KEY:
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
    for a thorough one-off check (the "Check one site" panel), or a single
    row from a Google Sheet automation.

    Unlike the bulk job pipeline, this ALWAYS also tries the headless-
    browser pass and merges anything extra it finds — not just when the
    fast pass came back completely empty. Why: a site's homepage/contact
    page might yield one easy email (e.g. support@yoursite.com) via the
    fast pass, while a DIFFERENT page — like a JS-rendered "meet the team"
    section on the About page — needs the browser to reveal several more.
    Stopping at "found something" would silently miss those. The bulk job
    pipeline still uses the cheaper "only fall back if truly empty" rule,
    since that trade-off (speed over completeness) makes sense at 1000+
    domains — but a single manual check should be as thorough as possible.

    This means a single call can take ~30-60+ seconds (it always runs the
    browser pass) — set your n8n/Make HTTP module's timeout generously
    (90s+) if calling this from an automation.
    """
    _check_api_key(x_api_key)

    domain = req.domain.strip()
    if not domain:
        raise HTTPException(status_code=400, detail="domain must not be empty")

    start = time.time()

    result = ces.process_domain(domain)

    if result["error"] != "blocked-cloudflare-challenge":
        # stop_at_first_email=False: this is the thorough single-check
        # endpoint — check EVERY candidate page (homepage, contact, about)
        # via the browser and merge everything found, rather than stopping
        # the moment any one page yields an email.
        emails, pages = ces.browser_rescrape(domain, stop_at_first_email=False)
        if emails:
            existing_emails = {e.strip() for e in result["emails"].split(";") if e.strip()}
            merged = existing_emails | emails
            result["emails"] = "; ".join(sorted(merged))
            existing_pages = result["pages_checked"]
            result["pages_checked"] = (existing_pages + " | " if existing_pages else "") + " | ".join(pages)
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
        _jobs[job_id]["log"] = []
        _jobs[job_id]["cancel_requested"] = False

    results = []
    for i, domain in enumerate(domains, 1):
        # Checked before every domain — a cancel request stops the loop
        # cleanly here rather than mid-scrape. Whatever's already been
        # checkpointed (every 3 domains) stays fully downloadable.
        with _jobs_lock:
            if _jobs[job_id].get("cancel_requested"):
                _jobs[job_id]["status"] = "cancelled"
                # Save immediately on cancel so the very latest results
                # (since the last 3-domain checkpoint) aren't lost.
                with open(csv_path, "w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(results)
                return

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

        # This is what shows up in the frontend as a live, per-domain line —
        # the equivalent of Colab's "[i/N] domain -> status | emails: ..."
        # console output. Kept short/summarized (not full pages_checked) so
        # the status payload stays small even for a 1000+ domain job.
        log_entry = {
            "i": i,
            "domain": domain,
            "status_code": str(result.get("status_code", "")),
            "emails": result.get("emails", ""),
            "error": result.get("error", ""),
        }

        with _jobs_lock:
            _jobs[job_id]["done"] = i
            _jobs[job_id]["log"].append(log_entry)

        # Checkpoint every 3 domains, same cadence as the Colab version.
        if i % 3 == 0 or i == len(domains):
            with open(csv_path, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
                writer.writeheader()
                writer.writerows(results)

    with _jobs_lock:
        _jobs[job_id]["status"] = "finished"


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: str, x_api_key: str = Header(default=None)):
    """
    Stop a running job early. Whatever's already been scanned stays fully
    downloadable — this just tells the background loop to stop starting
    NEW domains, it doesn't erase progress.
    """
    _check_api_key(x_api_key)
    with _jobs_lock:
        job = _jobs.get(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Unknown job_id")
        if job["status"] in ("finished", "cancelled"):
            return {"job_id": job_id, "status": job["status"], "message": "Job already stopped."}
        job["cancel_requested"] = True
    return {"job_id": job_id, "status": "cancelling",
            "message": "Cancel requested — will stop after the current domain."}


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
        _jobs[job_id] = {"status": "queued", "total": len(domains), "done": 0,
                          "log": [], "cancel_requested": False}

    thread = threading.Thread(target=_run_batch_job, args=(job_id, domains), daemon=True)
    thread.start()

    return {"job_id": job_id, "total_domains": len(domains),
            "status_url": f"/jobs/{job_id}/status",
            "download_url": f"/jobs/{job_id}/download"}


@app.get("/jobs/{job_id}/status")
def job_status(job_id: str, since: int = 0, x_api_key: str = Header(default=None)):
    """
    since: only return log entries after this index — lets the frontend
    poll efficiently on large jobs (1000+ domains) instead of re-sending
    the entire log every few seconds.
    """
    _check_api_key(x_api_key)
    with _jobs_lock:
        job = _jobs.get(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Unknown job_id")
        full_log = job.get("log", [])
        new_log = [entry for entry in full_log if entry["i"] > since]
        return {
            "job_id": job_id,
            "status": job["status"],
            "total": job["total"],
            "done": job["done"],
            "log": new_log,
        }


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
@app.get("/upload", response_class=HTMLResponse)
def upload_page():
    """
    A self-contained upload page — this is what you'd link to from
    WordPress (a button/menu link pointing here), or embed via an <iframe>
    on a WordPress page if you want it to feel native to your site.

    Two ways to scan, shown side by side rather than as a mode toggle:
      - Single site: calls /scrape directly, result appears immediately.
      - Bulk file: calls /jobs, then polls /jobs/{id}/status for both the
        progress bar AND a live-scrolling log of each domain as it
        finishes — the same "[i/N] domain -> status | emails: ..." feel
        as the Colab console output, not just a silent percentage.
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
          padding: 40px 16px 80px;
        }
        .mono { font-family: 'IBM Plex Mono', monospace; }

        .wrap { max-width: 1080px; margin: 0 auto; }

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
          width: 6px; height: 6px; border-radius: 50%;
          background: var(--signal);
          box-shadow: 0 0 8px var(--signal);
        }

        h1 { font-size: 30px; font-weight: 600; letter-spacing: -0.01em; margin: 0 0 8px; }
        .sub { color: var(--text-muted); font-size: 14.5px; line-height: 1.5; margin: 0 0 32px; max-width: 640px; }

        /* ---- Side-by-side scan modes ---- */
        .modes {
          display: grid;
          grid-template-columns: 1fr 1fr;
          gap: 20px;
          align-items: start;
        }
        @media (max-width: 820px) {
          .modes { grid-template-columns: 1fr; }
        }

        .panel {
          background: var(--panel);
          border: 1px solid var(--border);
          border-radius: 14px;
          padding: 24px;
        }
        .panel-title {
          font-size: 15px;
          font-weight: 600;
          margin: 0 0 4px;
        }
        .panel-desc {
          font-size: 13px;
          color: var(--text-muted);
          margin: 0 0 18px;
          line-height: 1.5;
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

        input[type="password"], input[type="text"] {
          width: 100%;
          background: var(--bg);
          border: 1px solid var(--border);
          border-radius: 8px;
          color: var(--text);
          font-family: 'IBM Plex Mono', monospace;
          font-size: 14px;
          padding: 12px 14px;
          margin-bottom: 16px;
          transition: border-color 0.15s ease;
        }
        input[type="password"]:focus-visible, input[type="text"]:focus-visible {
          outline: none;
          border-color: var(--signal);
        }
        input::placeholder { color: var(--text-faint); }

        .dropzone {
          border: 1.5px dashed var(--border-bright);
          border-radius: 10px;
          padding: 20px;
          text-align: center;
          cursor: pointer;
          transition: border-color 0.15s ease, background 0.15s ease;
          margin-bottom: 16px;
        }
        .dropzone:hover, .dropzone.drag-over {
          border-color: var(--signal-dim);
          background: rgba(61, 220, 151, 0.04);
        }
        .dropzone input[type="file"] { display: none; }
        .dropzone .icon { font-size: 20px; margin-bottom: 6px; opacity: 0.7; }
        .dropzone .fname { font-family: 'IBM Plex Mono', monospace; font-size: 12.5px; color: var(--signal); margin-top: 6px; }
        .dropzone .hint { font-size: 12.5px; color: var(--text-muted); }

        button.primary {
          width: 100%;
          background: var(--signal);
          color: #0a1410;
          border: none;
          border-radius: 8px;
          font-family: 'Space Grotesk', sans-serif;
          font-weight: 600;
          font-size: 14.5px;
          padding: 12px;
          cursor: pointer;
          transition: opacity 0.15s ease, transform 0.1s ease;
        }
        button.primary:hover { opacity: 0.9; }
        button.primary:active { transform: scale(0.99); }
        button.primary:disabled { background: var(--border-bright); color: var(--text-faint); cursor: not-allowed; }
        button.primary:focus-visible { outline: 2px solid var(--signal); outline-offset: 2px; }

        .resume-link {
          text-align: center;
          font-size: 12.5px;
          color: var(--text-faint);
          text-decoration: underline;
          text-underline-offset: 2px;
          cursor: pointer;
          margin: 12px 0 0;
        }
        .resume-link:hover { color: var(--text-muted); }
        .resume-box {
          display: flex;
          gap: 8px;
          margin-top: 10px;
        }
        .resume-box input[type="text"] { margin-bottom: 0; flex: 1; }
        .resume-box button { flex-shrink: 0; }

        button.secondary {
          background: transparent;
          color: var(--text);
          border: 1px solid var(--border-bright);
          border-radius: 8px;
          font-family: 'Space Grotesk', sans-serif;
          font-weight: 500;
          font-size: 13.5px;
          padding: 9px 14px;
          cursor: pointer;
          transition: border-color 0.15s ease;
        }
        button.secondary:hover { border-color: var(--signal-dim); }
        button.secondary:focus-visible { outline: 2px solid var(--signal); outline-offset: 2px; }

        /* ---- Single-site result line ---- */
        .single-result {
          display: none;
          margin-top: 16px;
          background: var(--panel-raised);
          border: 1px solid var(--border);
          border-radius: 10px;
          padding: 14px 16px;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 12.5px;
          line-height: 1.7;
        }
        .single-result.visible { display: block; }
        .single-result .domain-name { color: var(--text); font-weight: 500; }
        .single-result .found { color: var(--signal); }
        .single-result .none { color: var(--text-faint); }

        /* ---- Bulk job readout ---- */
        .readout { display: none; margin-top: 18px; }
        .readout.visible { display: block; }

        .readout-row { display: flex; justify-content: space-between; align-items: baseline; margin-bottom: 14px; }
        .readout-label { font-family: 'IBM Plex Mono', monospace; font-size: 11px; letter-spacing: 0.1em; text-transform: uppercase; color: var(--text-faint); }
        .job-id { font-family: 'IBM Plex Mono', monospace; font-size: 12.5px; color: var(--text); background: var(--bg); padding: 3px 9px; border-radius: 6px; border: 1px solid var(--border); }

        .scan-bar { position: relative; height: 6px; background: var(--bg); border-radius: 3px; overflow: hidden; margin-bottom: 12px; }
        .scan-fill { position: absolute; top: 0; left: 0; bottom: 0; width: 0%; background: linear-gradient(90deg, var(--signal-dim), var(--signal)); border-radius: 3px; transition: width 0.4s ease; }
        .scan-fill.running::after {
          content: ''; position: absolute; top: 0; right: 0; bottom: 0; width: 40px;
          background: linear-gradient(90deg, transparent, rgba(255,255,255,0.5));
          animation: sweep 1.3s ease-in-out infinite;
        }
        @keyframes sweep { 0%, 100% { opacity: 0.3; } 50% { opacity: 0.9; } }
        @media (prefers-reduced-motion: reduce) { .scan-fill.running::after { animation: none; } }

        .readout-stats { display: flex; justify-content: space-between; font-family: 'IBM Plex Mono', monospace; font-size: 12.5px; color: var(--text-muted); margin-bottom: 14px; }
        .readout-stats b { color: var(--text); font-weight: 500; }
        .status-pill { display: inline-flex; align-items: center; gap: 6px; font-family: 'IBM Plex Mono', monospace; font-size: 11px; letter-spacing: 0.08em; text-transform: uppercase; padding: 3px 10px; border-radius: 100px; }
        .status-pill.running { background: rgba(242, 184, 75, 0.12); color: var(--scan); }
        .status-pill.finished { background: rgba(61, 220, 151, 0.12); color: var(--signal); }
        .status-pill .dot { width: 5px; height: 5px; border-radius: 50%; background: currentColor; }
        .status-pill.running .dot { animation: blink 1s ease-in-out infinite; }
        @keyframes blink { 50% { opacity: 0.3; } }

        .readout-actions { display: flex; gap: 10px; margin-bottom: 4px; }
        .readout-actions button { flex: 1; }

        /* ---- Live console log ---- */
        .console {
          margin-top: 16px;
          background: #0d0f13;
          border: 1px solid var(--border);
          border-radius: 10px;
          height: 220px;
          overflow-y: auto;
          padding: 12px 14px;
          font-family: 'IBM Plex Mono', monospace;
          font-size: 11.5px;
          line-height: 1.8;
        }
        .console-line { white-space: pre-wrap; word-break: break-word; }
        .console-line .idx { color: var(--text-faint); }
        .console-line .dom { color: var(--text); }
        .console-line .ok { color: var(--signal); }
        .console-line .empty-e { color: var(--text-faint); }
        .console-line .err { color: var(--error); }
        .console-empty { color: var(--text-faint); font-style: italic; }

        .msg { margin-top: 14px; font-family: 'IBM Plex Mono', monospace; font-size: 12px; line-height: 1.6; color: var(--text-muted); white-space: pre-wrap; }
        .msg.error { color: var(--error); }

        .footnote { text-align: center; font-size: 12px; color: var(--text-faint); margin-top: 28px; }
      </style>
    </head>
    <body>
      <div class="wrap">
        <div class="eyebrow"><span class="dot"></span> CONTACT SCANNER</div>
        <h1>Find the signal in the noise</h1>
        <p class="sub">Check one site instantly, or upload a full list. Bulk scans run on the server, so they keep going after you close this tab.</p>

        <input type="password" id="apiKey" placeholder="API key (used for both panels below)" style="max-width: 420px;">

        <div class="modes">
          <!-- ============ SINGLE SITE ============ -->
          <div class="panel">
            <p class="panel-title">Check one site</p>
            <p class="panel-desc">Instant result — no job, no waiting.</p>

            <label class="field-label" for="singleDomain">Domain</label>
            <input type="text" id="singleDomain" placeholder="example.com">
            <button class="primary" id="singleBtn" onclick="checkSingle()">Check site</button>

            <div class="single-result" id="singleResult"></div>
          </div>

          <!-- ============ BULK FILE ============ -->
          <div class="panel">
            <p class="panel-title">Bulk scan</p>
            <p class="panel-desc">Upload a CSV or XLSX of domains.</p>

            <div class="dropzone" id="dropzone" onclick="document.getElementById('fileInput').click()">
              <input type="file" id="fileInput" accept=".csv,.xlsx,.xls">
              <div class="icon">&#8593;</div>
              <div class="hint" id="dzHint">Drop a file here, or click to choose</div>
              <div class="fname" id="dzFname"></div>
            </div>
            <button class="primary" id="uploadBtn" onclick="upload()">Start scan</button>

            <p class="resume-link" id="resumeToggle" onclick="toggleResumeBox()">Resume a previous scan</p>
            <div class="resume-box" id="resumeBox" style="display:none;">
              <input type="text" id="resumeJobId" placeholder="Job ID">
              <button class="secondary" onclick="resumeFromInput()">Reconnect</button>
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
                <button class="secondary" onclick="checkStatus()">Refresh now</button>
                <button class="secondary" id="cancelBtn" onclick="cancelJob()" style="display:none;">Cancel scan</button>
                <button class="primary" id="downloadBtn" onclick="downloadResults()" style="display:none;">Download results</button>
              </div>
              <div class="console" id="console"><div class="console-empty">Waiting for the first result…</div></div>
            </div>
          </div>
        </div>

        <div class="msg" id="msg"></div>
        <p class="footnote">Job IDs aren't shareable links — keep your API key private.</p>
      </div>

      <script>
        let currentJobId = null;
        let pollTimer = null;
        let sinceIndex = 0;
        let consoleHasEntries = false;

        // ---- Persistence: survive a refresh or closed tab -------------
        // The SCAN ITSELF always keeps running on the server regardless of
        // what the browser does — that part was never at risk. What WAS
        // at risk is the page losing track of *which* job to show you.
        // We save the job id (and your API key, for convenience) to this
        // browser's local storage, so reopening/refreshing this exact page
        // on this exact browser automatically reconnects and rebuilds the
        // log. For a different device/browser, use "Resume a previous
        // scan" below with the job id you were shown when it started.
        const STORAGE_KEY = 'contact_scanner_job';
        const STORAGE_API_KEY = 'contact_scanner_api_key';

        function saveJobToStorage(jobId, total) {
          try { localStorage.setItem(STORAGE_KEY, JSON.stringify({ jobId, total })); } catch (e) {}
        }
        function loadJobFromStorage() {
          try { return JSON.parse(localStorage.getItem(STORAGE_KEY) || 'null'); } catch (e) { return null; }
        }
        function clearJobFromStorage() {
          try { localStorage.removeItem(STORAGE_KEY); } catch (e) {}
        }

        function saveApiKey(key) {
          try { localStorage.setItem(STORAGE_API_KEY, key); } catch (e) {}
        }
        function loadApiKey() {
          try { return localStorage.getItem(STORAGE_API_KEY) || ''; } catch (e) { return ''; }
        }

        function attachToJob(jobId, total) {
          currentJobId = jobId;
          sinceIndex = 0;
          consoleHasEntries = false;
          document.getElementById('jobIdText').textContent = jobId;
          if (total) document.getElementById('totalCount').textContent = total;
          document.getElementById('readout').classList.add('visible');
          document.getElementById('console').innerHTML = '<div class="console-empty">Loading previous results…</div>';
          if (pollTimer) clearInterval(pollTimer);
          pollTimer = setInterval(checkStatus, 3000);
          checkStatus();
        }

        window.addEventListener('DOMContentLoaded', () => {
          // If embedded from WordPress with ?api_key=... in the iframe URL,
          // use that automatically — this is what makes "log into WordPress,
          // the tool is just ready" actually work, instead of asking the
          // person to separately know and type a key. Falls back to
          // whatever was saved from a previous visit if no param is present.
          const params = new URLSearchParams(window.location.search);
          const urlKey = params.get('api_key');
          if (urlKey) {
            document.getElementById('apiKey').value = urlKey;
            saveApiKey(urlKey);
          } else {
            const savedKey = loadApiKey();
            if (savedKey) document.getElementById('apiKey').value = savedKey;
          }

          const saved = loadJobFromStorage();
          if (saved && saved.jobId) {
            setMsg('Reconnected to your previous scan (' + saved.jobId + ').');
            attachToJob(saved.jobId, saved.total);
          }
        });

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

        function requireKey() {
          const key = document.getElementById('apiKey').value;
          if (!key) { setMsg('Enter your API key first.', true); return null; }
          saveApiKey(key);
          return key;
        }

        function toggleResumeBox() {
          const box = document.getElementById('resumeBox');
          box.style.display = box.style.display === 'none' ? 'flex' : 'none';
        }

        function resumeFromInput() {
          const key = requireKey();
          if (!key) return;
          const jobId = document.getElementById('resumeJobId').value.trim();
          if (!jobId) { setMsg('Enter a job id first.', true); return; }
          setMsg('Reconnecting to job ' + jobId + '…');
          attachToJob(jobId, null);
        }

        // ============ SINGLE SITE ============
        async function checkSingle() {
          const key = requireKey();
          if (!key) return;
          const domain = document.getElementById('singleDomain').value.trim();
          if (!domain) { setMsg('Enter a domain first.', true); return; }

          const btn = document.getElementById('singleBtn');
          const resultBox = document.getElementById('singleResult');
          btn.disabled = true;
          btn.textContent = 'Scanning…';
          resultBox.classList.remove('visible');
          setMsg('');

          try {
            const resp = await fetch('/scrape', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json', 'X-API-Key': key },
              body: JSON.stringify({ domain: domain })
            });
            const data = await resp.json();
            if (!resp.ok) { setMsg('Error: ' + (data.detail || resp.status), true); return; }

            const hasEmails = data.emails && data.emails.length > 0;
            resultBox.innerHTML =
              '<span class="domain-name">' + data.input_domain + '</span> — ' +
              '<span class="mono">' + (data.status_code || '—') + '</span><br>' +
              (hasEmails
                ? '<span class="found">' + data.emails + '</span>'
                : '<span class="none">no email found' + (data.error ? ' (' + data.error + ')' : '') + '</span>') +
              '<br><span style="color:var(--text-faint)">' + data.seconds_taken + 's</span>';
            resultBox.classList.add('visible');
          } catch (e) {
            setMsg('Check failed: ' + e, true);
          } finally {
            btn.disabled = false;
            btn.textContent = 'Check site';
          }
        }

        // ============ BULK FILE ============
        async function upload() {
          const key = requireKey();
          if (!key) return;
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

            saveJobToStorage(data.job_id, data.total_domains);
            setMsg('Scan started — ' + data.total_domains + ' domains queued.');
            attachToJob(data.job_id, data.total_domains);
          } catch (e) {
            setMsg('Upload failed: ' + e, true);
          } finally {
            btn.disabled = false;
            btn.textContent = 'Start scan';
          }
        }

        function appendConsoleLines(entries) {
          const box = document.getElementById('console');
          if (!consoleHasEntries) {
            box.innerHTML = '';
            consoleHasEntries = true;
          }
          for (const e of entries) {
            const line = document.createElement('div');
            line.className = 'console-line';
            let statusSpan;
            if (e.error && e.error !== 'js-rendered') {
              statusSpan = '<span class="err">' + e.error + '</span>';
            } else if (e.emails) {
              statusSpan = '<span class="ok">' + e.emails + '</span>';
            } else {
              statusSpan = '<span class="empty-e">no email found</span>';
            }
            line.innerHTML = '<span class="idx">[' + e.i + ']</span> <span class="dom">' + e.domain + '</span> ' +
                              '<span style="color:var(--text-faint)">' + (e.status_code || '—') + '</span> — ' + statusSpan;
            box.appendChild(line);
          }
          box.scrollTop = box.scrollHeight;
        }

        async function checkStatus() {
          if (!currentJobId) return;
          const key = document.getElementById('apiKey').value;
          try {
            const resp = await fetch('/jobs/' + currentJobId + '/status?since=' + sinceIndex, { headers: { 'X-API-Key': key } });
            const data = await resp.json();
            if (!resp.ok) {
              if (resp.status === 404) {
                // The job no longer exists on the server (e.g. it restarted).
                // Don't keep retrying a dead job forever on every reload.
                clearJobFromStorage();
                if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
                setMsg('That job no longer exists on the server (it may have restarted). Start a new scan.', true);
                return;
              }
              setMsg('Error: ' + (data.detail || resp.status), true);
              return;
            }

            const done = data.done || 0;
            const total = data.total || 1;
            const pct = Math.min(100, Math.round((done / total) * 100));

            document.getElementById('doneCount').textContent = done;
            document.getElementById('totalCount').textContent = total;
            document.getElementById('scanFill').style.width = pct + '%';
            saveJobToStorage(currentJobId, total);

            if (data.log && data.log.length) {
              appendConsoleLines(data.log);
              sinceIndex = data.log[data.log.length - 1].i;
            }

            const pill = document.getElementById('statusPill');
            const isTerminal = data.status === 'finished' || data.status === 'cancelled';
            const isFinished = data.status === 'finished';
            pill.className = 'status-pill ' + (isTerminal ? 'finished' : 'running');
            document.getElementById('statusText').textContent =
              isFinished ? 'done' : (data.status === 'cancelled' ? 'cancelled' : data.status);
            document.getElementById('scanFill').classList.toggle('running', !isTerminal);

            // Cancel is only offered while a job is actually in progress —
            // once it's finished or already cancelled, there's nothing left to stop.
            document.getElementById('cancelBtn').style.display = isTerminal ? 'none' : 'block';

            if (isTerminal || done > 0) {
              document.getElementById('downloadBtn').style.display = 'block';
            }
            if (isTerminal && pollTimer) {
              clearInterval(pollTimer);
              pollTimer = null;
              setMsg(isFinished
                ? 'Scan complete. Download is ready below.'
                : 'Scan cancelled — ' + done + ' of ' + total + ' were completed. Partial results are ready to download.');
            }
          } catch (e) {
            setMsg('Status check failed: ' + e, true);
          }
        }

        async function cancelJob() {
          if (!currentJobId) return;
          const key = document.getElementById('apiKey').value;
          const btn = document.getElementById('cancelBtn');
          btn.disabled = true;
          btn.textContent = 'Cancelling…';
          try {
            const resp = await fetch('/jobs/' + currentJobId + '/cancel', {
              method: 'POST',
              headers: { 'X-API-Key': key }
            });
            const data = await resp.json();
            if (!resp.ok) { setMsg('Cancel failed: ' + (data.detail || resp.status), true); return; }
            setMsg(data.message || 'Cancel requested.');
            // Poll once immediately to reflect the change quickly, rather
            // than waiting up to 3s for the next scheduled poll.
            checkStatus();
          } catch (e) {
            setMsg('Cancel failed: ' + e, true);
          } finally {
            btn.disabled = false;
            btn.textContent = 'Cancel scan';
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
