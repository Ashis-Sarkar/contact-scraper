# Deploy this to Railway: push this whole folder to a GitHub repo, then
# "New Project -> Deploy from GitHub repo" on railway.app. Railway detects
# and builds this Dockerfile automatically — no manual config needed.

FROM python:3.12-slim

WORKDIR /app

# System dependencies for Playwright/Chromium (this is the container
# equivalent of the "!playwright install --with-deps chromium" fix we
# needed in Colab — same underlying missing-shared-libraries issue, fixed
# the same way, just baked into the image instead of run each session).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && playwright install --with-deps chromium

COPY contact_email_scraper.py .
COPY api_server.py .

RUN mkdir -p /app/jobs

# Railway sets $PORT automatically; default to 8000 for local testing.
ENV PORT=8000
EXPOSE 8000

CMD ["sh", "-c", "uvicorn api_server:app --host 0.0.0.0 --port ${PORT}"]
