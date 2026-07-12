# Deploy this to Railway: push this whole folder to a GitHub repo, then
# "New Project -> Deploy from GitHub repo" on railway.app. Railway detects
# and builds this Dockerfile automatically — no manual config needed.
#
# Uses Playwright's OWN official image instead of a generic python:3.12-slim
# base. Generic slim images track a Debian version that can be too new for
# Playwright's dependency-installer script to recognize — it then falls
# back to guessing Ubuntu 20.04 package names, some of which (ttf-unifont,
# ttf-ubuntu-font-family) no longer exist and the whole build fails. This
# official image already has Chromium + every system dependency it needs,
# pre-installed and tested together, so none of that guessing happens.
FROM mcr.microsoft.com/playwright/python:v1.47.0-jammy

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Chromium is already present in this base image, but this is a fast,
# harmless no-op if so — kept as a safety net in case the base image ever
# changes what it ships with.
RUN playwright install chromium

COPY contact_email_scraper.py .
COPY api_server.py .

RUN mkdir -p /app/jobs

# Railway sets $PORT automatically; default to 8000 for local testing.
ENV PORT=8000
EXPOSE 8000

CMD ["sh", "-c", "uvicorn api_server:app --host 0.0.0.0 --port ${PORT}"]
