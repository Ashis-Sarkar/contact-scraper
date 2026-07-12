"""
Website Header + Contact Email Scraper  (Google Colab ready)
=============================================================

What it does, per domain:
  1. Visits the homepage in real time and records HTTP response headers
     (Server, X-Powered-By, Content-Type, status code, final URL after redirects).
  2. Finds candidate pages: contact, contact-us, about, about-us,
     terms, terms-and-conditions, privacy, support, etc.
  3. Extracts emails from those pages:
       - mailto: links
       - plain-text emails (anything with an @ that looks like an address)
       - common obfuscations: "name [at] domain [dot] com", "name(at)domain.com"
  4. Writes everything to a results CSV.

HOW TO RUN IN COLAB
-------------------
  1. Upload an input CSV with a column of domains (header name like
     'domain', 'website', or 'url' — the script auto-detects).
  2. Set INPUT_CSV below (or use the upload cell at the bottom).
  3. Run. Output is saved to OUTPUT_CSV and offered as a download.
"""

import re
import csv
import json
import time
import random
from urllib.parse import urljoin, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from bs4 import BeautifulSoup

# In Colab these are usually present; uncomment if needed:
# !pip install requests beautifulsoup4 pandas tldextract

import pandas as pd

# ----------------------------------------------------------------------
# CONFIG
# ----------------------------------------------------------------------
VERSION = "2026-07-12-a"   # bump marker so you can confirm you're on the latest file

INPUT_FILE = "domains.csv"          # your input file: .csv or .xlsx, any filename,
                                     # with or without a header row, no fixed column name
OUTPUT_CSV = "contact_results.csv"  # where results are written (always has headers)

MAX_WORKERS      = 8        # parallel threads. Keep modest to be polite.
REQUEST_TIMEOUT  = 15       # seconds per request
MAX_PAGES_PER_SITE = 25     # total candidate pages (menu + footer + contact-keyword) to visit per site
PER_REQUEST_DELAY = (0.3, 1.0)  # random sleep range (sec) between requests per worker

# JavaScript-rendered sites (React / Vue / Gatsby / Next SPAs) serve an almost
# empty HTML shell to `requests`, so their emails are invisible. When True,
# any domain that finds NO email via the fast requests-based pass is retried
# with a headless browser (Playwright) that executes JavaScript. This runs
# sequentially AFTER the main pass and only on empty domains, so it stays
# affordable. Requires (run once in Colab, IN THIS EXACT ORDER):
#     !pip install playwright
#     !playwright install --with-deps chromium
#
# IMPORTANT: use "--with-deps", not just "chromium". Colab's base image is
# missing several OS-level shared libraries Chromium needs (libatk-1.0.so.0,
# libnspr4, libnss3, etc.). "playwright install chromium" alone only
# downloads the browser binary, NOT those system libraries, and Chromium
# will fail to launch with an "error while loading shared libraries" message.
# "--with-deps" apt-installs everything Chromium needs to actually run.
BROWSER_FALLBACK = True
BROWSER_TIMEOUT  = 25000    # ms, per page, for the headless browser

# When True, print the raw hex + decoded result + source page for every
# Cloudflare-obfuscated email found, so you can independently verify a
# decoded address against what Cloudflare's own script shows in a real
# browser, rather than trusting the scraper's output blindly.
CF_DEBUG = True

# ---- AI-based email-ownership verification (OPTIONAL, costs a small amount) ----
#
# Pure heuristics (domain match + "is this a contact/about URL") can't fully
# tell "this email belongs to the site" from "this email belongs to someone
# the site is writing ABOUT" — e.g. a travel blog's article profiling a taxi
# company includes that company's real email in normal body text. A domain
# check alone can't resolve every such case (e.g. a site's OWN email is a
# personal gmail that happens to sit outside the /contact/ or /about/ page).
#
# When enabled, any email that (a) does NOT match the site's own domain,
# AND (b) is found on a page that ISN'T the homepage/contact/about — i.e.
# the genuinely ambiguous cases — gets a second opinion from Claude: given
# the surrounding page text, is this email actually the site's own contact,
# or does it belong to someone/something else the page is describing? This
# is only called for ambiguous cases, not every email, to keep cost and
# runtime low.
#
# Requires an Anthropic API key (https://console.anthropic.com) and the
# `anthropic` package (`pip install anthropic` in Colab). Each check is a
# small, cheap classification call (Haiku, a short snippet of text) — a
# fraction of a cent per check, NOT free, but far cheaper and simpler than
# a full page read. Leave LLM_VERIFY_EMAILS = False to skip this entirely
# and rely only on the free domain/URL heuristics (default, $0 cost).
LLM_VERIFY_EMAILS = False
ANTHROPIC_API_KEY = ""   # paste your key here, or set env var ANTHROPIC_API_KEY
LLM_MODEL = "claude-haiku-4-5-20251001"

# File types we don't want to fetch/crawl into (docs, images, archives, etc.)
SKIP_EXTENSIONS = (
    ".pdf", ".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg", ".ico",
    ".zip", ".rar", ".7z", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".mp4", ".mp3", ".avi", ".mov", ".css", ".js", ".woff", ".woff2", ".ttf",
)

# Keywords used to identify pages likely to hold the site's OWN contact info.
# Note: privacy/terms deliberately excluded — those pages tend to list
# third-party emails (data regulators, GDPR reps, cookie vendors, law firms)
# rather than the site's real contact address.
CONTACT_KEYWORDS = [
    "contact", "contact-us", "contactus", "about", "about-us", "aboutus",
    "support", "help", "imprint", "impressum", "get-in-touch", "reach-us",
]

# URL/path keywords for pages we should NOT crawl for emails, because they
# commonly contain external/third-party addresses that pollute results.
# e.g. a privacy policy listing enquiries@inforegulator.org.za (a govt body).
EXCLUDE_PAGE_KEYWORDS = (
    "privacy", "privacy-policy", "terms", "terms-and-conditions", "tos",
    "cookie", "cookies", "gdpr", "ccpa", "legal", "disclaimer",
    "affiliate-disclosure", "disclosure", "dmca", "accessibility",
)

# Common URL paths tried directly on every site, even if not linked from the
# homepage. Many contact emails live on these pages and a homepage crawl can
# miss the link (JS-rendered menus, unusual link text, etc.).
COMMON_CONTACT_PATHS = [
    "/contact", "/contact-us/", "/contact-us", "/contactus/",
    "/about", "/about-us/", "/about-us", "/about-us.html",
    "/get-in-touch/", "/reach-us/", "/support/", "/imprint/", "/impressum/",
]

# --- Trust model for which pages' emails we fully believe --------------
#
# WHITELIST, not a blacklist: only the homepage and pages that are clearly
# the site's OWN "contact us" / "about us" page are fully trusted (any
# email found there is kept). EVERY OTHER PAGE — blog posts, guides,
# reviews, category pages, privacy/terms — is treated as low-trust: only
# emails whose domain matches the site itself are kept from those pages.
#
# This was a blacklist before (only privacy/terms/legal pages were
# filtered), which missed a very common and important case: content/blog
# sites routinely publish sponsored "guide" or "featured business" articles
# that embed a COMPLETELY UNRELATED business's contact details in ordinary
# body text. Example: thetravelwikis.com published "London Airport
# Transfers: A Complete Guide to Private Hire Services", profiling a
# separate company (D&J Private Hire Ltd) with its own real
# "dejprivatehire@gmail.com" address and a mention of "the checker at
# tfl.gov.uk" — neither belongs to thetravelwikis.com, but a blog-post page
# was previously treated as fully trusted like a contact page, so both got
# harvested as if they were the site's own contact info. A blacklist can't
# catch this because a promotional guide article has no "privacy"/"terms"
# keyword to flag it — the safe default is now to trust ONLY pages that are
# unambiguously about the site's own identity, and verify everything else
# against the site's own domain.
OWN_CONTACT_PAGE_KEYWORDS = (
    "contact", "about", "get-in-touch", "reach-us", "support",
    "help", "imprint", "impressum",
)


def _page_is_own_contact_page(url, home_url):
    """
    True only for the homepage itself, or a page whose URL clearly marks it
    as the site's own contact/about page. Every other page — including
    ordinary blog/article content — is NOT automatically trusted, even
    though it may still contain the site's real email (which domain
    filtering will still correctly keep, since it matches the site itself).
    """
    if url.rstrip("/") == home_url.rstrip("/"):
        return True
    path = urlparse(url).path.lower()
    return any(kw in path for kw in OWN_CONTACT_PAGE_KEYWORDS)


_llm_client = None       # lazy-initialized Anthropic client
_LLM_UNAVAILABLE_WARNED = False


def _get_llm_client():
    """Lazily create and cache the Anthropic client. Returns None (and warns
    once) if the package isn't installed or no API key is configured."""
    global _llm_client, _LLM_UNAVAILABLE_WARNED
    if _llm_client is not None:
        return _llm_client

    import os
    key = ANTHROPIC_API_KEY or os.environ.get("ANTHROPIC_API_KEY", "")
    if not key:
        if not _LLM_UNAVAILABLE_WARNED:
            _LLM_UNAVAILABLE_WARNED = True
            print("[llm verify] LLM_VERIFY_EMAILS is on but no API key is set.\n"
                  "  Set ANTHROPIC_API_KEY at the top of the file, or as an\n"
                  "  environment variable. Falling back to domain-only "
                  "filtering for ambiguous emails.")
        return None
    try:
        import anthropic
        _llm_client = anthropic.Anthropic(api_key=key)
        return _llm_client
    except ImportError:
        if not _LLM_UNAVAILABLE_WARNED:
            _LLM_UNAVAILABLE_WARNED = True
            print("[llm verify] LLM_VERIFY_EMAILS is on but the 'anthropic' "
                  "package isn't installed. Run:\n  !pip install anthropic\n"
                  "  Falling back to domain-only filtering for ambiguous emails.")
        return None


def classify_email_ownership(email, page_text, page_url, site_domain):
    """
    Ask Claude whether `email`, found on `page_url`, is genuinely the site's
    (site_domain's) own contact address, or belongs to a different person or
    business the page merely mentions/describes/reviews/profiles.

    Returns True (belongs to the site — keep it), False (belongs to someone
    else — discard it), or None if the check couldn't be performed (missing
    key/package/API error) — callers should treat None as "unknown, fall
    back to the existing domain heuristic" rather than as a yes or no.
    """
    client = _get_llm_client()
    if client is None:
        return None

    # Keep the snippet small and centered on relevance: cheap, fast, and
    # avoids the model having to wade through an entire long article.
    snippet = page_text.strip()
    if len(snippet) > 3000:
        idx = snippet.find(email.split("@")[0])
        if idx == -1:
            snippet = snippet[:3000]
        else:
            start = max(0, idx - 1200)
            snippet = snippet[start:start + 3000]

    prompt = f"""Website being scraped for its OWN contact email: {site_domain}
Page the email was found on: {page_url}
Email in question: {email}

Page text (may be truncated):
\"\"\"
{snippet}
\"\"\"

Does this email genuinely belong to {site_domain} itself (its own contact,
support, or business address) — or does it belong to a DIFFERENT person or
business that this page is merely describing, reviewing, profiling, or
crediting (e.g. a featured company in a guide/review article, a guest-post
byline, a quoted third party)?

Reply with ONLY a JSON object, no other text:
{{"belongs_to_site": true or false, "reason": "one short sentence"}}"""

    try:
        resp = client.messages.create(
            model=LLM_MODEL,
            max_tokens=150,
            messages=[{"role": "user", "content": prompt}],
        )
        text = "".join(
            block.text for block in resp.content if hasattr(block, "text")
        ).strip()
        text = text.strip("`").removeprefix("json").strip()
        parsed = json.loads(text)
        verdict = bool(parsed.get("belongs_to_site"))
        reason = parsed.get("reason", "")
        print(f"  [llm verify] {email} on {page_url}\n"
              f"    -> {'KEEP' if verdict else 'DISCARD'}: {reason}")
        return verdict
    except Exception as e:
        print(f"  [llm verify] check failed for {email}: {e} "
              f"(falling back to domain heuristic)")
        return None

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,image/apng,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Sec-Ch-Ua": '"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": '"Windows"',
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
}

# Some sites reject a plain request but serve fine to a browser. When the
# fast pass gets a 403/401/429, it's retried ONCE with an added Referer and
# a small delay before giving up on the requests-based approach (after which
# the browser fallback still gets its own shot). This handles ordinary
# "your request looked too bot-like" or rate-limit blocks — it does NOT try
# to defeat a Cloudflare/anti-bot human-verification challenge, which the
# scraper detects and cleanly skips instead.
RETRY_ON_STATUS = (401, 403, 429)

# ----------------------------------------------------------------------
# EMAIL EXTRACTION
# ----------------------------------------------------------------------
# Standard email pattern (covers the vast majority of real addresses).
EMAIL_RE = re.compile(
    r"[a-zA-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?"
    r"(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)+"
)

# --- TLD validation ----------------------------------------------------
#
# The EMAIL_RE pattern above allows ANY alphanumeric string after the final
# dot, including pure numbers. That's too loose: text like "Semaglutide @
# 99.1% purity" (a real convention on pharma/vendor pages, using @ to mean
# "at") gets misread as the email "semaglutide@99.1", and star-rating
# widgets like "Reviews @ 5.0" become "reviews@5.0". Real domains NEVER end
# in a purely numeric TLD (ICANN prohibits it, to avoid confusion with IP
# addresses), and never end in an arbitrary English word like "cheapest".
#
# Fix: validate the final segment (the TLD) against real top-level domains.
#
# IMPORTANT: a hand-maintained list is a trap in the other direction — there
# are over 1,500 real, registered TLDs today (.realestate, .attorney,
# .photography, .dentist, hundreds more), so a small hardcoded list risks
# REJECTING a real business email just because its TLD isn't in the list.
# Common free providers (gmail.com, yahoo.com, outlook.com, protonmail.com)
# are all safe either way since ".com" is always included — but a niche
# business TLD would not be, hence the fix below.
#
# The correct fix: fetch the OFFICIAL, authoritative list IANA itself
# publishes (updated as new TLDs are approved) at runtime, so validation
# always reflects real-world reality instead of a snapshot I hand-typed.
# The hardcoded set below is used ONLY as an offline fallback if that fetch
# fails (no internet, firewall, etc.) — it is not the primary source.
_IANA_TLD_URL = "https://data.iana.org/TLD/tlds-alpha-by-domain.txt"

_ISO_CCTLDS = frozenset("""
ac ad ae af ag ai al am ao aq ar as at au aw ax az ba bb bd be bf bg bh bi bj
bl bm bn bo bq br bs bt bv bw by bz ca cc cd cf cg ch ci ck cl cm cn co cr cu
cv cw cx cy cz de dj dk dm do dz ec ee eg eh er es et eu fi fj fk fm fo fr ga
gb gd ge gf gg gh gi gl gm gn gp gq gr gs gt gu gw gy hk hm hn hr ht hu id ie
il im in io iq ir is it je jm jo jp ke kg kh ki km kn kp kr kw ky kz la lb lc
li lk lr ls lt lu lv ly ma mc md me mf mg mh mk ml mm mn mo mp mq mr ms mt mu
mv mw mx my mz na nc ne nf ng ni nl no np nr nu nz om pa pe pf pg ph pk pl pm
pn pr ps pt pw py qa re ro rs ru rw sa sb sc sd se sg sh si sj sk sl sm sn so
sr ss st sv sx sy sz tc td tf tg th tj tk tl tm tn to tr tt tv tw tz ua ug uk
us uy uz va vc ve vg vi vn vu wf ws ye yt za zm zw
""".split())

_COMMON_GTLDS = frozenset("""
com net org edu gov mil int info biz name pro coop museum aero jobs mobi
travel tel asia cat xxx post arpa
app dev io co me tv cc ai xyz online site tech store shop club design agency
digital solutions company email live world life today news media studio
network systems group global guru expert ventures capital finance fund tax
legal law healthcare clinic dental doctor hospital science engineering
software technology cloud host hosting domains website page link click run
codes tools work careers consulting marketing ads games game art blog gg sg
""".split())

_FALLBACK_TLDS = _ISO_CCTLDS | _COMMON_GTLDS

# Populated on first use by _get_valid_tlds(); None means "not yet fetched".
_VALID_TLDS_CACHE = None


def _get_valid_tlds():
    """
    Return the working TLD validation set: the live IANA list if it can be
    fetched (covers all ~1,500+ real TLDs, always current), otherwise the
    hardcoded fallback. Fetched once per run and cached.
    """
    global _VALID_TLDS_CACHE
    if _VALID_TLDS_CACHE is not None:
        return _VALID_TLDS_CACHE

    try:
        resp = requests.get(_IANA_TLD_URL, timeout=10)
        if resp.status_code == 200 and resp.text:
            tlds = {
                line.strip().lower()
                for line in resp.text.splitlines()
                if line.strip() and not line.startswith("#")
            }
            if len(tlds) > 500:  # sanity check: real list has 1000+ entries
                print(f"[tld check] Using live IANA TLD list ({len(tlds)} TLDs).")
                _VALID_TLDS_CACHE = tlds
                return _VALID_TLDS_CACHE
    except Exception:
        pass

    print(f"[tld check] Could not fetch the live IANA list — using the "
          f"built-in fallback ({len(_FALLBACK_TLDS)} common TLDs). Emails on "
          f"very new or niche TLDs may be missed until this succeeds.")
    _VALID_TLDS_CACHE = _FALLBACK_TLDS
    return _VALID_TLDS_CACHE


def _has_valid_tld(email):
    """
    True if the email's final domain segment is a real TLD. Filters out
    fake matches like 'semaglutide@99.1' (numeric), 'reviews@5.0' (numeric),
    or 'us@guestpost.cheapest' (if 'cheapest' isn't a registered TLD).

    A purely numeric TLD is ALWAYS rejected, independent of which list is in
    use — ICANN guarantees no real TLD is ever all-digits (this avoids
    confusion with IP addresses), so this rule needs no external list at all.
    """
    domain = email.rsplit("@", 1)[-1]
    tld = domain.rsplit(".", 1)[-1].lower()
    if tld.isdigit():
        return False
    return tld in _get_valid_tlds()

# --- Email de-obfuscation --------------------------------------------
#
# Image/asset extensions that look like emails but aren't (e.g. sprite@2x.png).
BAD_LOCAL_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".css", ".js")
#
# Substitute known obfuscation markers with '@'/'.', then re-scan with
# EMAIL_RE. Handles:
#   ashis(at)nextcoldweb(dot)com     ashis[at]nextcoldweb[dot]com
#   ashis[@]nextcoldweb[.]com        ashis(@)nextcoldweb(.)com
#
# ONLY bracket/paren-wrapped markers are supported: [at] (at) {at} [@] (@)
# and [dot] (dot) {dot} [.] (.). No whitespace is required around these,
# because the bracket/paren itself is an unambiguous signal — ordinary
# English words and sentences never contain '(', '[', or '{' around "at"
# or "dot".
#
# A bare, bracket-free version ("name AT domain DOT com", no punctuation at
# all) was tried and REMOVED: it's indistinguishable from completely
# ordinary English. Real pages routinely write sentences like "the checker
# at tfl.gov.uk", "reviews at tripadvisor.com", "available at booking.com"
# — normal prose citing an external site by name using "at" as a plain
# preposition. Testing against real sites turned "the official checker at
# tfl.gov.uk" into a fake but very convincing-looking email,
# "checker@tfl.gov.uk", because the resulting domain (tfl.gov.uk) is a
# real, valid domain — so it can't be caught by TLD validation either. Since
# genuine bracket-free obfuscation is rare (people who deliberately obscure
# an email almost always use brackets specifically to avoid this exact
# ambiguity), the bracket requirement is kept as the only safe signal.
_BRACKET_AT_RE  = re.compile(r"\s*[\[\(\{]\s*(?:at|@)\s*[\]\)\}]\s*", re.IGNORECASE)
_BRACKET_DOT_RE = re.compile(r"\s*[\[\(\{]\s*(?:dot|\.)\s*[\]\)\}]\s*", re.IGNORECASE)


def deobfuscate(text):
    """
    Turn bracket/paren-obfuscated email patterns into real addresses by
    substituting [at]/(at)/[@]/(@) and [dot]/(dot)/[.]/(.)  markers with
    '@'/'.', then re-scanning with EMAIL_RE. Handles chained domains like
    name[at]sub[dot]domain[dot]com. Deliberately does NOT support bracket-
    free "name AT domain DOT com" — see comment above for why.
    """
    working = _BRACKET_AT_RE.sub("@", text)
    working = _BRACKET_DOT_RE.sub(".", working)

    found = set()
    for m in EMAIL_RE.findall(working):
        if not m.lower().endswith(BAD_LOCAL_SUFFIXES):
            found.add(m.lower())
    return found


# Domains reserved by IANA for documentation/testing, plus common
# placeholder local-parts used in form fields and templates. These are
# never real mailboxes, e.g. <input placeholder="john@example.com">.
PLACEHOLDER_DOMAINS = (
    "example.com", "example.org", "example.net", "example.edu",
    "yourdomain.com", "domain.com", "yoursite.com", "email.com",
    "test.com", "sample.com",
)
PLACEHOLDER_LOCAL_PARTS = (
    "john", "jane", "youremail", "yourname", "name", "user",
    "test", "sample", "someone", "email",
)


def _is_placeholder(addr):
    local, _, domain = addr.partition("@")
    if domain in PLACEHOLDER_DOMAINS:
        return True
    if local in PLACEHOLDER_LOCAL_PARTS and domain in PLACEHOLDER_DOMAINS:
        return True
    return False


def decode_cloudflare_email(encoded_hex):
    """
    Decode a Cloudflare-obfuscated email address.

    Cloudflare's Email Address Obfuscation replaces every email in HTML
    with the text "[email protected]" and hides the real address inside a
    data-cfemail="<hex>" attribute using a simple XOR cipher.

    Algorithm: the first byte is the XOR key; XOR every subsequent byte
    pair with it to recover the original ASCII characters.

    e.g. <span class="__cf_email__" data-cfemail="abc123...">[email protected]</span>
    """
    try:
        r = int(encoded_hex[:2], 16)
        return "".join(
            chr(int(encoded_hex[i:i+2], 16) ^ r)
            for i in range(2, len(encoded_hex), 2)
        )
    except Exception:
        return ""


def extract_cloudflare_emails(soup, source_url=None):
    """
    Find all Cloudflare-protected emails on the page.

    Cloudflare replaces visible email text with '[email protected]' and
    hides the real address in data-cfemail attributes or in the hash
    fragment of /cdn-cgi/l/email-protection links.

    When CF_DEBUG is True, prints the raw hex + decoded result + the page
    it came from for every match, so a decoded address can be independently
    checked against what a browser shows (Cloudflare's own JS decodes the
    same hex client-side) instead of just trusting this function silently.
    """
    emails = set()
    page = source_url or "(unknown page)"

    # Pattern 1: <span class="__cf_email__" data-cfemail="...">
    for el in soup.find_all(attrs={"data-cfemail": True}):
        raw_hex = el["data-cfemail"]
        decoded = decode_cloudflare_email(raw_hex)
        if "@" in decoded:
            emails.add(decoded.lower())
            if CF_DEBUG:
                print(f"  [cloudflare] {page}\n"
                      f"    data-cfemail=\"{raw_hex}\" -> decoded: {decoded}")

    # Pattern 2: <a href="/cdn-cgi/l/email-protection#<hex>">
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "/cdn-cgi/l/email-protection" in href and "#" in href:
            encoded = href.split("#")[-1]
            decoded = decode_cloudflare_email(encoded)
            if "@" in decoded:
                emails.add(decoded.lower())
                if CF_DEBUG:
                    print(f"  [cloudflare] {page}\n"
                          f"    email-protection#{encoded} -> decoded: {decoded}")

    return emails


def _normalize_email(addr):
    """
    Clean up a raw email address:
      - lowercase
      - strip a leading 'www.' from the domain (no real mailbox domain
        starts with www.; 'admin@www.site.com' should be 'admin@site.com')
      - strip surrounding punctuation
    """
    addr = addr.strip().strip(".,;:<>()[]{}\"'").lower()
    local, sep, domain = addr.partition("@")
    if sep and domain.startswith("www."):
        domain = domain[4:]
    return f"{local}@{domain}" if sep else addr


def extract_emails(html, soup, source_url=None):
    """
    Pull emails from:
      1. mailto: links
      2. VISIBLE page text (soup.get_text — avoids form placeholder attributes)
      3. Obfuscated "name [at] domain [dot] com" patterns in visible text
      4. Cloudflare data-cfemail encoded addresses (very common on WP sites)

    source_url (optional): used only for CF_DEBUG logging, so a decoded
    Cloudflare email can be traced back to the exact page it came from.
    """
    emails = set()

    # 1) mailto: links
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if href.lower().startswith("mailto:"):
            addr = href[7:].split("?")[0].strip()  # drop ?subject=...
            if "@" in addr:
                emails.add(_normalize_email(addr))

    # 1b) mailto: patterns anywhere in the RAW HTML — including inside JSON
    #     payloads that JS frameworks (Gatsby page-data, Next __NEXT_DATA__)
    #     embed in or alongside the page shell. Unlike bare plain-text emails,
    #     a mailto: prefix is high-precision: form placeholders never use it,
    #     so scanning raw source here is safe.
    for m in re.finditer(
        r"mailto:([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})",
        html, re.IGNORECASE,
    ):
        emails.add(_normalize_email(m.group(1)))

    # 2) plain-text emails in the VISIBLE text only (not attributes/HTML source)
    visible = soup.get_text(" ", strip=True)
    for match in EMAIL_RE.findall(visible):
        m = _normalize_email(match)
        if not m.endswith(BAD_LOCAL_SUFFIXES):
            emails.add(m)

    # 3) obfuscated forms, also from visible text
    emails |= {_normalize_email(e) for e in deobfuscate(visible)}

    # 4) Cloudflare email obfuscation — the most common reason emails are missed.
    #    Cloudflare rewrites real emails to "[email protected]" in visible HTML
    #    and encodes the real address in a data-cfemail hex attribute.
    emails |= {_normalize_email(e) for e in extract_cloudflare_emails(soup, source_url)}

    # Final sanity filter: must contain exactly one '@', a dotted domain,
    # a REAL top-level domain (rejects fakes like 'x@99.1' or 'x@word.cheapest'),
    # and must not be a known placeholder/example address.
    clean = set()
    for e in emails:
        if (e.count("@") == 1 and "." in e.split("@")[1]
                and _has_valid_tld(e) and not _is_placeholder(e)):
            clean.add(e)
    return clean


# ----------------------------------------------------------------------
# FETCHING
# ----------------------------------------------------------------------
def normalize_url(domain):
    """Ensure the domain has a scheme."""
    domain = domain.strip()
    if not domain:
        return None
    if not domain.startswith(("http://", "https://")):
        domain = "https://" + domain
    return domain


def polite_sleep():
    time.sleep(random.uniform(*PER_REQUEST_DELAY))


def _looks_like_cloudflare_challenge(resp):
    """
    Detect a Cloudflare (or similar) 'verify you are human' interstitial —
    a human-verification security control the site operator turned on to
    stop automated access. We do NOT try to defeat these; we detect them so
    the domain can be cleanly marked 'blocked' and skipped.
    """
    if resp is None:
        return False
    server = resp.headers.get("Server", "").lower()
    body = resp.text[:6000].lower() if resp.text else ""
    signals = (
        "just a moment" in body,
        "cf-challenge" in body,
        "cf_chl" in body,
        "checking your browser" in body,
        "challenge-platform" in body,
        ("cloudflare" in server and resp.status_code in (403, 503)
         and ("attention required" in body or "cf-error" in body)),
    )
    return any(signals)


def fetch(url, session):
    """
    GET a url, return (response, error_string).

    On a soft block (401/403/429 that is NOT a Cloudflare human-verification
    challenge), retries ONCE with an added Referer header and a short delay —
    this clears ordinary 'looked too bot-like' / rate-limit rejections. A
    genuine Cloudflare challenge is returned as-is for the caller to detect
    and skip; it is never bypassed.
    """
    try:
        resp = session.get(
            url, headers=HEADERS, timeout=REQUEST_TIMEOUT, allow_redirects=True
        )
    except requests.exceptions.RequestException as e:
        return None, str(e)

    if resp.status_code in RETRY_ON_STATUS and not _looks_like_cloudflare_challenge(resp):
        time.sleep(random.uniform(1.5, 3.0))
        retry_headers = dict(HEADERS)
        parsed = urlparse(url)
        retry_headers["Referer"] = f"{parsed.scheme}://{parsed.netloc}/"
        retry_headers["Sec-Fetch-Site"] = "same-origin"
        try:
            resp2 = session.get(
                url, headers=retry_headers,
                timeout=REQUEST_TIMEOUT, allow_redirects=True,
            )
            if resp2.status_code == 200:
                return resp2, None
            return resp2, None
        except requests.exceptions.RequestException:
            return resp, None  # keep the original response

    return resp, None


def scrape_menu(base_url, soup, max_items=25):
    """
    TASK 1: Scrape the website's navigation menu (header/nav links).

    Looks in <header> / <nav> first, falling back to common menu
    class/id containers for sites that don't use semantic tags.

    Returns a comma-separated string of menu item labels, e.g.:
        "Home, About Us, Services, Contact, Blog"
    Duplicate labels are dropped, items with no visible text are skipped.
    """
    containers = []
    containers.extend(soup.find_all("header"))
    containers.extend(soup.find_all("nav"))

    if not containers:
        for attr in ("class", "id"):
            for kw in ("menu", "nav", "navbar", "header"):
                containers.extend(
                    soup.find_all(attrs={attr: re.compile(kw, re.IGNORECASE)})
                )

    seen = set()
    labels = []
    for container in containers:
        for a in container.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("javascript:", "#")):
                continue
            text = a.get_text(" ", strip=True)
            if not text or text.lower() in seen:
                continue
            seen.add(text.lower())
            labels.append(text)
            if len(labels) >= max_items:
                return ", ".join(labels)

    return ", ".join(labels)


def _looks_skippable(url):
    path = urlparse(url).path.lower()
    return path.endswith(SKIP_EXTENSIONS)


def _site_domain(url):
    """Return the site's host without a leading 'www.' (e.g. 'example.com')."""
    host = urlparse(url).netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    return host


def _email_belongs_to_site(email, site_domain):
    """
    True if the email's domain belongs to the site — same domain, a subdomain
    of it, or the site is a subdomain of the email's domain. Used to filter
    out third-party emails on low-trust pages.
    """
    email_domain = email.split("@", 1)[-1].lower()
    if email_domain.startswith("www."):
        email_domain = email_domain[4:]
    return (
        email_domain == site_domain
        or email_domain.endswith("." + site_domain)
        or site_domain.endswith("." + email_domain)
    )


def filter_untrusted_page_emails(page_emails, page_url, page_text, site_domain):
    """
    Decide which emails found on a NOT-fully-trusted page (not the homepage
    or an explicit contact/about page) should be kept.

    For each email:
      - If its domain matches the site itself -> always keep (cheap, free,
        and correct regardless of what the surrounding text says).
      - Otherwise -> discard by default (the free heuristic), UNLESS
        LLM_VERIFY_EMAILS is on, in which case Claude reads the actual page
        text around the email and decides whether it's genuinely the site's
        own contact (e.g. a personal gmail used as the real business email,
        sitting outside /contact/) or belongs to someone/something else the
        page merely describes (e.g. a featured business in a guide article).
        A failed/unavailable LLM check falls back to discarding, same as
        having the feature off.
    """
    keep = set()
    for e in page_emails:
        if _email_belongs_to_site(e, site_domain):
            keep.add(e)
            continue
        if LLM_VERIFY_EMAILS:
            verdict = classify_email_ownership(e, page_text, page_url, site_domain)
            if verdict is True:
                keep.add(e)
        # verdict is False or None (or LLM_VERIFY_EMAILS off) -> discard
    return keep


def _is_excluded_page(url):
    """
    True for pages we should NOT crawl for emails (privacy, terms, cookies,
    legal, etc.), which tend to contain third-party addresses rather than
    the site's own contact. Matched against the URL path only.
    """
    path = urlparse(url).path.lower()
    return any(kw in path for kw in EXCLUDE_PAGE_KEYWORDS)


def get_menu_and_footer_links(base_url, soup):
    """
    Collect EVERY internal link found in the site's header/nav AND footer.

    This is the broader crawl set used to make sure the bot visits all
    menu pages and all footer pages (Contact, About, Terms, Privacy,
    Sitemap, individual product/service pages, etc.) — not just the ones
    that happen to match a contact-style keyword.

    Returns a list of unique, same-domain, absolute URLs (fragments
    stripped), in the order first seen.
    """
    # Always collect from semantic tags independently.
    nav_containers = []
    nav_containers.extend(soup.find_all("header"))
    nav_containers.extend(soup.find_all("nav"))

    footer_containers = []
    footer_containers.extend(soup.find_all("footer"))

    # Fallback for sites that don't use semantic tags:
    # if no <header>/<nav> found, try common class/id patterns.
    if not nav_containers:
        for attr in ("class", "id"):
            for kw in ("menu", "nav", "navbar", "header"):
                nav_containers.extend(
                    soup.find_all(attrs={attr: re.compile(kw, re.IGNORECASE)})
                )

    # Always also check for non-semantic footer containers, even if a
    # semantic <footer> tag was already found (some themes use both).
    for attr in ("class", "id"):
        footer_containers.extend(
            soup.find_all(attrs={attr: re.compile(r"footer", re.IGNORECASE)})
        )

    containers = nav_containers + footer_containers

    seen = set()
    links = []
    for container in containers:
        for a in container.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("mailto:", "tel:", "javascript:", "#")):
                continue
            full = urljoin(base_url, href).split("#")[0]  # drop fragment
            if urlparse(full).netloc != urlparse(base_url).netloc:
                continue  # stay on the same site
            if _looks_skippable(full):
                continue
            if full in seen:
                continue
            seen.add(full)
            links.append(full)

    return links


def find_contact_links(base_url, soup):
    """
    Return candidate URLs anywhere on the page whose link text/href matches
    a contact-style keyword (contact, about, terms, privacy, support...).
    This catches pages that are linked from the body/sidebar but not
    necessarily present in the header/nav/footer.
    """
    candidates = {}
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if href.startswith(("mailto:", "tel:", "javascript:", "#")):
            continue
        full = urljoin(base_url, href).split("#")[0]
        if urlparse(full).netloc != urlparse(base_url).netloc:
            continue
        if _looks_skippable(full):
            continue
        haystack = (href + " " + a.get_text(" ", strip=True)).lower()
        for kw in CONTACT_KEYWORDS:
            if kw in haystack:
                candidates[full] = kw
                break
    # Prioritise contact-type pages over privacy/terms.
    order = {"contact": 0, "about": 1}
    ranked = sorted(
        candidates.items(),
        key=lambda kv: order.get(kv[1].split("-")[0], 5),
    )
    return [u for u, _ in ranked]


def process_domain(domain):
    """Full pipeline for one domain."""
    result = {
        "input_domain": domain,
        "final_url": "",
        "status_code": "",
        "server": "",
        "x_powered_by": "",
        "content_type": "",
        "menu_list": "",
        "emails": "",
        "pages_checked": "",
        "error": "",
    }

    url = normalize_url(domain)
    if not url:
        result["error"] = "empty domain"
        return result

    session = requests.Session()
    resp, err = fetch(url, session)

    # Retry once over http:// if https failed.
    if resp is None and url.startswith("https://"):
        resp, err = fetch("http://" + urlparse(url).netloc, session)

    if resp is None:
        result["error"] = err or "no response"
        return result

    # If the homepage itself is a Cloudflare human-verification challenge,
    # the site is deliberately blocking automated access. Mark it clearly
    # and stop — we don't attempt to defeat the challenge.
    if _looks_like_cloudflare_challenge(resp):
        result["final_url"] = resp.url
        result["status_code"] = resp.status_code
        result["error"] = "blocked-cloudflare-challenge"
        return result

    # ---- Header data ----
    h = resp.headers
    result["final_url"]   = resp.url
    result["status_code"] = resp.status_code
    result["server"]      = h.get("Server", "")
    result["x_powered_by"] = h.get("X-Powered-By", "")
    result["content_type"] = h.get("Content-Type", "")

    emails = set()
    pages_checked = [resp.url]

    # Only parse HTML responses.
    if "text/html" in result["content_type"].lower() or result["content_type"] == "":
        soup = BeautifulSoup(resp.text, "html.parser")

        # ---- TASK 1: scrape the navigation menu (header/nav) ----
        result["menu_list"] = scrape_menu(resp.url, soup)

        # ---- TASK 2: find contact email(s) ----
        emails |= extract_emails(resp.text, soup, resp.url)

        # Build the crawl list: every menu + footer link, PLUS any
        # contact-style keyword link found elsewhere on the page, PLUS a set
        # of common contact/about paths tried directly (in case the homepage
        # doesn't link them or the link was missed).
        nav_footer = get_menu_and_footer_links(resp.url, soup)
        keyword_links = find_contact_links(resp.url, soup)

        # Common paths that very often hold the contact email, tried blindly.
        base = f"{urlparse(resp.url).scheme}://{urlparse(resp.url).netloc}"
        guessed = [base + p for p in COMMON_CONTACT_PATHS]

        # Order matters: keyword (contact/about) links first, then guessed
        # contact paths, then the rest of the nav/footer. This makes sure the
        # highest-value pages are visited before hitting MAX_PAGES_PER_SITE.
        crawl_targets = []
        seen = {resp.url, resp.url.rstrip("/")}
        for link in keyword_links + guessed + nav_footer:
            key = link.rstrip("/")
            if key in seen:
                continue
            # Skip privacy/terms/legal-type pages: they carry third-party
            # emails (regulators, GDPR reps, cookie vendors) that aren't
            # the site's own contact.
            if _is_excluded_page(link):
                continue
            seen.add(key)
            crawl_targets.append(link)
        crawl_targets = crawl_targets[:MAX_PAGES_PER_SITE]

        site_domain = _site_domain(resp.url)

        for link in crawl_targets:
            polite_sleep()
            r2, _ = fetch(link, session)
            if r2 is None:
                continue
            # Skip 404s from guessed paths that don't exist.
            if r2.status_code >= 400:
                continue
            if "text/html" in r2.headers.get("Content-Type", "").lower():
                if r2.url not in pages_checked:
                    pages_checked.append(r2.url)
                soup2 = BeautifulSoup(r2.text, "html.parser")
                page_emails = extract_emails(r2.text, soup2, r2.url)

                # Only the homepage and explicit contact/about pages are
                # fully trusted. Every other page — blog posts, guides,
                # category pages, privacy/terms — is filtered, since content
                # pages routinely profile OTHER businesses (see comment on
                # _page_is_own_contact_page for a real example). Domain match
                # always keeps; anything else optionally goes to the LLM
                # verifier (filter_untrusted_page_emails) if enabled.
                if not _page_is_own_contact_page(r2.url, resp.url):
                    page_text = soup2.get_text(" ", strip=True)
                    page_emails = filter_untrusted_page_emails(
                        page_emails, r2.url, page_text, site_domain
                    )

                emails |= page_emails

    result["emails"]        = "; ".join(sorted(emails))
    result["pages_checked"] = " | ".join(pages_checked)
    return result


# ----------------------------------------------------------------------
# DRIVER
# ----------------------------------------------------------------------
DOMAIN_COL_NAMES = ("domain", "website", "url", "site", "domains", "websites", "urls")

# A loose check used to find which column (when there IS a header row) holds
# domains, and to decide whether row 1 is itself a header vs. real data.
DOMAIN_LIKE_RE = re.compile(
    r"^(https?://)?(www\.)?[a-zA-Z0-9-]+\.[a-zA-Z]{2,}(/.*)?$"
)


def _looks_like_domain(value):
    value = str(value).strip()
    return bool(value) and bool(DOMAIN_LIKE_RE.match(value))


def load_any_file(path):
    """
    Load a CSV or XLSX, any filename, with or without a header row.

    Detection logic:
      - Read the file with header=None first (treat row 0 as data).
      - Score every column by how many of its values look like a domain/URL,
        and pick the best-scoring column.
      - If that column's first value does NOT look like a domain (e.g. it
        says "Website"), treat row 0 as a header label and drop it.
    """
    ext = path.lower().rsplit(".", 1)[-1]

    if ext in ("xlsx", "xlsm", "xls"):
        raw = pd.read_excel(path, header=None, dtype=str)
    else:  # csv / tsv / txt fallback
        sep = "\t" if ext == "tsv" else ","
        raw = pd.read_csv(path, header=None, dtype=str, sep=sep, engine="python")

    raw = raw.fillna("")
    if raw.empty:
        return []

    # Score each column by how many of its values look like a domain/URL.
    best_col, best_score = 0, -1
    for col in raw.columns:
        values = raw[col].astype(str).tolist()
        sample = values[:200]  # cap for speed on huge files
        score = sum(_looks_like_domain(v) for v in sample)
        if score > best_score:
            best_score, best_col = score, col

    series = raw[best_col].astype(str)

    # Decide if the first cell is a header label rather than real data.
    first_val = series.iloc[0].strip()
    if first_val and not _looks_like_domain(first_val) and len(series) > 1:
        series = series.iloc[1:]

    domains = [v.strip() for v in series.tolist() if v.strip()]
    return domains


_BROWSER_ERROR_SHOWN = False


def _page_still_shows_auto_challenge(html):
    """
    True if the rendered HTML still looks like Cloudflare's basic
    'Checking your browser...' JS-computation challenge — the tier that is
    DESIGNED to auto-resolve for any real browser with a working JS engine
    after a few seconds (that's the whole point of this tier: it lets real
    browsers through automatically while blocking simple non-JS scripts).
    This is NOT used to detect or wait through interactive CAPTCHA/human-
    verification pages (e.g. a reCAPTCHA form requiring a submitted token) —
    those need genuine interaction, which we don't attempt, and patience
    alone won't change their content.
    """
    if not html:
        return False
    body = html[:6000].lower()
    return any(s in body for s in (
        "just a moment", "checking your browser", "cf-challenge",
        "cf_chl", "challenge-platform",
    ))


def _render_in_thread(url):
    """
    The actual Playwright work. MUST run in a plain thread: Colab/Jupyter has
    a running asyncio event loop in the main thread, and Playwright's Sync
    API raises "Sync API inside the asyncio loop" there. A fresh thread has
    no running loop, so the sync API works.

    Wait strategy: "networkidle" alone is not enough for some React/Gatsby
    sites — an icon-only contact link (no visible text, just an
    aria-label + mailto: href) can be mounted by a component that hydrates
    slightly AFTER the network settles (e.g. a footer widget, or content
    that mounts on an intersection observer / scroll trigger). So after the
    page loads, we explicitly wait (with a bounded timeout) for ANY
    a[href^="mailto:"] element to appear, and also nudge the page with a
    scroll-to-bottom-and-back, which triggers lazy/on-scroll mounted
    footers on many sites. None of this is fatal if it doesn't happen —
    we still return whatever HTML we have.

    Additionally: if the page still shows Cloudflare's basic auto-resolving
    'Checking your browser...' challenge right after load, we simply wait
    longer (polling every few seconds, bounded) — this is the same thing a
    normal visitor's browser does while Cloudflare's own JS finishes its
    check; we don't submit anything or spoof anything, just give it time.
    """
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch(args=["--no-sandbox"])
        try:
            page = browser.new_page(user_agent=HEADERS["User-Agent"])
            try:
                page.goto(url, timeout=BROWSER_TIMEOUT, wait_until="networkidle")
            except Exception:
                # networkidle can time out on pages with constant analytics
                # polling (GTM etc.) — fall back to domcontentloaded + grace.
                page.goto(url, timeout=BROWSER_TIMEOUT, wait_until="domcontentloaded")
                page.wait_for_timeout(2000)

            # If Cloudflare's basic auto-resolving JS challenge is still
            # showing, wait it out — poll every 3s, up to 15s total. Any
            # real browser with working JS gets through this tier on its
            # own; we're not doing anything beyond waiting for that.
            if _page_still_shows_auto_challenge(page.content()):
                for _ in range(5):
                    page.wait_for_timeout(3000)
                    if not _page_still_shows_auto_challenge(page.content()):
                        break

            # Nudge lazy/scroll-mounted content (common for footers with
            # icon links) by scrolling to the bottom and back to the top.
            try:
                page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                page.wait_for_timeout(800)
                page.evaluate("window.scrollTo(0, 0)")
            except Exception:
                pass

            # Give any icon-only mailto link a real chance to mount before
            # we give up — but don't block long if it never appears.
            try:
                page.wait_for_selector('a[href^="mailto:"]', timeout=6000)
            except Exception:
                pass  # fine — page may genuinely have no mailto link

            return page.content()
        finally:
            browser.close()


def render_with_browser(url):
    """
    Load a URL in a headless Chromium browser (Playwright), execute its
    JavaScript, and return the fully-rendered HTML. Returns "" on failure,
    printing the reason ONCE so failures are never silent.

    This is what lets us read emails off React / Vue / Gatsby / Next sites
    whose content isn't present in the raw `requests` HTML.
    """
    global _BROWSER_ERROR_SHOWN
    try:
        import playwright  # noqa: F401
    except ImportError:
        if not _BROWSER_ERROR_SHOWN:
            _BROWSER_ERROR_SHOWN = True
            print("  [browser fallback] Playwright not installed — run:\n"
                  "    !pip install playwright\n    !playwright install --with-deps chromium")
        return ""

    import threading
    result = {"html": "", "error": None}

    def worker():
        try:
            result["html"] = _render_in_thread(url)
        except Exception as e:
            result["error"] = e

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    t.join(timeout=(BROWSER_TIMEOUT / 1000) * 2 + 15)

    if result["error"] is not None and not _BROWSER_ERROR_SHOWN:
        _BROWSER_ERROR_SHOWN = True
        print(f"  [browser fallback] render failed for {url}: "
              f"{type(result['error']).__name__}: {result['error']}")
        if "Executable doesn't exist" in str(result["error"]):
            print("    Chromium isn't installed — run:  !playwright install --with-deps chromium")

    return result["html"]


def probe_gatsby_pagedata(base, session, site_domain):
    """
    Free, no-browser probe for Gatsby sites: page content lives in static
    JSON at /page-data/<page>/page-data.json, fetchable with plain requests.
    Scans those payloads for mailto: and site-domain emails.
    """
    emails = set()
    paths = ["/page-data/index/page-data.json",
             "/page-data/contact-us/page-data.json",
             "/page-data/contact/page-data.json",
             "/page-data/about-us/page-data.json",
             "/page-data/about/page-data.json"]
    for p in paths:
        r, _ = fetch(base + p, session)
        if r is None or r.status_code >= 400:
            continue
        text = r.text
        # mailto: patterns are high-precision.
        for m in re.finditer(
            r"mailto:([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})",
            text, re.IGNORECASE,
        ):
            emails.add(_normalize_email(m.group(1)))
        # Bare emails in the JSON: keep only site-domain ones (precision).
        for m in EMAIL_RE.findall(text):
            e = _normalize_email(m)
            if _email_belongs_to_site(e, site_domain) and not _is_placeholder(e):
                emails.add(e)
    return {e for e in emails
            if e.count("@") == 1 and "." in e.split("@")[1]
            and _has_valid_tld(e) and not _is_placeholder(e)}


def browser_rescrape(domain, stop_at_first_email=True):
    """
    Fallback pass for one domain. Order:
      1. FREE: Gatsby page-data.json probe (plain requests, no browser)
      2. Headless browser (Playwright) rendering of homepage + contact pages
    Returns (emails_set, pages_checked_list).

    stop_at_first_email: if True (default — used for bulk/Colab runs where
        speed matters at 1000+ domains), stops checking further pages the
        moment ANY email is found anywhere. If False (used for the
        single-site "thorough check" API endpoint), keeps visiting every
        target page and merges emails from ALL of them — because a site's
        homepage/contact page might yield one easy email while a SEPARATE
        page (e.g. a JS-rendered "meet the team" section on /about-us/)
        holds several more that would otherwise never be checked once the
        first page succeeded.
    """
    url = normalize_url(domain)
    if not url:
        return set(), []

    base = f"{urlparse(url).scheme}://{urlparse(url).netloc}"
    site_domain = _site_domain(url)

    # ---- Step 1: free Gatsby JSON probe ----
    session = requests.Session()
    gatsby_emails = probe_gatsby_pagedata(base, session, site_domain)
    if gatsby_emails and stop_at_first_email:
        return gatsby_emails, [base + "/page-data/*.json"]

    # ---- Step 2: headless browser ----
    # Homepage first, then the highest-value contact pages.
    targets = [url] + [base + p for p in
                       ("/contact-us/", "/contact/", "/about-us/", "/about/")]

    emails = set(gatsby_emails)
    pages = [base + "/page-data/*.json"] if gatsby_emails else []
    seen = set()
    for t in targets:
        key = t.rstrip("/")
        if key in seen:
            continue
        seen.add(key)
        html = render_with_browser(t)
        if not html:
            continue
        soup = BeautifulSoup(html, "html.parser")
        pages.append(t)
        page_emails = extract_emails(html, soup, t)
        if not _page_is_own_contact_page(t, url):
            page_text = soup.get_text(" ", strip=True)
            page_emails = filter_untrusted_page_emails(
                page_emails, t, page_text, site_domain
            )
        emails |= page_emails
        if emails and stop_at_first_email:
            break  # found something; no need to keep rendering
    return emails, pages


def csv_to_xlsx(csv_path):
    """Convert a results CSV to an .xlsx file alongside it (same name,
    .xlsx extension). Returns the xlsx path, or None on failure."""
    import os
    xlsx_path = os.path.splitext(csv_path)[0] + ".xlsx"
    try:
        df = pd.read_csv(csv_path, dtype=str).fillna("")
        df.to_excel(xlsx_path, index=False, engine="openpyxl")
        return xlsx_path
    except Exception as e:
        print(f"[download] Could not create XLSX ({e}). Is openpyxl "
              f"installed? Run: !pip install openpyxl")
        return None


def show_download_buttons(csv_path):
    """
    Show two separate, clickable buttons — 'Download CSV' and 'Download
    XLSX' — instead of automatically downloading a file the moment a run
    finishes. Click either whenever you actually want that file; clicking
    one doesn't trigger the other. The XLSX is generated on demand from the
    CSV the first time its button is clicked.

    Falls back to printing the file path if ipywidgets/Colab aren't
    available (e.g. running this script outside Colab).
    """
    import os
    if not os.path.exists(csv_path):
        print(f"[download] No file found at {csv_path} yet.")
        return

    try:
        import ipywidgets as widgets
        from IPython.display import display
        from google.colab import files
    except Exception:
        print(f"[download] Buttons need Colab + ipywidgets. Your file is at:\n"
              f"  CSV: {csv_path}\n"
              f"  (convert to xlsx with csv_to_xlsx('{csv_path}') if needed)")
        return

    csv_btn = widgets.Button(description="Download CSV", button_style="success",
                              icon="download")
    xlsx_btn = widgets.Button(description="Download XLSX", button_style="info",
                               icon="download")
    status = widgets.Output()

    def on_csv_click(b):
        with status:
            print(f"Downloading {os.path.basename(csv_path)} ...")
        files.download(csv_path)

    def on_xlsx_click(b):
        with status:
            print("Preparing XLSX ...")
        xlsx_path = csv_to_xlsx(csv_path)
        if xlsx_path:
            with status:
                print(f"Downloading {os.path.basename(xlsx_path)} ...")
            files.download(xlsx_path)

    csv_btn.on_click(on_csv_click)
    xlsx_btn.on_click(on_xlsx_click)

    display(widgets.HBox([csv_btn, xlsx_btn]), status)



def mount_drive_for_results(subfolder="contact_scraper_results"):
    """
    Mount Google Drive (Colab only) and return a persistent output path.

    Why this matters for large/unattended runs: Colab's runtime is
    disconnected if the browser/PC goes away — even Colab Pro+'s paid
    "background execution" feature has frequent, recent reports of not
    working reliably. Writing results into `/content/...` (the VM's local
    disk) means an interrupted run loses everything. Writing into a MOUNTED
    DRIVE folder instead means results are saved to your actual Google
    Drive as they're produced — safe even if the Colab runtime dies — and
    the finished file is downloadable straight from Drive itself, with no
    Colab session needed at all.

    Returns the folder path (e.g. '/content/drive/MyDrive/contact_scraper_results')
    if Drive mounts successfully, otherwise None (falls back to local disk).
    """
    try:
        from google.colab import drive
        drive.mount('/content/drive', force_remount=False)
        folder = f"/content/drive/MyDrive/{subfolder}"
        import os
        os.makedirs(folder, exist_ok=True)
        print(f"[drive] Results will be saved to: {folder}")
        return folder
    except Exception as e:
        print(f"[drive] Could not mount Google Drive ({e}). "
              f"Falling back to local Colab storage — results will be LOST "
              f"if the runtime disconnects before you download them.")
        return None


def _load_completed_domains(output_csv):
    """
    For resuming an interrupted run: read an existing partial output CSV (if
    any) and return the set of domains to SKIP, plus the full prior results
    to carry forward.

    IMPORTANT: only domains that actually found an email are treated as
    "done" and skipped. A domain that came back EMPTY is NOT skipped — it
    gets retried. Early on, this scraper missed real emails on several
    sites (JS-rendered pages, Cloudflare obfuscation, etc.) that later
    fixes resolved; if "appeared in a previous run" were enough to skip a
    domain, a domain that failed only because of a bug that has since been
    fixed (e.g. invogames.com before the browser-fallback/--with-deps fix)
    would be stuck empty forever, since a re-run would never try it again.
    Treating "empty" as "not really done" avoids that trap — the small
    cost is that empty results get re-attempted (and will just come back
    empty again, quickly, if there's genuinely nothing to find).
    """
    import os
    if not output_csv or not os.path.exists(output_csv):
        return set(), []
    try:
        existing = pd.read_csv(output_csv, dtype=str).fillna("")
        succeeded = existing[existing["emails"].str.strip() != ""]
        empty = existing[existing["emails"].str.strip() == ""]
        done = set(succeeded["input_domain"].tolist())
        if len(empty) > 0:
            print(f"[resume] Found {len(done)} domains with results already "
                  f"saved (skipped) and {len(empty)} with no email yet "
                  f"(will be retried) in {output_csv}.")
        else:
            print(f"[resume] Found {len(done)} already-completed domains in "
                  f"{output_csv} — they will be skipped this run.")
        # Carry forward only the successful rows; empty ones will be
        # reproduced fresh by the retry and appended back in.
        return done, succeeded.to_dict("records")
    except Exception as e:
        print(f"[resume] Could not read existing output ({e}); starting fresh.")
        return set(), []



def check_browser_fallback_ready():
    """
    Print a clear, upfront status of whether the JS-rendering fallback will
    actually work this session — so a setup problem is visible BEFORE
    spending time on the full domain list, not discovered at the end.
    """
    if not BROWSER_FALLBACK:
        return
    print("-" * 60)
    try:
        import playwright  # noqa: F401
    except ImportError:
        print("[browser fallback] NOT READY — Playwright is not installed.")
        print("  Run this in a Colab cell BEFORE running the scraper:")
        print("    !pip install playwright")
        print("    !playwright install --with-deps chromium")
        print("  Until then, JS-rendered sites (React/Vue/Gatsby/Next) will")
        print("  come back with no email, same as invogames.com did.")
        print("-" * 60)
        return

    try:
        from playwright.sync_api import sync_playwright
        import threading
        result = {"ok": False, "error": None}

        def probe():
            try:
                with sync_playwright() as p:
                    b = p.chromium.launch(args=["--no-sandbox"])
                    b.close()
                result["ok"] = True
            except Exception as e:
                result["error"] = e

        t = threading.Thread(target=probe, daemon=True)
        t.start()
        t.join(timeout=30)

        if result["ok"]:
            print("[browser fallback] READY — Playwright + Chromium OK.")
        else:
            print("[browser fallback] NOT READY — Chromium failed to launch.")
            err_str = str(result["error"])
            if "shared libraries" in err_str or "libatk" in err_str or \
               "libnspr" in err_str or "libnss" in err_str:
                print("  Cause: Chromium is missing OS-level system libraries.")
                print("  This happens when only the browser binary was installed")
                print("  (via 'playwright install chromium') without its OS deps.")
                print("  FIX — run this in a Colab cell, then restart the runtime:")
                print("    !playwright install --with-deps chromium")
            else:
                print(f"  Error: {result['error']}")
                print("  Try:  !playwright install --with-deps chromium")
        print("-" * 60)
    except Exception as e:
        print(f"[browser fallback] Could not verify: {e}")
        print("-" * 60)


def parse_pasted_domains(text):
    """
    Parse domains out of pasted text: one per line, or comma/semicolon
    separated on one or more lines, in any mix. Strips stray whitespace,
    bullet characters, and quotes a person might paste along with a list.
    """
    if not text:
        return []
    raw_parts = re.split(r"[\n\r,;\t]+", text)
    domains = []
    for part in raw_parts:
        cleaned = part.strip().strip("-*•\"'").strip()
        if cleaned:
            domains.append(cleaned)
    return domains


def _run_core(domains, output_csv=OUTPUT_CSV, resume=True, checkpoint_every=5):
    """
    Shared pipeline used by both run() (file input) and run_pasted() (typed
    /pasted text input): process each domain, run the browser fallback
    phase, and save.

    resume: if True and output_csv already has partial results from an
        earlier (possibly interrupted) run, already-completed domains are
        skipped instead of redone — essential for large runs that might get
        cut off if Colab disconnects while you're away.
    checkpoint_every: write results to output_csv after every N completed
        domains, not just once at the very end, so an interruption loses at
        most this many domains' worth of work instead of everything.
    """
    print(f"Contact scraper VERSION {VERSION}")
    check_browser_fallback_ready()

    done_domains, prior_results = (set(), [])
    if resume:
        done_domains, prior_results = _load_completed_domains(output_csv)

    remaining = [d for d in domains if d not in done_domains]
    print(f"Loaded {len(domains)} domains "
          f"({len(done_domains)} already done, {len(remaining)} remaining).")

    results = list(prior_results)  # carry forward anything already completed

    def checkpoint_save():
        pd.DataFrame(results).to_csv(output_csv, index=False, quoting=csv.QUOTE_ALL)

    if remaining:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {pool.submit(process_domain, d): d for d in remaining}
            for i, fut in enumerate(as_completed(futures), 1):
                res = fut.result()
                results.append(res)
                status = res["error"] or res["status_code"]
                n_pages = len(res["pages_checked"].split(" | ")) if res["pages_checked"] else 0
                print(f"[{i}/{len(remaining)}] {res['input_domain']} -> "
                      f"{status} | {n_pages} pages | emails: {res['emails'][:60]}")
                if i % checkpoint_every == 0:
                    checkpoint_save()
        checkpoint_save()  # final save of phase 1, before the slower phase 2

    # ---- Phase 2: headless-browser fallback for JS-rendered sites ----
    if BROWSER_FALLBACK:
        # NOTE: this used to also require `not r["error"]`, which wrongly
        # excluded any domain whose fast requests-based pass hit ANY error
        # (timeout, connection reset, etc.) from ever getting a browser
        # retry — even though the browser fallback is exactly the mechanism
        # that can succeed where a plain request failed (different network
        # stack, real user-agent, executes JS, handles redirects a simple
        # GET might not). Now: any domain with no email gets a shot at the
        # browser fallback, whether or not the fast pass also logged an error.
        empties = [r for r in results if not r["emails"]]
        try:
            import playwright  # noqa: F401
            have_pw = True
        except ImportError:
            have_pw = False

        if empties and not have_pw:
            print("\n[browser fallback] Playwright not installed. To enable "
                  "JS-site rendering, run:\n  !pip install playwright\n  "
                  "!playwright install --with-deps chromium")
        elif empties:
            print(f"\n[browser fallback] Re-checking {len(empties)} sites with "
                  "no email using a headless browser (JS rendering)...")
            for j, r in enumerate(empties, 1):
                emails, pages = browser_rescrape(r["input_domain"])
                if emails:
                    r["emails"] = "; ".join(sorted(emails))
                    # append browser-checked pages that aren't already listed
                    existing = r["pages_checked"]
                    r["pages_checked"] = (existing + " | " if existing else "") + \
                        " | ".join(pages)
                    r["error"] = (r["error"] + "; " if r["error"] else "") + "js-rendered"
                print(f"  [{j}/{len(empties)}] {r['input_domain']} -> "
                      f"emails: {r['emails'][:60]}")
                if j % checkpoint_every == 0:
                    checkpoint_save()

    out = pd.DataFrame(results)
    out.to_csv(output_csv, index=False, quoting=csv.QUOTE_ALL)
    print(f"\nDone. Saved {len(out)} rows to {output_csv}")
    show_download_buttons(output_csv)
    return out


def run(input_path, output_csv=OUTPUT_CSV):
    """Run the scraper on domains loaded from a CSV/XLSX file."""
    domains = load_any_file(input_path)
    return _run_core(domains, output_csv)


def run_pasted(text, output_csv=OUTPUT_CSV):
    """
    Run the scraper on domains typed/pasted directly as text — works for a
    single website or many. One per line, or comma/semicolon separated.

    Examples:
        run_pasted("invogames.com")                        # single site
        run_pasted("invogames.com, armyprt.com")            # a few, comma-sep
        run_pasted('''
            invogames.com
            armyprt.com
            lostbetweenoceans.com
        ''')                                                 # many, one per line
    """
    domains = parse_pasted_domains(text)
    return _run_core(domains, output_csv)


def run_unattended(input_path):
    """
    For LARGE files you want to run while away from your PC.

    Saves results into Google Drive (not the Colab VM's local disk) as it
    goes, checkpointing every few domains — so if the Colab runtime
    disconnects while you're away (which can happen even on paid tiers;
    Colab's "keep running with the browser closed" feature is not fully
    reliable), you don't lose the whole run. Just come back, run this same
    line again, and it picks up where it left off — already-completed
    domains are skipped automatically.

    Usage:
        run_unattended("mydomains.csv")

    When it's done (or even if you check partway through), the output file
    is sitting in Google Drive at My Drive/contact_scraper_results/ —
    downloadable directly from drive.google.com any time, no Colab session
    required.
    """
    folder = mount_drive_for_results()
    output_csv = f"{folder}/contact_results.csv" if folder else OUTPUT_CSV
    domains = load_any_file(input_path)
    return _run_core(domains, output_csv=output_csv, resume=True, checkpoint_every=3)


def rescue_and_finish(input_path, local_csv="contact_results.csv"):
    """
    RECOVERY function for exactly this situation: a run using plain run()
    (which saves to the Colab VM's local disk, not Drive) got interrupted
    partway — Colab disconnected, the runtime reset, whatever — and you
    still have SOME results sitting in a local CSV, but not all of them.

    What this does, in order:
      1. Looks for `local_csv` on the current Colab VM's local disk. If the
         runtime has already fully reset, this file is gone and there's
         nothing to rescue — you'd need to start over with run_unattended()
         instead, which wouldn't have lost anything in the first place.
      2. If found: immediately mounts Google Drive and COPIES that partial
         file there, and shows download buttons for it right away — so
         whatever you already have is safe and downloadable THIS INSTANT,
         before anything else happens.
      3. Re-reads your original input file, figures out which domains are
         still missing (using the same "only skip actual successes" resume
         logic as everywhere else), and processes just those — checkpointing
         into the Drive copy from now on, so a second interruption won't
         cause the same problem again.

    Usage (paste in a fresh Colab cell after reconnecting):
        rescue_and_finish("mydomains.csv")
    """
    import os
    import shutil

    if not os.path.exists(local_csv):
        print(f"[rescue] No local file found at '{local_csv}' on this VM.\n"
              f"  If the runtime fully reset/reconnected to a NEW machine, "
              f"local files from the previous session are gone — there's "
              f"nothing to rescue here. You'll need to start over, but use\n"
              f"    run_unattended('{input_path}')\n"
              f"  this time, so a future interruption doesn't lose progress "
              f"again (it saves to Drive continuously, not local disk).")
        return None

    # Step 1: secure what we already have, immediately, before touching
    # anything else.
    folder = mount_drive_for_results()
    if folder:
        drive_csv = f"{folder}/contact_results.csv"
        shutil.copy(local_csv, drive_csv)
        print(f"[rescue] Copied current progress to Drive: {drive_csv}")
    else:
        drive_csv = local_csv
        print("[rescue] Drive mount failed — continuing with the local file "
              "only (still at risk if this session drops again).")

    print("[rescue] Here's what you already have — download it now if you want:")
    show_download_buttons(drive_csv)

    # Step 2: figure out what's left and finish it, checkpointing to the
    # (now Drive-backed) file from here on.
    domains = load_any_file(input_path)
    print(f"\n[rescue] Resuming into {drive_csv} to finish the remaining domains...")
    return _run_core(domains, output_csv=drive_csv, resume=True, checkpoint_every=3)


# ---- Quick single-line paste (edit and run, no prompts) ----
# For a FEW domains, just type/paste them here (comma or newline separated)
# and run this cell — no interactive prompt, no "press Enter to finish"
# confusion. Leave as "" to be asked interactively / use file upload instead.
QUICK_PASTE = ""   # e.g. "invogames.com, armyprt.com, lostbetweenoceans.com"

# ---- Bulk multi-line paste (edit and run, no prompts) ----
# For MANY domains, paste your full list here between the triple quotes,
# one per line (or comma-separated — both work), then run this cell.
# This is the most reliable way to paste many domains: no input() prompts
# to get stuck on, just edit this variable directly and run.
PASTE_DOMAINS = """
"""


if __name__ == "__main__":
    df_results = None

    # Priority: QUICK_PASTE / PASTE_DOMAINS variables (if you filled one in)
    # -> otherwise ask interactively -> otherwise fall back to file upload.
    pre_filled = parse_pasted_domains(QUICK_PASTE) or parse_pasted_domains(PASTE_DOMAINS)

    if pre_filled:
        print(f"Using {len(pre_filled)} domain(s) from QUICK_PASTE / PASTE_DOMAINS variable.")
        df_results = _run_core(pre_filled)
    else:
        mode = ""
        try:
            mode = input(
                "How do you want to provide domains?\n"
                "  1 = Upload a CSV/XLSX file\n"
                "  2 = Type/paste domain(s) on ONE line (comma-separated if more than one)\n"
                "Enter 1 or 2 (default 1): "
            ).strip()
        except Exception:
            mode = ""

        if mode == "2":
            print("Type or paste domain(s), separated by commas if more than one,")
            print("then press Enter ONCE:")
            try:
                pasted = input("> ")
            except Exception:
                pasted = ""
            domains = parse_pasted_domains(pasted)
            if not domains:
                print("No domains entered.")
            else:
                df_results = _run_core(domains)
        else:
            input_path = INPUT_FILE
            # ---- Colab upload helper: lets you pick any file, any name ----
            try:
                from google.colab import files
                print("Upload your domains file (.csv or .xlsx, any filename)...")
                uploaded = files.upload()
                if uploaded:
                    input_path = list(uploaded.keys())[0]
            except Exception:
                pass  # not running in Colab, or upload skipped -> use INPUT_FILE

            df_results = run(input_path)

    # No automatic download here — _run_core already displayed separate
    # "Download CSV" / "Download XLSX" buttons above. Click whichever one
    # you actually want, whenever you want it.
