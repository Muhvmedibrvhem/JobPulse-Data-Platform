"""Wuzzuf tech-jobs scraper.

All settings (search keywords, pages, filters, waits, file names and folders) live in
scraper_config.yaml, next to this file. Nothing that can differ between team members is
written in this script.

Run:   python wuzzuf_final.py                      (uses scraper_config.yaml)
       python wuzzuf_final.py --config other.yaml  (use another config file)

Every run writes THREE job files (names and folder come from the config / settings.yaml):
  jobs_one_big_table.csv        the main file: all jobs ever collected (grows, never overwritten)
  jobs_latest.csv               only the jobs collected in THIS run (overwritten every run)
  jobs/jobs_<run_id>.csv        a copy of the same jobs, kept per run (the incremental pipeline reads these)

Live sending (the "streaming" section of the config): every new job whose page was read is sent to the JobPulse API
right away. A job the API did not take waits in the outbox folder and is sent again later (see api_sender.py).
"""
import argparse
import csv
import os
import re
import sys
import time
import random
import logging
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin, quote_plus

import requests
import pandas as pd
import yaml
from bs4 import BeautifulSoup

# Helper files (keep all three .py files in the same folder)
from wuzzuf_job_page import parse_job_page
from tech_titles import matched_keyword, is_excluded
from api_sender import ApiSender

DEFAULT_CONFIG = Path(__file__).resolve().parent / "scraper_config.yaml"

# Column order of the job files (the same 35 columns in all three files)
COLUMNS = [
    "title", "link", "company", "company_link", "location", "posted", "logo", "badges", "exp_level",
    "years_exp", "tags", "search_query", "scraped_at", "run_id", "posted_at", "expires_at", "vacancies",
    "applicants", "min_exp", "max_exp", "career_level", "education_level", "salary_hidden", "salary_min",
    "salary_max", "salary_currency", "salary_period", "job_categories", "skills", "work_types", "workplace",
    "description", "responsibilities", "requirements", "requirements_list",
]

# ---------------------------------------------------------------------------
# SETTINGS: filled from the config file by configure() (see scraper_config.yaml for what each one means)
# ---------------------------------------------------------------------------
BASE = QUERY_URL = SEARCH_URL = None
SEARCH_QUERIES = []
PAGES = 1
GET_DETAILS = True
TECH_CATEGORIES = set()
FILTER_BY_TITLE = True
INCLUDE_BORDERLINE = True
PAUSE_RANGE = (2, 4)
LONG_BREAK_EVERY = 40
LONG_BREAK_RANGE = (20, 40)
RETRY_WAITS = (10, 30)
MAX_RETRY_AFTER = 120
REQUEST_TIMEOUT = 20
MAX_PAGE_FAILURES_IN_A_ROW = 3
MAX_EMPTY_FIRST_PAGES_IN_A_ROW = 2
STOP_SEARCH_AFTER_NO_NEW_PAGES = 2
headers = {}
OUTPUT = LATEST_OUTPUT = None      # main file, latest file (full paths)
PER_RUN_DIR = None                 # folder of the per-run files (full path)
PER_RUN_FILE = "jobs_{run_id}.csv"
LOG_FILE = RUNS_LOG = None
STREAM = {}                        # the streaming section of the config ({} or enabled: false = no live sending)
SENDER = None                      # the ApiSender of this run, or None


def configure(config_path=None):
    """Read the config file and set the settings above. Relative paths in the config are relative to the config file."""
    cfg_path = Path(config_path or DEFAULT_CONFIG).resolve()
    with open(cfg_path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    base_dir = cfg_path.parent

    def resolve(p):
        p = Path(os.path.expanduser(str(p)))
        return p if p.is_absolute() else (base_dir / p).resolve()

    g = globals()
    s, flt, pol, http = cfg["search"], cfg["filters"], cfg["politeness"], cfg["http"]
    g["BASE"] = s["base_url"]
    g["QUERY_URL"] = s["query_url"].replace("{base}", s["base_url"])
    g["SEARCH_URL"] = s["search_url"].replace("{base}", s["base_url"])
    g["SEARCH_QUERIES"] = list(s.get("queries") or [])
    g["PAGES"] = int(s["pages_per_search"])
    g["GET_DETAILS"] = bool(s["get_details"])
    g["TECH_CATEGORIES"] = set(flt.get("tech_categories") or [])
    g["FILTER_BY_TITLE"] = bool(flt["filter_by_title"])
    g["INCLUDE_BORDERLINE"] = bool(flt["include_borderline"])
    g["PAUSE_RANGE"] = tuple(pol["pause_range"])
    g["LONG_BREAK_EVERY"] = int(pol["long_break_every"])
    g["LONG_BREAK_RANGE"] = tuple(pol["long_break_range"])
    g["RETRY_WAITS"] = tuple(pol["retry_waits"])
    g["MAX_RETRY_AFTER"] = int(pol["max_retry_after"])
    g["REQUEST_TIMEOUT"] = int(pol["request_timeout"])
    g["MAX_PAGE_FAILURES_IN_A_ROW"] = int(pol["max_page_failures_in_a_row"])
    g["MAX_EMPTY_FIRST_PAGES_IN_A_ROW"] = int(pol["max_empty_first_pages_in_a_row"])
    g["STOP_SEARCH_AFTER_NO_NEW_PAGES"] = int(pol["stop_search_after_no_new_pages"])
    g["headers"] = dict(http["headers"])
    g["STREAM"] = dict(cfg.get("streaming") or {})

    # File names: from the project's settings.yaml when it exists (one source of truth for the whole
    # project); otherwise from the "output" section of this config (for example when testing outside the project).
    names = dict(cfg["output"])
    settings_file = cfg["paths"].get("settings_file")
    if settings_file and resolve(settings_file).exists():
        with open(resolve(settings_file), encoding="utf-8") as f:
            landing = (yaml.safe_load(f) or {}).get("landing", {})
        for key in ("jobs_main", "jobs_latest", "jobs_per_run_dir", "jobs_per_run_file"):
            if key in landing:
                names[key] = landing[key]
    data_dir = resolve(cfg["paths"]["data_dir"])
    logs_dir = resolve(cfg["paths"]["logs_dir"])
    if STREAM.get("enabled"):
        STREAM["outbox_dir"] = str(resolve(STREAM.get("outbox_dir") or (data_dir / "outbox")))
    g["OUTPUT"] = str(data_dir / names["jobs_main"])
    g["LATEST_OUTPUT"] = str(data_dir / names["jobs_latest"])
    g["PER_RUN_DIR"] = str(data_dir / names["jobs_per_run_dir"])
    g["PER_RUN_FILE"] = names["jobs_per_run_file"]
    g["LOG_FILE"] = str(logs_dir / names["log_file"])
    g["RUNS_LOG"] = str(logs_dir / names["runs_log"])
    for d in (data_dir, Path(PER_RUN_DIR), logs_dir):
        d.mkdir(parents=True, exist_ok=True)
    return cfg_path


# Columns of the run log, in this order
RUN_COLUMNS = [
    "run_id", "status", "started_at", "finished_at", "duration", "duration_seconds",
    "searches", "pages_per_search", "pages_requested", "pages_scraped", "stop_reason",
    "cards_seen", "jobs_added", "jobs_retried", "jobs_rejected", "already_saved", "repeated_in_run",
    "details_ok", "details_failed", "requests", "retries", "http_errors", "blocked_pages",
    "csv_rows_before", "csv_rows_after", "csv_saved", "error",
    "get_details", "filter_by_title", "include_borderline", "tech_categories",
    "search_url", "output_file",
]

log = logging.getLogger("wuzzuf")
CURRENT_RUN_ID = "-"   # printed at the start of every log line


class RunIdFilter(logging.Filter):
    def filter(self, record):
        record.run_id = CURRENT_RUN_ID
        return True


def setup_logging():
    """Log to the screen and to LOG_FILE, every line with a timestamp and the run id."""
    try:
        sys.stdout.reconfigure(errors="replace")   # Arabic titles must not crash the console
    except Exception:
        pass
    for h in list(log.handlers):
        h.close()
    log.handlers.clear()
    log.filters.clear()
    log.setLevel(logging.INFO)
    log.propagate = False
    log.addFilter(RunIdFilter())
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(run_id)s | %(message)s", "%Y-%m-%d %H:%M:%S")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(LOG_FILE, encoding="utf-8")):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def write_run_record(row):
    """Append one row to RUNS_LOG. Never raises, so it can't hide the real error."""
    try:
        if os.path.exists(RUNS_LOG) and os.path.getsize(RUNS_LOG) > 0:
            with open(RUNS_LOG, encoding="utf-8-sig") as f:
                first_line = f.readline().strip()
            if first_line != ",".join(RUN_COLUMNS):   # columns changed since the file was created: keep the old file aside
                os.replace(RUNS_LOG, RUNS_LOG.replace(".csv", f"_old_{CURRENT_RUN_ID}.csv"))
        new_file = not os.path.exists(RUNS_LOG) or os.path.getsize(RUNS_LOG) == 0
        with open(RUNS_LOG, "a", newline="", encoding="utf-8-sig" if new_file else "utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=RUN_COLUMNS)
            if new_file:
                writer.writeheader()
            writer.writerow(row)
    except OSError as e:
        log.error("Could not write the run record to %s: %s (is the file open in Excel?)", RUNS_LOG, e)


def txt(el):
    """Return the stripped text of an element, or None if the element is missing."""
    return el.get_text(strip=True) if el else None


def pause():
    time.sleep(random.uniform(*PAUSE_RANGE))


def job_id(link):
    """'.../jobs/p/3rztmimsoeok-call-center-...' -> '3rztmimsoeok'"""
    m = re.search(r"/jobs/p/([^-/?]+)", link or "")
    return m.group(1) if m else link


def build_searches():
    """List of (label, url template with {page}) to read, one after the other."""
    if SEARCH_QUERIES:
        return [(q, QUERY_URL.replace("{query}", quote_plus(q))) for q in SEARCH_QUERIES]
    return [("(search url)", SEARCH_URL)]


def load_known_jobs():
    """Read the previous CSV (if any). Returns (old_df, ids_to_skip)."""
    if not os.path.exists(OUTPUT):
        return None, set()
    try:
        old = pd.read_csv(OUTPUT)
    except pd.errors.EmptyDataError:   # the file exists but has nothing in it
        log.warning("%s is empty, starting from scratch", OUTPUT)
        return None, set()
    # With details on, a row that has no description failed last time: retry it
    done = old[old["description"].notna()] if GET_DETAILS and "description" in old else old
    return old, set(done["link"].map(job_id))


BLOCK_WORDS = ("captcha", "unusual traffic", "access denied", "verify you are human", "are you a robot",
               "attention required", "cf-browser-verification")


def looks_blocked(html):
    """A 200 page that is neither a results page nor a job page and talks about captcha / access denied."""
    if "css-ghe2tq" in html or "initialStoreState" in html:
        return False
    low = html.lower()
    return any(w in low for w in BLOCK_WORDS)


def get_html(session, url, stats):
    """Download a page and return its text, or None if it failed.
    Retries (after RETRY_WAITS seconds) on timeouts, 429 and 5xx. Other errors (403, 404) are not retried."""
    if stats["requests"] and stats["requests"] % LONG_BREAK_EVERY == 0:
        wait = random.uniform(*LONG_BREAK_RANGE)
        log.info("Taking a longer break (%.0f s) after %d requests", wait, stats["requests"])
        time.sleep(wait)

    attempts = len(RETRY_WAITS) + 1
    for attempt in range(attempts):
        stats["requests"] += 1
        retry_after = None
        try:
            response = session.get(url, timeout=REQUEST_TIMEOUT)
            code = response.status_code
            if code == 200:
                response.encoding = "utf-8"  # keep Arabic and special characters intact
                if looks_blocked(response.text):
                    stats["blocked_pages"] += 1
                    stats["http_errors"] += 1
                    log.warning("The page for %s looks like a block / captcha page", url)
                    return None
                return response.text
            problem = f"HTTP {code}"
            retryable = code == 429 or code >= 500
            ra = response.headers.get("Retry-After", "")
            retry_after = int(ra) if ra.isdigit() else None
        except requests.RequestException as e:
            problem = f"{type(e).__name__}"
            retryable = True

        if retryable and attempt < attempts - 1:
            wait = RETRY_WAITS[attempt]
            if retry_after:
                wait = min(max(wait, retry_after), MAX_RETRY_AFTER)
            stats["retries"] += 1
            log.warning("%s for %s, waiting %d s then trying again (%d of %d)", problem, url, wait, attempt + 1, len(RETRY_WAITS))
            time.sleep(wait)
            continue
        stats["http_errors"] += 1
        log.warning("%s for %s, giving up on this page", problem, url)
        return None


def parse_card(jop):
    """Extract the data of one job card from the search results page."""
    # Job title and link (inside the h2)
    title_a = jop.select_one('h2 a')
    title = txt(title_a)
    link = urljoin(BASE, title_a.get('href')) if title_a else None

    # Company name (first <a> in the meta div); strip the trailing " -"
    company_a = jop.select_one('div.css-1k5ee52 > a')
    company = txt(company_a).rstrip(' -').strip() if company_a else None
    company_link = company_a.get('href') if company_a else None

    # Location and posting time
    location = txt(jop.select_one('div.css-1k5ee52 > span'))
    posted = txt(jop.select_one('div.css-1k5ee52 > div'))

    # Company logo (fall back to data-src for lazy-loaded images)
    img = jop.select_one('img')
    logo = (img.get('src') or img.get('data-src')) if img else None

    # Job type badges (Full Time, Shift Based, Hybrid, ...)
    work_div = jop.select_one('div.css-5jhz9n')
    work_types = [txt(s) for s in work_div.find_all('span')] if work_div else []

    # The info div sits right after the badges div
    info_div = work_div.find_next_sibling('div') if work_div else None

    # Experience level (first <a>) and years of experience (first <span>)
    exp_level = txt(info_div.find('a')) if info_div else None
    yrs_el = info_div.find('span') if info_div else None
    years_exp = txt(yrs_el).lstrip('· ').strip() if yrs_el else None

    # Category + skills (all remaining <a> tags)
    tags = [txt(a).lstrip('· ').strip() for a in info_div.find_all('a')[1:]] if info_div else []

    return {
        "title": title,
        "link": link,
        "company": company,
        "company_link": company_link,
        "location": location,
        "posted": posted,
        "logo": logo,
        "badges": work_types,   # card badges (Full Time, Shift Based, Hybrid...)
        "exp_level": exp_level,
        "years_exp": years_exp,
        "tags": tags,
    }


def judge(job, category):
    """Apply the filters. Returns (keep, reason) so the log can say why."""
    if not TECH_CATEGORIES and not FILTER_BY_TITLE:
        return True, "no filter"
    if FILTER_BY_TITLE and is_excluded(job["title"]):   # e.g. sales, accountant, mechanical: out even if the category is IT
        return False, "title has an exclude word (not a tech role)"
    ok, no = [], []
    if TECH_CATEGORIES:
        if category in TECH_CATEGORIES:
            ok.append(f"category '{category}'")
        else:
            no.append(f"category '{category}' not in TECH_CATEGORIES")
    if FILTER_BY_TITLE:
        kw = matched_keyword(job["title"], INCLUDE_BORDERLINE)
        if kw:
            ok.append(f"title keyword '{kw}'")
        else:
            no.append("no tech keyword in title")
    if ok:
        return True, ", ".join(ok)
    return False, "; ".join(no)


def finalize(df):
    """Make a table ready for CSV: whole numbers without '.0', lists as 'a | b | c', columns in COLUMNS order."""
    df = df.copy()
    int_cols = ["vacancies", "applicants", "min_exp", "max_exp", "salary_min", "salary_max"]
    for col in df.columns:
        if col not in int_cols:
            df[col] = df[col].apply(lambda v: " | ".join(map(str, v)) if isinstance(v, list) else v)
    # Whole numbers LAST: an apply() after this would turn them back into floats (2.0, 15000.0)
    for col in int_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    extra = [c for c in df.columns if c not in COLUMNS]
    if extra:
        log.warning("Columns not in COLUMNS (put at the end): %s", extra)
    return df.reindex(columns=COLUMNS + extra)


def api_row(job):
    """The job as the API wants it: the same text values as in the CSV files (lists as 'a | b | c', whole numbers without '.0')."""
    df = finalize(pd.DataFrame([job]))
    df = df.astype(object).where(df.notna(), None)
    return df.iloc[0].to_dict()


def stream_job(job, complete):
    """Send one job to the API the moment it is ready. A job whose page could not be read is NOT sent: it is retried
    in the next run, and ODS keeps the first copy of a link, so an incomplete copy would stay incomplete for good.
    The API must never stop the scraper, so every error is only logged."""
    if SENDER is None:
        return
    if not complete:
        log.info("STREAM   | %s | not sent (no details yet, it is retried in the next run)", job["title"])
        return
    try:
        result = SENDER.send(api_row(job))
    except Exception as e:   # noqa
        result = f"error {type(e).__name__}: {e}"
        log.error("STREAM   | %s | %s", job["title"], result)
        return
    log.info("STREAM   | %s | %s", job["title"], result)


def write_csv_atomic(df, path):
    """Write to a temp file, then rename over the real file in one step (never leaves a half-written file)."""
    tmp = path + ".tmp"
    df.to_csv(tmp, index=False, encoding="utf-8-sig")
    os.replace(tmp, path)


def write_run_files(jobs, run_id):
    """Write the two files that hold ONLY this run's jobs:
       jobs_latest.csv (overwritten every run; header only when nothing new was found) and
       jobs/jobs_<run_id>.csv (kept; not created when nothing new was found)."""
    df = finalize(pd.DataFrame(jobs, columns=COLUMNS if not jobs else None))
    ok = True
    targets = [LATEST_OUTPUT]
    if jobs:
        targets.append(os.path.join(PER_RUN_DIR, PER_RUN_FILE.format(run_id=run_id)))
    for path in targets:
        try:
            write_csv_atomic(df, path)
            log.info("Wrote %d job(s) of this run to %s", len(df), path)
        except OSError as e:
            ok = False
            log.error("Could not write %s: %s", path, e)
    return ok


def save_jobs(old, jobs, info):
    """Write old rows + this run's jobs to OUTPUT. Called after every search page, so a crash or Ctrl+C
    loses at most the page being read. A failed write (for example the CSV is open in Excel) is logged and
    the next page tries again; at the very end a backup file is written if OUTPUT still could not be saved."""
    if not jobs:
        return True
    df = pd.DataFrame(jobs)

    # Add the new jobs to the old ones (a retried job replaces its old row)
    if old is not None:
        kept = old[~old["link"].map(job_id).isin(df["link"].map(job_id))]
        df = pd.concat([kept, df], ignore_index=True)

    df = finalize(df)

    # Write to a temp file first, so a crash never leaves a half-written (or empty) CSV
    try:
        write_csv_atomic(df, OUTPUT)
    except OSError as e:
        log.error("Could not save %s: %s (is it open in Excel? close it, the next save will retry)", OUTPUT, e)
        info["save_failed"] = df
        return False
    info["rows_after"] = len(df)
    info["csv_saved"] = True
    info.pop("save_failed", None)
    log.info("Saved %d jobs to %s (%d added this run so far)", len(df), OUTPUT, len(jobs))
    return True


def run(stats, info):
    session = requests.Session()
    session.headers.update(headers)

    old, known = load_known_jobs()
    old_ids = set(old["link"].map(job_id)) if old is not None else set()
    info["rows_before"] = len(old) if old is not None else 0
    info["rows_after"] = info["rows_before"]
    log.info("%d jobs already saved in %s", len(known), OUTPUT)
    jobs, seen = [], set(known)
    category_counts = Counter()
    searches = build_searches()
    info["searches"] = len(searches)
    stop_reasons = []
    page_failures = 0
    empty_first_pages = 0
    abort = False

    try:
        # 1) Search result pages, one search after the other
        for label, url_template in searches:
            if abort:
                break
            log.info("Search: %s", label)
            pages_without_new = 0
            for page in range(PAGES):
                html = get_html(session, url_template.format(page=page), stats)
                if not html:
                    page_failures += 1
                    stop_reasons.append(f"'{label}' page {page} failed to load")
                    log.warning("Page %d of '%s' could not be loaded, next search", page, label)
                    if page_failures >= MAX_PAGE_FAILURES_IN_A_ROW:
                        stop_reasons.append("too many pages failed in a row (Wuzzuf may be blocking requests), run stopped")
                        log.error("%d search pages failed in a row, stopping the run. Try again later.", page_failures)
                        abort = True
                        info["aborted"] = True
                    break
                page_failures = 0
                soup = BeautifulSoup(html, 'html.parser')
                cards = soup.select('div.css-ghe2tq')
                if not cards:
                    stop_reasons.append(f"'{label}' page {page} had no job cards (end of results)")
                    log.info("Page %d of '%s': no job cards, next search", page, label)
                    if page == 0:
                        empty_first_pages += 1
                        if empty_first_pages >= MAX_EMPTY_FIRST_PAGES_IN_A_ROW:
                            stop_reasons.append("the first page of several searches in a row was empty (Wuzzuf may be blocking requests), run stopped")
                            log.error("%d searches in a row returned an empty first page. This may be a block, stopping the run.", empty_first_pages)
                            abort = True
                            info["aborted"] = True
                    break
                if page == 0:
                    empty_first_pages = 0
                stats["pages_scraped"] += 1

                before = Counter(stats)
                page_jobs = []
                for card in cards:
                    job = parse_card(card)
                    title = job["title"] or "(no title)"
                    stats["cards"] += 1

                    jid = job_id(job["link"])
                    if jid in known:
                        stats["already_saved"] += 1
                        log.info("SKIPPED  | %s | already saved", title)
                        continue
                    if not jid or jid in seen:   # seen = accepted OR rejected earlier in this run
                        stats["repeated"] += 1
                        log.info("SKIPPED  | %s | repeated in this run", title)
                        continue

                    # The first tag on the card is the job's category
                    category = job["tags"][0] if job["tags"] else None
                    category_counts[category] += 1

                    keep, reason = judge(job, category)
                    if not keep:
                        seen.add(jid)   # a rejected job found again by another search is not judged twice
                        stats["rejected"] += 1
                        log.info("REJECTED | %s | %s | %s", title, category, reason)
                        continue

                    seen.add(jid)
                    job["search_query"] = label                                         # which search found it
                    job["scraped_at"] = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")   # this computer's local time
                    job["run_id"] = info["run_id"]                                      # which run collected it
                    page_jobs.append(job)
                    stats["added"] += 1
                    if jid in old_ids:   # saved before but without details: trying again
                        stats["retried"] += 1
                        log.info("RETRY    | %s | %s | %s", title, category, reason)
                    else:
                        log.info("ADDED    | %s | %s | %s", title, category, reason)

                log.info("'%s' page %d: %d cards | added %d | rejected %d | already saved %d", label, page, len(cards),
                         stats["added"] - before["added"], stats["rejected"] - before["rejected"],
                         stats["already_saved"] - before["already_saved"])

                # 2) Each new job's own page (data embedded as JSON in the page), then save this page's jobs
                jobs.extend(page_jobs)
                try:
                    if GET_DETAILS:
                        for i, job in enumerate(page_jobs, 1):
                            log.info("[%d/%d] Opening %s", i, len(page_jobs), job["title"])
                            html = get_html(session, job["link"], stats)
                            details = parse_job_page(html) if html else None
                            if details:
                                job.update(details)   # page data replaces the matching card fields
                                stats["details_ok"] += 1
                            else:
                                stats["details_failed"] += 1
                                log.warning("   no details for '%s', keeping the card data only (it will be retried next run)",
                                            job["title"])
                            stream_job(job, bool(details))
                            pause()
                    else:
                        for job in page_jobs:
                            stream_job(job, True)
                finally:
                    save_jobs(old, jobs, info)   # also runs on Ctrl+C or a crash: nothing already read is lost
                pages_without_new = 0 if page_jobs else pages_without_new + 1
                if pages_without_new >= STOP_SEARCH_AFTER_NO_NEW_PAGES and page < PAGES - 1:
                    log.info("'%s': %d pages in a row with no new job, next search", label, pages_without_new)
                    break
                pause()
    finally:
        if "save_failed" in info:   # the CSV could not be written at all: keep this run's jobs in a backup file
            backup = os.path.join(os.path.dirname(OUTPUT), f"jobs_backup_{info['run_id']}.csv")
            try:
                backup_df = pd.DataFrame(jobs)
                to_text = getattr(backup_df, "map", None) or backup_df.applymap   # "map" needs pandas 2.1+; the Airflow image has an older one
                to_text(lambda v: " | ".join(map(str, v)) if isinstance(v, list) else v) \
                    .to_csv(backup, index=False, encoding="utf-8-sig")
                    
                log.error("%s could not be written. This run's jobs were saved in %s instead", OUTPUT, backup)
            except Exception as e:   # noqa
                log.error("Backup file could not be written either: %s", e)
        info["run_files_ok"] = write_run_files(jobs, info["run_id"])
        if SENDER is not None:
            SENDER.flush()
            log.info("STREAM   | %s", SENDER.summary())

    info["stop_reason"] = "; ".join(stop_reasons) or f"completed {len(searches)} search(es) x {PAGES} page(s)"
    log.info("Categories seen on the search pages:")
    for name, n in category_counts.most_common():
        log.info("   %3d  %s", n, name)
    if not jobs:
        log.info("No new jobs, nothing to save")


def main():
    global CURRENT_RUN_ID, SENDER
    parser = argparse.ArgumentParser(description="Wuzzuf tech-jobs scraper")
    parser.add_argument("--config", help="path of the config file (default: scraper_config.yaml next to this script)")
    config_file = configure(parser.parse_args().config)
    start = datetime.now()
    run_id = start.strftime("%Y%m%d-%H%M%S")
    CURRENT_RUN_ID = run_id
    setup_logging()

    stats = Counter()
    info = {"run_id": run_id, "stop_reason": "", "rows_before": 0, "rows_after": 0,
            "csv_saved": False, "error": "", "searches": 0}
    status = "STOPPED"   # stays like this if you press Ctrl+C

    log.info("=" * 70)
    log.info("Run started | run_id=%s | config=%s", run_id, config_file)
    log.info("Main file: %s | latest file: %s | per-run folder: %s", OUTPUT, LATEST_OUTPUT, PER_RUN_DIR)
    log.info("Settings: PAGES=%s per search | GET_DETAILS=%s | FILTER_BY_TITLE=%s | INCLUDE_BORDERLINE=%s",
             PAGES, GET_DETAILS, FILTER_BY_TITLE, INCLUDE_BORDERLINE)
    log.info("TECH_CATEGORIES=%s", sorted(TECH_CATEGORIES) if TECH_CATEGORIES else "(not used)")
    log.info("Searches: %s", SEARCH_QUERIES if SEARCH_QUERIES else SEARCH_URL)
    if STREAM.get("enabled"):
        SENDER = ApiSender(STREAM["api_url"], STREAM.get("api_key", ""), STREAM["outbox_dir"],
                           timeout=float(STREAM.get("timeout", 10)), cooldown=float(STREAM.get("cooldown", 30)))
    log.info("Live sending to the API: %s", STREAM["api_url"] if SENDER else "off")
    try:
        run(stats, info)
        # Finished normally; PARTIAL if some pages or job details could not be loaded
        status = "PARTIAL" if (stats["details_failed"] or stats["http_errors"] or info.get("aborted")) else "SUCCESS"
    except Exception as e:
        status = "FAILED"
        info["error"] = f"{type(e).__name__}: {e}"[:300]
        log.exception("Run crashed (the jobs read before the crash were already saved)")
        raise
    finally:
        end = datetime.now()
        seconds = int((end - start).total_seconds())
        log.info("Summary: cards seen %d | added %d (%d of them retried) | rejected %d | already saved %d | "
                 "repeated %d | details ok %d | details failed %d",
                 stats["cards"], stats["added"], stats["retried"], stats["rejected"], stats["already_saved"],
                 stats["repeated"], stats["details_ok"], stats["details_failed"])
        log.info("Run %s | took %s", status, timedelta(seconds=seconds))
        log.info("=" * 70)

        write_run_record({
            "run_id": run_id,
            "status": status,
            "started_at": start.strftime("%Y-%m-%dT%H:%M:%S"),
            "finished_at": end.strftime("%Y-%m-%dT%H:%M:%S"),
            "duration": str(timedelta(seconds=seconds)),
            "duration_seconds": seconds,
            "searches": info["searches"],
            "pages_per_search": PAGES,
            "pages_requested": PAGES * info["searches"],
            "pages_scraped": stats["pages_scraped"],
            "stop_reason": info["stop_reason"],
            "cards_seen": stats["cards"],
            "jobs_added": stats["added"],
            "jobs_retried": stats["retried"],
            "jobs_rejected": stats["rejected"],
            "already_saved": stats["already_saved"],
            "repeated_in_run": stats["repeated"],
            "details_ok": stats["details_ok"],
            "details_failed": stats["details_failed"],
            "requests": stats["requests"],
            "retries": stats["retries"],
            "http_errors": stats["http_errors"],
            "blocked_pages": stats["blocked_pages"],
            "csv_rows_before": info["rows_before"],
            "csv_rows_after": info["rows_after"],
            "csv_saved": info["csv_saved"],
            "error": info["error"],
            "get_details": GET_DETAILS,
            "filter_by_title": FILTER_BY_TITLE,
            "include_borderline": INCLUDE_BORDERLINE,
            "tech_categories": " | ".join(sorted(TECH_CATEGORIES)),
            "search_url": " | ".join(SEARCH_QUERIES) if SEARCH_QUERIES else SEARCH_URL,
            "output_file": os.path.basename(OUTPUT),
        })


if __name__ == "__main__":
    main()
