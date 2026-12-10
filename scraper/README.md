# Wuzzuf Tech Jobs Dataset (Egypt)

Job postings collected from [Wuzzuf](https://wuzzuf.net) (an Egyptian job board) with a Python scraper.
Each row is one job posting, with its company, location, experience and education requirements, salary
(when shown), skills, and the full description and requirements text.

The scraper keeps only **technology roles** (by job title and/or job category, in any industry), skips jobs it
has already saved, and writes two logs so every run can be traced.

## Files

| File | What it is |
|---|---|
| `jobs_one_big_table.csv` | **The dataset.** One row per job posting, 35 columns (see the data dictionary below). |
| `wuzzuf_runs.csv` | Run log. One row per scraper run: when it ran, how many jobs were added or rejected, success or failure. |
| `wuzzuf_scraper.log` | Job log. One line per job decision (added, rejected, skipped, retried) plus errors, with timestamps. |
| `SCRAPER_FLOW.md` | **How the scraper works**, step by step (search, filtering, duplicates, incremental saving, retries). |
| `wuzzuf_final.py` | The scraper (the script you run). |
| `scraper_config.yaml` | **All settings** (keywords, pages, filters, waits, folders, file names). |
| `jobs_latest.csv` | Only the jobs of the last run (overwritten every run). |
| `jobs/jobs_<run_id>.csv` | The jobs of each run, one file per run (read by the incremental pipeline). |
| `wuzzuf_job_page.py` | Reads the data of a single job page. Imported by `wuzzuf_final.py`. |
| `tech_titles.py` | The list of tech keywords used to decide whether a job title is a tech role. |

The three `.py` files must stay in the same folder. Run and log files live in the folders set in `scraper_config.yaml`.

## How the data was collected

1. The scraper runs one Wuzzuf search per keyword in `SEARCH_QUERIES` (software engineer, data engineer, qa engineer, graphic designer, ...; Egypt only),
   reads up to `PAGES` result pages of each (15 jobs per page) and reads each job card. A plain unfiltered search is
   only about 3% tech, so searching per keyword finds far more tech jobs per page.
2. Each card is checked against the tech filter (job title keywords and/or the job category). A title with an exclude
   word (sales, accountant, mechanical, civil, ...) is rejected even if its category is IT. Rejected cards are logged
   as `REJECTED`, never opened, and remembered for the rest of the run, so a job found again by another search is not
   judged twice.
3. Jobs already saved in `jobs_one_big_table.csv` are skipped (`SKIPPED`), so re-running only adds new jobs.
4. For each accepted job, the scraper opens the job's own page and reads the data Wuzzuf embeds in it as JSON
   (exact dates, applicants, salary, skills, full text).
5. After **every search page**, the new rows are saved to `jobs_one_big_table.csv` (so Ctrl+C or a crash loses at most one
   page). When the run ends, one row is added to `wuzzuf_runs.csv`.

To avoid putting load on the site (and getting blocked):

- A random pause (`PAUSE_RANGE`, 2 to 4 seconds) after every page, and a longer break (20 to 40 seconds) every 40 requests.
- On a timeout, HTTP 429 or a 5xx error the scraper waits 10 s and retries, then waits 30 s and retries once more
  (if Wuzzuf sends a `Retry-After` header, that wait is used, up to 120 s). 403 and 404 are not retried.
- A page that looks like a captcha / "access denied" page counts as a failure.
- The run stops by itself when 3 search pages in a row fail, or when the first page of 2 searches in a row is empty
  (an empty page can be how a block looks). The run log shows `PARTIAL` in that case.
- A search is left early when 2 pages in a row add no new job.

## Data at a glance

- **Granularity:** one row per job posting. `link` is unique, and so is the job id inside it
  (`.../jobs/p/<job id>-<slug>`).
- **Encoding:** UTF-8 with a BOM (`utf-8-sig`), so Excel shows Arabic and special characters correctly.
- **List columns** (`badges`, `tags`, `location`, `job_categories`, `skills`, `work_types`, `responsibilities`,
  `requirements_list`) are stored as one text value with items separated by ` | `
  (for example `Full Time | On-site`).
- **Missing values** are empty cells. A job whose page could not be loaded has empty values in every
  "from the job page" column (see the `Source` column below), and is retried on the next run.
- **Whole-number columns** (`vacancies`, `applicants`, `min_exp`, `max_exp`, `salary_min`, `salary_max`) are
  integers, empty when unknown.
- **Language:** the site and the values are mostly English. Some titles and text are Arabic.

## Data dictionary: `jobs_one_big_table.csv`

`Source` tells you where the value comes from: **card** = the search results page, **page** = the job's own page,
**scraper** = added by the scraper itself.

Column order in the file:
`title, link, company, company_link, location, posted, logo, badges, exp_level, years_exp, tags, scraped_at,
run_id, search_query, posted_at, expires_at, vacancies, applicants, min_exp, max_exp, career_level, education_level,
salary_hidden, salary_min, salary_max, salary_currency, salary_period, job_categories, skills, work_types,
workplace, description, responsibilities, requirements, requirements_list`

### Identification

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `title` | text | card, then page | Job title. When the job page loads, the page's title replaces the card's. | `Junior Data Engineer` |
| `link` | text | card | URL of the job posting. Unique per row. | `https://wuzzuf.net/jobs/p/3rztmimsoeok-call-center-agent-b1-b2-english-etisalat-egypt-cairo-egypt` |

### Company

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `company` | text | card | Company name. | `Etisalat Egypt` |
| `company_link` | text | card | URL of the company's careers page on Wuzzuf. | `https://wuzzuf.net/jobs/careers/Etisalat-Misr-Egypt-4219` |
| `logo` | text | card | URL of the company logo image (90x90). Empty if the company has no logo. | `https://images.wuzzuf-data.net/files/company_logo/Etisalat-Misr-Egypt-4219-1656427377.png?height=90&width=90` |

### Location and work arrangement

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `location` | list | card, then page | Where the job is. **Format depends on the source:** from the job page it is `Country \| Region \| City` (most general first); if the page could not be loaded it is the card text, such as `Cairo, Egypt`. | `Egypt \| Cairo \| Maadi` |
| `badges` | list | card | The badges shown on the search card: job type and workplace together. Redundant with `work_types` + `workplace`. | `Full Time \| On-site` |
| `work_types` | list | page | Employment type(s), for example `Full Time`, `Shift Based`. | `Full Time` |
| `workplace` | text | page | Workplace arrangement: `On-site`, `Hybrid` or `Remote`. | `On-site` |
| `vacancies` | integer | page | Number of open positions in this posting. | `6` |
| `applicants` | integer | page | Number of people who had applied at the moment of scraping. It is never updated afterwards. | `2` |

### Dates

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `posted` | text | card | How long ago the job was posted, **relative to the moment of scraping** ("34 minutes ago"). Use `posted_at` for analysis. | `34 minutes ago` |
| `posted_at` | datetime | page | Exact publication date and time (`YYYY-MM-DDTHH:MM:SS`). The site gives no time zone. | `2026-11-05T02:47:07` |
| `expires_at` | datetime | page | When the posting expires. In the jobs we looked at it was always `posted_at` + 60 days, but this was not verified for every job. | `2027-01-04T02:47:07` |
| `scraped_at` | datetime | scraper | When the scraper saved the job, in the **local time of the computer that ran it** (Cairo time for this dataset). | `2026-11-07T05:39:40` |
| `run_id` | text | scraper | The run that collected the job. Joins to `wuzzuf_runs.csv` and to the job log. | `20261107-053938` |
| `search_query` | text | scraper | The keyword search that found the job (a job found by several searches keeps the first one). | `data engineer` |

### Experience and education

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `exp_level` | text | card | Career level as shown on the card. Same meaning as `career_level`. | `Entry Level` |
| `career_level` | text | page | Career level, for example `Entry Level`, `Experienced`, `Manager`. | `Entry Level` |
| `years_exp` | text | card | Years of experience as text. Same information as `min_exp` and `max_exp`. | `0 - 6 Yrs of Exp` |
| `min_exp` | integer | page | Minimum years of experience. If the site gives only a maximum ("up to 6 years"), the minimum is set to `0`. | `0` |
| `max_exp` | integer | page | Maximum years of experience. Empty when no maximum is given. | `6` |
| `education_level` | text | page | Required education level, when the employer states one. Wuzzuf returns the text `Not Specified` when it does not; treat it as missing. | `Bachelor's Degree` |

### Salary

Most postings hide the salary. On the site it appears as "Confidential".

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `salary_hidden` | boolean | page | `True` if the employer chose to hide the salary. | `False` |
| `salary_min` | integer | page | Lower end of the salary range. Empty when hidden or not given. | `10000` |
| `salary_max` | integer | page | Upper end of the salary range. | `15000` |
| `salary_currency` | text | page | Currency code. | `EGP` |
| `salary_period` | text | page | The period the salary covers. | `Per Month` |

### Categories and skills

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `tags` | list | card | Job category first, then a shortened list of skills. Redundant with `job_categories` + `skills`. | `Customer Service/Support \| Call Center \| English` |
| `job_categories` | list | page | Wuzzuf job categories of the posting. | `Customer Service/Support` |
| `skills` | list | page | Full list of skills and tools (more complete than the skills in `tags`). | `Call Center \| Customer Care \| English` |

### Text

| Column | Type | Source | Description | Example |
|---|---|---|---|---|
| `description` | text | page | Full job description. Paragraphs and bullets are separated by line breaks. | `Provide customer support to Etisalat UAE customers through calls.` (first line) |
| `responsibilities` | list | page | The bullet points of the description. Employers sometimes put benefits in the same list (for example "Net Salary up to 15K EGP"), so they show up here too. | `Respond to customer inquiries in a timely and professional manner.` |
| `requirements` | text | page | Full requirements text, with line breaks. Empty if the posting has no requirements section. | `Graduates only.` (first line) |
| `requirements_list` | list | page | The bullet points of the requirements. | `Graduates only. \| Maximum age: 32 years.` |

### Columns that duplicate each other

These exist because some values come from both the card and the job page. You can drop one of each pair
without losing information: `exp_level` (= `career_level`), `years_exp` (= `min_exp` + `max_exp`),
`badges` (= `work_types` + `workplace`), `tags` (= `job_categories` + `skills`), `posted` (= `posted_at`
at scraping time).

## Run log: `wuzzuf_runs.csv`

One row per run of the scraper. If the columns change between versions, the old file is renamed `wuzzuf_runs_old_<run_id>.csv` and a new one is started.

| Column | Meaning |
|---|---|
| `run_id` | Run identifier, built from the start time (`YYYYMMDD-HHMMSS`). |
| `status` | `SUCCESS` (finished, nothing failed), `PARTIAL` (finished or stopped early because pages failed to load or a block was suspected), `FAILED` (crashed, see `error`), `STOPPED` (interrupted by the user). |
| `started_at`, `finished_at`, `duration`, `duration_seconds` | When it ran and how long it took. |
| `searches`, `pages_per_search` | Number of keyword searches, and the page limit for each. |
| `pages_requested`, `pages_scraped` | Search pages asked for (searches x pages), and search pages actually read. |
| `stop_reason` | Why the search stopped (reached the page limit, a page was empty, a page failed to load). |
| `cards_seen` | Job cards read from search pages. |
| `jobs_added` | Jobs accepted by the filter and not saved before. |
| `jobs_retried` | Part of `jobs_added`: jobs saved earlier without their page data, tried again. |
| `jobs_rejected` | Cards rejected by the tech filter. |
| `already_saved` | Cards skipped because the job was already in the CSV. |
| `repeated_in_run` | Cards skipped because the same job appeared twice in this run. |
| `details_ok`, `details_failed` | Job pages loaded and read successfully, or not. |
| `requests`, `retries` | Number of HTTP requests (every attempt counts), and how many of them were retries. |
| `http_errors`, `blocked_pages` | Pages that failed after all retries, and how many of them looked like a block / captcha page. |
| `csv_rows_before`, `csv_rows_after`, `csv_saved` | Size of `jobs_one_big_table.csv` before and after the run, and whether it was written. |
| `error` | The error message when `status` is `FAILED`. |
| `get_details`, `filter_by_title`, `include_borderline`, `tech_categories`, `search_url`, `output_file` | The settings the run used. |

The CSV is saved after every search page, so on a `FAILED` or `STOPPED` run everything read up to the last finished
page is already in `jobs_one_big_table.csv`. If the CSV cannot be written at all (for example it is open in Excel), the jobs
are written to `jobs_backup_<run_id>.csv` instead and `csv_saved` is `False`.

## Job log: `wuzzuf_scraper.log`

Plain text, one event per line:

```
2026-11-07 05:39:40 | INFO    | 20261107-053938 | ADDED    | Junior Data Engineer | IT/Software Development | title keyword 'data engineer'
2026-11-07 05:39:40 | INFO    | 20261107-053938 | REJECTED | HR Specialist | Marketing/PR/Advertising | no tech keyword in title
```

Format: `time | level | run_id | message`. The main messages:

| Message | Meaning |
|---|---|
| `ADDED` | Job accepted. Shows the title, category and why it matched (a title keyword and/or the category). |
| `REJECTED` | Job rejected by the tech filter, with the reason. |
| `SKIPPED` | Job already saved earlier, or repeated in the same run. |
| `RETRY` | Job saved earlier without its page data, being collected again. |
| `'query' page N: ...` | Per page counts: cards, added, rejected, already saved. |
| `Saved N jobs ...` | The CSV was written (after every page). |
| `Categories seen ...` | Job categories found on the search pages, with counts. |
| `WARNING` / `ERROR` | HTTP errors (for example 403), failed requests, jobs without page data. |
| `Summary` and `Run ... took ...` | End-of-run totals and status. |

## Loading the data

```python
import pandas as pd

df = pd.read_csv(
    "jobs_one_big_table.csv",
    parse_dates=["posted_at", "expires_at", "scraped_at"],
    dtype={c: "Int64" for c in
           ["vacancies", "applicants", "min_exp", "max_exp", "salary_min", "salary_max"]},
)

# Turn the " | " separated columns back into Python lists
list_cols = ["badges", "tags", "location", "job_categories", "skills",
             "work_types", "responsibilities", "requirements_list"]
for c in list_cols:
    df[c] = df[c].fillna("").str.split(" | ", regex=False)

# Example: most requested skills
df["skills"].explode().value_counts().head(20)
```

## Known limitations

- **Scope:** besides software, data, infrastructure, security and QA roles, the keyword list also covers ERP / Odoo
  consultants, pre-sales engineers, product / technical project managers and graphic, motion and 3D designers.
  Plain "technical support" is not a keyword (most of those jobs are not IT); IT support is caught by "it support",
  "help desk", "application support" or the IT/Software Development category.
- **It is a keyword-based selection, not a perfect list of tech jobs.** A job is kept if its title contains a tech
  keyword (`tech_titles.py`) and/or its category is in the configured tech categories. Some tech jobs with unusual
  titles can be missed, and some non-tech jobs can get in (for example an analytics director in healthcare is kept,
  because the role is data work; in a test on 283 accepted jobs about 14% were not tech roles, before the exclude
  list was added). Wuzzuf's own category is not reliable either: some full stack developers are filed under
  Creative/Design and some DBAs under Installation/Maintenance. A later step classifies each title to a role and
  drops the non-tech ones. Jobs in any industry are kept.
- **It is a snapshot.** A job is saved once and never refreshed, so `applicants`, `vacancies` and the text are the
  values at the first scrape. Jobs that were later closed, filled or edited are not updated or removed.
- **Not a full copy of Wuzzuf.** Only the keywords in `SEARCH_QUERIES` and the pages requested (`pages_requested` in `wuzzuf_runs.csv`)
  were read, and only Egypt jobs.
- **A job reposted by an employer gets a new job id**, so it can appear as two rows.
- **`posted_at` and `expires_at` have no time zone.** `scraped_at` is the scraping computer's local time.
- **`location` has two formats** (see the data dictionary), depending on whether the job page loaded.
- **Splitting list columns on ` | `** can break an item that itself contains that text. This is rare.
- **The site can change.** The scraper depends on Wuzzuf's page structure, so a site update can make it return
  empty values or fail. The run log shows this as `PARTIAL` or `FAILED`.

## Running the scraper

```bash
pip install requests beautifulsoup4 pandas
python wuzzuf_final.py
```

Settings are in **`scraper_config.yaml`** (next to the script). Nothing is changed inside the `.py` files.
Use `python wuzzuf_final.py --config other.yaml` to run with another config file.

| Section | Meaning |
|---|---|
| `paths` | `data_dir` (where the job files go), `logs_dir`, and `settings_file` (the project's `settings.yaml`; when it exists, the job file names are read from it). Relative paths are relative to the config file. |
| `output` | File names, used only when `settings_file` is not found (testing outside the project). |
| `search.queries` | List of keywords, one Wuzzuf search each. Empty list = one plain search using `search_url`. |
| `search.query_url` | URL pattern of a keyword search. **Open one such URL in your browser once to confirm it returns Egypt results.** |
| `search.pages_per_search` | How many result pages to read **per search** (default 3). |
| `search.get_details` | `true` opens each job page (full data, slower). `false` saves card data only. |
| `filters` | `tech_categories`, `filter_by_title`, `include_borderline` (see "How the data was collected"). The keyword lists themselves are in `tech_titles.py`. |
| `politeness` | Waiting times, retries and the rules for giving up on a run. |
| `http.headers` | The request headers. |

### The three job files

Every run writes the same 35 columns to three places:

| File | Content | How it is written |
|---|---|---|
| `jobs_one_big_table.csv` | all jobs ever collected | appended (saved after every search page) |
| `jobs_latest.csv` | only the jobs found in this run | overwritten every run; header only if nothing new was found |
| `jobs/jobs_<run_id>.csv` | the same jobs as `jobs_latest.csv` | one new file per run; not created if nothing new was found |

The last two are written when the run ends (also on Ctrl+C or a crash). If a run is killed without a chance to finish,
the main file still has every job, and each row carries its `run_id`.

Close `jobs_one_big_table.csv` and `wuzzuf_runs.csv` in Excel before a run, because Windows will not let the scraper write
to an open file.

## Usage notes

- The data is public job-posting information. It has no personal data about applicants.
- Check Wuzzuf's terms of use before sharing or republishing the data, and keep the scraper's request rate low.
