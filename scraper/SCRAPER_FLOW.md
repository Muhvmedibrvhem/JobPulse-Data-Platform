# How the Wuzzuf Scraper Works (Flow Guide)

This guide explains, step by step, **how the scraper finds jobs, decides which ones to keep, avoids saving the same
job twice, and saves its work as it goes**. Read it if you want to understand the process or change it.

- For the **columns of the CSV** (what each field means), read `README.md`.
- For the **process** (how the data is collected), read this file.

Every step names the function in `wuzzuf_final.py` that does it, so you can find the code.

---

## 1. The whole flow on one page

```
START (python wuzzuf_final.py)
  |
  |-- 0. Load the jobs already saved in jobs_one_big_table.csv  ............ load_known_jobs()
  |
  |-- FOR EACH keyword in SEARCH_QUERIES (e.g. "backend developer")  build_searches()
  |     |
  |     |-- FOR EACH result page 0 .. PAGES-1
  |     |     |
  |     |     |-- 1. Download the search page ............................ get_html()
  |     |     |-- 2. Cut it into job cards (15 per page) ................. parse_card()
  |     |     |
  |     |     |-- FOR EACH card:
  |     |     |     a. Already saved in the CSV?      -> SKIPPED (already saved)
  |     |     |     b. Already seen in this run?      -> SKIPPED (repeated)
  |     |     |     c. Run the filters ................................... judge()
  |     |     |          rejected -> REJECTED (remembered, never opened)
  |     |     |          accepted -> put in this page's list (ADDED)
  |     |     |
  |     |     |-- 3. Open the page of each ACCEPTED job .................. parse_job_page()
  |     |     |-- 4. SAVE the CSV (old rows + new rows) .................. save_jobs()
  |     |     |-- 5. Stop this keyword early if 2 pages in a row had nothing new
  |     |     '-- 6. Pause 2-4 seconds
  |     '
  |-- Stop the whole run if Wuzzuf seems to block us
  '-- Write one row in wuzzuf_runs.csv and the summary in the log
```

Three ideas to keep in mind:

1. **Search by keyword**, not by "all jobs". Wuzzuf has many non-tech jobs, so we ask for tech roles directly.
2. **Judge the card first, open the job page only if the card passes.** Opening a page costs one request, so we
   never open jobs we are going to throw away.
3. **Save after every page.** If the run crashes or you press Ctrl+C, nothing already collected is lost, and the next
   run continues where this one stopped.

---

## 2. The files

| File | Role |
|---|---|
| `scraper_config.yaml` | All settings (keywords, pages, filters, waits, folders, file names). Read when the scraper starts. |
| `jobs_latest.csv`, `jobs/jobs_<run_id>.csv` | The jobs of the last run / of each run (written at the end of the run). |
| `wuzzuf_final.py` | The scraper. Search loop, filter decision, saving, retry, logs. **The script you run.** |
| `tech_titles.py` | The keyword lists used by the filter (which titles are tech, which words exclude a job). |
| `wuzzuf_job_page.py` | Reads the data inside ONE job page (dates, salary, skills, full text). |
| `jobs_one_big_table.csv` | The dataset (output). |
| `wuzzuf_runs.csv` | One row per run: how many jobs were added, rejected, failed, and why it stopped. |
| `wuzzuf_scraper.log` | One line per decision on every job, plus warnings and errors. |
| `README.md` | Data dictionary of the CSV. |

The three `.py` files must stay in the same folder.

---

## 3. Step by step

### Step 0. Start: settings, run id, previous data

When you start the script:

1. It creates a **run id** from the current time (for example `20261109-031753`). Every row it saves and every line
   it logs carries this id, so you can always tell which run collected a job.
2. It prints the settings it will use (`PAGES`, filters, keywords).
3. It reads `jobs_one_big_table.csv` if it exists, and builds the set called **`known`**: the ids of the jobs already saved.

> **What is a job id?** Every Wuzzuf job link looks like
> `https://wuzzuf.net/jobs/p/3rztmimsoeok-call-center-agent-etisalat-egypt-cairo-egypt`.
> The part right after `/jobs/p/` and before the first `-` (`3rztmimsoeok`) is the job's unique id.
> The function `job_id(link)` extracts it. **We compare ids, not titles**, because many different jobs have the same
> title ("Financial Analyst" appeared dozens of times, each one a different posting).

One detail about `known`: when `GET_DETAILS = True`, only rows **that have a description** count as known. A row that
was saved without a description (its job page failed to load) is not "known", so it is **retried** in the next run
(see Step 5).

### Step 1. Searching: one keyword at a time

Instead of reading all of Wuzzuf, we run one search per keyword in the list **`SEARCH_QUERIES`**:

```
"software engineer", "backend developer", "data engineer", "qa engineer", "graphic designer", ...
```

For each keyword the script builds this URL (`QUERY_URL`):

```
https://wuzzuf.net/search/jobs?a=hpb&q=<keyword>&filters[country][0]=Egypt&start=<page>
```

- `q=` is the keyword (what you type in Wuzzuf's search box).
- `filters[country][0]=Egypt` keeps the search inside Egypt.
- `start=` is the page number, **starting at 0**. Each page holds **15 job cards**.

It reads pages `0, 1, 2 ...` up to **`PAGES`** (default 3). So 3 pages per keyword means up to 45 cards per keyword.

**Why keywords and not the plain list?** A plain search of all Egyptian jobs was only about 3% tech (1 tech job in a
30-card test). A keyword search returns mostly relevant jobs.

**Wuzzuf's search is "loose".** Searching `data engineer` also returns jobs that match only *one* of the two words
(for example "Structural Engineer" or "Financial Analyst"). That is normal, and it is the reason we still need our own
filter (Step 3) after the search.

A search page that comes back with **no cards** means "no more results for this keyword", so the script moves to the
next keyword.

If `SEARCH_QUERIES` is empty, the script falls back to one plain search (`SEARCH_URL`).

### Step 2. Reading a card

Each search page is HTML. The script cuts it into job cards (`div.css-ghe2tq`) and `parse_card()` reads from each
card only what the search page shows:

`title, link, company, company_link, location, posted, logo, badges, exp_level, years_exp, tags`

- `tags` = the job's **category first**, then a short list of skills. The scraper takes the **first tag as the
  category** (for example `IT/Software Development`).

At this point we know very little about the job (no description, no salary, no exact dates). That is on purpose:
the card is only used to **decide** whether the job deserves a full download.

### Step 3. Deciding what to do with each card

For every card, the script goes through these checks **in this order**. The first one that applies wins.

| # | Question | If yes | Log line |
|---|---|---|---|
| a | Is this job id in `known` (saved in the CSV by an earlier run)? | Skip it | `SKIPPED \| already saved` |
| b | Is this job id in `seen` (already judged earlier **in this run**, accepted or rejected)? | Skip it | `SKIPPED \| repeated in this run` |
| c | Does the title have an **exclude word**? | Reject | `REJECTED \| title has an exclude word` |
| d | Is the category `IT/Software Development`? | Accept | `ADDED \| category ...` |
| e | Does the title contain a **tech keyword**? | Accept | `ADDED \| title keyword '...'` |
| f | None of the above | Reject | `REJECTED \| ...` |

Steps a and b are the **duplicate check**. Steps c to f are the **filter** (function `judge()`).

#### The duplicate check (a and b)

- **`known`** is built once at the start from the CSV. It answers: "did an earlier run already save this job?"
- **`seen`** starts as a copy of `known`, and every job we judge in this run is added to it, **whether it was accepted
  or rejected**. It answers: "did we already look at this job during this run?"

Why `seen` matters: the same job is often found by several keywords ("Backend Developer" shows up under `backend
developer`, `python developer` and `software engineer`). Without `seen` we would add it twice, or judge and log the same
rejected job again and again. With `seen`, each job is judged **once per run**.

A job that was **rejected** is only remembered for the current run. Next run it is judged again. That costs nothing:
the card is already on the search page we are downloading anyway, no extra request is made.

#### The filter (c to f)

**Layer 1: exclude words (checked first).** If the title contains any of these words, the job is rejected **even if
its category is IT**:

`recruiter, recruitment, talent acquisition, business developer, business development, real estate, property
developer, land developer, sales developer, product developer, curriculum developer, content developer, sales, account
manager, accountant, accounting, marketing, mechanical, structural, civil, electrical, pump, appliance, hvac,
technical office, cto assistant, animal` (the full list is `EXCLUDE_KEYWORDS` in `tech_titles.py`).

One exception: **pre-sales** is a technical role, so "Pre-Sales Engineer" is allowed while "Sales Engineer" is not.
(Before checking, the script turns "pre sales" into "presales", so the word `sales` does not match.)

**Layer 2: the category.** If the category is in `TECH_CATEGORIES` (default `IT/Software Development`), accept.

**Layer 3: the title keywords.** If the title contains a keyword from `tech_titles.py`, accept.

**Layers 2 and 3 work with OR**: either one is enough. We need both because Wuzzuf's category is not reliable:
some Full Stack Developers are filed under *Creative/Design/Art*, some DBAs under *Installation/Maintenance/Repair*,
and some non-tech jobs sit in *IT/Software Development*. The keyword catches the first kind, and the category catches
tech jobs whose title is unusual (for example "Senior Data Quality Engineer").

**How a title is matched against the keywords** (`tech_titles.py`):

- Case does not matter.
- Punctuation counts as a space, so `Front-End`, `front end` and `Frontend` all match the keyword `front end`.
- **Whole words only**: the keyword `it` matches "IT Support" but not "Audit" or "Credit".
- A trailing `s` is allowed (`developers`, `testers`).
- Arabic keywords are matched as plain text.

**Keyword groups** (all in `tech_titles.py`): software, data and AI, QA and testing, DevOps and infrastructure,
security, general IT (ERP, Odoo, SAP, architects, technical project managers, pre-sales), UI/UX, creative (graphic,
motion, 3D), and Arabic titles.
There is also a **borderline** list (business analyst, product manager, developer, support, telecom...). Borderline
keywords are noisier, and they count only when `INCLUDE_BORDERLINE = True` (the default).

**Examples**

| Job | Category | What happens |
|---|---|---|
| Financial Analyst | Accounting/Finance | No exclude word, category is not IT, no tech keyword -> **rejected** |
| Sales Executive | IT/Software Development | Exclude word `sales` -> **rejected** (even though the category is IT) |
| Senior QC Engineer | IT/Software Development | Category is IT -> **accepted** (no keyword needed) |
| Full Stack Developer | Creative/Design/Art | Keyword `full stack` -> **accepted** (category was wrong) |
| Pre-Sales Engineer | any | Not excluded, keyword `presales engineer` -> **accepted** |

**Known weakness:** the category alone can let in a job that is not ours (for example "Technical Manager" under IT).
We accept this on purpose: a wrong job that gets in is removed later when we classify titles to roles, but a right job
that is rejected can never come back.

### Step 4. Opening the job page (only for accepted jobs)

After a search page has been fully judged, the script opens **the page of each accepted job** (`parse_job_page()`).

Wuzzuf puts the whole job inside the page as a JSON block called `Wuzzuf.initialStoreState`. The script reads that JSON
(much more reliable than reading the visible HTML) and gets:

`exact posted_at and expires_at, vacancies, applicants, min_exp, max_exp, career_level, education_level, salary fields,
job_categories, skills, work_types, workplace, location (Country | Region | City), description, responsibilities,
requirements, requirements_list`

These values **replace** the matching card values (for example the title and the location).

Things to know:

- If the page cannot be read, the job keeps only its card data and is logged as `no details ... (it will be retried
  next run)`. Because it has no description, it is **not** in `known` next time, so the next run tries again.
- `responsibilities` and `requirements_list` only capture real HTML bullet points. When an employer types "•" as text,
  they come back empty. For analysis use the full text columns `description` and `requirements`.
- `skills` is often thin or noisy, so skills will also be extracted from the text later.
- Wuzzuf returns `Not Specified` for education when the employer gave none. Treat it as missing.

### Step 5. Saving: incremental loading

**This is what makes the loading incremental.** The CSV is written **after every search page** (`save_jobs()`), not at
the end of the run. Each save does this:

1. Take the rows already in `jobs_one_big_table.csv` (read once at the start).
2. Add all the jobs collected so far in this run.
3. If a job was saved before **without details** and has now been collected again, the new row **replaces** the old one
   (no duplicate).
4. Turn list columns into text (`a | b | c`) so they fit in a CSV cell.
5. Write everything to a temporary file (`jobs_one_big_table.csv.tmp`) and then rename it over the real file in one step.
   If the computer crashes in the middle of writing, the real CSV is never left half-written or empty.

What this gives us:

| Situation | What happens |
|---|---|
| Normal run | The CSV grows page after page. |
| You press Ctrl+C or the script crashes | At most the page being read is lost. Everything before it is saved. |
| You run the script again later | Saved jobs are in `known`, so they are skipped, and **only new jobs are added** (this is how the second run added only 74 jobs from 570 cards). |
| The CSV is open in Excel (Windows blocks writing) | The error is logged, the jobs stay in memory, and the next page tries to save again. At the end, if it never worked, the jobs go to `jobs_backup_<run_id>.csv`. |

**At the end of the run** (Step 5b) the scraper also writes the jobs collected in THIS run to `jobs_latest.csv`
(overwritten) and to `jobs/jobs_<run_id>.csv` (a new file). The incremental pipeline reads those per-run files.
All names and folders come from `scraper_config.yaml`.

### Step 6. Stopping early (saving requests)

- **End of results:** a page with no cards ends that keyword.
- **Saturated keyword:** if **2 pages in a row** add no new job (all repeated, rejected or already saved), the script
  leaves that keyword (`STOP_SEARCH_AFTER_NO_NEW_PAGES`). This makes later runs short.
- **Possible block:** see the next section.

### Step 7. Being polite and handling failures

All of this lives in `get_html()` and the run loop.

| Protection | How it works | Setting |
|---|---|---|
| Pause between pages | Random wait after every page | `PAUSE_RANGE = (2, 4)` seconds |
| Longer break | Every 40 requests, a wait of 20 to 40 s | `LONG_BREAK_EVERY`, `LONG_BREAK_RANGE` |
| Retry | On a timeout, HTTP 429 or any 5xx: wait 10 s, retry, wait 30 s, retry once more, then give up. 403 and 404 are **not** retried. | `RETRY_WAITS = (10, 30)` |
| Retry-After | If Wuzzuf sends a `Retry-After` header, we wait that long (maximum 120 s) | `MAX_RETRY_AFTER` |
| Captcha detection | A normal-looking page that says captcha / access denied counts as a failure | `BLOCK_WORDS` in the code |
| Abort: failed pages | 3 search pages fail in a row -> the run stops | `MAX_PAGE_FAILURES_IN_A_ROW = 3` |
| Abort: empty first pages | Page 0 of 2 searches in a row has no cards (an empty page can be how a block looks) -> the run stops | `MAX_EMPTY_FIRST_PAGES_IN_A_ROW = 2` |

When the run stops because of a failure or a suspected block, everything collected so far is already saved, and the run
log shows `PARTIAL` with the reason. Wait a while and run it again.

Failures when opening a **job page** do not stop the run. They are counted in `details_failed`, and the job is retried
next run.

### Step 8. The logs

**Job log (`wuzzuf_scraper.log`)**: one line per decision. Format: `time | level | run_id | message`.

```
ADDED    | Junior Data Engineer | IT/Software Development | category 'IT/Software Development', title keyword 'data engineer'
REJECTED | Financial Analyst | Accounting/Finance | category 'Accounting/Finance' not in TECH_CATEGORIES; no tech keyword in title
SKIPPED  | Backend Developer | repeated in this run
SKIPPED  | Software Engineer | already saved
RETRY    | QA Engineer | ... saved before without details, collecting it again
'backend developer' page 1: 15 cards | added 7 | rejected 8 | already saved 0
Saved 120 jobs to jobs_one_big_table.csv (30 added this run so far)
```

**Run log (`wuzzuf_runs.csv`)**: one row per run, written at the end even if the run failed. It includes the status
(`SUCCESS`, `PARTIAL`, `FAILED`, `STOPPED`), times, number of searches and pages, cards seen, jobs added, rejected,
already saved, repeated, details ok or failed, requests, retries, errors, the CSV size before and after, why it
stopped, and the settings used.

---

## 4. One job's journey (example)

The scraper is running the keyword `qa engineer`, page 0, and meets the card **"Senior QC Engineer"**
(category `IT/Software Development`).

1. `job_id` extracts `oyqdii6t4cdt` from its link.
2. It is not in `known` (never saved) and not in `seen` (not met in this run).
3. No exclude word in the title.
4. The category is `IT/Software Development` -> **accepted**. The log says `ADDED`.
5. It is added to `seen` and to this page's list of accepted jobs.
6. After all 15 cards are judged, the script opens this job's own page, reads the JSON, and fills in the description,
   skills, dates and the rest.
7. `save_jobs()` writes it to `jobs_one_big_table.csv` with `search_query = qa engineer` and the current `run_id`.
8. Later, the keyword `software engineer` finds the same job. Its id is in `seen`, so it is skipped as `repeated`.
9. Next week's run finds it again. Its id is in `known`, so it is skipped as `already saved`.

## 5. Real numbers from the first two runs

| | Run 1 | Run 2 |
|---|---|---|
| Duration | 25 min | 9.5 min |
| Cards seen | 870 | 570 |
| Added (new) | 283 | 74 |
| Already saved | 0 | 364 |
| Rejected | 320 | 110 |
| Repeated in the run | 267 | 22 |
| Details failed / HTTP errors | 0 / 0 | 0 / 0 |

Run 2 is shorter because most cards were already saved and keywords with nothing new were left after 2 pages.
(In run 1 the rejected counter counted the same job again every time another keyword found it. Since then rejected jobs
are added to `seen`, so they are counted once.)

## 6. How do I...?

| I want to | Do this |
|---|---|
| Add a role to search for | Add the keyword to `SEARCH_QUERIES` in `wuzzuf_final.py` |
| Read more or fewer pages | Change `PAGES` |
| Accept a new kind of title | Add the word to a list in `tech_titles.py` (lowercase, plain spaces) |
| Stop a kind of job from coming in | Add the word to `EXCLUDE_KEYWORDS` in `tech_titles.py` |
| Use only the title filter (ignore category) | Set `TECH_CATEGORIES = set()` |
| Make it slower and safer | Increase `PAUSE_RANGE` or reduce `PAGES` |
| See why a job was accepted or rejected | Search its title in `wuzzuf_scraper.log` |
| See how a run went | Read the last row of `wuzzuf_runs.csv` |
| Collect only new jobs | Just run it again. Saved jobs are skipped automatically |
| Start again from zero | Move `jobs_one_big_table.csv` somewhere else and run |
| Skip opening job pages (faster, card data only) | `GET_DETAILS = False` |

## 7. Limits and open points

- **Snapshot:** a saved job is never refreshed. `applicants` and the text are the values at the first scrape.
- **Rejected jobs are not stored.** They are only in the log. If the filter changes, old rejected jobs are judged again
  in the next run, but jobs already **saved** are not re-filtered. Wrong jobs saved earlier are removed later, in the
  classification step.
- **Not the whole of Wuzzuf:** only the keywords in `SEARCH_QUERIES` and the pages we read.
- **The `a=hpb&q=` search URL** is the one Wuzzuf's own search box uses. It was checked in the browser and works,
  but Wuzzuf can change it, and the card layout (`div.css-ghe2tq`) too. If a run suddenly finds no cards, the site
  probably changed.
- Whole-number columns are written as `449`, not `449.0` (fixed). Old rows are cleaned the first time the main file is saved.
- **A reposted job gets a new id**, so it can appear twice.
- `posted_at` has no time zone. `scraped_at` is the local time of the computer that ran the scraper, and it is set when
  the card is read, so all jobs from the same page share the same value.
