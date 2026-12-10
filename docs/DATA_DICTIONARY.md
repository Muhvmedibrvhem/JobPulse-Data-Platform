# JobPulse Data Dictionary

**Scope:** the Data Warehouse (`jobpulse_dwh`, schema `dwh`) and the analytics marts (schema `mart`).
**Audience:** analysts, BI developers and anyone who opens the data for the first time. No knowledge of the pipeline is required.
**Row counts and example values** were taken from a real build of the project (480 job ads, 54 programs from 16 universities).

---

## 1. What is in this database?

JobPulse puts two things side by side:

- **The market** - tech job ads scraped from Wuzzuf (Egypt): what roles exist and which skills they ask for.
- **The universities** - computer-science curricula of Egyptian faculties: which courses exist and which skills they teach.

Both sides are tagged with the **same skill list** (`dim_skill`), so we can answer: *"Which skills does the market want that this program does not teach?"*

```
 Wuzzuf jobs ──► fact_job_post ──► fact_job_skill ──┐
                                                    ├──► fact_skill_gap ──► mart_skill_gap
 Curricula  ──► fact_program_course ─► fact_course_skill ┘         ▲
                                                    fact_program_role ──► mart_program_role_fit
```

| If you want to know… | Read this table |
|---|---|
| What jobs exist, where, what they pay | `mart.mart_job_postings` |
| How big is each role, how competitive | `mart.mart_role_demand` |
| Which skills a role needs | `mart.mart_skill_demand` |
| What courses a program has | `mart.mart_course_catalog` |
| Which skills a program teaches | `mart.mart_program_skill_coverage` |
| Which roles a program prepares for | `mart.mart_program_role_fit` |
| **What is missing in a program for a role** | `mart.mart_skill_gap` |
| Compare programs / universities in one line | `mart.mart_program_summary` |

> Use the `mart` views by default. Go to `dwh` only if you need a column that no mart exposes.

## 2. Read this first (conventions)

### 2.1 Layers
| Schema | Content | Who uses it |
|---|---|---|
| `dwh` | Star schema: 14 dimensions (`dim_*`) and 6 facts (`fact_*`), foreign keys enforced | Engineers, advanced analysts |
| `mart` | 8 flat views built from `dwh` by dbt | Analysts, Power BI |

### 2.2 Keys
- Columns ending in `_key` are **keys**. A `_key` in a fact points to the dimension with the same name (`fact_job_post.role_key` → `dim_role.role_key`). Keys carry no meaning except `date_key` (`YYYYMMDD`).
- Some keys are **stable ids**, not auto-numbers: `skill_key` (1-286), `role_key` (1-41), `program_key` (1-54).

### 2.3 The `-1` / `Unknown` row
Every dimension has a row with key **-1** and the text `Unknown` (other text columns hold `Not stated`; numbers and dates are NULL). A fact row whose value is missing or not recognised points to `-1` instead of being dropped or left NULL. So **joins never lose rows**, but you should exclude `-1` when you count things (`where role_key <> -1`). Marts already do this where it matters.

### 2.4 Missing values: `Not stated`, `Unknown` and NULL
| You see | Meaning |
|---|---|
| `Not stated` | **Text** column where the source gave no value (e.g. an ad without education level, a course without description). The pipeline writes it in the STG layer, so the DWH has **no NULL in any text column**. |
| `Unknown` / key `-1` | A dimension member standing for "could not be resolved" (see 2.3). |
| `NULL` | A **number, date or true/false** with no value (salary, min/max years, lecture hours, semester). It stays NULL on purpose: a 0 or -1 would spoil sums and averages. Aggregations ignore it. |

Tip: to count "known" values of a text column use `where col <> 'Not stated'`; for numbers use `where col is not null`.

### 2.5 Real vs synthetic curricula
Only some universities published a usable study plan. The rest were **synthetic** (generated to complete the picture). Every program-related table carries `data_origin` (`real` / `synthetic`). **Filter on `data_origin = 'real'` before drawing conclusions about a specific university.**

### 2.6 Snapshots
`fact_skill_gap` / `mart_skill_gap` keep one **snapshot** per scraping day. Always filter `is_latest_snapshot = TRUE` (or take `max(snapshot_date_key)`), otherwise every number is repeated once per snapshot.

### 2.7 Confidence scores (`match_strength`)
A skill is detected in text by matching names and aliases, so every link has a confidence:

| Where | Value | Meaning |
|---|---|---|
| Job → skill | 1.00 / 0.80 / 0.60 | In title or listed skills / in description or requirements / weak phrase |
| Course → skill | 0.30 – 1.00 | In course name (high) / in description (lower) × trust of the description (source 1.0, borrowed 0.85, generated 0.5) |

### 2.8 Role classification
Each job is put in a **role** by keywords in its title (`dim_role.title_keywords`). Jobs that match nothing get `role_key = -1` and are excluded from role analysis.

---

## 3. Entity relationships

```mermaid
erDiagram
  fact_job_post }o--|| dim_job : job_key
  fact_job_post }o--|| dim_role : role_key
  fact_job_post }o--|| dim_company : company_key
  fact_job_post }o--|| dim_location : location_key
  fact_job_post }o--|| dim_salary_terms : salary_key
  fact_job_post }o--|| dim_work : work_key
  fact_job_post }o--|| dim_applicant_level : applicant_key
  fact_job_post }o--|| dim_date : "posted / expired / scraped"
  fact_job_skill }o--|| dim_job : job_key
  fact_job_skill }o--|| dim_skill : skill_key
  fact_program_course }o--|| dim_program : program_key
  fact_program_course }o--|| dim_course : course_key
  fact_program_course }o--|| dim_university : university_key
  fact_program_course }o--|| dim_faculty : faculty_key
  fact_program_course }o--|| dim_term : term_key
  fact_course_skill }o--|| dim_course : course_key
  fact_course_skill }o--|| dim_skill : skill_key
  fact_program_role }o--|| dim_program : program_key
  fact_program_role }o--|| dim_role : role_key
  fact_skill_gap }o--|| dim_program : program_key
  fact_skill_gap }o--|| dim_role : role_key
  fact_skill_gap }o--|| dim_skill : skill_key
  fact_skill_gap }o--|| dim_date : snapshot_date_key
```

---


## 4. Dimension tables (`dwh.dim_*`)

Dimensions describe *things* (a job, a skill, a program). Every dimension has an `Unknown` row with key `-1` (see §2.3).

### `dwh.dim_job`

**What it is.** Descriptive text of every scraped job ad (title, link, description, requirements). Facts reference it through `job_key`.

- **One row =** One row per job ad (the Wuzzuf link is unique).
- **Rows in the current build:** 481
- **Connects to:** `fact_job_post.job_key`, `fact_job_skill.job_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `job_key` | INT | no | Surrogate key (auto-number) used by the fact tables. Not meaningful by itself. | `1`, `2`, `3` |
| 2 | `job_id` | TEXT | yes | Job id taken from the source file / scraper. Natural identifier of the ad. | `00cob2bnyonw`, `0focmgueqte2`, `0ojn1s2tb70m` |
| 3 | `title` | TEXT | yes | Job title exactly as the employer wrote it. | `Graphic Designer`, `IT Specialist`, `Senior Graphic Designer` |
| 4 | `link` | TEXT | yes | URL of the ad on Wuzzuf. Unique: this is how the pipeline recognises a job it has already loaded. | `https://wuzzuf.net/internship/53keolsn…`, `https://wuzzuf.net/internship/9yk0lalx…`, `https://wuzzuf.net/internship/b44kmpji…` |
| 5 | `job_categories` | TEXT | yes | Wuzzuf categories of the ad, separated by ` | `. | `IT/Software Development`, `IT/Software Development \| Engineering…`, `Creative/Design/Art \| Marketing/PR/Ad…` |
| 6 | `skills` | TEXT | yes | Skills the employer *listed* on the ad, separated by ` | `. This is raw text; the cleaned and matched skills are in `fact_job_skill`. | `Computer Science \| Information Techno…`, `Adobe illustrator \| Adobe Photoshop \…`, `Adobe illustrator \| Adobe Photoshop \…` |
| 7 | `description` | TEXT | yes | Free-text job description. | `Key Responsibilities: Provided the fir…`, `About TEDs The Egyptian Developers (TE…`, `About e& CX Solutions: It’s one of Eti…` |
| 8 | `responsibilities` | TEXT | yes | Free-text responsibilities section. `Not stated` when the ad has none. | `Long-term career stability with a comp…`, `Own and deliver solutions within the s…`, `Position Overview \| We are seeking a …` |
| 9 | `requirements` | TEXT | yes | Free-text requirements section. `Not stated` when the ad has none. | `Education: Bachelor’s degree in Comput…`, `Bachelor’s degree preferably in design…`, `Bsc. in Computer Science or related ar…` |

**Try it**
```sql
select title, link from dwh.dim_job where title ilike '%data engineer%';
```

---

### `dwh.dim_company`

**What it is.** The employers that posted jobs.

- **One row =** One row per distinct company (name + link + logo).
- **Rows in the current build:** 264
- **Connects to:** `fact_job_post.company_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `company_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `company` | TEXT | yes | Company name as shown on Wuzzuf. | `3 Technology`, `3D Diagnostix`, `3m for trading and contracting` |
| 3 | `company_link` | TEXT | yes | URL of the company page on Wuzzuf. `Not stated` if the company has no page. | `https://wuzzuf.net/jobs/careers/--8630…`, `https://wuzzuf.net/jobs/careers/-10333…`, `https://wuzzuf.net/jobs/careers/-11094…` |
| 4 | `logo` | TEXT | yes | URL of the company logo image. `Not stated` if none. | `https://images.wuzzuf-data.net/files/c…`, `https://images.wuzzuf-data.net/files/c…`, `https://images.wuzzuf-data.net/files/c…` |

**Try it**
```sql
select c.company, count(*) jobs from dwh.fact_job_post f join dwh.dim_company c using(company_key) group by 1 order by 2 desc limit 10;
```

---

### `dwh.dim_location`

**What it is.** Where a job is located (Egypt only).

- **One row =** One row per distinct location string.
- **Rows in the current build:** 50
- **Connects to:** `fact_job_post.location_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `location_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `full_location` | TEXT | yes | Location as scraped, e.g. `Egypt | Cairo | Maadi` (country | region | city). Unique. | `Egypt \| Alexandria`, `Egypt \| Alexandria \| Alibrahimiyyah`, `Egypt \| Alexandria \| Ameria` |
| 3 | `country` | TEXT | yes | Country (always Egypt for real rows). | `Egypt` |
| 4 | `city` | TEXT | yes | City / district. When the source gives only two parts (e.g. `Egypt | Cairo`), the second part is stored as both city and region. | `10th of Ramadan City`, `6th of October`, `Abdeen` |
| 5 | `region` | TEXT | yes | Governorate / region, e.g. Cairo, Giza, Alexandria. | `Cairo`, `Giza`, `Alexandria` |

**Try it**
```sql
select region, count(*) jobs from dwh.fact_job_post f join dwh.dim_location l using(location_key) group by 1 order by 2 desc;
```

---

### `dwh.dim_applicant_level`

**What it is.** The candidate profile a job asks for: education and experience level.

- **One row =** One row per distinct combination of education level, experience level and experience band.
- **Rows in the current build:** 113
- **Connects to:** `fact_job_post.applicant_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `applicant_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `education_level` | TEXT | yes | Minimum education requested (e.g. Bachelor's Degree). `Not stated` = the ad does not say. | `Bachelor's Degree`, `High School (or equivalent)`, `MBA` |
| 3 | `exp_level` | TEXT | yes | Seniority label: Student, Entry Level, Experienced, Manager, Senior Management (= Wuzzuf career level; falls back to experience level). | `Experienced`, `Entry Level`, `Manager` |
| 4 | `experience_band` | TEXT | yes | Years of experience as text, built from min/max years: `0 - 2`, `3 - 5`, `5+`, `Up to 3`. `Not stated` when no years are given. For maths use `fact_job_post.min_exp` / `max_exp`. | `0 - 1`, `1 - 3`, `5 - 10` |

**Try it**
```sql
select exp_level, count(*) from dwh.fact_job_post f join dwh.dim_applicant_level using(applicant_key) group by 1 order by 2 desc;
```

---

### `dwh.dim_salary_terms`

**What it is.** Whether a salary is shown and in which currency / period. The amounts themselves are in `fact_job_post`.

- **One row =** One row per distinct (salary_hidden, currency, period).
- **Rows in the current build:** 9
- **Connects to:** `fact_job_post.salary_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `salary_key` | INT | no | Surrogate key. Most jobs point to the 'hidden salary' row. | `1`, `2`, `3` |
| 2 | `salary_hidden` | BOOLEAN | yes | TRUE = the employer did not publish a salary. FALSE = a salary range is published. | FALSE, TRUE |
| 3 | `salary_currency` | TEXT | yes | ISO-style upper-case code: EGP, USD, EUR, CAD, SAR. `Not stated` when salary is hidden. | `EGP`, `USD`, `CAD` |
| 4 | `salary_period` | TEXT | yes | Lower-case period the amount refers to: `per month`, `per day`, `per hour`. `Not stated` when salary is hidden. | `per month`, `per day`, `per hour` |

**Try it**
```sql
select salary_currency, salary_period, count(*) from dwh.fact_job_post f join dwh.dim_salary_terms using(salary_key) where not salary_hidden group by 1,2;
```

---

### `dwh.dim_work`

**What it is.** Employment type and workplace mode of a job.

- **One row =** One row per distinct (work_types, workplace).
- **Rows in the current build:** 18
- **Connects to:** `fact_job_post.work_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `work_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `work_types` | TEXT | yes | One or more employment types separated by ` | `: Full Time, Part Time, Internship, Freelance Project. | `Freelance Project`, `Full Time`, `Full Time \| Part Time` |
| 3 | `workplace` | TEXT | yes | On-site, Hybrid or Remote. | `Remote`, `Hybrid`, `On-site` |

**Try it**
```sql
select workplace, count(*) from dwh.fact_job_post f join dwh.dim_work using(work_key) group by 1;
```

---

### `dwh.dim_university`

**What it is.** The universities whose curricula are loaded.

- **One row =** One row per university.
- **Rows in the current build:** 17
- **Connects to:** `fact_program_course.university_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `university_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `university` | TEXT | yes | University name. | `Ain Shams University`, `Alexandria University`, `Assiut University` |
| 3 | `data_origin` | TEXT | yes | `real` = curriculum collected from the university's published plan. `synthetic` = generated curriculum used to extend coverage. **Always keep this in mind before drawing conclusions about a specific university.** | `synthetic`, `real` |

**Try it**
```sql
select university, data_origin from dwh.dim_university where university_key > 0 order by 2,1;
```

---

### `dwh.dim_faculty`

**What it is.** Faculty (college) that gives the programs, with its degree level.

- **One row =** One row per faculty name.
- **Rows in the current build:** 4
- **Connects to:** `fact_program_course.faculty_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `faculty_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `faculty` | TEXT | yes | Faculty name, e.g. Faculty of Computers and Information. | `Faculty of Computer and Information Sc…`, `Faculty of Computers and Informatics`, `Faculty of Computers and Information` |
| 3 | `degree_level` | TEXT | yes | Degree awarded (Bachelor). | `Bachelor` |
| 4 | `duration_years` | SMALLINT | yes | Length of the study in years (4). | `4` |

**Try it**
```sql
select * from dwh.dim_faculty;
```

---

### `dwh.dim_program`

**What it is.** Academic programs (majors) such as Computer Science or Information Systems, per university.

- **One row =** One row per program of a university (54 programs).
- **Rows in the current build:** 55
- **Connects to:** `fact_program_course.program_key`, `fact_program_role.program_key`, `fact_skill_gap.program_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_key` | INT | no | Program id from the program list (1-54); stable across reloads. | `1`, `2`, `3` |
| 2 | `program_code` | TEXT | yes | Short code: CS, IS, IT, AI, SE, SCO, CSY. | `CS`, `IS`, `IT` |
| 3 | `program_name` | TEXT | yes | Full program name. | `Computer Science`, `Information Systems`, `Information Technology` |
| 4 | `program_total_credit_hours` | INT | yes | Credit hours needed to graduate. NULL if the source does not state it (a number stays NULL). | `140`, `137`, `143` |
| 5 | `program_total_credit_source` | TEXT | yes | Where the number came from: `source document`, `synthetic (compulsory credits + required elective credits)` or `not stated in source`. | `synthetic (compulsory credits + requir…`, `source document`, `not stated in source` |
| 6 | `program_compulsory_credits_computed` | INT | yes | Sum of credit hours of the compulsory courses, computed by the pipeline. | `113`, `110`, `116` |

**Try it**
```sql
select program_key, program_code, program_name from dwh.dim_program where program_key > 0;
```

---

### `dwh.dim_course`

**What it is.** Course catalogue: what each course is called and what it covers.

- **One row =** One row per distinct (course code, name, description). The same course can be taught in many programs (see `fact_program_course`).
- **Rows in the current build:** 1,659
- **Connects to:** `fact_program_course.course_key`, `fact_course_skill.course_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `course_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `course_code` | TEXT | yes | Upper-case code without spaces, e.g. `CS101`. | `CS101`, `CS201`, `CS301` |
| 3 | `course_name` | TEXT | yes | Official course title. | `Embedded Systems`, `Cloud Computing`, `Computer Graphics` |
| 4 | `course_description` | TEXT | yes | Catalogue description used for skill matching. `Not stated` when the source has none. | `Advanced topics selected by the depart…`, `Current and emerging topics chosen by …`, `Supervised practical training in a com…` |
| 5 | `description_source` | TEXT | yes | Where the description came from: `source document` (real plan), `synthetic`, `borrowed from same-named course: <University> <code>`, or `generated from course title (typical content; not from source document)`. Controls how much its skill matches are trusted (1.0 / 0.85 / 0.5). | `synthetic: generated typical content (…`, `synthetic: generated typical content m…`, `source document` |
| 6 | `prerequisite_code` | TEXT | yes | Code of the prerequisite course. `Not stated` = none given. | `CS303`, `CS104`, `CS205` |
| 7 | `code_prefix` | TEXT | yes | Letters of the code (CS, IS, MATH...), a quick way to group courses by department. | `CS`, `IT`, `IS` |

**Try it**
```sql
select course_code, course_name from dwh.dim_course where course_name ilike '%database%';
```

---

### `dwh.dim_term`

**What it is.** Study term inside the curriculum (year and semester).

- **One row =** One row per (year_level, semester).
- **Rows in the current build:** 18
- **Connects to:** `fact_program_course.term_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `term_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `year_level` | SMALLINT | yes | Study year 1-4. | `3`, `1`, `2` |
| 3 | `semester` | SMALLINT | yes | Semester number 1-8 counted over the whole degree (7 = first semester of year 4). NULL when the plan only gives the year. | `3`, `4`, `5` |

**Try it**
```sql
select * from dwh.dim_term order by year_level, semester;
```

---

### `dwh.dim_skill`

**What it is.** The controlled skill vocabulary (286 skills). Both jobs and courses are matched against it, so jobs and courses speak the same language.

- **One row =** One row per skill.
- **Rows in the current build:** 287
- **Connects to:** `fact_job_skill.skill_key`, `fact_course_skill.skill_key`, `fact_skill_gap.skill_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `skill_key` | INT | no | Skill id from the bridge file (1-286); stable across reloads. | `1`, `2`, `3` |
| 2 | `skill_name` | TEXT | yes | Canonical name, e.g. `Python`, `SQL`, `Communication`. | `.NET / ASP.NET`, `3D Modeling & Animation Tools`, `A/B Testing & Experimentation` |
| 3 | `skill_level` | TEXT | yes | `concept` (an idea, e.g. Machine Learning), `tool` (a product / language, e.g. Docker) or `soft` (soft skill). | `tool`, `concept`, `soft` |
| 4 | `skill_type` | TEXT | yes | Finer type: programming language, framework, database, library, cloud, certification, soft skill, concept, tool... | `concept`, `tool`, `programming language` |
| 5 | `domain` | TEXT | yes | Subject area, e.g. data, web, security. Soft skills have domain `soft`. | `data`, `web`, `business` |
| 6 | `parent_skill_name` | TEXT | yes | Broader skill this one belongs to (e.g. `Pandas` -> `Python`). `Not stated` = top level (no parent). | `Web Development`, `ERP / Enterprise Systems`, `Database Management Systems` |
| 7 | `aliases` | TEXT | yes | Other spellings / phrases that count as this skill, separated by `;`. Used by the matcher. | `.net;.net core;ado.net;asp.net;asp.net…`, `2d graphics;3d graphics;3d rendering;c…`, `3d animation;3d modelling;c4d;keyshot;…` |
| 8 | `weak_aliases` | TEXT | yes | Ambiguous phrases that only give a weak (0.6) match. `Not stated` = none. | `pattern recognition`, `access control;authentication;privacy;…`, `accessibility` |
| 9 | `external_id` | TEXT | yes | Reserved for an external taxonomy id (currently always `Not stated`). | — |

**Try it**
```sql
select skill_name, skill_level, domain from dwh.dim_skill where parent_skill_name = 'Web Development';
```

---

### `dwh.dim_role`

**What it is.** The 41 job roles used to group job ads (e.g. Data Engineer, Backend Developer).

- **One row =** One row per role.
- **Rows in the current build:** 42
- **Connects to:** `fact_job_post.role_key`, `fact_program_role.role_key`, `fact_skill_gap.role_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `role_key` | INT | no | Role id (1-41); stable across reloads. | `1`, `2`, `3` |
| 2 | `role_name` | TEXT | yes | Role name. | `AI Researcher / Research Scientist`, `Automation / RPA Developer`, `Backend Developer` |
| 3 | `title_keywords` | TEXT | yes | Words in a job title that put the job into this role, separated by `;`. | `.net developer;api developer;back end;…`, `3d artist;3d designer;animator;brand d…`, `account executive;account manager;busi…` |
| 4 | `domain` | TEXT | yes | Family of the role: software, data, ai, security, infrastructure, systems, business, management, design... | `software`, `business`, `data` |

**Try it**
```sql
select role_key, role_name, domain from dwh.dim_role where role_key > 0 order by domain;
```

---

### `dwh.dim_date`

**What it is.** Calendar table for posted, expiry, scrape and snapshot dates.

- **One row =** One row per calendar day that appears in the data.
- **Rows in the current build:** 142
- **Connects to:** `fact_job_post.posted_date_key`, `expired_date_key`, `scraped_date_key`; `fact_skill_gap.snapshot_date_key`


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `date_key` | INT | no | Date written as the number YYYYMMDD, e.g. `20261204`. Readable without a join. | `20260912`, `20260913`, `20260914` |
| 2 | `full_date` | DATE | yes | The same date as a real `date`. | `2026-09-12`, `2026-09-13`, `2026-09-14` |
| 3 | `year` | SMALLINT | yes | Year. | `2026`, `2027` |
| 4 | `month` | SMALLINT | yes | Month 1-12. | `1`, `12`, `10` |
| 5 | `day` | SMALLINT | yes | Day of month. | `1`, `12`, `13` |

**Try it**
```sql
select full_date, count(*) from dwh.fact_job_post f join dwh.dim_date d on d.date_key = f.posted_date_key group by 1 order by 1;
```

---


## 5. Fact tables (`dwh.fact_*`)

Facts hold *measurements and relationships* and point to dimensions by key.

### `dwh.fact_job_post`

**What it is.** The job-posting fact table: every job ad with its numbers (vacancies, applicants, salary, experience) and keys to all descriptions.

- **One row =** One row per job ad.
- **Rows in the current build:** 480
- **Connects to:** dim_job, dim_role, dim_company, dim_location, dim_salary_terms, dim_work, dim_applicant_level, dim_date (x3)


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `job_post_id` | INT | no | Surrogate key of the row. | `1`, `2`, `3` |
| 2 | `job_key` | INT | no | -> dim_job. Unique: one row per ad. | `1`, `2`, `3` |
| 3 | `role_key` | INT | no | -> dim_role. `-1` = the title did not match any role. | `20`, `28`, `4` |
| 4 | `company_key` | INT | no | -> dim_company. | `42`, `239`, `71` |
| 5 | `location_key` | INT | no | -> dim_location. | `10`, `23`, `19` |
| 6 | `salary_key` | INT | no | -> dim_salary_terms. | `8`, `3`, `7` |
| 7 | `work_key` | INT | no | -> dim_work. | `5`, `4`, `6` |
| 8 | `applicant_key` | INT | no | -> dim_applicant_level. | `34`, `36`, `91` |
| 9 | `posted_date_key` | INT | no | -> dim_date: day the employer posted the ad. | `20261026`, `20261005`, `20261110` |
| 10 | `expired_date_key` | INT | no | -> dim_date: day the ad expires. | `20261225`, `20261204`, `20270109` |
| 11 | `scraped_date_key` | INT | no | -> dim_date: day *our pipeline* collected the ad. Drives the incremental load and the gap snapshot. | `20261111`, `20261118`, `20261124` |
| 12 | `vacancies` | INT | yes | Number of open positions in the ad. | `1`, `2`, `3` |
| 13 | `applicants` | INT | yes | Number of people who applied when the ad was scraped. | `15`, `42`, `123` |
| 14 | `min_exp` | INT | yes | Minimum years of experience. NULL = not stated. | `3`, `2`, `1` |
| 15 | `max_exp` | INT | yes | Maximum years of experience. NULL = open-ended or not stated. | `7`, `5`, `3` |
| 16 | `salary_min` | INT | yes | Lower end of the published salary, in the currency / period of `salary_key`. NULL when hidden (most jobs). | `15000`, `10000`, `30000` |
| 17 | `salary_max` | INT | yes | Upper end of the published salary. NULL when hidden. | `15000`, `35000`, `10000` |

**Try it**
```sql
select r.role_name, count(*) jobs, round(avg(applicants)) avg_applicants from dwh.fact_job_post f join dwh.dim_role r using(role_key) group by 1 order by 2 desc;
```

---

### `dwh.fact_job_skill`

**What it is.** Which skills each job ad asks for, and how sure we are.

- **One row =** One row per (job, skill).
- **Rows in the current build:** 6,237
- **Connects to:** dim_job, dim_skill


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `job_skill_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `job_key` | INT | no | -> dim_job. | `165`, `376`, `402` |
| 3 | `skill_key` | INT | no | -> dim_skill. | `150`, `120`, `147` |
| 4 | `match_strength` | NUMERIC(3,2) | no | Confidence that the job really asks for the skill: `1.00` = in the title or in the skills list the employer wrote; `0.80` = found in requirements / description; `0.60` = weak (ambiguous) phrase. Matches below 0.50 are discarded. | `0.8`, `1.0`, `0.6` |

**Try it**
```sql
select s.skill_name, count(*) jobs from dwh.fact_job_skill js join dwh.dim_skill s using(skill_key) where match_strength >= 0.8 group by 1 order by 2 desc limit 15;
```

---

### `dwh.fact_program_course`

**What it is.** The curriculum: which course is taught in which program, term and year, with its type and hours.

- **One row =** One row per course placement in a program's plan.
- **Rows in the current build:** 3,041
- **Connects to:** dim_university, dim_faculty, dim_term, dim_program, dim_course


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_course_id` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `university_key` | INT | no | -> dim_university. | `15`, `5`, `8` |
| 3 | `faculty_key` | INT | no | -> dim_faculty. | `3`, `2`, `1` |
| 4 | `term_key` | INT | no | -> dim_term. | `16`, `12`, `3` |
| 5 | `program_key` | INT | no | -> dim_program. | `10`, `9`, `11` |
| 6 | `course_key` | INT | no | -> dim_course. | `1523`, `1506`, `1526` |
| 7 | `curriculum_year` | INT | yes | Year of the study plan (bylaw), e.g. 2023. | `2023`, `2024`, `2022` |
| 8 | `course_type` | VARCHAR(20) | yes | `compulsory` (must pass), `elective` (student chooses) or `project` (graduation / capstone). | `compulsory`, `elective`, `project` |
| 9 | `requirement_group` | TEXT | yes | Group of the study plan the course belongs to: `university_mandatory`, `faculty_basic_computing`, `faculty_math_basic`, `program_mandatory`, `program_elective`, `college_elective_1/2`, `general_elective`... | `program_mandatory`, `program_elective`, `faculty_basic_computing` |
| 10 | `credit_hours` | NUMERIC(3,1) | yes | Credit hours of the course. 0 for non-credit courses. | `3.0`, `2.0`, `0.0` |
| 11 | `lecture_hours` | NUMERIC(3,1) | yes | Weekly lecture hours. NULL = not stated. | `2.0`, `3.0`, `0.0` |
| 12 | `lab_hours` | NUMERIC(3,1) | yes | Weekly lab / tutorial hours. NULL = not stated. | `2.0`, `0.0`, `4.0` |

**Try it**
```sql
select course_type, count(*), sum(credit_hours) from dwh.fact_program_course where program_key = 1 group by 1;
```

---

### `dwh.fact_course_skill`

**What it is.** Which skills each course teaches, and how sure we are.

- **One row =** One row per (course, skill).
- **Rows in the current build:** 3,403
- **Connects to:** dim_course, dim_skill


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `course_skill_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `course_key` | INT | no | -> dim_course. | `242`, `572`, `686` |
| 3 | `skill_key` | INT | no | -> dim_skill. | `82`, `74`, `87` |
| 4 | `match_strength` | NUMERIC(3,2) | no | Confidence that the course teaches the skill, 0.30-1.00. It is highest when the skill is in the course *name*, lower when found only in the description, and reduced further when the description was borrowed (x0.85) or generated (x0.5). | `1.0`, `0.3`, `0.7` |

**Try it**
```sql
select c.course_name, s.skill_name, cs.match_strength from dwh.fact_course_skill cs join dwh.dim_course c using(course_key) join dwh.dim_skill s using(skill_key) order by 3 desc limit 10;
```

---

### `dwh.fact_program_role`

**What it is.** How well each program prepares students for each job role. Answers: *which roles is this program a good fit for?*

- **One row =** One row per (program, role): 54 programs x 41 roles.
- **Rows in the current build:** 2,214
- **Connects to:** dim_program, dim_role


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_role_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `program_key` | INT | no | -> dim_program. | `1`, `2`, `3` |
| 3 | `role_key` | INT | no | -> dim_role. | `1`, `2`, `3` |
| 4 | `data_fit` | NUMERIC(4,3) | yes | Overall fit 0-1 = 0.7 x concept_fit + 0.3 x tool_fit. NULL when the role had too few jobs (see fit_source). | `0.0`, `0.03`, `0.152` |
| 5 | `concept_fit` | NUMERIC(4,3) | yes | 0-1: how much of the *concepts* the market asks for this role the program teaches (weighted by how distinctive each skill is for the role). | `0.0`, `0.043`, `0.311` |
| 6 | `tool_fit` | NUMERIC(4,3) | yes | 0-1: the same for *tools* (languages, frameworks, products). | `0.0`, `0.05`, `0.02` |
| 7 | `jobs_in_role` | INT | yes | Number of job ads of the role the fit is based on. | `0`, `1`, `4` |
| 8 | `relevance` | VARCHAR(20) | yes | Label from data_fit: `primary` (>= 0.50), `secondary` (>= 0.40), `weak`, `unknown` (no data and no prior). | `unknown`, `weak`, `secondary` |
| 9 | `fit_source` | VARCHAR(20) | yes | `data` = computed from job ads. `manual_prior` = role has fewer than 8 jobs, so a hand-set expectation by program family is used instead and the fit columns are NULL. | `manual_prior`, `data` |

**Try it**
```sql
select p.program_name, r.role_name, fpr.data_fit from dwh.fact_program_role fpr join dwh.dim_program p using(program_key) join dwh.dim_role r using(role_key) where relevance = 'primary' order by data_fit desc limit 10;
```

---

### `dwh.fact_skill_gap`

**What it is.** The core analytical table. For a program and a role it compares **what the market asks** (jobs) with **what the program teaches** (courses), skill by skill.

- **One row =** One row per (program, role, skill, snapshot day). Only roles that are *primary* or *secondary* for the program are stored. A new snapshot is added for each scraping day.
- **Rows in the current build:** 29,459
- **Connects to:** dim_program, dim_role, dim_skill, dim_date


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `skill_gap_key` | INT | no | Surrogate key. | `1`, `2`, `3` |
| 2 | `program_key` | INT | no | -> dim_program. | `2`, `6`, `19` |
| 3 | `role_key` | INT | no | -> dim_role. | `1`, `4`, `2` |
| 4 | `skill_key` | INT | no | -> dim_skill. | `150`, `120`, `147` |
| 5 | `snapshot_date_key` | INT | no | -> dim_date: the day this analysis reflects (latest scrape day). Always filter on the latest one. | `20261204` |
| 6 | `jobs_requesting` | INT | yes | How many jobs of the role ask for the skill. | `1`, `2`, `3` |
| 7 | `demand_pct` | NUMERIC(5,2) | yes | Percent of the role's jobs that ask for the skill (0-100). | `5.56`, `25.0`, `8.33` |
| 8 | `coverage_weight` | NUMERIC(5,2) | yes | 0-1: how strongly the program teaches the skill = best course of `match_strength x course-type factor` (compulsory 1.0, elective 0.6, project 0.3). 0 = not taught. | `0.0`, `1.0`, `0.3` |
| 9 | `course_count` | INT | yes | Number of the program's courses that teach the skill. | `0`, `1`, `2` |
| 10 | `gap_score` | NUMERIC(5,2) | yes | `demand_pct x (1 - coverage_weight)`, 0-100. High = the market wants it a lot and the program teaches it little. Use it to rank. | `0.0`, `5.56`, `25.0` |
| 11 | `gap_status` | VARCHAR(20) | yes | `covered` (coverage >= 0.6), `partial` (0 < coverage < 0.6), `gap` (not taught). | `gap`, `covered`, `partial` |
| 12 | `low_sample` | BOOLEAN | yes | TRUE when the role has fewer than 8 jobs: percentages are unreliable. | FALSE, TRUE |
| 13 | `has_primary_evidence` | BOOLEAN | yes | TRUE when at least one teaching course matched the skill with strength >= 0.5 (solid evidence, not only a weak guess). | FALSE, TRUE |

**Try it**
```sql
select program_key, role_key, skill_key, demand_pct, coverage_weight, gap_score, gap_status from dwh.fact_skill_gap where snapshot_date_key = (select max(snapshot_date_key) from dwh.fact_skill_gap) and program_key = 6 limit 10;
```

---


## 6. Data marts (`mart.*`)

Marts are ready-to-use views: names instead of keys, one flat table per question, no joins required. **Analysts and Power BI should read the marts.**

### `mart.mart_course_catalog`

**What it is.** A readable course list: every course of every program with its university, term, type, hours and how many skills it teaches. **Start here for any question about curricula.**

- **One row =** One row per course placement in a program (same grain as `fact_program_course`).
- **Rows in the current build:** 3,041
- **Connects to:** Flattened - no joins needed.


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_course_id` | INT | no | Row id. | `1`, `2`, `3` |
| 2 | `course_key` | INT | no | Course id. | `1523`, `1506`, `1526` |
| 3 | `program_key` | INT | no | Program id. | `10`, `9`, `11` |
| 4 | `program_code` | TEXT | no | CS, IS... | `CS`, `IT`, `IS` |
| 5 | `program_name` | TEXT | no | Program name. | `Computer Science`, `Information Technology`, `Information Systems` |
| 6 | `university` | TEXT | no | University name. | `Tanta University`, `Beni-Suef University`, `Helwan University` |
| 7 | `data_origin` | TEXT | no | `real` or `synthetic` curriculum. | `synthetic`, `real` |
| 8 | `is_synthetic` | BOOLEAN | no | TRUE if the curriculum is synthetic. | TRUE, FALSE |
| 9 | `faculty` | TEXT | no | Faculty name. | `Faculty of Computers and Information`, `Faculty of Computers and Informatics`, `Faculty of Computer and Information Sc…` |
| 10 | `degree_level` | TEXT | no | Bachelor. | `Bachelor` |
| 11 | `duration_years` | SMALLINT | no | Study years. | `4` |
| 12 | `year_level` | SMALLINT | no | Study year 1-4. | `4`, `3`, `1` |
| 13 | `semester` | SMALLINT | yes | Semester 1-8. NULL if the plan gives only the year. | `7`, `6`, `2` |
| 14 | `course_code` | TEXT | no | Course code. | `CS201`, `CS101`, `CS103` |
| 15 | `course_name` | TEXT | no | Course title. | `Discrete Mathematics`, `Probability and Statistics`, `Cloud Computing` |
| 16 | `description_source` | TEXT | no | Where the description came from (source document / synthetic / borrowed / generated). | `synthetic: generated typical content m…`, `synthetic: generated typical content (…`, `source document` |
| 17 | `prerequisite_code` | TEXT | no | Prerequisite course code. `Not stated` = none given. | `CS303`, `CS104`, `CS202` |
| 18 | `code_prefix` | TEXT | no | Department letters of the code. | `CS`, `IT`, `IS` |
| 19 | `curriculum_year` | INT | no | Study-plan year. | `2023`, `2024`, `2022` |
| 20 | `course_type` | VARCHAR(20) | no | compulsory / elective / project. | `compulsory`, `elective`, `project` |
| 21 | `requirement_group` | TEXT | no | Plan group, e.g. `program_mandatory`, `program_elective`, `university_mandatory`. | `program_mandatory`, `program_elective`, `faculty_basic_computing` |
| 22 | `credit_hours` | NUMERIC(3,1) | no | Credit hours. | `3.0`, `2.0`, `0.0` |
| 23 | `lecture_hours` | NUMERIC(3,1) | yes | Lecture hours/week. | `2.0`, `3.0`, `0.0` |
| 24 | `lab_hours` | NUMERIC(3,1) | yes | Lab hours/week. | `2.0`, `0.0`, `4.0` |
| 25 | `skills_count` | BIGINT | no | Number of skills the course teaches (0 = no skill detected). | `1`, `2`, `3` |
| 26 | `avg_match_strength` | NUMERIC | yes | Average confidence of those skills (0.3-1). NULL when skills_count = 0. | `1.0`, `0.65`, `0.7` |

**Try it**
```sql
select course_code, course_name, course_type, skills_count from mart.mart_course_catalog where university = '<your university>' order by year_level, semester;
```

---

### `mart.mart_job_postings`

**What it is.** A readable job list: every job ad with role, company, place, work mode, experience, salary and dates. **Start here for any question about the job market.**

- **One row =** One row per job ad.
- **Rows in the current build:** 480
- **Connects to:** Flattened - no joins needed.


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `job_post_id` | INT | no | Row id. | `1`, `2`, `3` |
| 2 | `job_key` | INT | no | Job id (internal). | `1`, `2`, `3` |
| 3 | `job_id` | TEXT | no | Source job id. | `00cob2bnyonw`, `0focmgueqte2`, `0ojn1s2tb70m` |
| 4 | `title` | TEXT | no | Job title. | `Graphic Designer`, `IT Specialist`, `Senior Graphic Designer` |
| 5 | `link` | TEXT | no | Wuzzuf URL. | `https://wuzzuf.net/internship/53keolsn…`, `https://wuzzuf.net/internship/9yk0lalx…`, `https://wuzzuf.net/internship/b44kmpji…` |
| 6 | `job_categories` | TEXT | no | Wuzzuf categories (` | ` separated). | `IT/Software Development`, `IT/Software Development \| Engineering…`, `Creative/Design/Art \| Marketing/PR/Ad…` |
| 7 | `listed_skills` | TEXT | no | Skills the employer listed (raw text). | `Computer Science \| Information Techno…`, `Adobe illustrator \| Adobe Photoshop \…`, `Adobe illustrator \| Adobe Photoshop \…` |
| 8 | `role_name` | TEXT | no | Role the job was classified into. `Unknown` if none matched. | `Graphic / Motion Designer`, `Technical Support Engineer`, `ERP / Odoo Consultant` |
| 9 | `role_domain` | TEXT | no | Role family. `Not stated` when the role is unknown. | `software`, `infrastructure`, `design` |
| 10 | `has_role` | BOOLEAN | no | FALSE when the job could not be classified into a role. | TRUE, FALSE |
| 11 | `company` | TEXT | no | Employer. | `Confidential`, `Vertex Technologies`, `Etisalat Egypt` |
| 12 | `company_link` | TEXT | no | Company page URL. | `https://wuzzuf.net/jobs/careers/Vertex…`, `https://wuzzuf.net/jobs/careers/Etisal…`, `https://wuzzuf.net/jobs/careers/Alexan…` |
| 13 | `full_location` | TEXT | no | Full location text. | `Egypt \| Cairo`, `Egypt \| Cairo \| New Cairo`, `Egypt \| Cairo \| Maadi` |
| 14 | `country` | TEXT | no | Country. | `Egypt` |
| 15 | `region` | TEXT | no | Governorate. | `Cairo`, `Giza`, `Alexandria` |
| 16 | `city` | TEXT | no | City / district. | `Cairo`, `New Cairo`, `Maadi` |
| 17 | `work_types` | TEXT | no | Employment type(s). | `Full Time`, `Internship`, `Freelance Project` |
| 18 | `workplace` | TEXT | no | On-site / Hybrid / Remote. | `On-site`, `Hybrid`, `Remote` |
| 19 | `education_level` | TEXT | no | Required education. `Not stated` = the ad does not say. | `Bachelor's Degree`, `High School (or equivalent)`, `MBA` |
| 20 | `exp_level` | TEXT | no | Seniority label. | `Experienced`, `Entry Level`, `Manager` |
| 21 | `experience_band` | TEXT | no | Years of experience as text. `Not stated` if none given. | `3 - 7`, `3 - 5`, `1 - 3` |
| 22 | `min_exp` | INT | yes | Min years. | `3`, `2`, `1` |
| 23 | `max_exp` | INT | yes | Max years. NULL = open. | `7`, `5`, `3` |
| 24 | `vacancies` | INT | no | Open positions. | `1`, `2`, `3` |
| 25 | `applicants` | INT | no | Applicants so far. | `15`, `42`, `123` |
| 26 | `salary_shown` | BOOLEAN | no | TRUE if a salary range is published (about 12% of jobs). | FALSE, TRUE |
| 27 | `salary_currency` | TEXT | no | Currency. `Not stated` if hidden. | `EGP`, `USD`, `CAD` |
| 28 | `salary_period` | TEXT | no | Period. `Not stated` if hidden. | `per month`, `per day`, `per hour` |
| 29 | `salary_min` | INT | yes | Lower end. NULL if hidden. | `15000`, `10000`, `30000` |
| 30 | `salary_max` | INT | yes | Upper end. NULL if hidden. | `15000`, `35000`, `10000` |
| 31 | `posted_date` | DATE | no | Posting date. | `2026-10-26`, `2026-10-05`, `2026-11-10` |
| 32 | `expires_date` | DATE | no | Expiry date. | `2026-12-25`, `2026-12-04`, `2027-01-09` |
| 33 | `scraped_date` | DATE | no | Day the job was collected. | `2026-11-11`, `2026-11-18`, `2026-11-24` |
| 34 | `skills_count` | BIGINT | no | Number of matched skills (see fact_job_skill). | `10`, `12`, `7` |

**Try it**
```sql
select role_name, count(*) jobs, round(avg(applicants)) from mart.mart_job_postings where has_role group by 1 order by 2 desc;
```

---

### `mart.mart_role_demand`

**What it is.** Market size per role: how many jobs, how competitive, what it pays.

- **One row =** One row per role (roles with no job are kept with jobs = 0).
- **Rows in the current build:** 41


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `role_key` | INT | no | Role id. | `1`, `2`, `3` |
| 2 | `role_name` | TEXT | no | Role. | `AI Researcher / Research Scientist`, `Automation / RPA Developer`, `Backend Developer` |
| 3 | `role_domain` | TEXT | no | Role family. | `software`, `business`, `data` |
| 4 | `jobs` | BIGINT | no | Number of job ads in the role. | `0`, `1`, `4` |
| 5 | `share_of_all_jobs_pct` | NUMERIC | no | The role's share of all scraped jobs, in %. | `0.0`, `0.21`, `0.83` |
| 6 | `low_sample` | BOOLEAN | no | TRUE when jobs < 8: do not trust averages. | TRUE, FALSE |
| 7 | `avg_applicants` | NUMERIC | yes | Average applicants per job. NULL if no jobs. | `21.0`, `29.0`, `45.0` |
| 8 | `avg_vacancies` | NUMERIC | yes | Average vacancies per job. | `1.0`, `1.2`, `1.1` |
| 9 | `jobs_with_salary` | BIGINT | no | How many of the role's jobs publish a salary. | `0`, `1`, `2` |
| 10 | `avg_salary_min` | NUMERIC | yes | Average lower salary of jobs that publish one. **Mixes currencies / periods** - use `mart_job_postings` with a currency filter for real pay analysis. | `9000`, `30000`, `0.0` |
| 11 | `avg_salary_max` | NUMERIC | yes | Average upper salary (same warning). | `10000`, `40000`, `0.0` |

**Try it**
```sql
select role_name, jobs, share_of_all_jobs_pct from mart.mart_role_demand order by jobs desc limit 10;
```

---

### `mart.mart_skill_demand`

**What it is.** Which skills the market asks for, per role. Answers: *what do I need to learn to become a X?*

- **One row =** One row per (role, skill) with at least one job.
- **Rows in the current build:** 1,711


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `role_key` | INT | no | Role id. | `4`, `1`, `6` |
| 2 | `role_name` | TEXT | no | Role. | `Full Stack Developer`, `Software Engineer`, `QA / Test Engineer` |
| 3 | `skill_key` | INT | no | Skill id. | `147`, `150`, `120` |
| 4 | `skill_name` | TEXT | no | Skill. | `Communication Skills`, `Critical Thinking & Problem Solving`, `Software Engineering` |
| 5 | `skill_level` | TEXT | no | concept / tool / soft. | `concept`, `tool`, `soft` |
| 6 | `skill_type` | TEXT | no | Finer type (language, framework, database...). | `concept`, `tool`, `soft skill` |
| 7 | `domain` | TEXT | no | Subject area. | `data`, `soft`, `business` |
| 8 | `parent_skill_name` | TEXT | no | Broader skill. `Not stated` = top level. | `Web Development`, `Database Management Systems`, `Cloud Computing` |
| 9 | `is_soft` | BOOLEAN | no | TRUE for soft skills (hide them in technical analysis). | FALSE, TRUE |
| 10 | `jobs_requesting` | BIGINT | no | Jobs of the role asking for the skill. | `1`, `2`, `3` |
| 11 | `jobs_in_role` | BIGINT | no | All jobs of the role. | `11`, `37`, `4` |
| 12 | `demand_pct` | NUMERIC | no | `jobs_requesting / jobs_in_role` in %. | `25.0`, `9.09`, `100.0` |
| 13 | `avg_match_strength` | NUMERIC | no | Average confidence of the matches (0.6-1.0). | `0.8`, `1.0`, `0.9` |
| 14 | `low_sample` | BOOLEAN | no | TRUE when the role has fewer than 8 jobs. | FALSE, TRUE |

**Try it**
```sql
select skill_name, demand_pct from mart.mart_skill_demand where role_name = 'Full Stack Developer' and not is_soft order by demand_pct desc limit 10;
```

---

### `mart.mart_program_skill_coverage`

**What it is.** What each program teaches, per skill. The university side of the gap analysis.

- **One row =** One row per (program, skill taught by at least one course).
- **Rows in the current build:** 3,734


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_key` | INT | no | Program id. | `8`, `2`, `5` |
| 2 | `program_code` | TEXT | no | CS, IS... | `CS`, `IS`, `IT` |
| 3 | `program_name` | TEXT | no | Program name. | `Computer Science`, `Information Systems`, `Information Technology` |
| 4 | `university` | TEXT | no | University. | `Ain Shams University`, `Tanta University`, `Benha University` |
| 5 | `data_origin` | TEXT | no | real / synthetic. | `synthetic`, `real` |
| 6 | `skill_key` | INT | no | Skill id. | `3`, `8`, `74` |
| 7 | `skill_name` | TEXT | no | Skill. | `C++`, `Computer Networks`, `Data Structures` |
| 8 | `skill_level` | TEXT | no | concept / tool / soft. | `concept`, `tool`, `soft` |
| 9 | `domain` | TEXT | no | Subject area. | `data`, `programming`, `soft` |
| 10 | `is_soft` | BOOLEAN | no | TRUE for soft skills. | FALSE, TRUE |
| 11 | `coverage_weight` | NUMERIC | no | 0-1 strength of teaching = best course of match x type factor (compulsory 1.0, elective 0.6, project 0.3). >= 0.6 counts as *covered*. | `1.0`, `0.3`, `0.6` |
| 12 | `course_count` | BIGINT | no | Courses of the program teaching the skill. | `1`, `2`, `3` |
| 13 | `has_primary_evidence` | BOOLEAN | no | TRUE if some course matched with strength >= 0.5. | TRUE, FALSE |

**Try it**
```sql
select skill_name, coverage_weight, course_count from mart.mart_program_skill_coverage where program_key = 1 order by coverage_weight desc;
```

---

### `mart.mart_program_role_fit`

**What it is.** Which roles each program fits best.

- **One row =** One row per (program, role).
- **Rows in the current build:** 2,214


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_role_key` | INT | no | Row id. | `1`, `2`, `3` |
| 2 | `program_key` | INT | no | Program id. | `1`, `2`, `3` |
| 3 | `program_code` | TEXT | no | CS, IS... | `CS`, `IS`, `IT` |
| 4 | `program_name` | TEXT | no | Program name. | `Computer Science`, `Information Systems`, `Information Technology` |
| 5 | `university` | TEXT | no | University. | `Ain Shams University`, `Benha University`, `Beni-Suef University` |
| 6 | `data_origin` | TEXT | no | real / synthetic. | `synthetic`, `real` |
| 7 | `role_key` | INT | no | Role id. | `1`, `2`, `3` |
| 8 | `role_name` | TEXT | no | Role. | `AI Researcher / Research Scientist`, `Automation / RPA Developer`, `Backend Developer` |
| 9 | `role_domain` | TEXT | no | Role family. | `software`, `business`, `data` |
| 10 | `data_fit` | NUMERIC(4,3) | yes | Overall fit 0-1. NULL if fit_source = manual_prior. | `0.0`, `0.03`, `0.152` |
| 11 | `concept_fit` | NUMERIC(4,3) | yes | Concept part of the fit. | `0.0`, `0.043`, `0.311` |
| 12 | `tool_fit` | NUMERIC(4,3) | yes | Tool part of the fit. | `0.0`, `0.05`, `0.02` |
| 13 | `jobs_in_role` | INT | no | Jobs the fit is based on. | `0`, `1`, `4` |
| 14 | `relevance` | VARCHAR(20) | no | primary / secondary / weak / unknown. | `unknown`, `weak`, `secondary` |
| 15 | `fit_source` | VARCHAR(20) | no | `data` or `manual_prior` (role with < 8 jobs). | `manual_prior`, `data` |

**Try it**
```sql
select role_name, data_fit, relevance from mart.mart_program_role_fit where program_key = 1 and relevance in ('primary','secondary') order by data_fit desc;
```

---

### `mart.mart_skill_gap`

**What it is.** **The main table for the dashboard.** For a program and a role: what the market asks, what is taught, and how big the gap is, ranked.

- **One row =** One row per (snapshot day, program, role, skill). Only primary / secondary roles of the program.
- **Rows in the current build:** 29,459


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `skill_gap_key` | INT | no | Row id. | `1`, `2`, `3` |
| 2 | `snapshot_date_key` | INT | no | Snapshot day as YYYYMMDD. | `20261204` |
| 3 | `snapshot_date` | DATE | no | Snapshot day. | `2026-12-04` |
| 4 | `program_key` | INT | no | Program id. | `2`, `6`, `19` |
| 5 | `program_code` | TEXT | no | CS, IS... | `IS`, `IT`, `CS` |
| 6 | `program_name` | TEXT | no | Program name. | `Information Systems`, `Information Technology`, `Computer Science` |
| 7 | `university` | TEXT | no | University. | `Tanta University`, `Ain Shams University`, `Alexandria University` |
| 8 | `data_origin` | TEXT | no | real / synthetic. | `synthetic`, `real` |
| 9 | `role_key` | INT | no | Role id. | `1`, `4`, `2` |
| 10 | `role_name` | TEXT | no | Role. | `Software Engineer`, `Full Stack Developer`, `Backend Developer` |
| 11 | `role_relevance` | VARCHAR(20) | no | How well the role fits the program: `primary` or `secondary`. | `secondary`, `primary` |
| 12 | `skill_key` | INT | no | Skill id. | `150`, `120`, `147` |
| 13 | `skill_name` | TEXT | no | Skill. | `Critical Thinking & Problem Solving`, `Software Engineering`, `Communication Skills` |
| 14 | `skill_level` | TEXT | no | concept / tool / soft. | `tool`, `concept`, `soft` |
| 15 | `domain` | TEXT | no | Subject area. | `data`, `web`, `soft` |
| 16 | `is_soft` | BOOLEAN | no | TRUE for soft skills. Filter `not is_soft` for technical gaps. | FALSE, TRUE |
| 17 | `jobs_requesting` | INT | no | Jobs of the role asking for the skill. | `1`, `2`, `3` |
| 18 | `demand_pct` | NUMERIC(5,2) | no | % of the role's jobs asking for the skill. | `5.56`, `25.0`, `8.33` |
| 19 | `coverage_weight` | NUMERIC(5,2) | no | 0-1 strength the program teaches the skill. | `0.0`, `1.0`, `0.3` |
| 20 | `course_count` | INT | no | Courses teaching it. | `0`, `1`, `2` |
| 21 | `gap_score` | NUMERIC(5,2) | no | `demand_pct x (1 - coverage_weight)`. Bigger = bigger gap. | `0.0`, `5.56`, `25.0` |
| 22 | `gap_status` | VARCHAR(20) | no | covered / partial / gap. | `gap`, `covered`, `partial` |
| 23 | `low_sample` | BOOLEAN | no | TRUE if the role has < 8 jobs. | FALSE, TRUE |
| 24 | `has_primary_evidence` | BOOLEAN | no | TRUE if a course teaches it with solid evidence. | FALSE, TRUE |
| 25 | `is_latest_snapshot` | BOOLEAN | no | TRUE for the newest snapshot. **Always filter on it** or the numbers repeat once per snapshot day. | TRUE |
| 26 | `gap_rank` | BIGINT | no | 1 = biggest gap of that program + role (within one snapshot). | `1`, `2`, `3` |

**Try it**
```sql
select skill_name, demand_pct, coverage_weight, gap_score, gap_status from mart.mart_skill_gap where is_latest_snapshot and program_key = 6 and role_name = 'Software Engineer' and not is_soft order by gap_rank limit 10;
```

---

### `mart.mart_program_summary`

**What it is.** One-line profile of each program: size, how many skills it covers, how many roles it fits, how big its gaps are. Good for comparing universities.

- **One row =** One row per program.
- **Rows in the current build:** 54


| # | Column | Type | Null? | Meaning | Examples |
|--:|---|---|:-:|---|---|
| 1 | `program_key` | INT | no | Program id. | `1`, `2`, `3` |
| 2 | `program_code` | TEXT | no | CS, IS... | `CS`, `IS`, `IT` |
| 3 | `program_name` | TEXT | no | Program name. | `Computer Science`, `Information Systems`, `Information Technology` |
| 4 | `university` | TEXT | no | University. | `Ain Shams University`, `Benha University`, `Beni-Suef University` |
| 5 | `data_origin` | TEXT | no | real / synthetic. | `synthetic`, `real` |
| 6 | `faculty` | TEXT | no | Faculty. | `Faculty of Computers and Information`, `Faculty of Computer and Information Sc…`, `Faculty of Computers and Informatics` |
| 7 | `degree_level` | TEXT | no | Bachelor. | `Bachelor` |
| 8 | `program_total_credit_hours` | INT | yes | Credits to graduate. NULL if unknown. | `140`, `137`, `143` |
| 9 | `courses` | BIGINT | no | Number of distinct courses. | `55`, `56`, `54` |
| 10 | `credit_hours_total` | NUMERIC | no | Sum of credit hours of all courses in the plan (includes electives). | `152.0`, `158.0`, `155.0` |
| 11 | `compulsory_courses` | BIGINT | no | Number of compulsory courses. | `37`, `39`, `38` |
| 12 | `skills_covered` | BIGINT | no | Technical skills taught well (coverage >= 0.6). | `32`, `30`, `31` |
| 13 | `skills_partly_covered` | BIGINT | no | Technical skills taught weakly (coverage < 0.6). | `28`, `27`, `29` |
| 14 | `primary_roles` | BIGINT | no | Roles with relevance `primary`. | `4`, `2`, `1` |
| 15 | `secondary_roles` | BIGINT | no | Roles with relevance `secondary`. | `7`, `8`, `6` |
| 16 | `gap_skills` | BIGINT | no | Distinct technical skills the market asks for that the program does not teach (latest snapshot). | `131`, `109`, `132` |
| 17 | `avg_gap_score` | NUMERIC | no | Average gap score of technical skills, latest snapshot. Lower is better. | `13.47`, `13.5`, `13.79` |

**Try it**
```sql
select university, program_name, courses, skills_covered, gap_skills, avg_gap_score from mart.mart_program_summary order by avg_gap_score;
```

---


## 7. How the key numbers are calculated (plain language)

| Number | Formula | Reading it |
|---|---|---|
| `demand_pct` | jobs of the role asking for the skill ÷ jobs of the role × 100 | 60 = six out of ten ads of the role want it |
| `coverage_weight` | best course of the program: `match_strength` × type factor (compulsory 1.0, elective 0.6, project 0.3) | 1 = taught in a compulsory course; 0.6 = elective; 0 = not taught |
| `gap_score` | `demand_pct × (1 − coverage_weight)` | 0 = no gap; the higher, the more urgent. Max 100 |
| `gap_status` | coverage ≥ 0.6 → `covered`; 0 < coverage < 0.6 → `partial`; else `gap` | |
| `data_fit` | 0.7 × `concept_fit` + 0.3 × `tool_fit` | `relevance`: ≥ 0.50 primary, ≥ 0.40 secondary, else weak |
| `low_sample` | role has fewer than 8 jobs | percentages from so few jobs are unstable |

**Worked example.** A role has 20 jobs, 12 ask for SQL → `demand_pct = 60`. A program teaches SQL in an **elective** with `match_strength` 1.0 → `coverage_weight = 0.6` → status `covered`, `gap_score = 60 × 0.4 = 24`. If SQL were not taught: `gap_score = 60`, status `gap`.

## 8. Common pitfalls

1. **Forgetting `is_latest_snapshot`** on `mart_skill_gap` → counts multiplied by the number of snapshots.
2. **Not filtering `data_origin`** → synthetic programs mixed with real ones.
3. **Including soft skills** (`is_soft`) in technical gap rankings; filter `not is_soft`.
4. **Trusting `low_sample` rows** → ignore or flag roles with < 8 jobs.
5. **Averaging salaries** across currencies / periods. Filter `salary_currency = 'EGP' and salary_period = 'per month'` first. Only ~12% of ads publish a salary.
6. **Counting `-1` rows** (Unknown) as real members, or counting `Not stated` as a real value (e.g. an education level).
7. **Reading `fact_program_role.relevance = 'unknown'`** as "bad fit": it means no data and no prior for that pair.
8. **A skill is "not taught" ≠ "not in any course text"**: detection is by name/alias matching, so very generic course descriptions can hide a skill.

## 9. Data freshness and lineage

| Layer | Loaded by | Frequency |
|---|---|---|
| ODS (raw) → STG (clean) → DWH | Airflow DAGs `initial_load` (first time) and `incremental_load` / `scrape_and_stream` (new jobs) | On demand / when new jobs are scraped |
| `fact_skill_gap`, `fact_program_role` | Rebuilt by the pipeline after each load | Each run (one snapshot per scrape day; a rerun the same day overwrites it) |
| `mart.*` | dbt (`tag:mart`) | After each DWH load |

Sources: Wuzzuf job ads (scraped), university study plans (collected + synthetic), `bridge_skills.csv` / `bridge_roles.csv` (skill and role vocabularies maintained in the project).

## 10. Glossary

| Term | Meaning |
|---|---|
| **Program** | A major at a university, e.g. *Computer Science at Cairo University*. |
| **Role** | A job family such as *Data Engineer*, assigned from the job title. |
| **Skill** | An item of the controlled list in `dim_skill`; `concept` (idea) / `tool` (product, language) / `soft`. |
| **Coverage** | How strongly a program teaches a skill. |
| **Gap** | Skill the market asks for that the program teaches little or not at all. |
| **Primary / secondary role** | Role that fits the program strongly (fit ≥ 0.5) / moderately (≥ 0.4). Gaps are only computed for these. |
| **Snapshot** | The state of the analysis on a given scraping day. |
| **Surrogate key** | An id generated by the warehouse; has no business meaning. |
