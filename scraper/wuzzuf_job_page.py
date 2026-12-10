import re
import json
from datetime import datetime
from pprint import pprint

import requests
from bs4 import BeautifulSoup

headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://wuzzuf.net/",
}


def find_dict_with_key(obj, key):
    """Return the first dict (at any depth) that contains the given key."""
    if isinstance(obj, dict):
        if key in obj:
            return obj
        for v in obj.values():
            found = find_dict_with_key(v, key)
            if found:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = find_dict_with_key(v, key)
            if found:
                return found
    return None


def names(items):
    """Collect the 'name' of every dict in a list."""
    return [i["name"] for i in items or [] if isinstance(i, dict) and i.get("name")]


def html_to_text(html):
    if not html:
        return None
    return BeautifulSoup(html, "html.parser").get_text("\n", strip=True)


def html_bullets(html):
    if not html:
        return []
    soup = BeautifulSoup(html, "html.parser")
    return [li.get_text(strip=True) for li in soup.find_all("li")]


def parse_date(s):
    """'11/04/2026 18:49:01' -> '2026-11-04T18:49:01'"""
    try:
        return datetime.strptime(s, "%m/%d/%Y %H:%M:%S").isoformat()
    except (TypeError, ValueError):
        return s


def parse_job_page(html):
    """Read the job data that Wuzzuf embeds in the page as JSON
    (Wuzzuf.initialStoreState). Returns None if it is not found."""
    m = re.search(r"Wuzzuf\.initialStoreState\s*=\s*", html)
    if not m:
        return None
    try:
        state, _ = json.JSONDecoder().raw_decode(html, m.end())
    except ValueError:
        return None

    job = find_dict_with_key(state, "workExperienceYears")
    if not job:
        return None

    exp = job.get("workExperienceYears") or {}
    salary = job.get("salary") or {}
    insights = job.get("insights") or {}
    location = job.get("location") or {}
    education = (job.get("candidatePreferences") or {}).get("educationLevel") or {}
    arrangement = job.get("workplaceArrangement") or {}

    # The page stores "no minimum" as null, so 0 - 6 years comes back as (None, 6)
    min_exp, max_exp = exp.get("min"), exp.get("max")
    if min_exp is None and max_exp is not None:
        min_exp = 0

    # Currency and period arrive as dicts: keep just the code / name
    currency = salary.get("currency")
    period = salary.get("period")
    if isinstance(currency, dict):
        currency = currency.get("code") or currency.get("name")
    if isinstance(period, dict):
        period = period.get("name")

    return {
        "title": job.get("title"),
        "posted_at": parse_date(job.get("postedAt")),
        "expires_at": parse_date(job.get("expireAt")),
        "vacancies": job.get("vacancies"),
        "applicants": insights.get("applied"),
        "min_exp": min_exp,
        "max_exp": max_exp,
        "career_level": (job.get("careerLevel") or {}).get("name"),
        "education_level": education.get("name"),
        "salary_hidden": job.get("hideSalary"),
        "salary_min": salary.get("min"),
        "salary_max": salary.get("max"),
        "salary_currency": currency,
        "salary_period": period,
        "job_categories": names(job.get("workRoles")),
        "skills": names(job.get("keywords")),
        "work_types": [n.replace("_", " ").title() for n in names(job.get("workTypes"))],
        "workplace": arrangement.get("displayedName"),
        "location": [v["name"] for v in location.values()
                     if isinstance(v, dict) and v.get("name")],
        "description": html_to_text(job.get("description")),
        "responsibilities": html_bullets(job.get("description")),
        "requirements": html_to_text(job.get("requirements")),
        "requirements_list": html_bullets(job.get("requirements")),
    }


if __name__ == "__main__":
    url = "https://wuzzuf.net/jobs/p/0b6ah11ywzpo-planning-engineering-manager-hurghada-ace-consulting-engineers-moharram-bakhoum-red-sea-egypt"

    response = requests.get(url, headers=headers)
    response.encoding = "utf-8"  # keep Arabic and special characters intact
    print(response.status_code)

    data = parse_job_page(response.text)
    if data is None:
        print("Job data not found in the page")
    else:
        pprint(data, sort_dicts=False)
