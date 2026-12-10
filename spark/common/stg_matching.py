"""Helper tables of STG: job_role, job_skills, course_skills.

Plain Python on the driver on purpose: the data is small (a few hundred jobs, a few thousand courses), and
the rules (whole words, longest keyword, evidence weights) are easier to read and to test this way than in Spark.
Every function takes lists of dicts and returns lists of tuples.
"""
import re
from decimal import ROUND_HALF_UP, Decimal

from common.config import NOT_STATED

# --- scoring constants (guide, sections 3 and 5) ---
JOB_TITLE_OR_LISTED_SKILL = 1.0
JOB_REQUIREMENTS_OR_DESCRIPTION = 0.8
JOB_WEAK = 0.6
NAME_STRONG, NAME_WEAK = 1.0, 0.7
DESCRIPTION_BY_STRONG_ALIASES = {1: 0.60, 2: 0.75, 3: 0.90}
WEAK_BONUS, STRENGTH_CAP = 0.10, 0.95
WEAK_ONLY_EACH, WEAK_ONLY_MAX_HITS = 0.2, 3
BORROWED_SINGLE_TERM_MIN = 0.7
EVIDENCE_WEIGHT = {"course_name": 1.0, "source_text": 1.0, "borrowed_text": 0.85, "generated_text": 0.5}
ASSUMED_STRENGTH, ASSUMED_WEIGHT = 0.6, 0.5
MIN_MATCH_STRENGTH = 0.5
GENERIC_ROLE = "Software Engineer"


def clean_text(value):
    """Lower case, one space between words. The 'Not stated' of the cleaning counts as no text at all."""
    if value == NOT_STATED:
        value = ""
    return re.sub(r"\s+", " ", (value or "").lower()).strip()


def split_list(value, sep=";"):
    return [clean_text(x) for x in (value or "").split(sep) if clean_text(x)]


class WholeWord:
    """An alias as a whole word or phrase. \\b does not work for c++ or c#, so the boundary is 'not a letter or digit'.
    The cheap test (alias in text) runs first: the regex only runs when the alias is there at all."""
    __slots__ = ("literal", "pattern")

    def __init__(self, alias):
        self.literal = alias
        self.pattern = re.compile(r"(?<![a-z0-9])" + re.escape(alias) + r"(?![a-z0-9])")

    def search(self, text):
        return self.literal in text and self.pattern.search(text) is not None

    def fullmatch(self, text):
        return text == self.literal


def whole_word(alias):
    return WholeWord(alias)


def money(value):
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def rule_number(rules, rule_type, rule_key, default):
    """A number from bridge_rules (rule_type, rule_key) -> rule_value, or the default of this file."""
    for r in rules:
        if r["rule_type"] == rule_type and r["rule_key"] == rule_key:
            try:
                return float(re.search(r"-?\d+(?:\.\d+)?", r["rule_value"]).group())
            except (AttributeError, TypeError):
                break
    return default


def alias_table(skills):
    """[(skill_id, strong_patterns, weak_patterns, skill_level, skill_name)] without the Unknown row."""
    table = []
    for s in skills:
        if s["skill_key"] == -1:
            continue
        table.append((s["skill_key"], [whole_word(a) for a in split_list(s["aliases"])],
                      [whole_word(a) for a in split_list(s["weak_aliases"])], s["skill_level"], s["skill_name"]))
    return table


def job_role(jobs, roles):
    """One role per job: the role with the longest matching title keyword. The generic role only wins if nothing
    else matches. Returns (rows (job_link, role_id), jobs without role, jobs matching more than one role)."""
    keywords = [(r["role_key"], r["role_name"], split_list(r["title_keywords"])) for r in roles if r["role_key"] != -1]
    rows, without_role, multi = [], 0, 0
    for job in jobs:
        title = clean_text(job["title"])
        hits = []  # (longest keyword length, role_id, is_generic)
        for role_id, name, words in keywords:
            found = [len(w) for w in words if whole_word(w).search(title)]
            if found:
                hits.append((max(found), role_id, name == GENERIC_ROLE))
        if len(hits) > 1:
            multi += 1
        specific = [h for h in hits if not h[2]] or hits
        if not specific:
            without_role += 1
            continue
        best = sorted(specific, key=lambda h: (-h[0], h[1]))[0]
        rows.append((job["link"], best[1]))
    return rows, without_role, multi


def job_skills(jobs, skills, rules=()):
    minimum = rule_number(rules, "parameter", "min_match_strength", MIN_MATCH_STRENGTH)
    table = alias_table(skills)
    rows = []
    for job in jobs:
        title = clean_text(job["title"])
        listed_skills = split_list(job["skills"], "|")   # the skills Wuzzuf lists for the job: "a | b | c"
        long_text = clean_text(job["requirements"]) + " || " + clean_text(job["description"])
        for skill_id, strong, weak, _level, _name in table:
            score = 0.0
            if any(p.search(title) or any(p.search(t) for t in listed_skills) for p in strong):
                score = JOB_TITLE_OR_LISTED_SKILL
            elif any(p.search(long_text) for p in strong):
                score = JOB_REQUIREMENTS_OR_DESCRIPTION
            if score < JOB_WEAK and any(p.search(title) or any(p.fullmatch(t) for t in listed_skills) for p in weak):
                score = max(score, JOB_WEAK)
            if score >= minimum:
                rows.append((job["link"], skill_id, money(score)))
    return rows


def evidence_class(description_source):
    source = clean_text(description_source)
    if source.startswith("source document"):
        return "source_text"
    if source.startswith("borrowed"):
        return "borrowed_text"
    return "generated_text"


def course_skills(courses, skills, rules=()):
    """courses: one dict per (university, course_code) with course_name, course_description, description_source.
    Returns (rows (university, course_code, skill_id, match_strength), number of assumed-tool rows added)."""
    minimum = rule_number(rules, "parameter", "min_match_strength", MIN_MATCH_STRENGTH)
    table = alias_table(skills)
    by_name = {clean_text(s["skill_name"]): s["skill_key"] for s in skills if s["skill_key"] != -1}
    for s in skills:  # a tool may also be named by one of its aliases
        for alias in split_list(s["aliases"]):
            by_name.setdefault(alias, s["skill_key"])
    assumptions = []  # (regex on the course name, [skill ids]). rule_key is a regular expression, rule_value the tools
    for r in rules:
        if r["rule_type"] == "tool_assumption":
            names = split_list(r["rule_value"])
            ids = [by_name[n] for n in names if n in by_name]
            for n in names:
                if n not in by_name:
                    print(f"STG HELPERS WARNING tool_assumption: skill '{n}' is not in dim_skill (rule {r['rule_key'][:40]}...)")
            if ids:
                assumptions.append((re.compile(r["rule_key"], re.IGNORECASE), ids))
    best, assumed_added = {}, 0
    for c in courses:
        name, desc = clean_text(c["course_name"]), clean_text(c["course_description"])
        klass = evidence_class(c["description_source"])
        found = {}
        for skill_id, strong, weak, _level, _n in table:
            in_name_strong = any(p.search(name) for p in strong)
            in_name_weak = any(p.search(name) for p in weak)
            n_strong = sum(1 for p in strong if p.search(desc))
            n_weak = sum(1 for p in weak if p.search(desc))
            from_name = NAME_STRONG if in_name_strong else (NAME_WEAK if in_name_weak else 0.0)
            from_desc = 0.0
            if n_strong:
                from_desc = min(DESCRIPTION_BY_STRONG_ALIASES[min(n_strong, 3)] + WEAK_BONUS * n_weak, STRENGTH_CAP)
            elif n_weak:
                from_desc = WEAK_ONLY_EACH * min(n_weak, WEAK_ONLY_MAX_HITS)
            strength = max(from_name, from_desc)
            if strength < minimum:
                continue
            if from_name >= from_desc:
                weight = EVIDENCE_WEIGHT["course_name"]
            else:
                weight = EVIDENCE_WEIGHT[klass]
                if klass == "borrowed_text" and n_strong + n_weak == 1 and strength < BORROWED_SINGLE_TERM_MIN:
                    continue
            found[skill_id] = money(strength * weight)
        for pattern, ids in assumptions:
            if pattern.search(name):
                for skill_id in ids:
                    if skill_id not in found:
                        found[skill_id] = money(ASSUMED_STRENGTH * ASSUMED_WEIGHT)
                        assumed_added += 1
        for skill_id, value in found.items():
            key = (c["university"], c["course_code"], skill_id)
            best[key] = max(best.get(key, 0), value)
    return [(u, code, s, v) for (u, code, s), v in sorted(best.items())], assumed_added