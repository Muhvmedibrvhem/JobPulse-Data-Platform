"""How much of the skills that Wuzzuf lists for the jobs does the bridge dictionary understand?

Reads the column `skills` of stg.obt_job ("a | b | c", the skills Wuzzuf lists for a job; the column `tags` is not used:
it is job_categories + skills cut at 10 items) and the aliases of stg.dim_skill. A listed skill is "understood" when
job_skills would give a bridge skill for it: a strong alias is a whole word inside it, or a weak alias is all of it.

Listed skills that are only a general label ("computer science") are named in stg.bridge_rules (rule_type
generic_label). They are not skills, so they are left out of the percentages.

Prints the coverage and the listed skills that no bridge skill understands (candidates for a new alias or a new skill),
and writes every listed skill to <data folder>/reports/listed_skills_coverage.csv. It changes nothing in the database.

    docker compose exec airflow-scheduler python /opt/jobpulse/spark/tools/dictionary_coverage.py --top 50
"""
import argparse
import csv
import os
from collections import Counter

from common.stg_matching import alias_table, clean_text, split_list

GENERIC, UNDERSTOOD, NOT_UNDERSTOOD = "generic label", "understood", "not understood"


def listed_skill_counts(values):
    """{listed skill: number of jobs that list it}. A skill listed twice in one job counts once."""
    counts = Counter()
    for value in values:
        counts.update(set(split_list(value, "|")))
    return counts


def bridge_skills_for(listed_skill, table):
    """Names of the bridge skills that job_skills would take from this listed skill (same rule as in stg_matching)."""
    return [name for _id, strong, weak, _level, name in table
            if any(p.search(listed_skill) for p in strong) or any(p.fullmatch(listed_skill) for p in weak)]


def coverage(values, skills, generic_labels=()):
    """Returns (rows, summary). rows = [(listed skill, jobs, [bridge skill names], status)] most frequent first."""
    table = alias_table(skills)
    generic = {clean_text(g) for g in generic_labels}
    rows = []
    for item, jobs in listed_skill_counts(values).most_common():
        names = bridge_skills_for(item, table)
        status = GENERIC if item in generic else (UNDERSTOOD if names else NOT_UNDERSTOOD)
        rows.append((item, jobs, names, status))
    skill_rows = [r for r in rows if r[3] != GENERIC]
    understood = [r for r in skill_rows if r[3] == UNDERSTOOD]
    left_out = [r for r in rows if r[3] == GENERIC]
    summary = {
        "listed": len(skill_rows), "listed_understood": len(understood),
        "uses": sum(r[1] for r in skill_rows), "uses_understood": sum(r[1] for r in understood),
        "generic_listed": len(left_out), "generic_uses": sum(r[1] for r in left_out),
    }
    return rows, summary


def percent(part, whole):
    return f"{100.0 * part / whole:.1f}%" if whole else "n/a"


def report(rows, summary, top):
    print(f"Different listed skills: {summary['listed']:>6}   understood by the bridge: {summary['listed_understood']:>6} "
          f"({percent(summary['listed_understood'], summary['listed'])})")
    print(f"Uses (job x listed skill): {summary['uses']:>6}   understood by the bridge: {summary['uses_understood']:>6} "
          f"({percent(summary['uses_understood'], summary['uses'])})   <- the number to quote")
    print(f"Left out, general labels that are not skills: {summary['generic_listed']} different, "
          f"{summary['generic_uses']} uses (bridge_rules generic_label)")
    print(f"\nTop {top} listed skills that NO bridge skill understands (add an alias, or a new skill):")
    print(f"{'jobs':>6}  listed skill")
    for item, jobs, _names, _status in [r for r in rows if r[3] == NOT_UNDERSTOOD][:top]:
        print(f"{jobs:>6}  {item}")


def write_csv(rows, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8-sig") as f:  # utf-8-sig: Excel shows Arabic correctly
        w = csv.writer(f)
        w.writerow(["listed_skill", "jobs", "status", "bridge_skills"])
        for item, jobs, names, status in rows:
            w.writerow([item, jobs, status, "; ".join(names)])
    print(f"\nAll listed skills written to {path}")


def read_database():
    from common import config, postgres_sql

    schema = config.settings()["schemas"]["stg"]
    with postgres_sql._connect("stg") as con, con.cursor() as cur:
        cur.execute(f"SELECT skill_key, skill_name, skill_level, aliases, weak_aliases FROM {schema}.dim_skill "
                    f"WHERE skill_key <> -1")
        skills = [dict(skill_key=r[0], skill_name=r[1], skill_level=r[2], aliases=r[3], weak_aliases=r[4])
                  for r in cur.fetchall()]
        cur.execute(f"SELECT skills FROM {schema}.obt_job")
        values = [r[0] for r in cur.fetchall()]
        cur.execute(f"SELECT rule_key FROM {schema}.bridge_rules WHERE rule_type = 'generic_label'")
        generic = [r[0] for r in cur.fetchall()]
    return values, skills, generic


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--top", type=int, default=40, help="how many unmatched listed skills to print")
    top = parser.parse_args().top
    values, skills, generic = read_database()
    rows, summary = coverage(values, skills, generic)
    report(rows, summary, top)
    write_csv(rows, os.path.join(os.environ.get("DATA_MOUNT", "/data"), "reports", "listed_skills_coverage.csv"))