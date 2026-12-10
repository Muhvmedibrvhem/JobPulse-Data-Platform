"""stream_wait: what the DAG needs to know that every job of a scraper run reached the DWH.

The scraper writes the jobs of a run to jobs_<run_id>.csv. Every job of that file whose page was read was sent to the API,
went through Kafka into ODS, and was moved to the DWH by the streaming job. The DAG waits until the stg_to_dwh watermark
has passed the last of them, then checks that each one is in the DWH.
"""
import csv
import json
import sys
import time
from pathlib import Path


def read_run_links(paths, get_details):
    """The links the scraper sent. With details on, a job without a description was NOT sent (it is retried in the next run)."""
    csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))
    links = []
    for path in paths:
        with open(path, newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                link = (row.get("link") or "").strip()
                if not link:
                    continue
                if get_details and not (row.get("description") or "").strip():
                    continue
                links.append(link)
    return list(dict.fromkeys(links))


def outbox_links(outbox_dir):
    """(links still waiting in the outbox, links the API refused). Both are jobs that cannot arrive by themselves."""
    def links_in(folder):
        found = []
        for path in sorted(Path(folder).glob("*.json")):
            try:
                found.append(json.loads(path.read_text(encoding="utf-8")).get("link"))
            except (OSError, ValueError):
                pass
        return [link for link in found if link]

    return links_in(outbox_dir), links_in(Path(outbox_dir) / "rejected")


def wait_until_delivered(links, in_ods, stg_to_dwh, in_dwh, stall_seconds=600, poll=10,
                         sleep=time.sleep, clock=time.time, say=print):
    """links: the jobs to wait for.
    in_ods(links) -> {link: run_id}     stg_to_dwh() -> the watermark     in_dwh(links) -> set of links in fact_job_post
    Returns when every link is in ODS, the watermark has passed all of them, and every link is in the DWH.
    Raises TimeoutError when nothing moved for `stall_seconds`, LookupError when links are missing in the end."""
    links = list(links)
    if not links:
        return {"expected": 0}
    last_seen, last_change = None, clock()
    while True:
        found = in_ods(links)
        mark = stg_to_dwh() or ""
        seen = (len(found), mark)
        if seen != last_seen:
            last_seen, last_change = seen, clock()
        if len(found) == len(links) and mark >= max(found.values()):
            break
        if clock() - last_change > stall_seconds:
            raise TimeoutError(
                f"Nothing moved for {stall_seconds} s: {len(found)} of {len(links)} jobs are in ODS, stg_to_dwh watermark = "
                f"'{mark}'. Is the stream-ingest container running? (docker compose logs stream-ingest --tail 50)")
        say(f"Waiting: {len(found)} of {len(links)} jobs in ODS, stg_to_dwh watermark = '{mark}'")
        sleep(poll)
    present = in_dwh(links)
    missing = [link for link in links if link not in present]
    if missing:
        raise LookupError(f"{len(missing)} of {len(links)} jobs are in ODS and the watermark passed them, but they are not in "
                          f"dwh.fact_job_post. First ones: {missing[:5]}")
    return {"expected": len(links)}
