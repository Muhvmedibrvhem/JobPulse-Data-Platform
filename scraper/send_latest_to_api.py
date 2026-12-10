"""Sends the jobs of data/jobs_latest.csv (the jobs of the last scraper run) to the JobPulse API.
Run it after the scraper:
    python scraper\\send_latest_to_api.py --url http://localhost:8000
The API key (if the API has one) is read from --key or from the STREAM_API_KEY environment variable.
Sending the same file twice is safe: a job that is already in ODS is skipped."""
import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.request


def read_jobs(path):
    csv.field_size_limit(2 ** 31 - 1)
    with open(path, newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def post(url, key, jobs, attempts=4):
    body = json.dumps({"jobs": jobs}, ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if key:
        headers["X-API-Key"] = key
    for attempt in range(1, attempts + 1):
        try:
            request = urllib.request.Request(url.rstrip("/") + "/jobs", data=body, headers=headers, method="POST")
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            if error.code < 500:                       # 4xx: the data or the key is wrong, sending again will not help
                raise SystemExit(f"API refused the request ({error.code}): {error.read().decode('utf-8', 'replace')[:500]}")
            problem = f"HTTP {error.code}"
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            problem = str(error)
        print(f"  attempt {attempt}/{attempts} failed ({problem})", file=sys.stderr)
        time.sleep(2 * attempt)
    raise SystemExit("The API did not accept the jobs. Nothing was lost: run the command again.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", default=os.path.join("data", "jobs_latest.csv"))
    parser.add_argument("--url", default=os.getenv("STREAM_API_URL", "http://localhost:8000"))
    parser.add_argument("--key", default=os.getenv("STREAM_API_KEY", ""))
    parser.add_argument("--chunk", type=int, default=100)
    args = parser.parse_args()

    jobs = read_jobs(args.file)
    print(f"{args.file}: {len(jobs)} job(s)")
    accepted, rejected = 0, []
    for start in range(0, len(jobs), args.chunk):
        answer = post(args.url, args.key, jobs[start:start + args.chunk])
        accepted += answer["accepted"]
        rejected += [{"index": start + r["index"], "error": r["error"]} for r in answer["rejected"]]
        print(f"  sent {min(start + args.chunk, len(jobs))}/{len(jobs)}")
    print(f"accepted={accepted} rejected={len(rejected)}")
    for r in rejected[:20]:
        print(f"  rejected row {r['index']}: {r['error']}")
    sys.exit(1 if rejected else 0)


if __name__ == "__main__":
    main()
