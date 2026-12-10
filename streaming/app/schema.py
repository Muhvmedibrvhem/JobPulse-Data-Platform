"""The shape of one job message. Used by the API (before sending); spark/common/job_message.py has the same rules for the consumer.

The ODS keeps raw text, so every value is a string (or None). A job needs a link (its key) and a title."""
import json

MAX_MESSAGE_BYTES = 900_000   # Kafka's default limit is about 1 MB per message


def normalize_job(raw):
    """Returns a clean dict (str -> str or None). Raises ValueError with the reason when the job is not acceptable."""
    if not isinstance(raw, dict):
        raise ValueError("a job must be a JSON object")
    job = {}
    for name, value in raw.items():
        name = str(name).strip()
        if not name:
            continue
        if value is None:
            job[name] = None
        elif isinstance(value, (dict, list)):
            job[name] = json.dumps(value, ensure_ascii=False)
        else:
            job[name] = str(value)
    link = (job.get("link") or "").strip()
    if not link.startswith(("http://", "https://")):
        raise ValueError("link must be a URL")
    if not (job.get("title") or "").strip():
        raise ValueError("title is empty")
    job["link"] = link
    return job
