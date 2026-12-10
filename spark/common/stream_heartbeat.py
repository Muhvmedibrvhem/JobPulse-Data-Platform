"""stream_heartbeat: tells the rest of the project whether the streaming job (stream-ingest) is running.

The streaming job touches one small file every few seconds (a background thread, so a long pipeline run does not stop it).
Plain Python, no Spark: the Airflow DAGs import it too.

    scrape_and_stream   needs the job RUNNING   -> is_alive() must be True
    initial_load and incremental_load           -> the job must be STOPPED (both write STG), is_alive() must be False

The file is in DATA_MOUNT (/data, shared by the Airflow and streaming containers). Change the name with STREAM_HEARTBEAT.
"""
import os
import threading
import time
from pathlib import Path

BEAT_EVERY_SECONDS = 10
ALIVE_WITHIN_SECONDS = 60       # a heartbeat younger than this means "running"


def heartbeat_path():
    return Path(os.environ.get("STREAM_HEARTBEAT") or os.path.join(os.environ.get("DATA_MOUNT", "/data"), ".stream_heartbeat"))


def beat(path=None):
    path = Path(path) if path else heartbeat_path()
    path.write_text(str(time.time()), encoding="utf-8")


def age_seconds(path=None, now=time.time):
    """Seconds since the last heartbeat, or None when there is no heartbeat file."""
    path = Path(path) if path else heartbeat_path()
    try:
        return max(0.0, now() - path.stat().st_mtime)
    except OSError:
        return None


def is_alive(path=None, within=ALIVE_WITHIN_SECONDS, now=time.time):
    age = age_seconds(path, now)
    return age is not None and age < within


def start_thread(path=None, every=BEAT_EVERY_SECONDS):
    """Beat once now, then every `every` seconds in a daemon thread (it ends with the process)."""
    def loop():
        while True:
            try:
                beat(path)
            except OSError:
                pass                     # the folder is not writable right now: the next beat tries again
            time.sleep(every)

    thread = threading.Thread(target=loop, name="stream-heartbeat", daemon=True)
    thread.start()
    return thread
