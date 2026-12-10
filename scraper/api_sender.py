"""ApiSender: sends jobs to the JobPulse API one at a time and keeps the jobs the API did not take in an outbox folder.

    <outbox>/             jobs waiting to be sent (one .json file per job). They are sent again after the next successful
                          send and once more at the end of the run.
    <outbox>/rejected/    jobs the API refused as invalid (kept for you to look at, never sent again), with a .reason.txt

The scraper must never stop because of the API: a failure only puts the job in the outbox.
After a failure the sender does not call the API again for `cooldown` seconds (the jobs go straight to the outbox),
so a dead API does not slow the scraper down.
"""
import hashlib
import json
import logging
import time
from pathlib import Path

import requests

log = logging.getLogger("wuzzuf")


class ApiSender:
    def __init__(self, url, api_key, outbox_dir, timeout=10, cooldown=30, chunk=100):
        self.url = url.rstrip("/") + "/jobs"
        self.headers = {"Content-Type": "application/json; charset=utf-8"}
        if api_key:
            self.headers["X-API-Key"] = api_key
        self.outbox = Path(outbox_dir)
        self.rejected = self.outbox / "rejected"
        self.rejected.mkdir(parents=True, exist_ok=True)
        self.timeout, self.cooldown, self.chunk = timeout, cooldown, chunk
        self.down_until = 0.0
        self.counts = {"sent": 0, "queued": 0, "rejected": 0, "sent_from_outbox": 0}

    # ---------------- talking to the API ----------------
    def _post(self, rows):
        """Returns ('ok', answer dict) | ('invalid', reason) | ('retry', reason)."""
        body = json.dumps({"jobs": rows}, ensure_ascii=False, default=str).encode("utf-8")
        try:
            response = requests.post(self.url, data=body, headers=self.headers, timeout=self.timeout)
        except requests.RequestException as error:
            return "retry", type(error).__name__
        if response.status_code == 200:
            try:
                return "ok", response.json()
            except ValueError:
                return "ok", {}
        if response.status_code == 422:
            return "invalid", response.text[:500]
        if response.status_code in (401, 403):
            log.error("STREAM   | the API refused the key (HTTP %s): check api_key in the streaming section of the config",
                      response.status_code)
        return "retry", f"HTTP {response.status_code}"

    def _fail(self):
        self.down_until = time.time() + self.cooldown

    # ---------------- the folders ----------------
    def _write(self, row, folder):
        link = str(row.get("link") or "")
        name = f"{time.time_ns()}-{hashlib.sha1(link.encode('utf-8')).hexdigest()[:8]}.json"
        path = folder / name
        tmp = folder / (name + ".tmp")
        tmp.write_text(json.dumps(row, ensure_ascii=False, default=str), encoding="utf-8")
        tmp.replace(path)
        return path

    def _pending(self):
        return sorted(self.outbox.glob("*.json"))

    def _reject_file(self, path, reason):
        target = self.rejected / path.name
        path.replace(target)
        (self.rejected / (path.name + ".reason.txt")).write_text(str(reason), encoding="utf-8")
        self.counts["rejected"] += 1
        log.warning("STREAM   | %s was refused by the API and moved to %s: %s", path.name, self.rejected, reason)

    def _reject_row(self, row, reason):
        path = self._write(row, self.rejected)
        (self.rejected / (path.name + ".reason.txt")).write_text(str(reason), encoding="utf-8")
        self.counts["rejected"] += 1

    # ---------------- the outbox ----------------
    def _flush_outbox(self):
        """Send the waiting jobs, oldest first, in chunks. Stops at the first failure. Returns how many are still waiting."""
        files = self._pending()
        for start in range(0, len(files), self.chunk):
            rows, paths = [], []
            for path in files[start:start + self.chunk]:
                try:
                    rows.append(json.loads(path.read_text(encoding="utf-8")))
                    paths.append(path)
                except (OSError, ValueError):
                    self._reject_file(path, "the file could not be read")
            if not rows:
                continue
            status, answer = self._post(rows)
            if status == "retry":
                self._fail()
                break
            if status == "invalid":
                for path in paths:
                    self._reject_file(path, answer)
                continue
            bad = {item["index"]: item["error"] for item in answer.get("rejected", [])}
            for index, path in enumerate(paths):
                if index in bad:
                    self._reject_file(path, bad[index])
                else:
                    path.unlink()
                    self.counts["sent_from_outbox"] += 1
        return len(self._pending())

    # ---------------- what the scraper calls ----------------
    def send(self, row):
        """row: dict of the job (text values). Returns 'sent', 'queued' (waiting in the outbox) or 'rejected' (invalid)."""
        if time.time() < self.down_until:
            self._write(row, self.outbox)
            self.counts["queued"] += 1
            return "queued"
        status, answer = self._post([row])
        if status == "ok" and not answer.get("rejected"):
            self.counts["sent"] += 1
            self._flush_outbox()          # the API is up: send what was waiting
            return "sent"
        if status == "ok":
            self._reject_row(row, answer["rejected"][0]["error"])
            return "rejected"
        if status == "invalid":
            self._reject_row(row, answer)
            return "rejected"
        self._fail()
        self._write(row, self.outbox)
        self.counts["queued"] += 1
        log.warning("STREAM   | the API did not take the job (%s). It waits in %s and is sent again later.", answer, self.outbox)
        return "queued"

    def flush(self):
        """End of the run: one more try for what is waiting (ignores the cooldown). Never raises. Returns how many wait."""
        try:
            self.down_until = 0.0
            if self._pending():
                self._flush_outbox()
        except Exception as error:   # noqa
            log.error("STREAM   | could not send the outbox: %s", error)
        return len(self._pending())

    def summary(self):
        waiting = len(self._pending())
        return (f"sent {self.counts['sent']} | sent from the outbox {self.counts['sent_from_outbox']} | "
                f"queued {self.counts['queued']} | rejected {self.counts['rejected']} | still waiting in {self.outbox}: {waiting}")
