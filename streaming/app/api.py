"""The JobPulse jobs API: the scraper sends new jobs here, the API checks them and puts them on the Kafka topic.

    POST /jobs     {"jobs": [ {...}, {...} ]}   -> {"accepted": n, "rejected": [{"index": i, "error": "..."}]}
    GET  /health

The message key is the job link (the same job always goes to the same partition). Run with:
    uvicorn app.api:create_app --factory --host 0.0.0.0 --port 8000
"""
import hmac
import json
import os

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from .schema import MAX_MESSAGE_BYTES, normalize_job

MAX_JOBS_PER_REQUEST = 1000


class JobBatch(BaseModel):
    jobs: list = Field(min_length=1, max_length=MAX_JOBS_PER_REQUEST)


class KafkaSender:
    """Puts (key, value) messages on one topic. Raises RuntimeError unless Kafka confirmed every message."""

    def __init__(self, bootstrap, topic):
        from confluent_kafka import Producer

        self.topic = topic
        self.producer = Producer({"bootstrap.servers": bootstrap, "client.id": "jobpulse-api",
                                  "enable.idempotence": True, "acks": "all", "linger.ms": 20,
                                  "compression.type": "gzip"})

    def send(self, items):
        errors = []

        def delivered(err, _message):
            if err is not None:
                errors.append(str(err))

        for key, value in items:
            while True:
                try:
                    self.producer.produce(self.topic, key=key.encode("utf-8"), value=value.encode("utf-8"),
                                          on_delivery=delivered)
                    break
                except BufferError:          # the local queue is full: let it drain, then try again
                    self.producer.poll(1)
            self.producer.poll(0)
        not_sent = self.producer.flush(20)
        if not_sent or errors:
            raise RuntimeError(f"{not_sent} message(s) not confirmed. {errors[:3]}")


def create_app(sender=None, api_key=None):
    """sender: anything with send(items). api_key: when set, requests must send it in the X-API-Key header."""
    if sender is None:
        sender = KafkaSender(os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"), os.getenv("KAFKA_TOPIC_JOBS", "jobpulse.jobs.raw"))
    if api_key is None:
        api_key = os.getenv("STREAM_API_KEY", "")
    app = FastAPI(title="JobPulse jobs API")

    def check_key(x_api_key: str = Header(default="")):
        if api_key and not hmac.compare_digest(x_api_key.encode("utf-8"), api_key.encode("utf-8")):
            raise HTTPException(status_code=401, detail="wrong or missing X-API-Key")

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.post("/jobs", dependencies=[Depends(check_key)])
    def post_jobs(batch: JobBatch):
        items, rejected = [], []
        for index, raw in enumerate(batch.jobs):
            try:
                job = normalize_job(raw)
                value = json.dumps(job, ensure_ascii=False)
                if len(value.encode("utf-8")) > MAX_MESSAGE_BYTES:
                    raise ValueError("the job is larger than 900 KB")
            except ValueError as error:
                rejected.append({"index": index, "error": str(error)})
                continue
            items.append((job["link"], value))
        if not items:
            raise HTTPException(status_code=422, detail={"accepted": 0, "rejected": rejected})
        try:
            sender.send(items)
        except Exception as error:   # Kafka is down or did not confirm: the client must send again
            raise HTTPException(status_code=503, detail=f"Kafka did not accept the messages: {error}")
        return {"accepted": len(items), "rejected": rejected}

    return app
