# The image of the jobs API (stream-api). The consumer is not here: it is the Spark Structured Streaming job (stream-ingest).
FROM python:3.11-slim
WORKDIR /app
COPY streaming/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY streaming/app ./app
