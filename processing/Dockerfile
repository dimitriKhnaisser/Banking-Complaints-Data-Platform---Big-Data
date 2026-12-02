FROM python:3.10-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt ./
# PySpark is a large download; allow slow connections instead of failing after 15 seconds.
ENV PIP_DEFAULT_TIMEOUT=120 PIP_RETRIES=10
RUN pip install --no-cache-dir -r requirements.txt
COPY processing ./processing
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "processing.curate"]
