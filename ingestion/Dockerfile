FROM python:3.10-slim-bookworm

WORKDIR /app
COPY ingestion/requirements.txt ./ingestion/requirements.txt
RUN pip install --no-cache-dir -r ingestion/requirements.txt
COPY ingestion ./ingestion
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "ingestion.scheduler"]
