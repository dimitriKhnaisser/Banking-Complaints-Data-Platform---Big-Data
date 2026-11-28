FROM python:3.10-slim-bookworm

WORKDIR /app
COPY database/requirements.txt ./database/requirements.txt
RUN pip install --no-cache-dir -r database/requirements.txt
COPY database ./database
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "database.load"]
