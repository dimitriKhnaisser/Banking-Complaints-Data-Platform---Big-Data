FROM python:3.10-slim-bookworm

WORKDIR /app
COPY database/requirements.txt ./database/requirements.txt
COPY dashboard/requirements.txt ./dashboard/requirements.txt
RUN pip install --no-cache-dir -r dashboard/requirements.txt
COPY database ./database
COPY dashboard ./dashboard
COPY analytics/outputs ./analytics/outputs
ENV PYTHONUNBUFFERED=1
EXPOSE 8501
CMD ["python", "-m", "streamlit", "run", "dashboard/app.py", \
     "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", \
     "--client.toolbarMode=viewer", "--browser.gatherUsageStats=false"]
