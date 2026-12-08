FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV JOB_BROKER_DB=/data/job_broker.db
ENV JOB_BROKER_IDLE_REAPER=15
RUN mkdir -p /data
EXPOSE 8000
CMD ["uvicorn", "job_broker.main:app", "--host", "0.0.0.0", "--port", "8000"]
