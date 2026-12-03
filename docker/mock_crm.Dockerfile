FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "fastapi>=0.115" "uvicorn>=0.30" "prometheus-client>=0.20"
COPY mock_crm/ ./mock_crm/
EXPOSE 8000
# First start: generate the synthetic dataset into the volume (skipped if it already exists).
CMD ["sh", "-c", "python -m mock_crm.generate --db \"$CRM_DB_PATH\" --size \"$CRM_SIZE\" --if-missing && exec uvicorn mock_crm.app:app --host 0.0.0.0 --port 8000"]
