FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "fastapi>=0.115" "uvicorn>=0.30"
COPY mock_crm/ ./mock_crm/
EXPOSE 8000
CMD ["uvicorn", "mock_crm.app:app", "--host", "0.0.0.0", "--port", "8000"]
