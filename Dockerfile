FROM python:3.12-slim

WORKDIR /app
# Dependencies first, so code changes do not reinstall them.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY meridian ./meridian
COPY db/migrations ./db/migrations

USER nobody
CMD ["uvicorn", "meridian.ingest:app", "--host", "0.0.0.0", "--port", "8000"]
