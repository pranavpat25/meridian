# The dashboard is built here and served by the api service.
FROM node:22-alpine AS dashboard
WORKDIR /app
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard ./
RUN npm run build

FROM python:3.12-slim

WORKDIR /app
# Dependencies first, so code changes do not reinstall them.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY meridian ./meridian
COPY db ./db
COPY simulators ./simulators
COPY --from=dashboard /app/dist ./dashboard/dist

USER nobody
CMD ["uvicorn", "meridian.ingest:app", "--host", "0.0.0.0", "--port", "8000"]
