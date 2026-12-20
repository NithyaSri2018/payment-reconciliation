FROM python:3.12-slim
WORKDIR /srv
ENV PYTHONUNBUFFERED=1 DATA_DIR=/srv/data OUTPUT_DIR=/srv/output DB_PATH=/srv/var/recon.db
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY data ./data
RUN mkdir -p /srv/var /srv/output
EXPOSE 8000
# WEBHOOK_SECRET must be supplied at runtime; without it every webhook is refused.
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}"]
