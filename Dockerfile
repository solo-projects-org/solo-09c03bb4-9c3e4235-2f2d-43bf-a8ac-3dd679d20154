FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

RUN useradd --system --uid 10001 --home /srv casting \
 && mkdir -p /data /tmp/casting-imports \
 && chown -R casting:casting /data /tmp/casting-imports

USER casting

EXPOSE 8000

# Single worker on purpose: SQLite allows one writer, and the service
# serializes writers itself. Scale with more lots, not more workers per volume.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
