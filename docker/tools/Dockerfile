FROM python:3.12-slim

WORKDIR /app

# psycopg2-binary is self-contained, no libpq-dev needed
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Default command is a no-op; override at runtime:
#   docker compose run --rm tools python -m ingestion.run --kind counters
#   docker compose run --rm tools pytest
CMD ["python", "--version"]
