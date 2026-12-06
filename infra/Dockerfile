# Pipeline runtime: Python 3.11 + OpenJDK 17 + PySpark 3.5 (local mode).
# Python 3.11 is pinned because cassandra-driver 3.29 still relies on asyncore,
# removed from the standard library in Python 3.12.
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    TZ=UTC \
    PYTHONPATH=/app/src \
    PYSPARK_PYTHON=python \
    CASS_DRIVER_NO_CYTHON=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENTRYPOINT ["python", "-m", "cloud_analytics.cli"]
CMD ["--help"]
