FROM python:3.11-slim-bookworm AS base

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /opt/java

ENV JAVA_HOME=/opt/java

# Download PostgreSQL JDBC driver (for Spark JDBC reads/writes)
RUN mkdir -p /app/jars && \
    curl -fsSL -o /app/jars/postgresql-42.7.4.jar \
    "https://jdbc.postgresql.org/download/postgresql-42.7.4.jar"

# Download Spark Kafka connector (for Structured Streaming with Kafka)
RUN     curl -fsSL -o /app/jars/spark-sql-kafka-0-10_2.12-3.5.10.jar \
    "https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar" && \
    curl -fsSL -o /app/jars/spark-token-provider-kafka-0-10_2.12-3.5.10.jar \
    "https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar" && \
    curl -fsSL -o /app/jars/kafka-clients-3.7.1.jar \
    "https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.7.1/kafka-clients-3.7.1.jar" && \
    curl -fsSL -o /app/jars/commons-pool2-2.11.1.jar \
    "https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"

COPY training/requirements.txt /app/training-requirements.txt
COPY streaming/requirements.txt /app/streaming-requirements.txt
COPY simulator/requirements.txt /app/simulator-requirements.txt
RUN cat /app/training-requirements.txt /app/streaming-requirements.txt /app/simulator-requirements.txt | sort -u > /app/requirements.txt && \
    rm /app/training-requirements.txt /app/streaming-requirements.txt /app/simulator-requirements.txt && \
    pip install --no-cache-dir \
    -r requirements.txt \
    psycopg2-binary==2.9.13

COPY simulator/ /app/simulator/
COPY training/ /app/training/
COPY streaming/ /app/streaming/
COPY seed_model.py /app/seed_model.py
RUN mkdir -p /models /checkpoints && chmod 1777 /models /checkpoints && useradd --uid 10001 --create-home app

ENV PYTHONPATH=/app PYSPARK_PYTHON=python3 PYTHONUNBUFFERED=1
USER app

FROM base AS worker

FROM base AS seed
ENTRYPOINT ["python", "/app/seed_model.py"]

# ── Simulator target ─────────────────────────────────────────────────
FROM base AS simulator
ENTRYPOINT ["python", "-m", "simulator.main"]

# ── Training target ──────────────────────────────────────────────────
FROM base AS training
ENTRYPOINT ["python", "-m", "training.train"]

# ── Streaming target ─────────────────────────────────────────────────
FROM base AS streaming
ENTRYPOINT ["python", "-m", "streaming.inference"]
