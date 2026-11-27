FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY dbt_project ./dbt_project

RUN pip install --no-cache-dir -e .

EXPOSE 8000
CMD ["uvicorn", "streaming_lakehouse_rag.api:app", "--host", "0.0.0.0", "--port", "8000"]
