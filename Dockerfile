FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Install Java, Python, and utilities
RUN apt-get update && apt-get install -y \
    openjdk-17-jre-headless \
    python3 \
    python3-pip \
    wget \
    tar \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY . /app

RUN pip3 install --no-cache-dir pyspark pandas psycopg2-binary kafka-python fastapi uvicorn

RUN chmod +x /app/start_backend.sh

RUN echo "from fastapi import FastAPI\napp = FastAPI()\n@app.get('/')\ndef read_root(): return {'status': 'Running Kafka + PySpark Backend'}" > /app/hf_app.py

EXPOSE 7860

CMD ["/bin/bash", "-c", "/app/start_backend.sh & uvicorn hf_app:app --host 0.0.0.0 --port 7860"]
