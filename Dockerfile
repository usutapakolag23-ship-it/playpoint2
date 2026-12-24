FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        curl \
        ca-certificates \
        libcurl4-openssl-dev \
        libssl-dev \
        zlib1g-dev \
        libffi-dev \
        gcc \
        g++ \
        git \
        tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip setuptools wheel \
    && pip install -r requirements.txt

# نسخ الكود وملف JSON المرفوع مع البوت
COPY main.py .
COPY bot_data.json* ./

RUN useradd -m -u 1000 poduser \
    && mkdir -p /data /data/ig_sessions \
    && chown -R poduser:poduser /app /data

USER poduser

ENV DB_PATH=/data/pod.db \
    SESSION_FILE=/data/ig_session.json \
    SESSION_DIR=/data/ig_sessions \
    DATA_JSON_PATH=/app/bot_data.json \
    DATA_JSON_BACKUP=/data/bot_data.json

CMD ["python", "-u", "main.py"]