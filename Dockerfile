FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC

# مكتبات النظام المطلوبة لـ curl_cffi و instagrapi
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
    && pip install -r requirements.txt \
    && pip install "curl_cffi>=0.15.0"

COPY main.py .

RUN useradd -m -u 1000 poduser \
    && mkdir -p /data \
    && chown -R poduser:poduser /app /data

USER poduser

ENV DB_PATH=/data/pod.db \
    SESSION_FILE=/data/ig_session.json

CMD ["python", "-u", "main.py"]
