# ═══════════════════════════════════════════════════════════════
#  Pod Check Server — Dockerfile
#  Python 3.11 + instagrapi 3.x (curl_cffi / HTTP2)
# ═══════════════════════════════════════════════════════════════

FROM python:3.11-slim

# ── متغيرات البيئة ──────────────────────────────────────────────
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC

# ── مكتبات النظام المطلوبة لـ curl_cffi و instagrapi ────────────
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

# ── مجلد العمل ──────────────────────────────────────────────────
WORKDIR /app

# ── تثبيت الاعتماديات أولاً (طبقة cache) ────────────────────────
COPY requirements.txt .
RUN pip install --upgrade pip setuptools wheel \
    && pip install -r requirements.txt

# ── نسخ الكود ───────────────────────────────────────────────────
COPY main.py .

# ── مستخدم غير root + مجلد /data ────────────────────────────────
RUN useradd -m -u 1000 poduser \
    && mkdir -p /data \
    && chown -R poduser:poduser /app /data

USER poduser

# ── متغيرات افتراضية (تُستبدل من Railway Variables) ─────────────
ENV DB_PATH=/data/pod.db \
    SESSION_FILE=/data/ig_session.json

VOLUME ["/data"]

# ── تشغيل البوت ─────────────────────────────────────────────────
CMD ["python", "-u", "main.py"]
