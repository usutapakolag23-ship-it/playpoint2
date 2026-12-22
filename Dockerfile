FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y \
    ffmpeg \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --upgrade pip setuptools wheel
RUN pip install -r requirements.txt

# تثبيت متصفح Chromium والمكتبات التابعة لـ Playwright
RUN playwright install --with-deps chromium

COPY . .

CMD ["python", "main.py"]