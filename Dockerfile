FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1
ENV PIP_NO_CACHE_DIR=1
# Koyeb Free (512MB RAM): glibc arena fragmentation kam rakhne ke liye
ENV MALLOC_ARENA_MAX=2

WORKDIR /app

# ffmpeg: video watermark ke liye
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# v139: pehle COPY . . tha — folder me galti se sessions.json/.env reh
# jaye to wo bhi image me chala jata tha. Ab sirf main.py copy hota hai.
COPY main.py .

# Health check: bot ka web server PORT par 200 de raha hai ya nahi
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD python -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8000')+'/', timeout=4)" || exit 1

CMD ["python", "-u", "main.py"]
