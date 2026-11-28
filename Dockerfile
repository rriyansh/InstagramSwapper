
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

RUN useradd -m -u 1000 bot \
 && mkdir -p /tmp/bot_state \
 && chown -R bot:bot /tmp/bot_state

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY main.py .

USER bot
ENV STATE_DIR=/tmp/bot_state

CMD ["python", "main.py"]
