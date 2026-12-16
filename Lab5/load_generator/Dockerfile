FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY load_generator/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY load_generator/generator.py /app/generator.py
COPY data/stream_events.jsonl /app/data/stream_events.jsonl

CMD ["python", "/app/generator.py"]
