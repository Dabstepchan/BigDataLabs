FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    OMP_NUM_THREADS=1 \
    OPENBLAS_NUM_THREADS=1

COPY model_server/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY model_server/model.py /app/model.py
COPY model_server/models /app/models
COPY data/seed_features.json /app/data/seed_features.json

EXPOSE 8000

CMD ["uvicorn", "model:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--log-level", "warning"]
