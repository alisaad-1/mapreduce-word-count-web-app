FROM python:3.12-slim

WORKDIR /app
COPY app.py make_dataset.py worker_server.py ./

ENV HOST=0.0.0.0 \
    PORT=8000 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

EXPOSE 8000
CMD ["python", "app.py"]
