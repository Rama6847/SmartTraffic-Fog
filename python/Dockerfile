FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY cloud_sync.py .
COPY fog_service.py .

CMD ["python", "-u", "fog_service.py"]
