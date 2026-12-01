FROM python:3.11-slim

WORKDIR /app
COPY monitor.py .

ENV PYTHONUNBUFFERED=1

CMD ["python", "-u", "monitor.py"]
