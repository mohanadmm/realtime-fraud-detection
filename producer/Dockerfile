FROM python:3.11-slim
RUN pip install --no-cache-dir kafka-python==2.0.2
WORKDIR /app
COPY producer.py .
CMD ["python", "-u", "producer.py"]
