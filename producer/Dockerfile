FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/producer/

CMD ["python", "-u", "-m", "producer.producer"]
