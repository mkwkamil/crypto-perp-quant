FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /app/requirements.txt

COPY . /app

RUN mkdir -p /app/data

EXPOSE 8050

CMD ["python", "cloud_runner.py", "--host", "0.0.0.0", "--port", "8050", "--instrument", "BTC-USDT-SWAP", "--flush-interval", "30.0", "--exec-mode", "DEMO"]
