FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY collector_service.py .

VOLUME ["/app/data"]

ENTRYPOINT ["python", "collector_service.py"]
CMD ["--instruments", "BTC-USDC,ETH-USDC,SOL-USDC", "--swaps", "BTC-USDT-SWAP,ETH-USDT-SWAP,SOL-USDT-SWAP", "--data-dir", "/app/data"]
