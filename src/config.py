from dataclasses import dataclass, field
from pathlib import Path
from typing import List


@dataclass(frozen=True)
class IngestionConfig:
    ws_url: str = "wss://ws.okx.com:8443/ws/v5/public"
    instrument: str = "BTC-USDT-SWAP"
    channels: List[str] = field(default_factory=lambda: ["books", "trades"])
    buffer_limit: int = 5000
    data_dir: Path = Path("./data")
    ping_interval_sec: float = 20.0
    ping_timeout_sec: float = 30.0
    base_backoff_sec: float = 1.0
    max_backoff_sec: float = 60.0
