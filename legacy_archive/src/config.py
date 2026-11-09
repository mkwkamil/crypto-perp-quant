from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict


@dataclass(frozen=True)
class IngestionConfig:
    ws_url: str = "wss://ws.okx.com:443/ws/v5/public"
    instrument: str = "BTC-USDT-SWAP"
    inst_type: str = "SWAP"
    orderbook_channel: str = "books"
    trades_channel: str = "trades"
    funding_channel: str = "funding-rate"
    liquidation_channel: str = "liquidation-orders"
    orderbook_depth: int = 50
    feature_window_ms: int = 60000
    buffer_limits: Dict[str, int] = field(
        default_factory=lambda: {
            "orderbook": 5000,
            "trades": 5000,
            "funding": 500,
            "liquidations": 500,
            "signals": 5000,
            "paper_trades": 50,
        }
    )
    flush_interval_sec: float = 60.0
    telemetry_interval_sec: float = 60.0
    data_dir: Path = Path("./data")
    ping_interval_sec: float = 20.0
    ping_timeout_sec: float = 30.0
    base_backoff_sec: float = 1.0
    max_backoff_sec: float = 60.0
    exec_mode: str = "DRY_RUN"
    contracts: int = 1

    def __post_init__(self) -> None:
        if not self.instrument.endswith("-SWAP") and self.inst_type == "SWAP":
            object.__setattr__(self, "inst_type", "SPOT")
