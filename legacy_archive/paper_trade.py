import argparse
import asyncio
import json
import logging
from pathlib import Path
import time

import polars as pl

from src.live_paper import LivePaperExecutionEngine
from src.optimizer import StrategyParams, WalkForwardOptimizer
from src.research import MicrostructureResearchEngine
from src.storage import ParquetStorageEngine
from src.strategy import HFTBacktestEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX HFT Phase 4 & 6: Live Paper Execution & Stream Replay Monitor"
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    parser.add_argument(
        "--config-file",
        type=Path,
        default=Path("best_strategy_config.json"),
        help="Path to optimized strategy configuration JSON",
    )
    parser.add_argument(
        "--watch",
        action="store_true",
        help="Continuously poll dataset every 10s as main.py flushes new Parquet files",
    )
    parser.add_argument(
        "--replay-stream",
        action="store_true",
        help="Replay recorded L2 ticks through LivePaperExecutionEngine state machine",
    )
    return parser.parse_args()


def load_best_params(config_file: Path) -> tuple[StrategyParams, float]:
    if config_file.exists():
        raw = json.loads(config_file.read_text(encoding="utf-8"))
        return (
            StrategyParams(
                family=str(raw.get("family", "Extreme_Book_Pressure")),
                imb_threshold=float(raw.get("imb_threshold", 0.60)),
                flow_threshold=float(raw.get("flow_threshold", 1.0)),
                tp_bps=float(raw.get("tp_bps", 18.0)),
                sl_bps=float(raw.get("sl_bps", 25.0)),
                max_hold_ms=int(raw.get("max_hold_ms", 600000)),
            ),
            float(raw.get("maker_fee_bps", 2.0)),
        )
    return (
        StrategyParams(
            family="Extreme_Book_Pressure",
            imb_threshold=0.60,
            flow_threshold=1.0,
            tp_bps=18.0,
            sl_bps=25.0,
            max_hold_ms=600000,
        ),
        2.0,
    )


def evaluate_once(data_dir: Path, params: StrategyParams, maker_fee_bps: float) -> None:
    research = MicrostructureResearchEngine(data_dir=data_dir)
    df = research.build_synchronized_dataset()
    if df.is_empty():
        print("[PAPER TRADER] Waiting for Parquet data...")
        return

    opt = WalkForwardOptimizer(
        maker_fee_bps=maker_fee_bps,
        execution_latency_ms=150,
        strict_maker_fill=True,
    )
    trades = opt._simulate_custom(df.to_dicts(), params)
    summary = HFTBacktestEngine.summarize_trades(params.family, trades, "MAKER")

    latest_mid = float(df["midPrice"][-1])
    print(
        f"[PAPER TRADER] Ticks={len(df)} | LatestMid={latest_mid:.1f} "
        f"| Strategy={params.family}(imb={params.imb_threshold}, tp={params.tp_bps}, sl={params.sl_bps}, fee={maker_fee_bps}bps) "
        f"| Trades={summary['trades']} | WinRate={summary['win_rate_pct']}% "
        f"| Gross={summary['gross_bps']:+.2f}bps | Fees={summary['fees_bps']:.2f}bps "
        f"| Net={summary['net_bps']:+.2f}bps (${summary['net_usd']:+.2f}) "
        f"| PF={summary['profit_factor']} | Sharpe={summary['sharpe']}"
    )


async def replay_stream(data_dir: Path, config_file: Path) -> None:
    research = MicrostructureResearchEngine(data_dir=data_dir)
    df = research.build_synchronized_dataset()
    if df.is_empty():
        print("[REPLAY] Dataset is empty.")
        return

    jsonl_path = Path("live_paper_trades.jsonl")
    if jsonl_path.exists():
        jsonl_path.unlink()

    engine = LivePaperExecutionEngine(
        instrument="BTC-USDT-SWAP",
        config_file=config_file,
        jsonl_log_path=jsonl_path,
    )
    storage = ParquetStorageEngine(data_dir=data_dir)
    paper_batch = []

    paper_dir = data_dir / "stream=paper_trades"
    if paper_dir.exists():
        for p in paper_dir.rglob("*.parquet"):
            p.unlink()

    rows = df.to_dicts()
    for r in rows:
        ob_rec = {
            "bestBid": r["bestBid"],
            "bestAsk": r["bestAsk"],
            "bidVolTop1": r.get("bidVolTop1", 20.0),
            "askVolTop1": r.get("askVolTop1", 20.0),
            "session_end_ts": r.get("session_end_ts", int(r["ts"]) + 999999),
        }
        sig_rec = {
            "ts": r["ts"],
            "midPrice": r["midPrice"],
            "microPrice": r["microPrice"],
            "ofiTick": r["ofiTick"],
            "cvdWindow60s": r["cvdWindow60s"],
            "imbalanceTop10": r["imbalanceTop10"],
            "imbalanceTop50": r["imbalanceTop50"],
        }
        if r.get("tradeMinPx") is not None:
            tr_closed = engine.on_trade(
                px=float(r["tradeMinPx"]),
                sz=float(r.get("sellVolBucket", 0.0)),
                side="sell",
                ts=int(r["ts"]),
            )
            if tr_closed is not None:
                paper_batch.append(tr_closed)
        if r.get("tradeMaxPx") is not None:
            tr_closed = engine.on_trade(
                px=float(r["tradeMaxPx"]),
                sz=float(r.get("buyVolBucket", 0.0)),
                side="buy",
                ts=int(r["ts"]),
            )
            if tr_closed is not None:
                paper_batch.append(tr_closed)

        tick_closed = engine.on_tick(ob_rec, sig_rec)
        if tick_closed is not None:
            paper_batch.append(tick_closed)

    if paper_batch:
        storage.schedule_flush("paper_trades", paper_batch)
        await storage.wait_all()

    summary = engine.status_summary()
    print(f"\n=== LIVE PAPER EXECUTION STATE MACHINE REPLAY SUMMARY ===")
    print(pl.DataFrame([summary]))


def main() -> None:
    args = parse_args()
    if args.replay_stream:
        asyncio.run(replay_stream(args.data_dir, args.config_file))
        return

    params, fee_bps = load_best_params(args.config_file)
    if not args.watch:
        evaluate_once(args.data_dir, params, fee_bps)
        return

    try:
        while True:
            params, fee_bps = load_best_params(args.config_file)
            evaluate_once(args.data_dir, params, fee_bps)
            time.sleep(10.0)
    except KeyboardInterrupt:
        print("\n[PAPER TRADER] Stopped.")


if __name__ == "__main__":
    main()
