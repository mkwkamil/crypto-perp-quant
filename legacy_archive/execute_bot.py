import argparse
import asyncio
import atexit
import logging
import os
from pathlib import Path
import sys
import time

import polars as pl

from src.client import OKXMarketDataClient
from src.config import IngestionConfig
from src.execution_okx import (
    InstitutionalRiskGuard,
    OKXCredentials,
    OKXV5ExecutionGateway,
    RiskLimits,
)
from src.live_paper import LivePaperExecutionEngine
from src.lock import CollectorLock
from src.research import MicrostructureResearchEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("OKXIngestor.ExecuteBot")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX V5 HFT Execution Bot & Institutional Risk Guard (DRY_RUN / DEMO / LIVE)"
    )
    parser.add_argument(
        "--mode",
        type=str,
        default="DRY_RUN",
        choices=["DRY_RUN", "DEMO", "LIVE"],
        help="Execution mode: DRY_RUN (local signed packets), DEMO (OKX Simulated Trading), LIVE (Real OKX)",
    )
    parser.add_argument(
        "--instrument",
        type=str,
        default="BTC-USDT-SWAP",
        help="Target OKX instrument ID",
    )
    parser.add_argument(
        "--contracts",
        type=int,
        default=1,
        help="Number of contracts per order (1 contract = 0.01 BTC on BTC-USDT-SWAP)",
    )
    parser.add_argument(
        "--max-daily-loss-usd",
        type=float,
        default=150.0,
        help="Hard daily loss Kill-Switch threshold in USD",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run full cryptographic, RiskGuard Kill-Switch, and stream execution audit",
    )
    parser.add_argument(
        "--test-demo-api",
        action="store_true",
        help="Connect to OKX V5 Demo API, check balance, and test Post-Only order lifecycle",
    )
    return parser.parse_args()


def run_demo_api_test(args: argparse.Namespace) -> None:
    creds = OKXCredentials.from_env()
    if not creds.is_configured():
        print("[ERROR] Missing OKX_API_KEY / OKX_API_SECRET / OKX_API_PASSPHRASE in .env")
        return

    gw = OKXV5ExecutionGateway(
        mode="DEMO",
        instrument=args.instrument,
        contracts=args.contracts,
        credentials=creds,
    )
    print("\n================ OKX V5 DEMO API LIVE CONNECTIVITY TEST ================")
    bal_resp = gw.get_account_balance_sync()
    if bal_resp.get("code") in ("50119", "50101"):
        print(f"   [DIAGNOSTIC] Primary endpoint www.okx.com (DEMO) returned {bal_resp.get('code')}: {bal_resp.get('msg')}")
        probe_configs = [
            ("https://eea.okx.com", "DEMO", "EEA Demo Trading (eea.okx.com + x-simulated-trading: 1)"),
            ("https://my.okx.com", "DEMO", "MY Demo Trading (my.okx.com + x-simulated-trading: 1)"),
            ("https://www.okx.com", "LIVE", "Global Live Account (www.okx.com without simulated header)"),
            ("https://eea.okx.com", "LIVE", "EEA Live Account (eea.okx.com without simulated header)"),
        ]
        for base_u, probe_mode, label in probe_configs:
            probe_gw = OKXV5ExecutionGateway(
                mode=probe_mode,
                instrument=args.instrument,
                contracts=args.contracts,
                credentials=creds,
                base_url=base_u,
            )
            p_resp = probe_gw.get_account_balance_sync()
            print(f"   -> Probe [{label}]: code={p_resp.get('code')} | msg={p_resp.get('msg')}")
            if p_resp.get("code") == "0" and probe_mode == "DEMO":
                gw = probe_gw
                bal_resp = p_resp
                break

    print(f"1. Account Balance Check : code={bal_resp.get('code')} | msg={bal_resp.get('msg')} | latency={bal_resp.get('ack_latency_ms')}ms")
    if bal_resp.get("data"):
        total_eq = bal_resp["data"][0].get("totalEq", "0")
        print(f"   Total Demo Equity USD : ${float(total_eq or 0):,.2f}")

    pos_resp = gw.get_positions_sync()
    print(f"2. Open Positions Check  : code={pos_resp.get('code')} | active_positions={len(pos_resp.get('data', []))}")

    cfg_resp = gw.get_account_config_sync()
    if cfg_resp.get("data"):
        cfg_d = cfg_resp["data"][0]
        print(
            f"   Account Config        : acctLv={cfg_d.get('acctLv')} | posMode={cfg_d.get('posMode')} "
            f"| perm={cfg_d.get('perm')} | level={cfg_d.get('level')}"
        )

    ticker_resp = gw.get_ticker_sync()
    ticker_data = (ticker_resp.get("data") or [{}])[0]
    best_bid = float(ticker_data.get("bidPx") or 75000.0)
    safe_test_px = round(best_bid - 150.0, 1)
    print(f"   Live Demo BestBid     : ${best_bid:,.1f} | Safe Passive Test Px: ${safe_test_px:,.1f}")

    ok_ord, cl_id, ord_resp = gw.place_maker_entry_sync(
        side=1, limit_px=safe_test_px, spread=0.1, latency_ms=100
    )
    ord_data = (ord_resp.get("data") or [{}])[0]
    print(
        f"3. Place Post-Only Order : ok={ok_ord} | code={ord_resp.get('code')} | msg={ord_resp.get('msg')} "
        f"| ordId={ord_data.get('ordId')} | clOrdId={cl_id} "
        f"| sCode={ord_data.get('sCode')} | sMsg={ord_data.get('sMsg')} "
        f"| latency={ord_resp.get('ack_latency_ms')}ms"
    )
    if ord_resp.get("code") == "50124":
        print(
            "   [EEA MiCA INFO] Derivative SWAP trading returned 50124 on eea.okx.com. "
            "Switching execution instrument to EEA-compliant Spot [BTC-USDC (cash)]..."
        )
        gw.instrument = "BTC-USDC"
        gw.td_mode = "cash"
        usdc_ticker = gw.get_ticker_sync()
        usdc_td = (usdc_ticker.get("data") or [{}])[0]
        usdc_bid = float(usdc_td.get("bidPx") or best_bid)
        safe_test_px = round(usdc_bid - 150.0, 1)
        print(f"   BTC-USDC Demo BestBid : ${usdc_bid:,.1f} | Safe Passive Test Px: ${safe_test_px:,.1f}")
        ok_ord, cl_id, ord_resp = gw.place_maker_entry_sync(
            side=1, limit_px=safe_test_px, spread=0.1, latency_ms=100
        )
        ord_data = (ord_resp.get("data") or [{}])[0]
        print(
            f"   -> BTC-USDC Post-Only : ok={ok_ord} | code={ord_resp.get('code')} "
            f"| ordId={ord_data.get('ordId')} | clOrdId={cl_id} "
            f"| sCode={ord_data.get('sCode')} | sMsg={ord_data.get('sMsg')} "
            f"| latency={ord_resp.get('ack_latency_ms')}ms"
        )

    if ok_ord and ord_data.get("sCode") == "0":
        am_resp = gw.amend_maker_order_sync(cl_ord_id=cl_id, new_px=safe_test_px + 1.0)
        am_data = (am_resp.get("data") or [{}])[0]
        print(
            f"4. Amend Post-Only Order : code={am_resp.get('code')} "
            f"| sCode={am_data.get('sCode')} | newPx=${safe_test_px + 1.0:.1f} "
            f"| latency={am_resp.get('ack_latency_ms')}ms"
        )
        can_resp = gw.cancel_maker_order_sync(cl_ord_id=cl_id)
        can_data = (can_resp.get("data") or [{}])[0]
        print(
            f"5. Cancel Post-Only Order: code={can_resp.get('code')} "
            f"| sCode={can_data.get('sCode')} | ordId={can_data.get('ordId')} "
            f"| latency={can_resp.get('ack_latency_ms')}ms"
        )
    print("========================================================================\n")


def run_self_test(args: argparse.Namespace) -> None:
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_width_chars(240)

    print("\n================ 1. OKX V5 CRYPTOGRAPHIC & PAYLOAD SELF-TEST ================")
    creds = OKXCredentials.from_env()
    limits = RiskLimits(max_daily_loss_usd=args.max_daily_loss_usd)
    guard = InstitutionalRiskGuard(limits=limits)
    audit_path = Path("okx_execution_audit.jsonl")
    if audit_path.exists():
        audit_path.unlink()

    gw = OKXV5ExecutionGateway(
        mode="DRY_RUN",
        instrument=args.instrument,
        contracts=args.contracts,
        credentials=creds,
        risk_guard=guard,
        audit_log_path=audit_path,
    )

    ok_entry, cl_id, entry_resp = gw.place_maker_entry_sync(
        side=1, limit_px=76850.0, spread=0.1, latency_ms=142
    )
    amend_resp = gw.amend_maker_order_sync(cl_ord_id=cl_id, new_px=76851.0)
    cancel_resp = gw.cancel_maker_order_sync(cl_ord_id=cl_id)
    close_resp = gw.close_position_sync(
        open_side=1,
        exit_px=76988.3,
        is_taker_exit=False,
        net_bps=14.0,
        net_usd=14.0,
    )

    print(f"  API Keys in .env/Env : {creds.is_configured()}")
    print(f"  Post-Only Entry OK   : {ok_entry} | clOrdId={cl_id} | sig={entry_resp.get('signature_preview')}")
    print(f"  Amend Order Status   : code={amend_resp.get('code')} | msg={amend_resp.get('msg')}")
    print(f"  Cancel Order Status  : code={cancel_resp.get('code')} | msg={cancel_resp.get('msg')}")
    print(f"  Close Position Status: code={close_resp.get('code')} | ack_latency={close_resp.get('ack_latency_ms')}ms")

    print("\n================ 2. INSTITUTIONAL RISK GUARD & KILL-SWITCH AUDIT ================")
    test_guard = InstitutionalRiskGuard(
        limits=RiskLimits(
            max_daily_loss_usd=50.0,
            max_daily_loss_bps=30.0,
            max_consecutive_losses=3,
            max_position_contracts=5,
            max_allowed_latency_ms=1000,
            max_spread_bps=2.5,
        )
    )
    c1 = test_guard.check_pre_trade(contracts=1, mark_px=76800.0, spread=0.1, latency_ms=140)
    c2 = test_guard.check_pre_trade(contracts=1, mark_px=76800.0, spread=0.1, latency_ms=2500)
    c3 = test_guard.check_pre_trade(contracts=1, mark_px=76800.0, spread=35.0, latency_ms=140)
    c4 = test_guard.check_pre_trade(contracts=20, mark_px=76800.0, spread=0.1, latency_ms=140)
    test_guard.record_closed_trade(net_bps=-35.0, net_usd=-55.0)
    c5 = test_guard.check_pre_trade(contracts=1, mark_px=76800.0, spread=0.1, latency_ms=140)

    print(f"  Normal Conditions (140ms, 0.1 spread) : allowed={c1[0]} ({c1[1]})")
    print(f"  High Latency Spike (2500ms > 1000ms)  : allowed={c2[0]} ({c2[1]})")
    print(f"  Wide Spread Spike ($35.0 > 2.5bps)    : allowed={c3[0]} ({c3[1]})")
    print(f"  Excessive Size (20 > 5 contracts)     : allowed={c4[0]} ({c4[1]})")
    print(f"  After -$55 Daily Loss (Kill-Switch)   : allowed={c5[0]} ({c5[1]})")

    print("\n================ 3. FULL STREAM REPLAY THROUGH OKX V5 GATEWAY ================")
    research = MicrostructureResearchEngine(data_dir=args.data_dir)
    df = research.build_synchronized_dataset()
    if df.is_empty():
        print("  [WARN] Dataset is empty.")
        return

    engine = LivePaperExecutionEngine(
        instrument=args.instrument,
        exec_mode="DRY_RUN",
        contracts=args.contracts,
    )
    for r in df.to_dicts():
        ob_rec = {
            "bestBid": r["bestBid"],
            "bestAsk": r["bestAsk"],
            "bidVolTop1": r.get("bidVolTop1", 20.0),
            "askVolTop1": r.get("askVolTop1", 20.0),
            "session_end_ts": r.get("session_end_ts", int(r["ts"]) + 999999),
        }
        sig_rec = {
            "ts": r["ts"],
            "latencyMs": r.get("latencyMs", 142),
            "midPrice": r["midPrice"],
            "microPrice": r["microPrice"],
            "ofiTick": r["ofiTick"],
            "cvdWindow60s": r["cvdWindow60s"],
            "imbalanceTop10": r["imbalanceTop10"],
            "imbalanceTop50": r["imbalanceTop50"],
        }
        if r.get("tradeMinPx") is not None:
            engine.on_trade(
                px=float(r["tradeMinPx"]),
                sz=float(r.get("sellVolBucket", 0.0)),
                side="sell",
                ts=int(r["ts"]),
            )
        if r.get("tradeMaxPx") is not None:
            engine.on_trade(
                px=float(r["tradeMaxPx"]),
                sz=float(r.get("buyVolBucket", 0.0)),
                side="buy",
                ts=int(r["ts"]),
            )
        engine.on_tick(ob_rec, sig_rec)

    summary = engine.status_summary()
    print(pl.DataFrame([summary]))
    print(f"\n  Audit Log Written To : {audit_path.resolve()} ({sum(1 for _ in audit_path.open())} signed events)")


async def run_live_bot(args: argparse.Namespace) -> None:
    creds = OKXCredentials.from_env()
    if args.mode in ("DEMO", "LIVE") and not creds.is_configured():
        logger.warning(
            f"Mode={args.mode} requested, but OKX_API_KEY / OKX_API_SECRET / OKX_API_PASSPHRASE "
            "not found in environment or .env file. Falling back to signed DRY_RUN mode."
        )

    config = IngestionConfig(
        instrument=args.instrument,
        data_dir=args.data_dir,
        exec_mode=args.mode,
        contracts=args.contracts,
    )
    lock_file = config.data_dir / ".collector.lock"
    lock = CollectorLock(lock_file)
    meta = {
        "pid": os.getpid(),
        "instrument": config.instrument,
        "exec_mode": config.exec_mode,
        "start_ts": int(time.time()),
        "source": "execute_bot_cli",
    }
    if not lock.acquire(meta):
        _, info = CollectorLock.get_status(lock_file)
        existing_pid = info.get("pid", "nieznany")
        existing_inst = info.get("instrument", "nieznany")
        logger.error(
            f"Kolektor/Bot jest już aktywny w innym procesie (PID: {existing_pid}, instrument: {existing_inst}). "
            f"Zatrzymanie drugiego procesu, aby zapobiec konfliktom zapytań i zleceń."
        )
        sys.exit(1)

    atexit.register(lock.release)
    client = OKXMarketDataClient(config)
    client.buffer.live_paper.gateway.risk_guard.limits = RiskLimits(
        max_daily_loss_usd=args.max_daily_loss_usd
    )
    logger.info(
        f"Starting OKX V5 Execution Bot | mode={args.mode} | instrument={args.instrument} "
        f"| contracts={args.contracts} | max_daily_loss=${args.max_daily_loss_usd}"
    )
    try:
        await client.run()
    finally:
        lock.release()


def main() -> None:
    args = parse_args()
    if args.test_demo_api:
        run_demo_api_test(args)
        return
    if args.self_test:
        run_self_test(args)
        return
    try:
        asyncio.run(run_live_bot(args))
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
