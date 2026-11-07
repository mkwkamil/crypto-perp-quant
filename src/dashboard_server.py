import asyncio
from dataclasses import asdict
import json
from pathlib import Path
import time
from typing import Dict, List, Optional
from urllib.parse import parse_qs, urlparse

import polars as pl

from src.optimizer import StrategyParams, build_parametric_signal
from src.research import MicrostructureResearchEngine
from src.strategy import (
    STRATEGIES,
    ExecutionConfig,
    HFTBacktestEngine,
)


class DashboardDataService:
    def __init__(
        self,
        data_dir: Path = Path("./data"),
        config_file: Path = Path("best_strategy_config.json"),
    ):
        self.data_dir = data_dir
        self.config_file = config_file
        self.research = MicrostructureResearchEngine(data_dir=data_dir)
        self._cached_df: Optional[pl.DataFrame] = None
        self._cached_health: Optional[Dict[str, object]] = None
        self._cached_ic: Optional[List[Dict[str, object]]] = None
        self._cached_patterns: Optional[List[Dict[str, object]]] = None
        self._last_load_ts: float = 0.0
        self._cache_ttl_sec: float = 4.0

    def _ensure_dataset(self, force: bool = False) -> pl.DataFrame:
        now = time.time()
        if (
            not force
            and self._cached_df is not None
            and (now - self._last_load_ts) < self._cache_ttl_sec
        ):
            return self._cached_df

        df = self.research.build_synchronized_dataset()
        health = self.research.validate_dataset_health()
        ic_df = self.research.compute_feature_ic(df) if not df.is_empty() else pl.DataFrame()
        pat_df = (
            self.research.evaluate_alpha_patterns(df)
            if not df.is_empty()
            else pl.DataFrame()
        )

        self._cached_df = df
        self._cached_health = health
        self._cached_ic = ic_df.to_dicts() if not ic_df.is_empty() else []
        self._cached_patterns = pat_df.to_dicts() if not pat_df.is_empty() else []
        self._last_load_ts = now
        return df

    def load_best_config(self) -> Dict[str, object]:
        if self.config_file.exists():
            try:
                return json.loads(self.config_file.read_text(encoding="utf-8"))
            except Exception:
                pass
        return {
            "family": "Extreme_Book_Pressure",
            "imb_threshold": 0.6,
            "flow_threshold": 1.0,
            "tp_bps": 18.0,
            "sl_bps": 25.0,
            "max_hold_ms": 600000,
            "maker_fee_bps": 2.0,
        }

    def build_dashboard_payload(self, query_params: Dict[str, List[str]]) -> Dict[str, object]:
        force_reload = query_params.get("refresh", ["0"])[0] == "1"
        df = self._ensure_dataset(force=force_reload)
        best_cfg = self.load_best_config()

        if df.is_empty():
            return {
                "status": "empty",
                "server_ts": int(time.time() * 1000),
                "health": self._cached_health or {},
                "best_config": best_cfg,
            }

        mode = query_params.get("mode", ["MAKER"])[0].upper()
        maker_fee_bps = float(
            query_params.get("maker_fee_bps", [str(best_cfg.get("maker_fee_bps", 2.0))])[0]
        )
        taker_fee_bps = float(query_params.get("taker_fee_bps", ["5.0"])[0])
        tp_bps = float(
            query_params.get("tp_bps", [str(best_cfg.get("tp_bps", 18.0))])[0]
        )
        sl_bps = float(
            query_params.get("sl_bps", [str(best_cfg.get("sl_bps", 25.0))])[0]
        )
        max_hold_ms = int(
            query_params.get("max_hold_ms", [str(best_cfg.get("max_hold_ms", 600000))])[0]
        )
        latency_ms = int(query_params.get("latency_ms", ["150"])[0])
        selected_strategy = query_params.get(
            "strategy", ["Institutional_Ensemble_Alpha"]
        )[0]

        exec_cfg = ExecutionConfig(
            mode=mode,
            maker_fee_bps=maker_fee_bps,
            taker_fee_bps=taker_fee_bps,
            execution_latency_ms=latency_ms,
            strict_maker_fill=True,
            tp_bps=tp_bps,
            sl_bps=sl_bps,
            max_hold_ms=max_hold_ms,
        )
        engine = HFTBacktestEngine(exec_cfg)
        rows_dict = df.to_dicts()

        strategy_summaries = []
        selected_trades = []

        opt_params = StrategyParams(
            family=str(best_cfg.get("family", "Extreme_Book_Pressure")),
            imb_threshold=float(best_cfg.get("imb_threshold", 0.6)),
            flow_threshold=float(best_cfg.get("flow_threshold", 1.0)),
            tp_bps=tp_bps,
            sl_bps=sl_bps,
            max_hold_ms=max_hold_ms,
        )
        opt_sig_fn = build_parametric_signal(opt_params)
        opt_trades = engine.simulate_custom_signal(
            rows_dict, "Optimized_Best_Config", opt_sig_fn
        )
        strategy_summaries.append(
            engine.summarize_trades("Optimized_Best_Config", opt_trades, mode)
        )
        if selected_strategy == "Optimized_Best_Config":
            selected_trades = opt_trades

        for strat_name, sig_fn in STRATEGIES.items():
            trades = engine.simulate_custom_signal(rows_dict, strat_name, sig_fn)
            strategy_summaries.append(
                engine.summarize_trades(strat_name, trades, mode)
            )
            if strat_name == selected_strategy:
                selected_trades = trades

        if not selected_trades and selected_strategy not in STRATEGIES:
            selected_trades = opt_trades

        total_rows = len(df)
        step = max(1, total_rows // 350)
        sampled_df = df.gather_every(step)

        chart_series = {
            "ts": sampled_df["ts"].to_list(),
            "midPrice": [round(float(x), 2) for x in sampled_df["midPrice"].to_list()],
            "microPrice": [round(float(x), 2) for x in sampled_df["microPrice"].to_list()],
            "imbalanceTop1": [
                round(float(x), 4) for x in sampled_df["imbalanceTop1"].to_list()
            ],
            "imbalanceTop10": [
                round(float(x), 4) for x in sampled_df["imbalanceTop10"].to_list()
            ],
            "imbalanceTop50": [
                round(float(x), 4) for x in sampled_df["imbalanceTop50"].to_list()
            ],
            "ofiZScore": [
                round(float(x), 3) for x in sampled_df["ofiZScore"].to_list()
            ],
            "cvdWindow60s": [
                round(float(x), 3) for x in sampled_df["cvdWindow60s"].to_list()
            ],
        }

        equity_curve = []
        cum_gross = 0.0
        cum_net = 0.0
        cum_usd = 0.0
        peak_net = 0.0
        for idx, t in enumerate(selected_trades, start=1):
            cum_gross += t.gross_bps
            cum_net += t.net_bps
            cum_usd += t.net_usd
            if cum_net > peak_net:
                peak_net = cum_net
            dd = peak_net - cum_net
            equity_curve.append(
                {
                    "trade_num": idx,
                    "exit_ts": t.exit_ts,
                    "cum_gross_bps": round(cum_gross, 2),
                    "cum_net_bps": round(cum_net, 2),
                    "cum_net_usd": round(cum_usd, 2),
                    "drawdown_bps": round(dd, 2),
                }
            )

        last_row = df.row(-1, named=True)
        latest_snapshot = {
            "ts": int(last_row["ts"]),
            "midPrice": round(float(last_row["midPrice"]), 2),
            "bestBid": round(float(last_row["bestBid"]), 2),
            "bestAsk": round(float(last_row["bestAsk"]), 2),
            "spread": round(float(last_row["spread"]), 4),
            "microPrice": round(float(last_row["microPrice"]), 2),
            "microPricePremiumBps": round(
                float(last_row["microPricePremiumBps"]), 4
            ),
            "imbalanceTop1": round(float(last_row["imbalanceTop1"]), 4),
            "imbalanceTop5": round(float(last_row["imbalanceTop5"]), 4),
            "imbalanceTop10": round(float(last_row["imbalanceTop10"]), 4),
            "imbalanceTop50": round(float(last_row["imbalanceTop50"]), 4),
            "ofiTick": round(float(last_row["ofiTick"]), 2),
            "ofiZScore": round(float(last_row["ofiZScore"]), 3),
            "cvdWindow1s": round(float(last_row["cvdWindow1s"]), 3),
            "cvdWindow5s": round(float(last_row["cvdWindow5s"]), 3),
            "cvdWindow60s": round(float(last_row["cvdWindow60s"]), 3),
            "takerBuyRatio5s": round(float(last_row["takerBuyRatio5s"]), 4),
            "takerBuyRatio60s": round(float(last_row["takerBuyRatio60s"]), 4),
            "liqNetDelta60s": round(float(last_row["liqNetDelta60s"]), 4),
            "trend300sBps": round(float(last_row["trend300sBps"]), 2),
            "latencyMs": int(last_row["latencyMs"]),
        }

        return {
            "status": "ok",
            "server_ts": int(time.time() * 1000),
            "total_ticks": total_rows,
            "active_params": {
                "strategy": selected_strategy,
                "mode": mode,
                "maker_fee_bps": maker_fee_bps,
                "taker_fee_bps": taker_fee_bps,
                "tp_bps": tp_bps,
                "sl_bps": sl_bps,
                "max_hold_ms": max_hold_ms,
                "latency_ms": latency_ms,
            },
            "best_config": best_cfg,
            "health": self._cached_health or {},
            "latest": latest_snapshot,
            "strategy_summaries": strategy_summaries,
            "trades": [asdict(t) for t in selected_trades],
            "equity_curve": equity_curve,
            "chart_series": chart_series,
            "feature_ic": self._cached_ic or [],
            "alpha_patterns": self._cached_patterns or [],
        }


class AsyncDashboardServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8050,
        data_dir: Path = Path("./data"),
        config_file: Path = Path("best_strategy_config.json"),
    ):
        self.host = host
        self.port = port
        self.service = DashboardDataService(
            data_dir=data_dir, config_file=config_file
        )
        self.ui_path = Path(__file__).parent / "dashboard_ui.html"

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not request_line:
                writer.close()
                return

            parts = request_line.decode("utf-8", errors="ignore").strip().split(" ")
            path_str = parts[1] if len(parts) > 1 else "/"

            while True:
                header_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
                if not header_line or header_line in (b"\r\n", b"\n"):
                    break

            parsed = urlparse(path_str)
            route = parsed.path
            query = parse_qs(parsed.query)

            if route == "/api/snapshot":
                payload = self.service.build_dashboard_payload(query)
                body = json.dumps(payload).encode("utf-8")
                self._send_response(writer, 200, "application/json; charset=utf-8", body)
            elif route in ("/", "/index.html"):
                if self.ui_path.exists():
                    body = self.ui_path.read_bytes()
                    self._send_response(writer, 200, "text/html; charset=utf-8", body)
                else:
                    self._send_response(
                        writer,
                        404,
                        "text/plain; charset=utf-8",
                        b"Missing src/dashboard_ui.html",
                    )
            else:
                self._send_response(
                    writer, 404, "text/plain; charset=utf-8", b"Not Found"
                )
        except Exception as exc:
            err_msg = json.dumps({"status": "error", "message": str(exc)}).encode(
                "utf-8"
            )
            self._send_response(writer, 500, "application/json; charset=utf-8", err_msg)
        finally:
            try:
                await writer.drain()
                writer.close()
            except Exception:
                pass

    @staticmethod
    def _send_response(
        writer: asyncio.StreamWriter,
        status_code: int,
        content_type: str,
        body: bytes,
    ) -> None:
        status_text = "OK" if status_code == 200 else "Error"
        headers = (
            f"HTTP/1.1 {status_code} {status_text}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Cache-Control: no-store, no-cache, must-revalidate\r\n"
            "Connection: close\r\n\r\n"
        ).encode("utf-8")
        writer.write(headers + body)

    def export_static_snapshot(
        self, output_path: Path = Path("dashboard_snapshot.html")
    ) -> Path:
        html_template = self.ui_path.read_text(encoding="utf-8")
        initial_payload = self.service.build_dashboard_payload({})
        embedded_script = (
            "<script>window.__INITIAL_SNAPSHOT__ = "
            + json.dumps(initial_payload)
            + ";</script>\n</head>"
        )
        html_out = html_template.replace("</head>", embedded_script, 1)
        output_path.write_text(html_out, encoding="utf-8")
        return output_path

    async def serve_forever(self) -> None:
        snap_path = self.export_static_snapshot()
        server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        print(
            f"\n======================================================================\n"
            f"  OKX HFT QUANTITATIVE COMMAND CENTER RUNNING AT:\n"
            f"  Live Server : http://{self.host}:{self.port}\n"
            f"  Static File : {snap_path.resolve()}\n"
            f"======================================================================\n"
        )
        async with server:
            await server.serve_forever()
