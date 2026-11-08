import asyncio
from dataclasses import asdict
import json
from pathlib import Path
import time
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

import polars as pl

from src.execution_okx import (
    OKXCredentials,
    OKXV5ExecutionGateway,
    RiskLimits,
)
from src.optimizer import StrategyParams, build_parametric_signal
from src.research import MicrostructureResearchEngine
from src.strategy import (
    STRATEGIES,
    ExecutionConfig,
    HFTBacktestEngine,
)

HORIZONS_SEC = [60, 120, 180, 300, 600, 900, 1200, 1800]
HORIZON_LABELS = ["1m", "2m", "3m", "5m", "10m", "15m", "20m", "30m"]


class DashboardDataService:
    def __init__(
        self,
        data_dir: Path = Path("./data"),
        config_file: Path = Path("best_strategy_config.json"),
        audit_file: Path = Path("okx_execution_audit.jsonl"),
    ):
        self.data_dir = data_dir
        self.config_file = config_file
        self.audit_file = audit_file
        self.research = MicrostructureResearchEngine(data_dir=data_dir)
        self._cached_df: Optional[pl.DataFrame] = None
        self._cached_horizon_df: Optional[pl.DataFrame] = None
        self._cached_health: Optional[Dict[str, Any]] = None
        self._cached_ic: Optional[List[Dict[str, Any]]] = None
        self._cached_patterns: Optional[List[Dict[str, Any]]] = None
        self._last_load_ts: float = 0.0
        self._cache_ttl_sec: float = 5.0
        self.risk_limits = RiskLimits()

    @staticmethod
    def _compute_multi_horizon_df(df: pl.DataFrame) -> pl.DataFrame:
        if df.is_empty():
            return df
        base = df.sort("ts").with_columns(
            pl.col("priceChange5sBps")
            .rolling_std(window_size=120, min_samples=5)
            .fill_null(1.0)
            .alias("vol60sBps")
        )
        result = base
        rev_exprs = []
        for h_sec, h_lbl in zip(HORIZONS_SEC, HORIZON_LABELS):
            delta_ms = h_sec * 1000
            t_col = f"target_ts_{h_lbl}"
            lookup = base.select(
                [
                    pl.col("session_id"),
                    (pl.col("ts") - delta_ms).alias(t_col),
                    pl.col("midPrice").alias(f"mid_fwd_{h_lbl}"),
                ]
            ).sort(t_col)
            result = result.join_asof(
                lookup,
                left_on="ts",
                right_on=t_col,
                by="session_id",
                strategy="forward",
                tolerance=delta_ms // 2,
                check_sortedness=False,
            ).with_columns(
                (
                    (pl.col(f"mid_fwd_{h_lbl}") - pl.col("midPrice"))
                    / pl.col("midPrice")
                    * 10_000.0
                ).alias(f"ret_{h_lbl}_bps")
            )
            win_ticks = max(10, int(h_sec * 2.1))
            rev_exprs.extend(
                [
                    pl.col("midPrice")
                    .reverse()
                    .rolling_max(window_size=win_ticks, min_samples=2)
                    .reverse()
                    .over("session_id")
                    .alias(f"max_px_{h_lbl}"),
                    pl.col("midPrice")
                    .reverse()
                    .rolling_min(window_size=win_ticks, min_samples=2)
                    .reverse()
                    .over("session_id")
                    .alias(f"min_px_{h_lbl}"),
                ]
            )
        result = result.with_columns(rev_exprs)
        return result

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
        ic_df = (
            self.research.compute_feature_ic(df) if not df.is_empty() else pl.DataFrame()
        )
        pat_df = (
            self.research.evaluate_alpha_patterns(df)
            if not df.is_empty()
            else pl.DataFrame()
        )
        h_df = self._compute_multi_horizon_df(df) if not df.is_empty() else df

        self._cached_df = df
        self._cached_horizon_df = h_df
        self._cached_health = health
        self._cached_ic = ic_df.to_dicts() if not ic_df.is_empty() else []
        self._cached_patterns = pat_df.to_dicts() if not pat_df.is_empty() else []
        self._last_load_ts = now
        return df

    def load_best_config(self) -> Dict[str, Any]:
        if self.config_file.exists():
            try:
                return json.loads(self.config_file.read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError):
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

    def save_best_config(self, new_cfg: Dict[str, Any]) -> Dict[str, Any]:
        current = self.load_best_config()
        current.update(new_cfg)
        self.config_file.write_text(
            json.dumps(current, indent=2), encoding="utf-8"
        )
        return current

    @staticmethod
    def compute_30m_pattern_discovery(
        horizon_df: pl.DataFrame,
        custom_imb: float = 0.55,
        custom_imb50: float = 0.10,
        custom_ofi: float = 0.5,
        custom_trend: float = 0.0,
        maker_roundtrip_fee_bps: float = 4.0,
    ) -> Dict[str, Any]:
        if horizon_df is None or horizon_df.is_empty():
            return {"archetypes": [], "regime_heatmap": [], "horizon_labels": HORIZON_LABELS}

        vol_q35 = float(horizon_df["vol60sBps"].quantile(0.35) or 1.0)

        archetype_defs = [
            {
                "id": "deep_whale_accum",
                "name": "1. Deep Book Whale Accumulation (L2 Top10 + Top50 EMA)",
                "category": "Arkusz L2 & Wieloryby",
                "description": "Silna zgodność płytkiego arkusza (Top10 >= 0.60) oraz głębokiego arkusza 50 poziomów (Top50 EMA >= 0.12) zgodnie z 5-minutowym trendem.",
                "recommended_params": {
                    "family": "Extreme_Book_Pressure",
                    "imb_threshold": 0.60,
                    "flow_threshold": 1.0,
                    "tp_bps": 18.0,
                    "sl_bps": 25.0,
                    "max_hold_ms": 600000,
                },
                "expr": pl.when(
                    (pl.col("imbalanceTop10") >= 0.60)
                    & (pl.col("imbalanceTop50Ema") >= 0.12)
                    & (pl.col("trend300sBps") >= -3.0)
                )
                .then(1)
                .when(
                    (pl.col("imbalanceTop10") <= -0.60)
                    & (pl.col("imbalanceTop50Ema") <= -0.12)
                    & (pl.col("trend300sBps") <= 3.0)
                )
                .then(-1)
                .otherwise(0),
            },
            {
                "id": "extreme_bbo_markup",
                "name": "2. Extreme L2 Pressure + Microprice Markup",
                "category": "Presja BBO",
                "description": "Ekstremalna nierównowaga Top10 (>= 0.68) połączona z odklejeniem Microprice od MidPrice (>= 0.004 bps) w kierunku presji.",
                "recommended_params": {
                    "family": "Extreme_Book_Pressure",
                    "imb_threshold": 0.68,
                    "flow_threshold": 1.2,
                    "tp_bps": 16.0,
                    "sl_bps": 22.0,
                    "max_hold_ms": 600000,
                },
                "expr": pl.when(
                    (pl.col("imbalanceTop10") >= 0.68)
                    & (pl.col("microPricePremiumBps") >= 0.004)
                )
                .then(1)
                .when(
                    (pl.col("imbalanceTop10") <= -0.68)
                    & (pl.col("microPricePremiumBps") <= -0.004)
                )
                .then(-1)
                .otherwise(0),
            },
            {
                "id": "ofi_cvd_impulse",
                "name": "3. Order Flow Impulse Breakout (OFI + CVD 60s)",
                "category": "Przepływ Zleceń (Order Flow)",
                "description": "Uderzenie popytu/podaży w strumieniu transakcji (CVD 60s) potwierdzone skokiem Order Flow Imbalance (OFI Z-Score >= 1.5).",
                "recommended_params": {
                    "family": "Flow_Confirmation_Imbalance",
                    "imb_threshold": 0.50,
                    "flow_threshold": 1.5,
                    "tp_bps": 15.0,
                    "sl_bps": 20.0,
                    "max_hold_ms": 480000,
                },
                "expr": pl.when(
                    (pl.col("ofiZScore") >= 1.5)
                    & (pl.col("cvdWindow60s") >= 0.8)
                    & (pl.col("imbalanceTop10") >= 0.45)
                )
                .then(1)
                .when(
                    (pl.col("ofiZScore") <= -1.5)
                    & (pl.col("cvdWindow60s") <= -0.8)
                    & (pl.col("imbalanceTop10") <= -0.45)
                )
                .then(-1)
                .otherwise(0),
            },
            {
                "id": "vol_squeeze_breakout",
                "name": "4. Volatility Squeeze Expansion (Cisza przed wybiciem)",
                "category": "Kompresja Zmienności",
                "description": "Niska zmienność 60s (dolne 35%) przy jednoczesnym jednostronnym budowaniu ściany w arkuszu (Imbalance Top10 >= 0.55).",
                "recommended_params": {
                    "family": "Extreme_Book_Pressure",
                    "imb_threshold": 0.55,
                    "flow_threshold": 0.8,
                    "tp_bps": 20.0,
                    "sl_bps": 25.0,
                    "max_hold_ms": 900000,
                },
                "expr": pl.when(
                    (pl.col("vol60sBps") <= vol_q35)
                    & (pl.col("imbalanceTop10") >= 0.55)
                    & (pl.col("imbalanceTop50Ema") >= 0.08)
                )
                .then(1)
                .when(
                    (pl.col("vol60sBps") <= vol_q35)
                    & (pl.col("imbalanceTop10") <= -0.55)
                    & (pl.col("imbalanceTop50Ema") <= -0.08)
                )
                .then(-1)
                .otherwise(0),
            },
            {
                "id": "exhaustion_mean_reversion",
                "name": "5. Exhaustion Spike Absorption (Absorpcja wystrzału 5s)",
                "category": "Mean-Reversion / Absorpcja",
                "description": "Gwałtowny ruch ceny w 5s (>= 2.5 bps), który zostaje zablokowany przez przeciwną ścianę płynności w arkuszu L2.",
                "recommended_params": {
                    "family": "Multi_Depth_Wall",
                    "imb_threshold": 0.55,
                    "flow_threshold": 1.0,
                    "tp_bps": 12.0,
                    "sl_bps": 18.0,
                    "max_hold_ms": 300000,
                },
                "expr": pl.when(
                    (pl.col("priceChange5sBps") <= -2.5)
                    & (pl.col("imbalanceTop10") >= 0.50)
                )
                .then(1)
                .when(
                    (pl.col("priceChange5sBps") >= 2.5)
                    & (pl.col("imbalanceTop10") <= -0.50)
                )
                .then(-1)
                .otherwise(0),
            },
            {
                "id": "trend_continuation_pullback",
                "name": "6. 5-Min Trend + Deep L2 Reload (Kontynuacja Trendu 10–30m)",
                "category": "Trend Makro-HFT (10–30m)",
                "description": "Wyraźny trend 5-minutowy (|trend300sBps| >= 4.0 bps) wspierany przez głębokie dokładanie płynności (Top50 EMA >= 0.14).",
                "recommended_params": {
                    "family": "Extreme_Book_Pressure",
                    "imb_threshold": 0.58,
                    "flow_threshold": 1.0,
                    "tp_bps": 22.0,
                    "sl_bps": 25.0,
                    "max_hold_ms": 1200000,
                },
                "expr": pl.when(
                    (pl.col("trend300sBps") >= 4.0)
                    & (pl.col("imbalanceTop50Ema") >= 0.14)
                    & (pl.col("imbalanceTop10") >= 0.52)
                )
                .then(1)
                .when(
                    (pl.col("trend300sBps") <= -4.0)
                    & (pl.col("imbalanceTop50Ema") <= -0.14)
                    & (pl.col("imbalanceTop10") <= -0.52)
                )
                .then(-1)
                .otherwise(0),
            },
            {
                "id": "custom_user_scanner",
                "name": f"7. Twój Własny Filtr Badawczy (Imb10>={custom_imb:.2f}, Imb50>={custom_imb50:.2f})",
                "category": "Własny Algorytm",
                "description": f"Dynamiczny skaner ustawiony suwakami: |imbalanceTop10| >= {custom_imb:.2f}, |imbalanceTop50Ema| >= {custom_imb50:.2f}, |OFI Z| >= {custom_ofi:.2f}, Trend300s >= {custom_trend:.1f} bps.",
                "recommended_params": {
                    "family": "Extreme_Book_Pressure",
                    "imb_threshold": round(custom_imb, 2),
                    "flow_threshold": round(max(0.5, custom_ofi), 2),
                    "tp_bps": 18.0,
                    "sl_bps": 25.0,
                    "max_hold_ms": 600000,
                },
                "expr": pl.when(
                    (pl.col("imbalanceTop10") >= custom_imb)
                    & (pl.col("imbalanceTop50Ema") >= custom_imb50)
                    & (pl.col("ofiZScore").abs() >= custom_ofi)
                    & (pl.col("trend300sBps") >= custom_trend)
                )
                .then(1)
                .when(
                    (pl.col("imbalanceTop10") <= -custom_imb)
                    & (pl.col("imbalanceTop50Ema") <= -custom_imb50)
                    & (pl.col("ofiZScore").abs() >= custom_ofi)
                    & (pl.col("trend300sBps") <= -custom_trend)
                )
                .then(-1)
                .otherwise(0),
            },
        ]

        archetypes_out = []
        for adef in archetype_defs:
            sub = horizon_df.with_columns(adef["expr"].alias("_sig")).filter(
                pl.col("_sig") != 0
            )
            sig_count = len(sub)
            horizon_curve = []
            best_h_label = "5m"
            best_h_gross = -999.0
            best_h_net = -999.0
            best_h_wr = 0.0

            for h_sec, h_lbl in zip(HORIZONS_SEC, HORIZON_LABELS):
                col_name = f"ret_{h_lbl}_bps"
                max_col = f"max_px_{h_lbl}"
                min_col = f"min_px_{h_lbl}"
                valid = sub.filter(
                    pl.col(col_name).is_not_null() & pl.col(max_col).is_not_null()
                )
                n_valid = len(valid)
                if n_valid == 0:
                    horizon_curve.append(
                        {
                            "horizon": h_lbl,
                            "seconds": h_sec,
                            "samples": 0,
                            "gross_bps": 0.0,
                            "net_bps": 0.0,
                            "win_rate_pct": 0.0,
                            "p75_bps": 0.0,
                            "p25_bps": 0.0,
                        }
                    )
                    continue
                mfe_series = valid.select(
                    pl.when(pl.col("_sig") == 1)
                    .then(
                        (pl.col(max_col) - pl.col("midPrice"))
                        / pl.col("midPrice")
                        * 10_000.0
                    )
                    .otherwise(
                        (pl.col("midPrice") - pl.col(min_col))
                        / pl.col("midPrice")
                        * 10_000.0
                    )
                    .alias("mfe")
                )["mfe"]
                mean_gross = float(mfe_series.mean() or 0.0)
                mean_net = mean_gross - maker_roundtrip_fee_bps
                wr = float(mfe_series.gt(maker_roundtrip_fee_bps).mean() or 0.0) * 100.0
                p75 = float(mfe_series.quantile(0.75) or 0.0)
                p25 = float(mfe_series.quantile(0.25) or 0.0)
                horizon_curve.append(
                    {
                        "horizon": h_lbl,
                        "seconds": h_sec,
                        "samples": n_valid,
                        "gross_bps": round(mean_gross, 2),
                        "net_bps": round(mean_net, 2),
                        "win_rate_pct": round(wr, 1),
                        "p75_bps": round(p75, 2),
                        "p25_bps": round(p25, 2),
                    }
                )
                score = mean_net * (wr / 100.0)
                best_score = best_h_net * (best_h_wr / 100.0) if best_h_gross > -900 else -999.0
                if score > best_score and n_valid >= 10:
                    best_h_gross = mean_gross
                    best_h_net = mean_net
                    best_h_label = h_lbl
                    best_h_wr = wr

            if best_h_gross == -999.0:
                best_h_gross = 0.0
                best_h_net = 0.0

            archetypes_out.append(
                {
                    "id": adef["id"],
                    "name": adef["name"],
                    "category": adef["category"],
                    "description": adef["description"],
                    "signals": sig_count,
                    "optimal_horizon": best_h_label,
                    "peak_gross_bps": round(best_h_gross, 2),
                    "peak_net_bps": round(best_h_net, 2),
                    "peak_win_rate_pct": round(best_h_wr, 1),
                    "recommended_params": adef["recommended_params"],
                    "horizon_curve": horizon_curve,
                }
            )

        imb_bins = [
            ("Strong Sell (<-0.55)", -1.01, -0.55),
            ("Mod Sell (-0.55..-0.20)", -0.55, -0.20),
            ("Neutral (-0.20..+0.20)", -0.20, 0.20),
            ("Mod Buy (+0.20..+0.55)", 0.20, 0.55),
            ("Strong Buy (>+0.55)", 0.55, 1.01),
        ]
        deep_bins = [
            ("Deep Bear (<-0.12)", -1.01, -0.12),
            ("Slight Bear (-0.12..-0.03)", -0.12, -0.03),
            ("Flat Book (-0.03..+0.03)", -0.03, 0.03),
            ("Slight Bull (+0.03..+0.12)", 0.03, 0.12),
            ("Deep Bull (>+0.12)", 0.12, 1.01),
        ]
        heatmap_cells = []
        for r_idx, (d_label, d_min, d_max) in enumerate(deep_bins):
            for c_idx, (i_label, i_min, i_max) in enumerate(imb_bins):
                cell_df = horizon_df.filter(
                    (pl.col("imbalanceTop50Ema") >= d_min)
                    & (pl.col("imbalanceTop50Ema") < d_max)
                    & (pl.col("imbalanceTop10") >= i_min)
                    & (pl.col("imbalanceTop10") < i_max)
                )
                cnt = len(cell_df)
                by_h = {}
                for h_lbl in ["1m", "5m", "10m", "15m", "30m"]:
                    col_n = f"ret_{h_lbl}_bps"
                    v_df = cell_df.filter(pl.col(col_n).is_not_null())
                    if len(v_df) > 0:
                        m_val = float(v_df[col_n].mean() or 0.0)
                        pos_pct = float(v_df[col_n].gt(0.0).mean() or 0.0) * 100.0
                    else:
                        m_val = 0.0
                        pos_pct = 0.0
                    by_h[h_lbl] = {
                        "mean_bps": round(m_val, 2),
                        "bull_pct": round(pos_pct, 1),
                        "samples": len(v_df),
                    }
                heatmap_cells.append(
                    {
                        "row": r_idx,
                        "col": c_idx,
                        "deep_label": d_label,
                        "imb_label": i_label,
                        "samples": cnt,
                        "horizons": by_h,
                    }
                )

        return {
            "horizon_labels": HORIZON_LABELS,
            "archetypes": archetypes_out,
            "regime_heatmap": heatmap_cells,
        }

    def read_audit_and_demo_account(self) -> Dict[str, Any]:
        creds = OKXCredentials.from_env()
        events: List[Dict[str, Any]] = []
        demo_account: Dict[str, Any] = {
            "connected": False,
            "endpoint": "https://eea.okx.com",
            "total_equity_usd": 0.0,
            "assets": [],
            "account_level": "Lv1",
            "perm": "read_only,trade",
            "last_check_ts": 0,
            "last_latency_ms": 0.0,
        }

        if self.audit_file.exists():
            try:
                lines = self.audit_file.read_text(encoding="utf-8").splitlines()
                for line in lines:
                    if not line.strip():
                        continue
                    ev = json.loads(line)
                    resp = ev.get("response", {})
                    ev_path = str(ev.get("event", ""))
                    if (
                        ev.get("mode") == "DEMO"
                        and ev_path == "/api/v5/account/balance"
                        and str(resp.get("code")) == "0"
                        and resp.get("data")
                    ):
                        d0 = resp["data"][0]
                        demo_account["connected"] = True
                        demo_account["total_equity_usd"] = round(
                            float(d0.get("totalEq") or 0.0), 2
                        )
                        demo_account["last_check_ts"] = int(ev.get("ts") or 0)
                        demo_account["last_latency_ms"] = float(
                            resp.get("ack_latency_ms") or 0.0
                        )
                        assets = []
                        for det in d0.get("details", []):
                            eq_usd = float(det.get("eqUsd") or 0.0)
                            if eq_usd > 1.0:
                                assets.append(
                                    {
                                        "ccy": det.get("ccy", ""),
                                        "availBal": round(
                                            float(det.get("availBal") or 0.0), 4
                                        ),
                                        "eqUsd": round(eq_usd, 2),
                                    }
                                )
                        demo_account["assets"] = sorted(
                            assets, key=lambda x: x["eqUsd"], reverse=True
                        )
                    elif (
                        ev.get("mode") == "DEMO"
                        and ev_path == "/api/v5/account/config"
                        and str(resp.get("code")) == "0"
                        and resp.get("data")
                    ):
                        c0 = resp["data"][0]
                        demo_account["account_level"] = str(c0.get("level", "Lv1"))
                        demo_account["perm"] = str(c0.get("perm", "read_only,trade"))

                for line in reversed(lines[-80:]):
                    if not line.strip():
                        continue
                    ev = json.loads(line)
                    resp = ev.get("response", {})
                    data_arr = resp.get("data") or []
                    d0 = data_arr[0] if (isinstance(data_arr, list) and data_arr) else {}
                    payload = ev.get("payload") or {}
                    events.append(
                        {
                            "ts": ev.get("ts", 0),
                            "mode": ev.get("mode", "DRY_RUN"),
                            "event": ev.get("event", ""),
                            "instId": payload.get("instId", "BTC-USDT-SWAP"),
                            "side": payload.get("side", "-"),
                            "ordType": payload.get("ordType", "-"),
                            "px": payload.get("px") or payload.get("newPx") or "-",
                            "sz": payload.get("sz", "-"),
                            "clOrdId": payload.get("clOrdId") or d0.get("clOrdId") or "-",
                            "ordId": d0.get("ordId", "-"),
                            "code": str(resp.get("code", "")),
                            "sCode": str(d0.get("sCode", "")),
                            "msg": resp.get("msg") or d0.get("sMsg") or "OK",
                            "latency_ms": float(resp.get("ack_latency_ms") or 0.0),
                        }
                    )
            except (OSError, ValueError, KeyError, TypeError):
                pass

        return {
            "api_keys_configured": creds.is_configured(),
            "demo_account": demo_account,
            "risk_limits": asdict(self.risk_limits),
            "audit_events": events[:50],
        }

    def run_live_okx_demo_check(self) -> Dict[str, Any]:
        creds = OKXCredentials.from_env()
        if not creds.is_configured():
            return {
                "status": "error",
                "message": "Brak kluczy OKX_API_KEY / OKX_API_SECRET / OKX_API_PASSPHRASE w pliku .env",
            }
        gw = OKXV5ExecutionGateway(
            mode="DEMO",
            instrument="BTC-USDC",
            td_mode="cash",
            contracts=1,
            credentials=creds,
            audit_log_path=self.audit_file,
        )
        bal = gw.get_account_balance_sync()
        cfg = gw.get_account_config_sync()
        ticker = gw.get_ticker_sync()
        t_data = (ticker.get("data") or [{}])[0]
        bid_px = float(t_data.get("bidPx") or 75800.0)
        safe_px = round(bid_px - 150.0, 1)

        ok_ord, cl_id, ord_resp = gw.place_maker_entry_sync(
            side=1, limit_px=safe_px, spread=0.1, latency_ms=100
        )
        ord_d = (ord_resp.get("data") or [{}])[0]
        amend_resp: Dict[str, Any] = {}
        cancel_resp: Dict[str, Any] = {}
        if ok_ord and str(ord_d.get("sCode")) == "0":
            amend_resp = gw.amend_maker_order_sync(cl_ord_id=cl_id, new_px=safe_px + 1.0)
            cancel_resp = gw.cancel_maker_order_sync(cl_ord_id=cl_id)

        return {
            "status": "ok" if str(bal.get("code")) == "0" else "error",
            "balance_code": bal.get("code"),
            "config_code": cfg.get("code"),
            "instrument": gw.instrument,
            "best_bid": bid_px,
            "test_px": safe_px,
            "order_placed": ok_ord,
            "ordId": ord_d.get("ordId"),
            "clOrdId": cl_id,
            "amend_code": amend_resp.get("code"),
            "cancel_code": cancel_resp.get("code"),
            "execution_state": self.read_audit_and_demo_account(),
        }

    def build_dashboard_payload(
        self, query_params: Dict[str, List[str]]
    ) -> Dict[str, Any]:
        force_reload = query_params.get("refresh", ["0"])[0] == "1"
        df = self._ensure_dataset(force=force_reload)
        best_cfg = self.load_best_config()

        if df.is_empty():
            return {
                "status": "empty",
                "server_ts": int(time.time() * 1000),
                "health": self._cached_health or {},
                "best_config": best_cfg,
                "execution": self.read_audit_and_demo_account(),
            }

        mode = query_params.get("mode", ["MAKER"])[0].upper()
        maker_fee_bps = float(
            query_params.get(
                "maker_fee_bps", [str(best_cfg.get("maker_fee_bps", 2.0))]
            )[0]
        )
        taker_fee_bps = float(query_params.get("taker_fee_bps", ["5.0"])[0])
        tp_bps = float(
            query_params.get("tp_bps", [str(best_cfg.get("tp_bps", 18.0))])[0]
        )
        sl_bps = float(
            query_params.get("sl_bps", [str(best_cfg.get("sl_bps", 25.0))])[0]
        )
        max_hold_ms = int(
            query_params.get(
                "max_hold_ms", [str(best_cfg.get("max_hold_ms", 600000))]
            )[0]
        )
        imb_threshold = float(
            query_params.get(
                "imb_threshold", [str(best_cfg.get("imb_threshold", 0.60))]
            )[0]
        )
        flow_threshold = float(
            query_params.get(
                "flow_threshold", [str(best_cfg.get("flow_threshold", 1.0))]
            )[0]
        )
        latency_ms = int(query_params.get("latency_ms", ["150"])[0])
        selected_strategy = query_params.get(
            "strategy", ["Optimized_Best_Config"]
        )[0]

        custom_imb = float(query_params.get("scan_imb", ["0.55"])[0])
        custom_imb50 = float(query_params.get("scan_imb50", ["0.10"])[0])
        custom_ofi = float(query_params.get("scan_ofi", ["0.50"])[0])
        custom_trend = float(query_params.get("scan_trend", ["0.0"])[0])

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
            imb_threshold=imb_threshold,
            flow_threshold=flow_threshold,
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
        step = max(1, total_rows // 550)
        sampled_df = df.gather_every(step)

        chart_series = {
            "ts": sampled_df["ts"].to_list(),
            "midPrice": [
                round(float(x), 2) for x in sampled_df["midPrice"].to_list()
            ],
            "microPrice": [
                round(float(x), 2) for x in sampled_df["microPrice"].to_list()
            ],
            "bestBid": [
                round(float(x), 2) for x in sampled_df["bestBid"].to_list()
            ],
            "bestAsk": [
                round(float(x), 2) for x in sampled_df["bestAsk"].to_list()
            ],
            "imbalanceTop1": [
                round(float(x), 4) for x in sampled_df["imbalanceTop1"].to_list()
            ],
            "imbalanceTop10": [
                round(float(x), 4) for x in sampled_df["imbalanceTop10"].to_list()
            ],
            "imbalanceTop50": [
                round(float(x), 4) for x in sampled_df["imbalanceTop50"].to_list()
            ],
            "imbalanceTop50Ema": [
                round(float(x), 4)
                for x in sampled_df["imbalanceTop50Ema"].to_list()
            ],
            "ofiZScore": [
                round(float(x), 3) for x in sampled_df["ofiZScore"].to_list()
            ],
            "cvdWindow60s": [
                round(float(x), 3) for x in sampled_df["cvdWindow60s"].to_list()
            ],
            "trend300sBps": [
                round(float(x), 2) for x in sampled_df["trend300sBps"].to_list()
            ],
        }

        equity_curve = []
        cum_gross = 0.0
        cum_net = 0.0
        cum_usd = 0.0
        peak_net = 0.0
        exit_reason_counts: Dict[str, int] = {}
        hold_buckets = {
            "<1m": 0,
            "1-3m": 0,
            "3-5m": 0,
            "5-10m": 0,
            "10-20m": 0,
            "20-30m": 0,
        }

        for idx, t in enumerate(selected_trades, start=1):
            cum_gross += t.gross_bps
            cum_net += t.net_bps
            cum_usd += t.net_usd
            if cum_net > peak_net:
                peak_net = cum_net
            dd = peak_net - cum_net
            exit_reason_counts[t.exit_reason] = (
                exit_reason_counts.get(t.exit_reason, 0) + 1
            )
            h_sec = t.hold_ms / 1000.0
            if h_sec < 60:
                hold_buckets["<1m"] += 1
            elif h_sec < 180:
                hold_buckets["1-3m"] += 1
            elif h_sec < 300:
                hold_buckets["3-5m"] += 1
            elif h_sec < 600:
                hold_buckets["5-10m"] += 1
            elif h_sec < 1200:
                hold_buckets["10-20m"] += 1
            else:
                hold_buckets["20-30m"] += 1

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
            "imbalanceTop50Ema": round(float(last_row["imbalanceTop50Ema"]), 4),
            "ofiTick": round(float(last_row["ofiTick"]), 2),
            "ofiZScore": round(float(last_row["ofiZScore"]), 3),
            "cvdWindow1s": round(float(last_row["cvdWindow1s"]), 3),
            "cvdWindow5s": round(float(last_row["cvdWindow5s"]), 3),
            "cvdWindow60s": round(float(last_row["cvdWindow60s"]), 3),
            "takerBuyRatio5s": round(float(last_row["takerBuyRatio5s"]), 4),
            "takerBuyRatio60s": round(float(last_row["takerBuyRatio60s"]), 4),
            "liqNetDelta60s": round(float(last_row["liqNetDelta60s"]), 4),
            "trend300sBps": round(float(last_row["trend300sBps"]), 2),
            "vol60sBps": round(
                float(last_row.get("vol60sBps", last_row.get("priceChange30sBps", 0.0))),
                2,
            ),
            "latencyMs": int(last_row["latencyMs"]),
        }

        pattern_discovery = self.compute_30m_pattern_discovery(
            self._cached_horizon_df if self._cached_horizon_df is not None else df,
            custom_imb=custom_imb,
            custom_imb50=custom_imb50,
            custom_ofi=custom_ofi,
            custom_trend=custom_trend,
            maker_roundtrip_fee_bps=maker_fee_bps * 2.0,
        )

        return {
            "status": "ok",
            "server_ts": int(time.time() * 1000),
            "total_ticks": total_rows,
            "active_params": {
                "strategy": selected_strategy,
                "mode": mode,
                "imb_threshold": imb_threshold,
                "flow_threshold": flow_threshold,
                "maker_fee_bps": maker_fee_bps,
                "taker_fee_bps": taker_fee_bps,
                "tp_bps": tp_bps,
                "sl_bps": sl_bps,
                "max_hold_ms": max_hold_ms,
                "latency_ms": latency_ms,
                "scan_imb": custom_imb,
                "scan_imb50": custom_imb50,
                "scan_ofi": custom_ofi,
                "scan_trend": custom_trend,
            },
            "best_config": best_cfg,
            "health": self._cached_health or {},
            "latest": latest_snapshot,
            "strategy_summaries": strategy_summaries,
            "trades": [asdict(t) for t in selected_trades],
            "exit_reason_counts": exit_reason_counts,
            "hold_buckets": hold_buckets,
            "equity_curve": equity_curve,
            "chart_series": chart_series,
            "feature_ic": self._cached_ic or [],
            "alpha_patterns": self._cached_patterns or [],
            "pattern_discovery_30m": pattern_discovery,
            "execution": self.read_audit_and_demo_account(),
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
                self._send_response(
                    writer, 200, "application/json; charset=utf-8", body
                )
            elif route == "/api/save-config":
                new_cfg = {
                    "family": query.get("family", ["Extreme_Book_Pressure"])[0],
                    "imb_threshold": float(query.get("imb_threshold", ["0.6"])[0]),
                    "flow_threshold": float(query.get("flow_threshold", ["1.0"])[0]),
                    "tp_bps": float(query.get("tp_bps", ["18.0"])[0]),
                    "sl_bps": float(query.get("sl_bps", ["25.0"])[0]),
                    "max_hold_ms": int(query.get("max_hold_ms", ["600000"])[0]),
                    "maker_fee_bps": float(query.get("maker_fee_bps", ["2.0"])[0]),
                }
                saved = self.service.save_best_config(new_cfg)
                body = json.dumps({"status": "ok", "saved_config": saved}).encode(
                    "utf-8"
                )
                self._send_response(
                    writer, 200, "application/json; charset=utf-8", body
                )
            elif route == "/api/update-risk":
                self.service.risk_limits = RiskLimits(
                    max_daily_loss_usd=float(
                        query.get("max_daily_loss_usd", ["150.0"])[0]
                    ),
                    max_consecutive_losses=int(
                        query.get("max_consecutive_losses", ["5"])[0]
                    ),
                    max_spread_bps=float(
                        query.get("max_spread_bps", ["8.0"])[0]
                    ),
                    max_allowed_latency_ms=int(
                        query.get("max_ws_latency_ms", ["800"])[0]
                    ),
                )
                body = json.dumps(
                    {
                        "status": "ok",
                        "risk_limits": asdict(self.service.risk_limits),
                    }
                ).encode("utf-8")
                self._send_response(
                    writer, 200, "application/json; charset=utf-8", body
                )
            elif route == "/api/test-okx-demo":
                res = await asyncio.to_thread(self.service.run_live_okx_demo_check)
                body = json.dumps(res).encode("utf-8")
                self._send_response(
                    writer, 200, "application/json; charset=utf-8", body
                )
            elif route in ("/", "/index.html"):
                if self.ui_path.exists():
                    body = self.ui_path.read_bytes()
                    self._send_response(
                        writer, 200, "text/html; charset=utf-8", body
                    )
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
        except (OSError, ValueError, KeyError, TypeError, asyncio.TimeoutError) as exc:
            err_msg = json.dumps({"status": "error", "message": str(exc)}).encode(
                "utf-8"
            )
            self._send_response(
                writer, 500, "application/json; charset=utf-8", err_msg
            )
        finally:
            try:
                await writer.drain()
                writer.close()
            except (OSError, RuntimeError):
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
            f"  OKX PRO ADMIN & QUANTITATIVE COMMAND CENTER RUNNING AT:\n"
            f"  Live Server : http://{self.host}:{self.port}\n"
            f"  Static File : {snap_path.resolve()}\n"
            f"======================================================================\n"
        )
        async with server:
            await server.serve_forever()
