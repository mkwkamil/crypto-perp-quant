from dataclasses import dataclass
from itertools import product
from typing import Callable, Dict, List, Tuple

import polars as pl

from src.strategy import ExecutionConfig, HFTBacktestEngine, TradeRecord


@dataclass(frozen=True)
class StrategyParams:
    family: str
    imb_threshold: float
    flow_threshold: float
    tp_bps: float
    sl_bps: float
    max_hold_ms: int


def build_parametric_signal(params: StrategyParams) -> Callable[[Dict[str, float]], int]:
    fam = params.family
    imb_th = params.imb_threshold
    flow_th = params.flow_threshold

    if fam == "Wick_Exhaustion_Sniper":
        def _sig_wick(row: Dict[str, float]) -> int:
            px_chg30s = float(row.get("priceChange30sBps", 0.0))
            trend_bps = float(row.get("trend300sBps", 0.0))
            imb_ema = float(row.get("imbalanceTop10Ema", 0.0))
            ofi_z = float(row.get("ofiZScore", 0.0))
            mp_bps = float(row.get("microPricePremiumBps", 0.0))
            if (px_chg30s <= -imb_th or trend_bps <= -(imb_th + 3.0)) and imb_ema > 0.40 and ofi_z > flow_th and mp_bps > 0.002:
                return 1
            if (px_chg30s >= imb_th or trend_bps >= (imb_th + 3.0)) and imb_ema < -0.40 and ofi_z < -flow_th and mp_bps < -0.002:
                return -1
            return 0
        return _sig_wick

    if fam == "Wall_Absorption_Exhaustion":
        def _sig_abs(row: Dict[str, float]) -> int:
            cvd_z = float(row.get("cvd60sZScore", 0.0))
            imb_ema = float(row.get("imbalanceTop10Ema", 0.0))
            imb50_ema = float(row.get("imbalanceTop50Ema", 0.0))
            px_chg5s = float(row.get("priceChange5sBps", 0.0))
            trend_bps = float(row.get("trend300sBps", 0.0))
            if cvd_z < -flow_th and imb_ema > imb_th and imb50_ema > 0.15 and px_chg5s >= -0.3 and trend_bps >= -4.0:
                return 1
            if cvd_z > (flow_th + 0.2) and imb_ema < -(imb_th + 0.1) and imb50_ema < -0.25 and px_chg5s <= 0.2 and trend_bps <= -3.0:
                return -1
            return 0
        return _sig_abs

    if fam == "Extreme_Book_Pressure":
        def _sig_press(row: Dict[str, float]) -> int:
            imb_ema = float(row.get("imbalanceTop10Ema", 0.0))
            imb50_ema = float(row.get("imbalanceTop50Ema", 0.0))
            mp_bps = float(row.get("microPricePremiumBps", 0.0))
            ofi_z = float(row.get("ofiZScore", 0.0))
            trend_bps = float(row.get("trend300sBps", 0.0))
            if imb_ema > imb_th and imb50_ema > 0.15 and mp_bps > 0.003 and ofi_z > flow_th and trend_bps >= -5.0:
                return 1
            if imb_ema < -(imb_th + 0.05) and imb50_ema < -0.25 and mp_bps < -0.004 and ofi_z < -(flow_th + 0.2) and trend_bps <= -2.0:
                return -1
            return 0
        return _sig_press

    def _sig_liq(row: Dict[str, float]) -> int:
        liq_vol = float(row.get("liqVol15s", 0.0))
        if liq_vol <= flow_th:
            return 0
        liq_net = float(row.get("liqNet15s", 0.0))
        imb10 = float(row.get("imbalanceTop10", 0.0))
        imb50_ema = float(row.get("imbalanceTop50Ema", 0.0))
        if liq_net < 0.0 and imb10 > imb_th and imb50_ema > 0.0:
            return 1
        if liq_net > 0.0 and imb10 < -(imb_th + 0.1) and imb50_ema < -0.15:
            return -1
        return 0

    return _sig_liq


class WalkForwardOptimizer:
    def __init__(
        self,
        train_ratio: float = 0.7,
        mode: str = "MAKER",
        maker_fee_bps: float = 2.0,
        taker_fee_bps: float = 5.0,
        execution_latency_ms: int = 150,
        strict_maker_fill: bool = True,
    ):
        self.train_ratio = train_ratio
        self.mode = mode
        self.maker_fee_bps = maker_fee_bps
        self.taker_fee_bps = taker_fee_bps
        self.execution_latency_ms = execution_latency_ms
        self.strict_maker_fill = strict_maker_fill

    def split_dataset(self, df: pl.DataFrame) -> Tuple[pl.DataFrame, pl.DataFrame]:
        if df.is_empty():
            return pl.DataFrame(), pl.DataFrame()
        split_idx = max(1, int(len(df) * self.train_ratio))
        return df.slice(0, split_idx), df.slice(split_idx, len(df) - split_idx)

    def _simulate_custom(
        self, rows: List[Dict[str, float]], params: StrategyParams
    ) -> List[TradeRecord]:
        exec_cfg = ExecutionConfig(
            mode=self.mode,
            maker_fee_bps=self.maker_fee_bps,
            taker_fee_bps=self.taker_fee_bps,
            execution_latency_ms=self.execution_latency_ms,
            strict_maker_fill=self.strict_maker_fill,
            tp_bps=params.tp_bps,
            sl_bps=params.sl_bps,
            max_hold_ms=params.max_hold_ms,
            cooldown_ms=15000,
        )
        engine = HFTBacktestEngine(exec_cfg)
        sig_fn = build_parametric_signal(params)
        return engine.simulate_custom_signal(rows, params.family, sig_fn)

    def run_grid_search(self, df: pl.DataFrame) -> pl.DataFrame:
        train_df, test_df = self.split_dataset(df)
        if train_df.is_empty() or test_df.is_empty():
            return pl.DataFrame()

        train_rows = train_df.to_dicts()
        test_rows = test_df.to_dicts()
        full_rows = df.to_dicts()

        candidates: List[StrategyParams] = []
        for imb, flow, tp, sl, hold in product(
            [0.50, 0.60, 0.65],
            [1.0, 1.3],
            [8.0, 12.0, 18.0],
            [18.0, 25.0, 35.0],
            [180000, 300000, 600000],
        ):
            candidates.append(
                StrategyParams(
                    family="Wall_Absorption_Exhaustion",
                    imb_threshold=imb,
                    flow_threshold=flow,
                    tp_bps=tp,
                    sl_bps=sl,
                    max_hold_ms=hold,
                )
            )
            candidates.append(
                StrategyParams(
                    family="Extreme_Book_Pressure",
                    imb_threshold=imb,
                    flow_threshold=flow,
                    tp_bps=tp,
                    sl_bps=sl,
                    max_hold_ms=hold,
                )
            )

        for imb, tp, sl, hold in product(
            [0.25, 0.35],
            [8.0, 12.0, 18.0],
            [18.0, 25.0, 35.0],
            [180000, 300000, 600000],
        ):
            candidates.append(
                StrategyParams(
                    family="Liquidation_Cascade_Alpha",
                    imb_threshold=imb,
                    flow_threshold=0.0,
                    tp_bps=tp,
                    sl_bps=sl,
                    max_hold_ms=hold,
                )
            )

        for stretch, flow, tp, sl, hold in product(
            [7.0, 10.0, 12.0],
            [0.8, 1.2],
            [12.0, 18.0, 24.0],
            [16.0, 20.0, 25.0],
            [180000, 300000, 600000],
        ):
            candidates.append(
                StrategyParams(
                    family="Wick_Exhaustion_Sniper",
                    imb_threshold=stretch,
                    flow_threshold=flow,
                    tp_bps=tp,
                    sl_bps=sl,
                    max_hold_ms=hold,
                )
            )

        results = []
        for p in candidates:
            is_trades = self._simulate_custom(train_rows, p)
            oos_trades = self._simulate_custom(test_rows, p)
            full_trades = self._simulate_custom(full_rows, p)

            is_sum = HFTBacktestEngine.summarize_trades(p.family, is_trades, self.mode)
            oos_sum = HFTBacktestEngine.summarize_trades(p.family, oos_trades, self.mode)
            full_sum = HFTBacktestEngine.summarize_trades(p.family, full_trades, self.mode)

            if int(full_sum["trades"]) < 3:
                continue

            results.append(
                {
                    "family": p.family,
                    "imb_th": p.imb_threshold,
                    "flow_th": p.flow_threshold,
                    "tp_bps": p.tp_bps,
                    "sl_bps": p.sl_bps,
                    "hold_s": p.max_hold_ms // 1000,
                    "is_trades": is_sum["trades"],
                    "is_net_bps": is_sum["net_bps"],
                    "oos_trades": oos_sum["trades"],
                    "oos_net_bps": oos_sum["net_bps"],
                    "oos_win_pct": oos_sum["win_rate_pct"],
                    "total_trades": full_sum["trades"],
                    "gross_bps": full_sum["gross_bps"],
                    "fees_bps": full_sum["fees_bps"],
                    "net_bps": full_sum["net_bps"],
                    "net_usd": full_sum["net_usd"],
                    "pf": full_sum["profit_factor"],
                    "sharpe": full_sum["sharpe"],
                }
            )

        if not results:
            return pl.DataFrame()

        return pl.DataFrame(results).sort(
            ["net_bps", "oos_net_bps", "sharpe"],
            descending=[True, True, True],
        )
