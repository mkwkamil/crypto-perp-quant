from dataclasses import dataclass
from typing import Callable, Dict, List

import math
import polars as pl


@dataclass(frozen=True)
class ExecutionConfig:
    mode: str = "MAKER"
    maker_fee_bps: float = 2.0
    taker_fee_bps: float = 5.0
    execution_latency_ms: int = 150
    strict_maker_fill: bool = True
    queue_fraction: float = 0.25
    enable_order_pegging: bool = True
    enable_dynamic_exit: bool = True
    enable_breakeven_lock: bool = True
    breakeven_trigger_bps: float = 7.5
    breakeven_lock_bps: float = 4.5
    enable_early_adverse_cut: bool = True
    early_adverse_cut_ms: int = 25000
    early_adverse_cut_loss_bps: float = 3.5
    dynamic_trail_runner_trigger_bps: float = 14.0
    dynamic_trail_buffer_bps: float = 3.5
    max_fill_wait_ms: int = 10000
    tp_bps: float = 18.0
    sl_bps: float = 25.0
    max_hold_ms: int = 600000
    cooldown_ms: int = 15000
    max_session_gap_ms: int = 120000
    notional_usd: float = 10000.0


@dataclass(frozen=True)
class TradeRecord:
    strategy: str
    side: str
    signal_ts: int
    entry_ts: int
    exit_ts: int
    hold_ms: int
    entry_px: float
    exit_px: float
    exit_reason: str
    gross_bps: float
    fee_bps: float
    net_bps: float
    net_usd: float


def _signal_extreme_book_pressure(row: Dict[str, float]) -> int:
    imb_ema = float(row.get("imbalanceTop10Ema", 0.0))
    imb50_ema = float(row.get("imbalanceTop50Ema", 0.0))
    mp_bps = float(row.get("microPricePremiumBps", 0.0))
    ofi_z = float(row.get("ofiZScore", 0.0))
    trend_bps = float(row.get("trend300sBps", 0.0))
    if imb_ema > 0.60 and imb50_ema > 0.15 and mp_bps > 0.003 and ofi_z > 1.0 and trend_bps >= -5.0:
        return 1
    if imb_ema < -0.65 and imb50_ema < -0.25 and mp_bps < -0.004 and ofi_z < -1.2 and trend_bps <= -2.0:
        return -1
    return 0


def _signal_wall_absorption_exhaustion(row: Dict[str, float]) -> int:
    cvd_z = float(row.get("cvd60sZScore", 0.0))
    imb_ema = float(row.get("imbalanceTop10Ema", 0.0))
    imb50_ema = float(row.get("imbalanceTop50Ema", 0.0))
    px_chg5s = float(row.get("priceChange5sBps", 0.0))
    trend_bps = float(row.get("trend300sBps", 0.0))
    if cvd_z < -1.0 and imb_ema > 0.50 and imb50_ema > 0.15 and px_chg5s >= -0.3 and trend_bps >= -4.0:
        return 1
    if cvd_z > 1.4 and imb_ema < -0.60 and imb50_ema < -0.25 and px_chg5s <= 0.2 and trend_bps <= -3.0:
        return -1
    return 0


def _signal_liquidation_cascade(row: Dict[str, float]) -> int:
    liq_vol = float(row.get("liqVol15s", 0.0))
    if liq_vol <= 0.05:
        return 0
    liq_net = float(row.get("liqNet15s", 0.0))
    imb10 = float(row.get("imbalanceTop10", 0.0))
    imb50_ema = float(row.get("imbalanceTop50Ema", 0.0))
    ofi_z = float(row.get("ofiZScore", 0.0))
    trend_bps = float(row.get("trend300sBps", 0.0))
    if liq_net < 0.0 and imb10 > 0.55 and imb50_ema > 0.20 and ofi_z > 0.5 and trend_bps >= 0.0:
        return 1
    if liq_net > 0.0 and imb10 < -0.65 and imb50_ema < -0.25 and ofi_z < -0.8 and trend_bps <= -3.0:
        return -1
    return 0


def _signal_wick_exhaustion_sniper(row: Dict[str, float]) -> int:
    px_chg30s = float(row.get("priceChange30sBps", 0.0))
    trend_bps = float(row.get("trend300sBps", 0.0))
    imb_ema = float(row.get("imbalanceTop10Ema", 0.0))
    ofi_z = float(row.get("ofiZScore", 0.0))
    mp_bps = float(row.get("microPricePremiumBps", 0.0))
    if (px_chg30s <= -7.0 or trend_bps <= -10.0) and imb_ema > 0.40 and ofi_z > 0.8 and mp_bps > 0.002:
        return 1
    if (px_chg30s >= 7.0 or trend_bps >= 10.0) and imb_ema < -0.40 and ofi_z < -0.8 and mp_bps < -0.002:
        return -1
    return 0


def _signal_institutional_ensemble(row: Dict[str, float]) -> int:
    s_wick = _signal_wick_exhaustion_sniper(row)
    if s_wick != 0:
        return s_wick
    s_press = _signal_extreme_book_pressure(row)
    if s_press != 0:
        return s_press
    s_abs = _signal_wall_absorption_exhaustion(row)
    if s_abs != 0:
        return s_abs
    return _signal_liquidation_cascade(row)


STRATEGIES: Dict[str, Callable[[Dict[str, float]], int]] = {
    "Extreme_Book_Pressure": _signal_extreme_book_pressure,
    "Wall_Absorption_Exhaustion": _signal_wall_absorption_exhaustion,
    "Liquidation_Cascade_Alpha": _signal_liquidation_cascade,
    "Wick_Exhaustion_Sniper": _signal_wick_exhaustion_sniper,
    "Institutional_Ensemble_Alpha": _signal_institutional_ensemble,
}


class HFTBacktestEngine:
    def __init__(self, exec_config: ExecutionConfig = ExecutionConfig()):
        self.config = exec_config

    def _roundtrip_fee_bps(self, is_taker_exit: bool) -> float:
        if self.config.mode.upper() == "TAKER":
            return 2.0 * self.config.taker_fee_bps
        if is_taker_exit:
            return self.config.maker_fee_bps + self.config.taker_fee_bps
        return 2.0 * self.config.maker_fee_bps

    def simulate_custom_signal(
        self,
        rows: List[Dict[str, float]],
        strategy_name: str,
        signal_fn: Callable[[Dict[str, float]], int],
    ) -> List[TradeRecord]:
        n = len(rows)
        if n == 0:
            return []

        trades: List[TradeRecord] = []
        is_taker_mode = self.config.mode.upper() == "TAKER"
        i = 0
        next_allowed_ts = 0
        min_session_buffer_ms = min(self.config.max_hold_ms, 180000)

        while i < n:
            row = rows[i]
            sig_ts = int(row["ts"])
            if sig_ts < next_allowed_ts:
                i += 1
                continue

            session_end_ts = int(row.get("session_end_ts", sig_ts + 999999))
            if (session_end_ts - sig_ts) < min_session_buffer_ms:
                i += 1
                continue

            side = signal_fn(row)
            if side == 0:
                i += 1
                continue

            target_order_ts = sig_ts + self.config.execution_latency_ms
            order_idx = i
            while order_idx < n and int(rows[order_idx]["ts"]) < target_order_ts:
                order_idx += 1
            if order_idx >= n:
                break

            order_row = rows[order_idx]
            order_ts = int(order_row["ts"])
            if int(order_row["session_id"]) != int(row["session_id"]):
                i = order_idx
                continue

            order_session = int(order_row["session_id"])
            initial_ref_px = (
                float(order_row["bestBid"])
                if side == 1
                else float(order_row["bestAsk"])
            )
            limit_px = initial_ref_px
            top1_vol = float(
                order_row.get("bidVolTop1", 20.0)
                if side == 1
                else order_row.get("askVolTop1", 20.0)
            )
            queue_ahead = self.config.queue_fraction * max(1.0, top1_vol)
            prev_top1_vol = top1_vol

            entry_idx = order_idx
            entry_px = (
                float(order_row["bestAsk"])
                if (is_taker_mode and side == 1)
                else (
                    float(order_row["bestBid"])
                    if (is_taker_mode and side == -1)
                    else limit_px
                )
            )
            filled = is_taker_mode or (not self.config.strict_maker_fill)

            if not filled:
                fill_scan_idx = order_idx + 1
                while fill_scan_idx < n:
                    scan_row = rows[fill_scan_idx]
                    if int(scan_row["session_id"]) != order_session:
                        break
                    if (int(scan_row["ts"]) - order_ts) > self.config.max_fill_wait_ms:
                        break

                    s_bid = float(scan_row["bestBid"])
                    s_ask = float(scan_row["bestAsk"])
                    tr_min = float(scan_row["tradeMinPx"])
                    tr_max = float(scan_row["tradeMaxPx"])
                    cur_top1 = float(
                        scan_row.get("bidVolTop1", 20.0)
                        if side == 1
                        else scan_row.get("askVolTop1", 20.0)
                    )

                    if side == 1:
                        if tr_min < limit_px or s_ask <= limit_px or s_bid < limit_px:
                            filled = True
                            entry_idx = fill_scan_idx
                            entry_px = limit_px
                            break
                        if s_bid == limit_px:
                            vol_traded = (
                                float(scan_row.get("sellVolBucket", 0.0))
                                if tr_min <= limit_px
                                else 0.0
                            )
                            vol_canceled = max(0.0, prev_top1_vol - cur_top1) * 0.5
                            queue_ahead -= vol_traded + vol_canceled
                            prev_top1_vol = cur_top1
                            if queue_ahead <= 0.0:
                                filled = True
                                entry_idx = fill_scan_idx
                                entry_px = limit_px
                                break
                        elif (
                            self.config.enable_order_pegging
                            and s_bid > limit_px
                            and ((s_bid - initial_ref_px) / initial_ref_px * 10000.0) <= 2.5
                            and float(scan_row.get("imbalanceTop10", 0.0)) > 0.55
                        ):
                            limit_px = s_bid
                            queue_ahead = self.config.queue_fraction * max(1.0, cur_top1)
                            prev_top1_vol = cur_top1
                    else:
                        if tr_max > limit_px or s_bid >= limit_px or s_ask > limit_px:
                            filled = True
                            entry_idx = fill_scan_idx
                            entry_px = limit_px
                            break
                        if s_ask == limit_px:
                            vol_traded = (
                                float(scan_row.get("buyVolBucket", 0.0))
                                if tr_max >= limit_px
                                else 0.0
                            )
                            vol_canceled = max(0.0, prev_top1_vol - cur_top1) * 0.5
                            queue_ahead -= vol_traded + vol_canceled
                            prev_top1_vol = cur_top1
                            if queue_ahead <= 0.0:
                                filled = True
                                entry_idx = fill_scan_idx
                                entry_px = limit_px
                                break
                        elif (
                            self.config.enable_order_pegging
                            and s_ask < limit_px
                            and ((initial_ref_px - s_ask) / initial_ref_px * 10000.0) <= 2.5
                            and float(scan_row.get("imbalanceTop10", 0.0)) < -0.55
                        ):
                            limit_px = s_ask
                            queue_ahead = self.config.queue_fraction * max(1.0, cur_top1)
                            prev_top1_vol = cur_top1

                    fill_scan_idx += 1

            if not filled:
                i += 5
                continue

            entry_ts = int(rows[entry_idx]["ts"])
            tp_target_px = entry_px * (
                1.0 + side * (self.config.tp_bps / 10000.0)
            )
            sl_target_px = entry_px * (
                1.0 - side * (self.config.sl_bps / 10000.0)
            )
            dynamic_sl_px = sl_target_px
            be_locked = False

            exit_idx = entry_idx + 1
            exit_reason = "TIME_EXPIRY"
            is_taker_exit = is_taker_mode
            exit_px = entry_px
            peak_passive_bps = 0.0

            while exit_idx < n:
                cur_row = rows[exit_idx]
                if int(cur_row["session_id"]) != order_session:
                    exit_idx = exit_idx - 1
                    exit_reason = "SESSION_END"
                    end_r = rows[exit_idx]
                    exit_px = (
                        float(end_r["bestAsk"])
                        if (side == 1 and not is_taker_mode)
                        else (
                            float(end_r["bestBid"])
                            if (side == -1 and not is_taker_mode)
                            else (
                                float(end_r["bestBid"])
                                if side == 1
                                else float(end_r["bestAsk"])
                            )
                        )
                    )
                    is_taker_exit = is_taker_mode
                    break

                cur_ts = int(cur_row["ts"])
                cur_bid = float(cur_row["bestBid"])
                cur_ask = float(cur_row["bestAsk"])
                tr_min = float(cur_row["tradeMinPx"])
                tr_max = float(cur_row["tradeMaxPx"])
                hold_time = cur_ts - entry_ts

                passive_px = cur_ask if side == 1 else cur_bid
                passive_gross_bps = side * (passive_px - entry_px) / entry_px * 10000.0
                if passive_gross_bps > peak_passive_bps:
                    peak_passive_bps = passive_gross_bps

                if (
                    self.config.enable_breakeven_lock
                    and not be_locked
                    and peak_passive_bps >= self.config.breakeven_trigger_bps
                ):
                    be_locked = True
                    dynamic_sl_px = entry_px * (
                        1.0 + side * (self.config.breakeven_lock_bps / 10000.0)
                    )

                if be_locked:
                    if side == 1 and cur_bid <= dynamic_sl_px:
                        exit_reason = "BREAKEVEN_LOCK"
                        exit_px = dynamic_sl_px
                        is_taker_exit = False
                        break
                    elif side == -1 and cur_ask >= dynamic_sl_px:
                        exit_reason = "BREAKEVEN_LOCK"
                        exit_px = dynamic_sl_px
                        is_taker_exit = False
                        break

                if side == 1:
                    if cur_bid >= tp_target_px or tr_max >= tp_target_px:
                        exit_reason = "TAKE_PROFIT"
                        exit_px = tp_target_px
                        is_taker_exit = is_taker_mode
                        break
                    if cur_bid <= dynamic_sl_px:
                        exit_reason = "STOP_LOSS"
                        exit_px = cur_bid
                        is_taker_exit = True
                        break
                else:
                    if cur_ask <= tp_target_px or tr_min <= tp_target_px:
                        exit_reason = "TAKE_PROFIT"
                        exit_px = tp_target_px
                        is_taker_exit = is_taker_mode
                        break
                    if cur_ask >= dynamic_sl_px:
                        exit_reason = "STOP_LOSS"
                        exit_px = cur_ask
                        is_taker_exit = True
                        break

                if self.config.enable_dynamic_exit and not is_taker_mode:
                    imb10_ema = float(cur_row.get("imbalanceTop10Ema", 0.0))
                    imb50_ema = float(cur_row.get("imbalanceTop50Ema", 0.0))
                    signed_imb10 = imb10_ema * side
                    signed_imb50 = imb50_ema * side

                    if (
                        self.config.enable_early_adverse_cut
                        and hold_time <= self.config.early_adverse_cut_ms
                        and passive_gross_bps <= -self.config.early_adverse_cut_loss_bps
                    ):
                        ofi_z = float(cur_row.get("ofiZScore", 0.0))
                        if signed_imb10 < -0.45 and (ofi_z * side) < -0.8:
                            exit_reason = "EARLY_ADVERSE_CUT"
                            exit_px = cur_bid if side == 1 else cur_ask
                            is_taker_exit = True
                            break

                    if (
                        peak_passive_bps >= self.config.dynamic_trail_runner_trigger_bps
                        and (peak_passive_bps - passive_gross_bps) >= self.config.dynamic_trail_buffer_bps
                        and signed_imb10 < -0.20
                    ):
                        exit_reason = "TRAILING_RUNNER_TP"
                        exit_px = passive_px
                        is_taker_exit = False
                        break

                    trail_act = max(14.0, self.config.tp_bps * 0.80)

                    if (
                        peak_passive_bps >= trail_act
                        and (peak_passive_bps - passive_gross_bps) >= 3.0
                        and passive_gross_bps >= 10.5
                        and signed_imb10 < -0.25
                    ):
                        exit_reason = "TRAILING_MAKER_TP"
                        exit_px = passive_px
                        is_taker_exit = False
                        break

                    if (
                        hold_time >= 60000
                        and passive_gross_bps >= 12.0
                        and signed_imb10 < -0.60
                        and signed_imb50 < -0.25
                    ):
                        exit_reason = "BOOK_FLIP_PROFIT"
                        exit_px = passive_px
                        is_taker_exit = False
                        break

                if hold_time >= self.config.max_hold_ms:
                    exit_reason = "TIME_EXPIRY"
                    exit_px = (
                        cur_ask
                        if (side == 1 and not is_taker_mode)
                        else (
                            cur_bid
                            if (side == -1 and not is_taker_mode)
                            else (cur_bid if side == 1 else cur_ask)
                        )
                    )
                    is_taker_exit = is_taker_mode
                    break

                exit_idx += 1

            if exit_idx >= n:
                exit_idx = n - 1
                exit_reason = "END_OF_DATA"
                end_r = rows[exit_idx]
                exit_px = (
                    float(end_r["bestAsk"])
                    if (side == 1 and not is_taker_mode)
                    else (
                        float(end_r["bestBid"])
                        if (side == -1 and not is_taker_mode)
                        else (
                            float(end_r["bestBid"])
                            if side == 1
                            else float(end_r["bestAsk"])
                        )
                    )
                )
                is_taker_exit = is_taker_mode

            exit_ts = int(rows[exit_idx]["ts"])
            gross_bps = side * (exit_px - entry_px) / entry_px * 10000.0
            fee_bps = self._roundtrip_fee_bps(is_taker_exit=is_taker_exit)
            net_bps = gross_bps - fee_bps
            net_usd = self.config.notional_usd * (net_bps / 10000.0)

            trades.append(
                TradeRecord(
                    strategy=strategy_name,
                    side="LONG" if side == 1 else "SHORT",
                    signal_ts=sig_ts,
                    entry_ts=entry_ts,
                    exit_ts=exit_ts,
                    hold_ms=exit_ts - entry_ts,
                    entry_px=round(entry_px, 2),
                    exit_px=round(exit_px, 2),
                    exit_reason=exit_reason,
                    gross_bps=round(gross_bps, 4),
                    fee_bps=round(fee_bps, 4),
                    net_bps=round(net_bps, 4),
                    net_usd=round(net_usd, 2),
                )
            )

            next_allowed_ts = exit_ts + self.config.cooldown_ms
            i = exit_idx + 1

        return trades

    def simulate_strategy(
        self, df: pl.DataFrame, strategy_name: str
    ) -> List[TradeRecord]:
        if df.is_empty() or strategy_name not in STRATEGIES:
            return []
        return self.simulate_custom_signal(
            df.to_dicts(), strategy_name, STRATEGIES[strategy_name]
        )

    @staticmethod
    def summarize_trades(
        strategy_name: str, trades: List[TradeRecord], mode: str
    ) -> Dict[str, object]:
        if not trades:
            return {
                "strategy": strategy_name,
                "mode": mode,
                "trades": 0,
                "win_rate_pct": 0.0,
                "gross_bps": 0.0,
                "fees_bps": 0.0,
                "net_bps": 0.0,
                "net_usd": 0.0,
                "profit_factor": 0.0,
                "max_dd_bps": 0.0,
                "sharpe": 0.0,
                "avg_hold_sec": 0.0,
            }

        count = len(trades)
        gross_list = [t.gross_bps for t in trades]
        net_list = [t.net_bps for t in trades]
        fee_list = [t.fee_bps for t in trades]
        usd_list = [t.net_usd for t in trades]
        hold_list = [t.hold_ms / 1000.0 for t in trades]

        wins = [x for x in net_list if x > 0.0]
        losses = [-x for x in net_list if x < 0.0]
        win_rate = (len(wins) / count) * 100.0

        sum_wins = sum(wins)
        sum_losses = sum(losses)
        profit_factor = (
            sum_wins / sum_losses
            if sum_losses > 1e-9
            else (99.9 if sum_wins > 0 else 0.0)
        )

        cum_eq = 0.0
        peak_eq = 0.0
        max_dd = 0.0
        for pnl in net_list:
            cum_eq += pnl
            if cum_eq > peak_eq:
                peak_eq = cum_eq
            dd = peak_eq - cum_eq
            if dd > max_dd:
                max_dd = dd

        mean_net = sum(net_list) / count
        if count > 1:
            variance = sum((x - mean_net) ** 2 for x in net_list) / (count - 1)
            std_net = math.sqrt(variance)
            sharpe = (
                (mean_net / std_net) * math.sqrt(count) if std_net > 1e-9 else 0.0
            )
        else:
            sharpe = 0.0

        return {
            "strategy": strategy_name,
            "mode": mode,
            "trades": count,
            "win_rate_pct": round(win_rate, 1),
            "gross_bps": round(sum(gross_list), 2),
            "fees_bps": round(sum(fee_list), 2),
            "net_bps": round(sum(net_list), 2),
            "net_usd": round(sum(usd_list), 2),
            "profit_factor": round(profit_factor, 2),
            "max_dd_bps": round(max_dd, 2),
            "sharpe": round(sharpe, 2),
            "avg_hold_sec": round(sum(hold_list) / count, 2),
        }

    @staticmethod
    def run_latency_sensitivity(
        df: pl.DataFrame,
        strategy_name: str,
        base_config: ExecutionConfig,
        latencies_ms: List[int] = [50, 150, 300, 500, 1000],
    ) -> pl.DataFrame:
        rows_dict = df.to_dicts()
        sig_fn = STRATEGIES[strategy_name]
        results = []
        for lat in latencies_ms:
            cfg = ExecutionConfig(
                mode=base_config.mode,
                maker_fee_bps=base_config.maker_fee_bps,
                taker_fee_bps=base_config.taker_fee_bps,
                execution_latency_ms=lat,
                strict_maker_fill=base_config.strict_maker_fill,
                queue_fraction=base_config.queue_fraction,
                enable_order_pegging=base_config.enable_order_pegging,
                enable_dynamic_exit=base_config.enable_dynamic_exit,
                max_fill_wait_ms=base_config.max_fill_wait_ms,
                tp_bps=base_config.tp_bps,
                sl_bps=base_config.sl_bps,
                max_hold_ms=base_config.max_hold_ms,
                cooldown_ms=base_config.cooldown_ms,
                max_session_gap_ms=base_config.max_session_gap_ms,
                notional_usd=base_config.notional_usd,
            )
            engine = HFTBacktestEngine(cfg)
            trades = engine.simulate_custom_signal(rows_dict, strategy_name, sig_fn)
            summary = engine.summarize_trades(strategy_name, trades, cfg.mode)
            summary["exec_latency_ms"] = lat
            results.append(summary)
        return pl.DataFrame(results)
