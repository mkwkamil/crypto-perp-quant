from collections import deque
from dataclasses import asdict, dataclass
import json
import logging
import math
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from src.execution_okx import OKXV5ExecutionGateway
from src.optimizer import StrategyParams, build_parametric_signal
from src.strategy import STRATEGIES

logger = logging.getLogger("OKXIngestor.LivePaper")


@dataclass
class PendingMakerOrder:
    strategy: str
    side: int
    signal_ts: int
    active_after_ts: int
    expire_ts: int
    cl_ord_id: str = ""
    initial_ref_px: float = 0.0
    limit_px: Optional[float] = None
    queue_ahead_sz: float = 0.0
    prev_top1_vol: float = 0.0


@dataclass
class OpenPaperPosition:
    strategy: str
    side: int
    signal_ts: int
    entry_ts: int
    entry_px: float
    tp_px: float
    sl_px: float
    max_hold_ms: int
    unrealized_bps: float = 0.0
    peak_passive_bps: float = 0.0
    be_locked: bool = False
    dynamic_sl_px: Optional[float] = None


@dataclass(frozen=True)
class CompletedPaperTrade:
    instId: str
    strategy: str
    side: str
    signal_ts: int
    entry_ts: int
    exit_ts: int
    local_ts: int
    hold_ms: int
    entry_px: float
    exit_px: float
    exit_reason: str
    gross_bps: float
    fee_bps: float
    net_bps: float
    net_usd: float


class LivePaperExecutionEngine:
    def __init__(
        self,
        instrument: str = "BTC-USDT-SWAP",
        config_file: Path = Path("best_strategy_config.json"),
        jsonl_log_path: Path = Path("live_paper_trades.jsonl"),
        execution_latency_ms: int = 150,
        max_fill_wait_ms: int = 10000,
        cooldown_ms: int = 15000,
        maker_fee_bps: float = 2.0,
        taker_fee_bps: float = 5.0,
        queue_fraction: float = 0.25,
        enable_order_pegging: bool = True,
        enable_dynamic_exit: bool = True,
        enable_breakeven_lock: bool = True,
        breakeven_trigger_bps: float = 7.5,
        breakeven_lock_bps: float = 4.5,
        enable_early_adverse_cut: bool = True,
        early_adverse_cut_ms: int = 25000,
        early_adverse_cut_loss_bps: float = 3.5,
        notional_usd: float = 10000.0,
        enabled: bool = True,
        exec_mode: str = "DRY_RUN",
        contracts: int = 1,
    ):
        self.instrument = instrument
        self.config_file = config_file
        self.jsonl_log_path = jsonl_log_path
        self.execution_latency_ms = execution_latency_ms
        self.max_fill_wait_ms = max_fill_wait_ms
        self.cooldown_ms = cooldown_ms
        self.maker_fee_bps = maker_fee_bps
        self.taker_fee_bps = taker_fee_bps
        self.queue_fraction = queue_fraction
        self.enable_order_pegging = enable_order_pegging
        self.enable_dynamic_exit = enable_dynamic_exit
        self.enable_breakeven_lock = enable_breakeven_lock
        self.breakeven_trigger_bps = breakeven_trigger_bps
        self.breakeven_lock_bps = breakeven_lock_bps
        self.enable_early_adverse_cut = enable_early_adverse_cut
        self.early_adverse_cut_ms = early_adverse_cut_ms
        self.early_adverse_cut_loss_bps = early_adverse_cut_loss_bps
        self.notional_usd = notional_usd
        self.enabled = enabled
        self.gateway = OKXV5ExecutionGateway(
            mode=exec_mode,
            instrument=instrument,
            contracts=contracts,
        )

        self.strategy_name = "Institutional_Ensemble_Alpha"
        self.tp_bps = 18.0
        self.sl_bps = 25.0
        self.max_hold_ms = 600000
        self.signal_fn: Callable[[Dict[str, float]], int] = STRATEGIES[
            "Institutional_Ensemble_Alpha"
        ]
        self._load_config()

        self._ofi_win: Deque[float] = deque(maxlen=100)
        self._cvd60_win: Deque[float] = deque(maxlen=100)
        self._imb10_win: Deque[float] = deque(maxlen=30)
        self._imb50_win: Deque[float] = deque(maxlen=100)
        self._mid_ticks: Deque[float] = deque(maxlen=1501)
        self._liq_win: Deque[Tuple[float, float]] = deque(maxlen=150)
        self._cum_liq_signed: float = 0.0
        self._cum_liq_abs: float = 0.0

        self.pending_order: Optional[PendingMakerOrder] = None
        self.open_position: Optional[OpenPaperPosition] = None
        self.next_allowed_ts: int = 0
        self.completed_trades: List[CompletedPaperTrade] = []
        self.cancelled_orders: int = 0
        self._last_tick_ts: int = 0
        self._last_bid: float = 0.0
        self._last_ask: float = 0.0
        self._config_mtime: float = 0.0
        self._last_config_check_ts: int = 0

    def _load_config(self) -> None:
        if not self.config_file.exists():
            return
        try:
            self._config_mtime = self.config_file.stat().st_mtime
            raw = json.loads(self.config_file.read_text(encoding="utf-8"))
            fam = str(raw.get("family", "Extreme_Book_Pressure"))
            imb_th = float(raw.get("imb_threshold", 0.6))
            flow_th = float(raw.get("flow_threshold", 1.0))
            self.tp_bps = float(raw.get("tp_bps", 18.0))
            self.sl_bps = float(raw.get("sl_bps", 25.0))
            self.max_hold_ms = int(raw.get("max_hold_ms", 600000))
            self.maker_fee_bps = float(raw.get("maker_fee_bps", self.maker_fee_bps))
            self.enable_breakeven_lock = bool(raw.get("enable_breakeven_lock", self.enable_breakeven_lock))
            self.breakeven_trigger_bps = float(raw.get("breakeven_trigger_bps", self.breakeven_trigger_bps))
            self.breakeven_lock_bps = float(raw.get("breakeven_lock_bps", self.breakeven_lock_bps))
            self.enable_early_adverse_cut = bool(raw.get("enable_early_adverse_cut", self.enable_early_adverse_cut))
            self.early_adverse_cut_loss_bps = float(raw.get("early_adverse_cut_loss_bps", self.early_adverse_cut_loss_bps))
            params = StrategyParams(
                family=fam,
                imb_threshold=imb_th,
                flow_threshold=flow_th,
                tp_bps=self.tp_bps,
                sl_bps=self.sl_bps,
                max_hold_ms=self.max_hold_ms,
            )
            self.strategy_name = fam
            self.signal_fn = build_parametric_signal(params)
        except Exception as exc:
            logger.warning(f"Failed loading {self.config_file}: {exc}")

    @staticmethod
    def _mean_std(values: Deque[float]) -> Tuple[float, float]:
        n = len(values)
        if n == 0:
            return 0.0, 1.0
        mean_val = sum(values) / n
        if n < 5:
            return mean_val, 1.0
        var_val = sum((x - mean_val) ** 2 for x in values) / (n - 1)
        std_val = math.sqrt(var_val)
        return mean_val, (std_val if std_val > 1e-9 else 1.0)

    @staticmethod
    def _extract_top1_vol(ob_record: Dict[str, Any], side: int) -> float:
        if side == 1:
            if "bidVolTop1" in ob_record:
                return float(ob_record["bidVolTop1"])
            bids = ob_record.get("bids")
            if bids and len(bids) > 0 and len(bids[0]) >= 2:
                return float(bids[0][1])
            return 20.0
        if "askVolTop1" in ob_record:
            return float(ob_record["askVolTop1"])
        asks = ob_record.get("asks")
        if asks and len(asks) > 0 and len(asks[0]) >= 2:
            return float(asks[0][1])
        return 20.0

    def on_liquidation(self, sz: float, side: str, ts: int) -> None:
        signed_sz = sz if side == "buy" else -sz
        self._cum_liq_signed += signed_sz
        self._cum_liq_abs += abs(sz)

    def on_trade(self, px: float, sz: float, side: str, ts: int) -> Optional[Dict[str, Any]]:
        if not self.enabled:
            return None

        if self.pending_order is not None and self.pending_order.limit_px is not None:
            po = self.pending_order
            if ts > po.active_after_ts and ts <= po.expire_ts:
                limit_px = float(po.limit_px)
                if po.side == 1:
                    if px < limit_px:
                        self._activate_position(po, entry_ts=ts, entry_px=limit_px)
                        self.pending_order = None
                        return None
                    if px == limit_px and side == "sell":
                        po.queue_ahead_sz -= sz
                        if po.queue_ahead_sz <= 0.0:
                            self._activate_position(po, entry_ts=ts, entry_px=limit_px)
                            self.pending_order = None
                            return None
                else:
                    if px > limit_px:
                        self._activate_position(po, entry_ts=ts, entry_px=limit_px)
                        self.pending_order = None
                        return None
                    if px == limit_px and side == "buy":
                        po.queue_ahead_sz -= sz
                        if po.queue_ahead_sz <= 0.0:
                            self._activate_position(po, entry_ts=ts, entry_px=limit_px)
                            self.pending_order = None
                            return None

        if self.open_position is not None:
            pos = self.open_position
            if ts > pos.entry_ts:
                if pos.side == 1 and px >= pos.tp_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=pos.tp_px,
                        exit_reason="TAKE_PROFIT",
                        is_taker_exit=False,
                    )
                if pos.side == -1 and px <= pos.tp_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=pos.tp_px,
                        exit_reason="TAKE_PROFIT",
                        is_taker_exit=False,
                    )
        return None

    def on_tick(
        self, ob_record: Dict[str, Any], signal_record: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        if not self.enabled:
            return None

        ts = int(signal_record["ts"])
        best_bid = float(ob_record["bestBid"])
        best_ask = float(ob_record["bestAsk"])
        mid_px = float(signal_record["midPrice"])
        micro_px = float(signal_record["microPrice"])
        ofi_tick = float(signal_record["ofiTick"])
        cvd_60s = float(signal_record["cvdWindow60s"])
        imb_10 = float(signal_record["imbalanceTop10"])
        imb_50 = float(signal_record["imbalanceTop50"])

        if self._last_tick_ts > 0 and (ts - self._last_tick_ts) > 120000:
            self.pending_order = None
            if self.open_position is not None:
                pos = self.open_position
                pre_gap_px = self._last_ask if pos.side == 1 else self._last_bid
                closed = self._close_position(
                    exit_ts=self._last_tick_ts,
                    exit_px=pre_gap_px,
                    exit_reason="SESSION_END",
                    is_taker_exit=False,
                )
                self._last_tick_ts = ts
                self._last_bid = best_bid
                self._last_ask = best_ask
                return closed

        self._last_tick_ts = ts
        self._last_bid = best_bid
        self._last_ask = best_ask

        if (ts - self._last_config_check_ts) > 5000:
            self._last_config_check_ts = ts
            if (
                self.config_file.exists()
                and self.config_file.stat().st_mtime > self._config_mtime
            ):
                self._load_config()
                logger.info(
                    f"[LIVE PAPER] Strategy config dynamically reloaded: {self.strategy_name} "
                    f"| tp={self.tp_bps}bps | sl={self.sl_bps}bps | hold={self.max_hold_ms}ms"
                )

        self._ofi_win.append(ofi_tick)
        self._cvd60_win.append(cvd_60s)
        self._imb10_win.append(imb_10)
        self._imb50_win.append(imb_50)
        self._mid_ticks.append(mid_px)
        prev_liq_signed, prev_liq_abs = (
            self._liq_win[0] if len(self._liq_win) == 150 else (0.0, 0.0)
        )
        liq_net_15s = self._cum_liq_signed - prev_liq_signed
        liq_vol_15s = self._cum_liq_abs - prev_liq_abs
        self._liq_win.append((self._cum_liq_signed, self._cum_liq_abs))

        imb10_ema = (
            sum(self._imb10_win) / len(self._imb10_win) if self._imb10_win else 0.0
        )
        imb50_ema = (
            sum(self._imb50_win) / len(self._imb50_win) if self._imb50_win else 0.0
        )

        if self.pending_order is not None:
            po = self.pending_order
            cur_top1 = self._extract_top1_vol(ob_record, po.side)
            if ts > po.expire_ts:
                if po.cl_ord_id:
                    self.gateway.cancel_maker_order_sync(po.cl_ord_id)
                self.cancelled_orders += 1
                logger.info(
                    f"[LIVE PAPER] Order expired unfilled | side={'LONG' if po.side == 1 else 'SHORT'} "
                    f"| limit_px={po.limit_px} | rem_queue={po.queue_ahead_sz:.2f}"
                )
                self.pending_order = None
            elif ts >= po.active_after_ts:
                if po.limit_px is None:
                    target_px = best_bid if po.side == 1 else best_ask
                    if self.gateway.instrument != self.instrument:
                        t_resp = self.gateway.get_ticker_sync()
                        t_data = (t_resp.get("data") or [{}])[0]
                        if po.side == 1:
                            target_px = float(t_data.get("bidPx") or best_bid)
                        else:
                            target_px = float(t_data.get("askPx") or best_ask)
                    spread_val = max(0.0, best_ask - best_bid)
                    lat_val = max(0, int(signal_record.get("latencyMs", 150)))
                    ok, cl_id_or_reason, _ = self.gateway.place_maker_entry_sync(
                        side=po.side,
                        limit_px=target_px,
                        spread=spread_val,
                        latency_ms=lat_val,
                    )
                    if not ok:
                        logger.warning(
                            f"[LIVE PAPER] Order blocked by RiskGuard/OKX: {cl_id_or_reason}"
                        )
                        self.pending_order = None
                        return None
                    po.cl_ord_id = cl_id_or_reason
                    po.limit_px = target_px
                    po.initial_ref_px = float(po.limit_px)
                    po.queue_ahead_sz = self.queue_fraction * max(1.0, cur_top1)
                    po.prev_top1_vol = cur_top1
                    logger.info(
                        f"[LIVE PAPER] Maker Limit Placed ({self.gateway.mode}) | clOrdId={po.cl_ord_id} "
                        f"| inst={self.gateway.instrument} | strategy={po.strategy} | side={'LONG' if po.side == 1 else 'SHORT'} "
                        f"| limit_px={po.limit_px:.2f} | queue_ahead={po.queue_ahead_sz:.2f}"
                    )
                else:
                    l_px = float(po.limit_px)
                    if po.side == 1:
                        if best_ask <= l_px or best_bid < l_px:
                            self._activate_position(po, entry_ts=ts, entry_px=l_px)
                            self.pending_order = None
                        elif best_bid == l_px:
                            vol_canceled = max(0.0, po.prev_top1_vol - cur_top1) * 0.5
                            po.queue_ahead_sz -= vol_canceled
                            po.prev_top1_vol = cur_top1
                            if po.queue_ahead_sz <= 0.0:
                                self._activate_position(po, entry_ts=ts, entry_px=l_px)
                                self.pending_order = None
                        elif (
                            self.enable_order_pegging
                            and best_bid > l_px
                            and ((best_bid - po.initial_ref_px) / po.initial_ref_px * 10000.0) <= 2.5
                            and imb_10 > 0.55
                        ):
                            po.limit_px = best_bid
                            po.queue_ahead_sz = self.queue_fraction * max(1.0, cur_top1)
                            po.prev_top1_vol = cur_top1
                            if po.cl_ord_id:
                                self.gateway.amend_maker_order_sync(po.cl_ord_id, best_bid)
                    else:
                        if best_bid >= l_px or best_ask > l_px:
                            self._activate_position(po, entry_ts=ts, entry_px=l_px)
                            self.pending_order = None
                        elif best_ask == l_px:
                            vol_canceled = max(0.0, po.prev_top1_vol - cur_top1) * 0.5
                            po.queue_ahead_sz -= vol_canceled
                            po.prev_top1_vol = cur_top1
                            if po.queue_ahead_sz <= 0.0:
                                self._activate_position(po, entry_ts=ts, entry_px=l_px)
                                self.pending_order = None
                        elif (
                            self.enable_order_pegging
                            and best_ask < l_px
                            and ((po.initial_ref_px - best_ask) / po.initial_ref_px * 10000.0) <= 2.5
                            and imb_10 < -0.55
                        ):
                            po.limit_px = best_ask
                            po.queue_ahead_sz = self.queue_fraction * max(1.0, cur_top1)
                            po.prev_top1_vol = cur_top1
                            if po.cl_ord_id:
                                self.gateway.amend_maker_order_sync(po.cl_ord_id, best_ask)

        if self.open_position is not None:
            pos = self.open_position
            if ts <= pos.entry_ts:
                return None
            mark_px = best_bid if pos.side == 1 else best_ask
            passive_px = best_ask if pos.side == 1 else best_bid
            pos.unrealized_bps = (
                pos.side * (mark_px - pos.entry_px) / pos.entry_px * 10000.0
            )
            passive_gross_bps = (
                pos.side * (passive_px - pos.entry_px) / pos.entry_px * 10000.0
            )
            if passive_gross_bps > pos.peak_passive_bps:
                pos.peak_passive_bps = passive_gross_bps

            hold_ms = ts - pos.entry_ts

            if (
                self.enable_breakeven_lock
                and not pos.be_locked
                and pos.peak_passive_bps >= self.breakeven_trigger_bps
            ):
                pos.be_locked = True
                pos.dynamic_sl_px = pos.entry_px * (
                    1.0 + pos.side * (self.breakeven_lock_bps / 10000.0)
                )

            effective_sl_px = (
                pos.dynamic_sl_px if pos.dynamic_sl_px is not None else pos.sl_px
            )

            if pos.be_locked:
                if pos.side == 1 and best_bid <= effective_sl_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=effective_sl_px,
                        exit_reason="BREAKEVEN_LOCK",
                        is_taker_exit=False,
                    )
                if pos.side == -1 and best_ask >= effective_sl_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=effective_sl_px,
                        exit_reason="BREAKEVEN_LOCK",
                        is_taker_exit=False,
                    )

            if pos.side == 1:
                if best_bid >= pos.tp_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=pos.tp_px,
                        exit_reason="TAKE_PROFIT",
                        is_taker_exit=False,
                    )
                if best_bid <= effective_sl_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=best_bid,
                        exit_reason="STOP_LOSS",
                        is_taker_exit=True,
                    )
            else:
                if best_ask <= pos.tp_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=pos.tp_px,
                        exit_reason="TAKE_PROFIT",
                        is_taker_exit=False,
                    )
                if best_ask >= effective_sl_px:
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=best_ask,
                        exit_reason="STOP_LOSS",
                        is_taker_exit=True,
                    )

            if self.enable_dynamic_exit:
                signed_imb10 = imb10_ema * pos.side
                signed_imb50 = imb50_ema * pos.side

                if (
                    self.enable_early_adverse_cut
                    and hold_ms <= self.early_adverse_cut_ms
                    and passive_gross_bps <= -self.early_adverse_cut_loss_bps
                ):
                    ofi_z_val = ofi_z if "ofi_z" in locals() else (ofi_tick)
                    if signed_imb10 < -0.45:
                        return self._close_position(
                            exit_ts=ts,
                            exit_px=mark_px,
                            exit_reason="EARLY_ADVERSE_CUT",
                            is_taker_exit=True,
                        )

                if (
                    pos.peak_passive_bps >= 14.0
                    and (pos.peak_passive_bps - passive_gross_bps) >= 3.5
                    and signed_imb10 < -0.20
                ):
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=passive_px,
                        exit_reason="TRAILING_RUNNER_TP",
                        is_taker_exit=False,
                    )

                trail_act = max(14.0, self.tp_bps * 0.80)

                if (
                    pos.peak_passive_bps >= trail_act
                    and (pos.peak_passive_bps - passive_gross_bps) >= 3.0
                    and passive_gross_bps >= 10.5
                    and signed_imb10 < -0.25
                ):
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=passive_px,
                        exit_reason="TRAILING_MAKER_TP",
                        is_taker_exit=False,
                    )

                if (
                    hold_ms >= 60000
                    and passive_gross_bps >= 12.0
                    and signed_imb10 < -0.60
                    and signed_imb50 < -0.25
                ):
                    return self._close_position(
                        exit_ts=ts,
                        exit_px=passive_px,
                        exit_reason="BOOK_FLIP_PROFIT",
                        is_taker_exit=False,
                    )

            if hold_ms >= pos.max_hold_ms:
                return self._close_position(
                    exit_ts=ts,
                    exit_px=passive_px,
                    exit_reason="TIME_EXPIRY",
                    is_taker_exit=False,
                )
            return None

        if self.pending_order is not None or ts < self.next_allowed_ts:
            return None

        session_end_ts = int(ob_record.get("session_end_ts", ts + 999999))
        if (session_end_ts - ts) < min(self.max_hold_ms, 180000):
            return None

        if len(self._imb10_win) < 10:
            return None

        ofi_mean, ofi_std = self._mean_std(self._ofi_win)
        cvd_mean, cvd_std = self._mean_std(self._cvd60_win)
        ofi_z = (ofi_tick - ofi_mean) / ofi_std
        cvd_z = (cvd_60s - cvd_mean) / cvd_std

        px_chg_5s_bps = (
            ((mid_px - self._mid_ticks[-51]) / mid_px * 10000.0)
            if len(self._mid_ticks) >= 51
            else 0.0
        )
        px_chg_30s_bps = (
            ((mid_px - self._mid_ticks[-151]) / mid_px * 10000.0)
            if len(self._mid_ticks) >= 151
            else 0.0
        )
        trend_300s_bps = (
            ((mid_px - self._mid_ticks[0]) / mid_px * 10000.0)
            if len(self._mid_ticks) >= 1501
            else 0.0
        )
        mp_prem_bps = (micro_px - mid_px) / mid_px * 10000.0

        feature_row: Dict[str, float] = {
            "imbalanceTop10": imb_10,
            "imbalanceTop10Ema": imb10_ema,
            "imbalanceTop50Ema": imb50_ema,
            "microPricePremiumBps": mp_prem_bps,
            "ofiZScore": ofi_z,
            "cvd60sZScore": cvd_z,
            "priceChange5sBps": px_chg_5s_bps,
            "priceChange30sBps": px_chg_30s_bps,
            "trend300sBps": trend_300s_bps,
            "liqNet15s": liq_net_15s,
            "liqVol15s": liq_vol_15s,
        }

        side = self.signal_fn(feature_row)
        if side != 0:
            self.pending_order = PendingMakerOrder(
                strategy=self.strategy_name,
                side=side,
                signal_ts=ts,
                active_after_ts=ts + self.execution_latency_ms,
                expire_ts=ts + self.execution_latency_ms + self.max_fill_wait_ms,
                limit_px=None,
            )
            logger.info(
                f"[LIVE PAPER] Signal Triggered | strategy={self.strategy_name} "
                f"| side={'LONG' if side == 1 else 'SHORT'} | imb10Ema={imb10_ema:+.3f} "
                f"| ofiZ={ofi_z:+.2f}"
            )
        return None

    def _activate_position(
        self, po: PendingMakerOrder, entry_ts: int, entry_px: float
    ) -> None:
        tp_px = entry_px * (1.0 + po.side * (self.tp_bps / 10000.0))
        sl_px = entry_px * (1.0 - po.side * (self.sl_bps / 10000.0))
        self.open_position = OpenPaperPosition(
            strategy=po.strategy,
            side=po.side,
            signal_ts=po.signal_ts,
            entry_ts=entry_ts,
            entry_px=entry_px,
            tp_px=tp_px,
            sl_px=sl_px,
            max_hold_ms=self.max_hold_ms,
            unrealized_bps=0.0,
            peak_passive_bps=0.0,
            be_locked=False,
            dynamic_sl_px=sl_px,
        )
        logger.info(
            f"[LIVE PAPER] MAKER FILLED -> OPEN {'LONG' if po.side == 1 else 'SHORT'} "
            f"| entry_px={entry_px:.2f} | tp={tp_px:.2f} | sl={sl_px:.2f}"
        )

    def _close_position(
        self,
        exit_ts: int,
        exit_px: float,
        exit_reason: str,
        is_taker_exit: bool,
    ) -> Dict[str, Any]:
        pos = self.open_position
        assert pos is not None
        self.open_position = None
        self.next_allowed_ts = exit_ts + self.cooldown_ms

        gross_bps = pos.side * (exit_px - pos.entry_px) / pos.entry_px * 10000.0
        fee_bps = (
            (self.maker_fee_bps + self.taker_fee_bps)
            if is_taker_exit
            else (2.0 * self.maker_fee_bps)
        )
        net_bps = gross_bps - fee_bps
        net_usd = self.notional_usd * (net_bps / 10000.0)
        local_ts = max(exit_ts, int(exit_ts))

        self.gateway.close_position_sync(
            open_side=pos.side,
            exit_px=exit_px,
            is_taker_exit=is_taker_exit,
            net_bps=net_bps,
            net_usd=net_usd,
        )

        completed = CompletedPaperTrade(
            instId=self.instrument,
            strategy=pos.strategy,
            side="LONG" if pos.side == 1 else "SHORT",
            signal_ts=pos.signal_ts,
            entry_ts=pos.entry_ts,
            exit_ts=exit_ts,
            local_ts=local_ts,
            hold_ms=max(0, exit_ts - pos.entry_ts),
            entry_px=round(pos.entry_px, 2),
            exit_px=round(exit_px, 2),
            exit_reason=exit_reason,
            gross_bps=round(gross_bps, 4),
            fee_bps=round(fee_bps, 4),
            net_bps=round(net_bps, 4),
            net_usd=round(net_usd, 2),
        )
        self.completed_trades.append(completed)
        record_dict = asdict(completed)

        try:
            with self.jsonl_log_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record_dict) + "\n")
        except Exception as exc:
            logger.warning(f"Failed appending to {self.jsonl_log_path}: {exc}")

        logger.info(
            f"[LIVE PAPER] POSITION CLOSED ({exit_reason}) | side={completed.side} "
            f"| entry={completed.entry_px:.2f} -> exit={completed.exit_px:.2f} "
            f"| hold={completed.hold_ms / 1000.0:.1f}s "
            f"| gross={completed.gross_bps:+.2f}bps | fee={completed.fee_bps:.1f}bps "
            f"| net={completed.net_bps:+.2f}bps (${completed.net_usd:+.2f})"
        )
        return record_dict

    def status_summary(self) -> Dict[str, Any]:
        total = len(self.completed_trades)
        net_bps_sum = round(sum(t.net_bps for t in self.completed_trades), 2)
        net_usd_sum = round(sum(t.net_usd for t in self.completed_trades), 2)
        wins = sum(1 for t in self.completed_trades if t.net_bps > 0)
        win_rate = round((wins / total * 100.0), 1) if total > 0 else 0.0

        state = "FLAT"
        unrealized = 0.0
        if self.open_position is not None:
            state = f"OPEN_{'LONG' if self.open_position.side == 1 else 'SHORT'}"
            unrealized = round(self.open_position.unrealized_bps, 2)
        elif self.pending_order is not None:
            state = f"PENDING_{'LONG' if self.pending_order.side == 1 else 'SHORT'}"

        return {
            "strategy": self.strategy_name,
            "exec_mode": self.gateway.mode,
            "instrument": self.gateway.instrument,
            "state": state,
            "unrealized_bps": unrealized,
            "completed_trades": total,
            "cancelled_orders": self.cancelled_orders,
            "win_rate_pct": win_rate,
            "realized_net_bps": net_bps_sum,
            "realized_net_usd": net_usd_sum,
            "orders_dispatched": self.gateway.orders_dispatched,
            "orders_amended": self.gateway.orders_amended,
            "kill_switch": self.gateway.risk_guard.kill_switch_active,
        }
