import asyncio
import base64
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, Optional, Tuple
import urllib.error
import urllib.request
import uuid

logger = logging.getLogger("OKXIngestor.Execution")


@dataclass(frozen=True)
class RiskLimits:
    max_daily_loss_usd: float = 150.0
    max_daily_loss_bps: float = 60.0
    max_consecutive_losses: int = 4
    max_position_contracts: int = 10
    max_order_notional_usd: float = 15000.0
    max_allowed_latency_ms: int = 1500
    max_spread_bps: float = 3.0


@dataclass(frozen=True)
class OKXCredentials:
    api_key: str = ""
    api_secret: str = ""
    passphrase: str = ""

    @classmethod
    def from_env(cls, env_file: Path = Path(".env")) -> "OKXCredentials":
        env_map: Dict[str, str] = {}
        if env_file.exists():
            for raw_line in env_file.read_text(encoding="utf-8").splitlines():
                line = raw_line.strip()
                if not line or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                env_map[k.strip()] = v.strip().strip('"').strip("'")

        return cls(
            api_key=os.environ.get("OKX_API_KEY", env_map.get("OKX_API_KEY", "")),
            api_secret=os.environ.get(
                "OKX_API_SECRET", env_map.get("OKX_API_SECRET", "")
            ),
            passphrase=os.environ.get(
                "OKX_API_PASSPHRASE", env_map.get("OKX_API_PASSPHRASE", "")
            ),
        )

    def is_configured(self) -> bool:
        return bool(self.api_key and self.api_secret and self.passphrase)


class InstitutionalRiskGuard:
    def __init__(self, limits: RiskLimits = RiskLimits()):
        self.limits = limits
        self.kill_switch_active: bool = False
        self.kill_switch_reason: str = ""
        self.daily_realized_usd: float = 0.0
        self.daily_realized_bps: float = 0.0
        self.consecutive_losses: int = 0
        self.rejected_signals: int = 0

    def check_pre_trade(
        self,
        contracts: int,
        mark_px: float,
        spread: float,
        latency_ms: int,
        contract_val_btc: float = 0.01,
    ) -> Tuple[bool, str]:
        if self.kill_switch_active:
            self.rejected_signals += 1
            return False, f"KILL_SWITCH_ACTIVE:{self.kill_switch_reason}"

        if self.daily_realized_usd <= - abs(self.limits.max_daily_loss_usd):
            self.trigger_kill_switch("MAX_DAILY_LOSS_USD_EXCEEDED")
            self.rejected_signals += 1
            return False, self.kill_switch_reason

        if self.daily_realized_bps <= -abs(self.limits.max_daily_loss_bps):
            self.trigger_kill_switch("MAX_DAILY_LOSS_BPS_EXCEEDED")
            self.rejected_signals += 1
            return False, self.kill_switch_reason

        if self.consecutive_losses >= self.limits.max_consecutive_losses:
            self.trigger_kill_switch("MAX_CONSECUTIVE_LOSSES_EXCEEDED")
            self.rejected_signals += 1
            return False, self.kill_switch_reason

        if contracts <= 0 or contracts > self.limits.max_position_contracts:
            self.rejected_signals += 1
            return False, f"INVALID_CONTRACT_SIZE:{contracts}"

        notional_usd = contracts * contract_val_btc * mark_px
        if notional_usd > self.limits.max_order_notional_usd:
            self.rejected_signals += 1
            return False, f"NOTIONAL_EXCEEDED:{notional_usd:.2f}"

        if latency_ms > self.limits.max_allowed_latency_ms:
            self.rejected_signals += 1
            return False, f"STALE_FEED_LATENCY:{latency_ms}ms"

        spread_bps = (spread / mark_px * 10000.0) if mark_px > 0 else 999.0
        if spread_bps > self.limits.max_spread_bps:
            self.rejected_signals += 1
            return False, f"SPREAD_TOO_WIDE:{spread_bps:.2f}bps"

        return True, "OK"

    def record_closed_trade(self, net_bps: float, net_usd: float) -> None:
        self.daily_realized_bps += net_bps
        self.daily_realized_usd += net_usd
        if net_bps < 0.0:
            self.consecutive_losses += 1
        else:
            self.consecutive_losses = 0

        if self.daily_realized_usd <= -abs(self.limits.max_daily_loss_usd):
            self.trigger_kill_switch("MAX_DAILY_LOSS_USD_EXCEEDED")
        elif self.daily_realized_bps <= -abs(self.limits.max_daily_loss_bps):
            self.trigger_kill_switch("MAX_DAILY_LOSS_BPS_EXCEEDED")
        elif self.consecutive_losses >= self.limits.max_consecutive_losses:
            self.trigger_kill_switch("MAX_CONSECUTIVE_LOSSES_EXCEEDED")

    def trigger_kill_switch(self, reason: str) -> None:
        if not self.kill_switch_active:
            self.kill_switch_active = True
            self.kill_switch_reason = reason
            logger.error(
                f"[RISK GUARD KILL-SWITCH ACTIVATED] reason={reason} "
                f"| daily_bps={self.daily_realized_bps:+.2f} "
                f"| daily_usd=${self.daily_realized_usd:+.2f} "
                f"| consecutive_losses={self.consecutive_losses}"
            )

    def reset_kill_switch(self) -> None:
        self.kill_switch_active = False
        self.kill_switch_reason = ""
        self.consecutive_losses = 0

    def status_dict(self) -> Dict[str, Any]:
        return {
            "kill_switch_active": self.kill_switch_active,
            "kill_switch_reason": self.kill_switch_reason,
            "daily_realized_bps": round(self.daily_realized_bps, 2),
            "daily_realized_usd": round(self.daily_realized_usd, 2),
            "consecutive_losses": self.consecutive_losses,
            "rejected_signals": self.rejected_signals,
            "limits": asdict(self.limits),
        }


class OKXV5ExecutionGateway:
    def __init__(
        self,
        mode: str = "DRY_RUN",
        instrument: str = "BTC-USDT-SWAP",
        td_mode: str = "cross",
        contracts: int = 1,
        credentials: Optional[OKXCredentials] = None,
        risk_guard: Optional[InstitutionalRiskGuard] = None,
        base_url: Optional[str] = None,
        audit_log_path: Path = Path("okx_execution_audit.jsonl"),
    ):
        self.mode = mode.upper()
        self.instrument = instrument
        self.td_mode = td_mode
        self.contracts = contracts
        self.credentials = credentials or OKXCredentials.from_env()
        self.risk_guard = risk_guard or InstitutionalRiskGuard()
        env_base = os.environ.get("OKX_BASE_URL", "https://eea.okx.com").strip()
        self.base_url = (base_url or env_base).rstrip("/")
        self.audit_log_path = audit_log_path
        if (
            "eea.okx.com" in self.base_url
            and self.instrument.endswith("-SWAP")
            and self.mode in ("DEMO", "LIVE")
        ):
            self.instrument = "BTC-USDC"
            self.td_mode = "cash"
        self.orders_dispatched: int = 0
        self.orders_amended: int = 0
        self.orders_cancelled: int = 0
        self.last_ack_latency_ms: float = 0.0

    @staticmethod
    def iso_timestamp() -> str:
        now = datetime.now(timezone.utc)
        return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"

    @staticmethod
    def generate_cl_ord_id(prefix: str = "okxhft") -> str:
        uid = uuid.uuid4().hex[:18]
        return f"{prefix}{uid}"

    def sign_request(
        self, timestamp_iso: str, method: str, request_path: str, body_str: str = ""
    ) -> str:
        secret = self.credentials.api_secret or "dry_run_secret_key"
        prehash = f"{timestamp_iso}{method.upper()}{request_path}{body_str}"
        mac = hmac.new(
            secret.encode("utf-8"),
            prehash.encode("utf-8"),
            hashlib.sha256,
        )
        return base64.b64encode(mac.digest()).decode("utf-8")

    def build_headers(
        self, method: str, request_path: str, body_str: str = ""
    ) -> Dict[str, str]:
        ts_iso = self.iso_timestamp()
        sig = self.sign_request(ts_iso, method, request_path, body_str)
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "OKX-HFT-Execution-Engine/2.0",
            "OK-ACCESS-KEY": self.credentials.api_key or "DRY_RUN_KEY",
            "OK-ACCESS-SIGN": sig,
            "OK-ACCESS-TIMESTAMP": ts_iso,
            "OK-ACCESS-PASSPHRASE": self.credentials.passphrase or "DRY_RUN_PASS",
        }
        if self.mode in ("DEMO", "DRY_RUN"):
            headers["x-simulated-trading"] = "1"
        return headers

    def _is_swap(self) -> bool:
        return self.instrument.upper().endswith("-SWAP")

    def _format_order_size(self, contracts: Optional[int] = None) -> str:
        c = contracts if contracts is not None else self.contracts
        if self._is_swap():
            return str(c)
        btc_sz = round(c * 0.01, 4)
        return f"{btc_sz:.4f}".rstrip("0").rstrip(".")

    def _effective_td_mode(self) -> str:
        if not self._is_swap() and self.td_mode == "cross":
            return "cash"
        return self.td_mode

    def build_post_only_order_payload(
        self,
        side: int,
        limit_px: float,
        contracts: Optional[int] = None,
        reduce_only: bool = False,
        cl_ord_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        order_side = "buy" if side == 1 else "sell"
        cid = cl_ord_id or self.generate_cl_ord_id("maker")
        payload: Dict[str, Any] = {
            "instId": self.instrument,
            "tdMode": self._effective_td_mode(),
            "side": order_side,
            "ordType": "post_only",
            "px": f"{limit_px:.1f}",
            "sz": self._format_order_size(contracts),
            "clOrdId": cid,
        }
        if reduce_only and self._is_swap():
            payload["reduceOnly"] = True
        return payload

    def build_market_order_payload(
        self,
        side: int,
        contracts: Optional[int] = None,
        reduce_only: bool = True,
        cl_ord_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        order_side = "buy" if side == 1 else "sell"
        cid = cl_ord_id or self.generate_cl_ord_id("taker")
        payload: Dict[str, Any] = {
            "instId": self.instrument,
            "tdMode": self._effective_td_mode(),
            "side": order_side,
            "ordType": "market",
            "sz": self._format_order_size(contracts),
            "clOrdId": cid,
        }
        if not self._is_swap() and side == 1:
            payload["tgtCcy"] = "base_ccy"
        if reduce_only and self._is_swap():
            payload["reduceOnly"] = True
        return payload

    def build_amend_order_payload(
        self, cl_ord_id: str, new_px: float
    ) -> Dict[str, Any]:
        return {
            "instId": self.instrument,
            "clOrdId": cl_ord_id,
            "newPx": f"{new_px:.1f}",
        }

    def build_cancel_order_payload(self, cl_ord_id: str) -> Dict[str, Any]:
        return {
            "instId": self.instrument,
            "clOrdId": cl_ord_id,
        }

    def _append_audit_log(self, event_type: str, data: Dict[str, Any]) -> None:
        entry = {
            "ts": int(time.time() * 1000),
            "mode": self.mode,
            "event": event_type,
            **data,
        }
        try:
            with self.audit_log_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry) + "\n")
        except OSError:
            pass

    def _send_http_sync(
        self,
        method: str,
        request_path: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        t0 = time.perf_counter()
        is_get = method.upper() == "GET"
        body_str = (
            ""
            if (is_get or not payload)
            else json.dumps(payload, separators=(",", ":"))
        )
        headers = self.build_headers(method, request_path, body_str)

        if self.mode == "DRY_RUN" or not self.credentials.is_configured():
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.last_ack_latency_ms = round(elapsed_ms, 3)
            resp = {
                "code": "0",
                "msg": "DRY_RUN_OK",
                "ack_latency_ms": self.last_ack_latency_ms,
                "signed_ts": headers["OK-ACCESS-TIMESTAMP"],
                "signature_preview": headers["OK-ACCESS-SIGN"][:16] + "...",
                "simulated_header": headers.get("x-simulated-trading", "0"),
                "data": [
                    {
                        "clOrdId": (payload or {}).get("clOrdId", ""),
                        "ordId": f"sim_{int(time.time() * 1000)}",
                        "sCode": "0",
                        "sMsg": "",
                    }
                ],
            }
            self._append_audit_log(
                request_path, {"payload": payload or {}, "response": resp}
            )
            return resp

        url = f"{self.base_url}{request_path}"
        req = urllib.request.Request(
            url,
            data=None if is_get else body_str.encode("utf-8"),
            headers=headers,
            method=method.upper(),
        )
        parsed: Dict[str, Any]
        try:
            with urllib.request.urlopen(req, timeout=8.0) as http_resp:
                raw_resp = http_resp.read().decode("utf-8")
                parsed = json.loads(raw_resp)
        except urllib.error.HTTPError as http_err:
            err_body = http_err.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(err_body)
            except (ValueError, TypeError):
                parsed = {"code": str(http_err.code), "msg": err_body, "data": []}
        except (OSError, ValueError) as exc:
            parsed = {"code": "NET_ERR", "msg": str(exc), "data": []}

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.last_ack_latency_ms = round(elapsed_ms, 2)
        parsed["ack_latency_ms"] = self.last_ack_latency_ms
        self._append_audit_log(
            request_path, {"payload": payload or {}, "response": parsed}
        )
        return parsed

    def get_account_balance_sync(self) -> Dict[str, Any]:
        return self._send_http_sync("GET", "/api/v5/account/balance")

    def get_account_config_sync(self) -> Dict[str, Any]:
        return self._send_http_sync("GET", "/api/v5/account/config")

    def get_positions_sync(self) -> Dict[str, Any]:
        return self._send_http_sync(
            "GET", f"/api/v5/account/positions?instId={self.instrument}"
        )

    def get_ticker_sync(self) -> Dict[str, Any]:
        return self._send_http_sync(
            "GET", f"/api/v5/market/ticker?instId={self.instrument}"
        )

    def place_maker_entry_sync(
        self,
        side: int,
        limit_px: float,
        spread: float,
        latency_ms: int,
    ) -> Tuple[bool, str, Dict[str, Any]]:
        allowed, reason = self.risk_guard.check_pre_trade(
            contracts=self.contracts,
            mark_px=limit_px,
            spread=spread,
            latency_ms=latency_ms,
        )
        if not allowed:
            return False, reason, {}

        payload = self.build_post_only_order_payload(
            side=side,
            limit_px=limit_px,
            contracts=self.contracts,
            reduce_only=False,
        )
        resp = self._send_http_sync("POST", "/api/v5/trade/order", payload)
        if resp.get("code") == "50124" and self._is_swap():
            self.instrument = "BTC-USDC"
            self.td_mode = "cash"
            payload = self.build_post_only_order_payload(
                side=side,
                limit_px=limit_px,
                contracts=self.contracts,
                reduce_only=False,
            )
            resp = self._send_http_sync("POST", "/api/v5/trade/order", payload)
        self.orders_dispatched += 1
        cl_ord_id = str(payload["clOrdId"])
        data_arr = resp.get("data") or []
        first_d = data_arr[0] if (isinstance(data_arr, list) and data_arr) else {}
        s_code = str(first_d.get("sCode", "0"))
        if resp.get("code") != "0":
            return False, str(resp.get("msg", "ORDER_ERROR")), resp
        if s_code != "0":
            return False, str(first_d.get("sMsg", f"ORDER_REJECTED_{s_code}")), resp
        return True, cl_ord_id, resp

    def get_order_status_sync(self, cl_ord_id: str) -> Dict[str, Any]:
        return self._send_http_sync(
            "GET", f"/api/v5/trade/order?instId={self.instrument}&clOrdId={cl_ord_id}"
        )

    def get_pending_orders_sync(self) -> Dict[str, Any]:
        return self._send_http_sync(
            "GET", f"/api/v5/trade/orders-pending?instId={self.instrument}"
        )

    def amend_maker_order_sync(
        self, cl_ord_id: str, new_px: float
    ) -> Dict[str, Any]:
        payload = self.build_amend_order_payload(cl_ord_id=cl_ord_id, new_px=new_px)
        resp = self._send_http_sync("POST", "/api/v5/trade/amend-order", payload)
        self.orders_amended += 1
        return resp

    def cancel_maker_order_sync(self, cl_ord_id: str) -> Dict[str, Any]:
        payload = self.build_cancel_order_payload(cl_ord_id=cl_ord_id)
        resp = self._send_http_sync("POST", "/api/v5/trade/cancel-order", payload)
        self.orders_cancelled += 1
        return resp

    def close_position_sync(
        self,
        open_side: int,
        exit_px: float,
        is_taker_exit: bool,
        net_bps: float,
        net_usd: float,
    ) -> Dict[str, Any]:
        close_side = -open_side
        if is_taker_exit:
            payload = self.build_market_order_payload(
                side=close_side,
                contracts=self.contracts,
                reduce_only=True,
            )
        else:
            payload = self.build_post_only_order_payload(
                side=close_side,
                limit_px=exit_px,
                contracts=self.contracts,
                reduce_only=True,
            )
        resp = self._send_http_sync("POST", "/api/v5/trade/order", payload)
        self.orders_dispatched += 1
        self.risk_guard.record_closed_trade(net_bps=net_bps, net_usd=net_usd)
        return resp

    async def place_maker_entry(
        self, side: int, limit_px: float, spread: float, latency_ms: int
    ) -> Tuple[bool, str, Dict[str, Any]]:
        return await asyncio.to_thread(
            self.place_maker_entry_sync, side, limit_px, spread, latency_ms
        )

    def gateway_telemetry(self) -> Dict[str, Any]:
        return {
            "mode": self.mode,
            "api_keys_configured": self.credentials.is_configured(),
            "orders_dispatched": self.orders_dispatched,
            "orders_amended": self.orders_amended,
            "orders_cancelled": self.orders_cancelled,
            "last_ack_latency_ms": self.last_ack_latency_ms,
            "risk_guard": self.risk_guard.status_dict(),
        }
