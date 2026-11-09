import fcntl
import json
import os
import tempfile
import time
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

CONFIG_FILENAME = "instruments.json"
LAST_GOOD_SUFFIX = ".last_good"
OKX_REST_BASE = "https://www.okx.com"
OKX_INSTRUMENT_NOT_FOUND_CODES = {"51001"}
DEFAULT_SPOT = ["BTC-USDC", "ETH-USDC", "SOL-USDC"]
DEFAULT_SWAPS = ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"]
QUOTE_CURRENCIES = {"USD", "USDT", "USDC"}


def normalize_inst_id(raw: Any) -> str:
    return str(raw).strip().upper()


def inst_type_of(inst_id: str) -> str:
    parts = inst_id.upper().split("-")
    if inst_id.upper().endswith("-SWAP"):
        return "SWAP"
    if len(parts) == 3 and parts[2].isdigit():
        return "FUTURES"
    if len(parts) == 2 and all(parts):
        return "SPOT"
    return "UNKNOWN"


def base_ccy(inst_id: str) -> str:
    return inst_id.split("-")[0].upper()


def _dedupe(items: List[str]) -> List[str]:
    seen = set()
    out = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def load_config(path: Path) -> Tuple[List[str], List[str]]:
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    if not isinstance(raw, dict):
        raise ValueError("config root must be a JSON object")
    spot = _dedupe([normalize_inst_id(x) for x in raw.get("spot", []) if str(x).strip()])
    swaps = _dedupe([normalize_inst_id(x) for x in raw.get("swaps", []) if str(x).strip()])
    bad_spot = [x for x in spot if inst_type_of(x) != "SPOT"]
    bad_swaps = [x for x in swaps if inst_type_of(x) != "SWAP"]
    if bad_spot or bad_swaps:
        raise ValueError(f"invalid instruments spot={bad_spot} swaps={bad_swaps}")
    return spot, swaps


def last_good_path(path: Path) -> Path:
    return path.with_name(f"{path.name}{LAST_GOOD_SUFFIX}")


@contextmanager
def config_lock(path: Path) -> Iterator[None]:
    """Exclusive inter-process lock for read-modify-write cycles on the config file. Not re-entrant."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path.with_name(f".{path.name}.lock")), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(fd)


def _fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        os.fchmod(fd, 0o644)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    _fsync_dir(path.parent)


def _config_payload(spot: List[str], swaps: List[str]) -> Dict[str, Any]:
    return {
        "spot": _dedupe([normalize_inst_id(x) for x in spot]),
        "swaps": _dedupe([normalize_inst_id(x) for x in swaps]),
        "updated_at_utc": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
    }


def save_config(path: Path, spot: List[str], swaps: List[str]) -> None:
    """Atomically replaces the config. Callers doing read-modify-write must hold ``config_lock``."""
    _atomic_write_json(path, _config_payload(spot, swaps))


def save_last_good(path: Path, spot: List[str], swaps: List[str]) -> None:
    _atomic_write_json(last_good_path(path), _config_payload(spot, swaps))


def ensure_config(path: Path, spot: List[str], swaps: List[str]) -> Tuple[List[str], List[str], bool]:
    created = False
    if not path.exists():
        save_config(path, spot, swaps)
        created = True
    loaded_spot, loaded_swaps = load_config(path)
    return loaded_spot, loaded_swaps, created


def load_config_resilient(
    path: Path, seed_spot: List[str], seed_swaps: List[str]
) -> Tuple[List[str], List[str], str, Optional[str]]:
    """Loads the config for service startup without ever raising.

    Falls back to the last successfully loaded config, then to the seed lists. Returns
    ``(spot, swaps, source, error)`` where source is one of created/config/last_good/defaults.
    """
    error: Optional[str] = None
    try:
        with config_lock(path):
            spot, swaps, created = ensure_config(path, seed_spot, seed_swaps)
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    else:
        try:
            save_last_good(path, spot, swaps)
        except OSError:
            pass
        return spot, swaps, ("created" if created else "config"), None

    try:
        spot, swaps = load_config(last_good_path(path))
        return spot, swaps, "last_good", error
    except Exception:
        pass
    spot = _dedupe([normalize_inst_id(x) for x in seed_spot if inst_type_of(normalize_inst_id(x)) == "SPOT"])
    swaps = _dedupe([normalize_inst_id(x) for x in seed_swaps if inst_type_of(normalize_inst_id(x)) == "SWAP"])
    return spot, swaps, "defaults", error


def fetch_instrument(inst_id: str, timeout: float = 6.0) -> Optional[Dict[str, Any]]:
    """Returns instrument metadata, ``None`` if OKX says it does not exist, raises on transient API errors."""
    inst_type = inst_type_of(inst_id)
    if inst_type not in ("SPOT", "SWAP", "FUTURES"):
        return None
    query = urllib.parse.urlencode({"instType": inst_type, "instId": inst_id})
    url = f"{OKX_REST_BASE}/api/v5/public/instruments?{query}"
    req = urllib.request.Request(url, headers={"User-Agent": "OKX-Quant-Collector/3.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    code = str(payload.get("code"))
    if code in OKX_INSTRUMENT_NOT_FOUND_CODES:
        return None
    if code != "0":
        raise RuntimeError(f"OKX API error code={code} msg={payload.get('msg')}")
    data = payload.get("data") or []
    return data[0] if data else None


def describe_contract(meta: Dict[str, Any]) -> Dict[str, Any]:
    inst_type = str(meta.get("instType", "SPOT"))
    ct_val_ccy = str(meta.get("ctValCcy", "") or "")
    ct_type = str(meta.get("ctType", "") or "").lower()
    try:
        ct_val = float(meta.get("ctVal") or 1.0) if inst_type != "SPOT" else 1.0
    except (TypeError, ValueError):
        ct_val = 1.0
    if inst_type == "SPOT":
        inverse = False
    elif ct_type in ("linear", "inverse"):
        inverse = ct_type == "inverse"
    else:
        inverse = ct_val_ccy.upper() in QUOTE_CURRENCIES
    return {
        "inst_type": inst_type,
        "state": str(meta.get("state", "")),
        "base_ccy": str(meta.get("baseCcy", "") or meta.get("ctValCcy", "")),
        "quote_ccy": str(meta.get("quoteCcy", "") or meta.get("settleCcy", "")),
        "settle_ccy": str(meta.get("settleCcy", "")),
        "ct_val": ct_val,
        "ct_val_ccy": ct_val_ccy,
        "inverse": inverse,
        "tick_sz": str(meta.get("tickSz", "")),
        "lot_sz": str(meta.get("lotSz", "")),
    }
