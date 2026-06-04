import asyncio
import json
import logging
from datetime import datetime, date, timedelta, timezone
from typing import Optional, Dict, Any, Iterable
import asyncpg
from init_timescale import DB_CONFIG

logger = logging.getLogger(__name__)
_pools: Dict[asyncio.AbstractEventLoop, asyncpg.pool.Pool] = {}
_MIN_AWARE_DATETIME = datetime.min.replace(tzinfo=timezone.utc)


def _clean_text(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _clean_float(value: Optional[float]) -> Optional[float]:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if abs(num) > 0 else None


def _coerce_datetime(value: Optional[Any]) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, (int, float)):
        ts = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            ts = float(text)
        except ValueError:
            try:
                return datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                return None
    else:
        return None
    try:
        abs_ts = abs(ts)
        if abs_ts > 1e17:
            ts /= 1e9
        elif abs_ts > 1e14:
            ts /= 1e6
        elif abs_ts > 1e11:
            ts /= 1e3
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _merge_source(existing: Optional[str], incoming: Optional[str]) -> Optional[str]:
    if incoming == "bot":
        return "bot"
    return existing or incoming


def _normalize_status(status: Optional[str]) -> str:
    raw = (status or "unknown").strip().lower()
    mapping = {
        "placed": "submitted",
        "open": "submitted",
        "new": "submitted",
        "partial_fill": "partially_filled",
        "partially_filled": "partially_filled",
        "cancelled": "cancelled",
        "canceled": "cancelled",
        "filled": "filled",
        "failed": "failed",
        "rejected": "failed",
        # Command-level success means the submit request succeeded, not that
        # the order filled. Treat it as submitted until an order event arrives.
        "success": "submitted",
    }
    return mapping.get(raw, raw or "unknown")


def _as_lower_text(value: Optional[Any]) -> Optional[str]:
    text = _clean_text(value)
    return text.lower() if text is not None else None


def _iter_payload_values(payload: Any, keys: set[str]):
    if isinstance(payload, dict):
        for key, value in payload.items():
            if str(key).lower() in keys:
                yield value
            if isinstance(value, (dict, list, tuple)):
                yield from _iter_payload_values(value, keys)
    elif isinstance(payload, (list, tuple)):
        for item in payload:
            if isinstance(item, (dict, list, tuple)):
                yield from _iter_payload_values(item, keys)


def _payload_has_positive_number(payload: Any, keys: set[str]) -> bool:
    for value in _iter_payload_values(payload, keys):
        try:
            if abs(float(value)) > 0.0:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _payload_status_values(payload: Any) -> set[str]:
    values = set()
    for value in _iter_payload_values(payload, {"status", "order_status", "os", "reason", "type"}):
        text = _as_lower_text(value)
        if text:
            values.add(text)
    return values


def _payload_has_fill_signal(payload: Any, fill_price: Optional[float] = None) -> bool:
    if _clean_float(fill_price) is not None:
        return True
    status_values = _payload_status_values(payload)
    if "filled" in status_values or "fill" in status_values or "trade" in status_values:
        return True
    return _payload_has_positive_number(
        payload,
        {
            "filled_qty",
            "filled_quantity",
            "filled_base_amount",
            "filled_quote_amount",
            "filled_size",
            "executed_qty",
            "executed_quantity",
            "exec_qty",
            "fill_qty",
            "fill_size",
        },
    )


def _classify_raw_payload(
    status: Optional[str],
    ingest_source: Optional[str],
    exchange: Optional[str],
    raw_data: Optional[Dict[str, Any]],
    fill_price: Optional[float] = None,
) -> Optional[str]:
    """Return raw payload destination: submission, update, or filled."""
    if raw_data is None:
        return None

    normalized_status = _normalize_status(status)
    source = _as_lower_text(ingest_source) or ""
    exchange_name = (_clean_text(exchange) or "").upper()

    if source in {"ws_fill", "rest_fill", "fill_event", "trade_fill"}:
        return "filled"

    if source == "rest_backfill" and normalized_status != "filled":
        return "submission"

    # Pacifica order/account updates can report a final order state, while the
    # separate trade stream carries the actual fill payload.
    if exchange_name == "PAC" and source == "ws_order":
        return "submission" if normalized_status == "submitted" else "update"

    if normalized_status == "filled" and (
        source in {"rest_backfill", "ws_order", "order_update"}
        or _payload_has_fill_signal(raw_data, fill_price)
    ):
        return "filled"

    if normalized_status in {
        "cancelled",
        "canceled-expired",
        "expired",
        "partially_filled",
        "failed",
        "rejected",
    }:
        return "update"

    if source in {"submit_api", "startup_recovery", "recovery", "rest_submit"}:
        return "submission"

    if normalized_status == "submitted":
        return "submission"

    return "update"


def _json_dumps_or_none(payload: Optional[Dict[str, Any]]) -> Optional[str]:
    return json.dumps(payload) if payload is not None else None


def _json_loads_maybe(payload: Any) -> Any:
    if payload is None:
        return None
    if isinstance(payload, (dict, list)):
        return payload
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except json.JSONDecodeError:
            return None
    return payload


def _json_text_or_none(payload: Any) -> Optional[str]:
    if payload is None:
        return None
    if isinstance(payload, str):
        return payload
    return json.dumps(payload)


def _opposite_side(side: Optional[str]) -> Optional[str]:
    text = _as_lower_text(side)
    if text == "buy":
        return "sell"
    if text == "sell":
        return "buy"
    return None


def _avg_denominator_spread(sell_px: float, buy_px: float) -> float:
    denom = (sell_px + buy_px) / 2.0
    if denom <= 0.0:
        return 0.0
    return (sell_px - buy_px) / denom


def _coerce_fee_value(value: Any, *, exchange: Optional[str] = None) -> Optional[float]:
    if value is None:
        return None
    try:
        clean = float(value)
    except (TypeError, ValueError):
        return None
    # NADO fill payload fees are x18 integer strings in observed WS events.
    if (_clean_text(exchange) or "").upper() == "NADO" and abs(clean) > 1e12:
        return clean / 1e18
    return clean


def _extract_order_fee(raw_filled: Any, *, exchange: Optional[str] = None) -> tuple[Optional[float], Optional[str]]:
    payload = _json_loads_maybe(raw_filled)
    if not isinstance(payload, dict):
        return None, None

    for key_path in (("fee",), ("raw", "fee"), ("fee_amount",), ("raw", "fee_amount")):
        current = payload
        for key in key_path:
            if not isinstance(current, dict) or key not in current:
                current = None
                break
            current = current[key]
        fee = _coerce_fee_value(current, exchange=exchange)
        if fee is not None:
            return abs(float(fee)), ".".join(key_path)

    if (_clean_text(exchange) or "").upper() == "LIGHTER":
        raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else payload
        total = 0.0
        found = False
        for key in ("fee", "maker_fee", "taker_fee", "integrator_maker_fee", "integrator_taker_fee"):
            fee = _coerce_fee_value(raw.get(key), exchange=exchange) if isinstance(raw, dict) else None
            if fee is not None:
                total += abs(float(fee))
                found = True
        if found:
            return total, "lighter_raw_fee_fields"

    return None, None


def _choose_raw_filled_json(
    existing_json: Any,
    incoming_json: Optional[str],
    *,
    exchange: Optional[str] = None,
) -> Optional[str]:
    """Keep the richest fill payload, especially late NADO fill events with fee."""
    if incoming_json is None:
        return _json_text_or_none(existing_json)

    existing_text = _json_text_or_none(existing_json)
    if existing_text is None:
        return incoming_json

    existing_fee, _ = _extract_order_fee(existing_text, exchange=exchange)
    incoming_fee, _ = _extract_order_fee(incoming_json, exchange=exchange)
    if existing_fee is None and incoming_fee is not None:
        return incoming_json

    return existing_text


def _row_to_plain_dict(row: Any) -> Dict[str, Any]:
    if isinstance(row, dict):
        return dict(row)
    return dict(row)


def _select_cycle_leg_order(
    orders: Iterable[Dict[str, Any]],
    *,
    exchange: str,
    side: str,
) -> Optional[Dict[str, Any]]:
    candidates = []
    for order in orders:
        if (_clean_text(order.get("status")) or "").lower() != "filled":
            continue
        if (_clean_text(order.get("exchange")) or "").lower() != (_clean_text(exchange) or "").lower():
            continue
        if (_clean_text(order.get("side")) or "").lower() != (_clean_text(side) or "").lower():
            continue
        if _clean_float(order.get("fill_price")) is None:
            continue
        candidates.append(order)

    if not candidates:
        return None

    def _sort_key(order: Dict[str, Any]):
        return (
            _coerce_datetime(order.get("filled_at")) or _MIN_AWARE_DATETIME,
            _coerce_datetime(order.get("updated_at")) or _MIN_AWARE_DATETIME,
            _coerce_datetime(order.get("ts")) or _MIN_AWARE_DATETIME,
            int(order.get("id") or 0),
        )

    return sorted(candidates, key=_sort_key)[-1]


def compute_cycle_summary_from_order_rows(cycle: Dict[str, Any], order_rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute cycle fill summary from already-fetched rows without writing DB.

    This is intentionally pure so it can be used by tests/read-only validation
    before wiring summary backfills into live exit handling.
    """
    cycle_data = _row_to_plain_dict(cycle)
    orders = [_row_to_plain_dict(order) for order in order_rows]
    cycle_id = cycle_data.get("id")
    exch_a = _clean_text(cycle_data.get("exch_a"))
    exch_b = _clean_text(cycle_data.get("exch_b"))
    side_a = (_clean_text(cycle_data.get("side_a")) or "").lower()
    side_b = (_clean_text(cycle_data.get("side_b")) or "").lower()
    qty = _clean_float(cycle_data.get("qty"))

    if not exch_a or not exch_b or side_a not in {"buy", "sell"} or side_b not in {"buy", "sell"}:
        return {"cycle_id": cycle_id, "ready": False, "reason": "invalid_cycle_sides"}
    if qty is None:
        return {"cycle_id": cycle_id, "ready": False, "reason": "invalid_cycle_qty"}

    exit_side_a = _opposite_side(side_a)
    exit_side_b = _opposite_side(side_b)
    entry_a = _select_cycle_leg_order(orders, exchange=exch_a, side=side_a)
    entry_b = _select_cycle_leg_order(orders, exchange=exch_b, side=side_b)
    exit_a = _select_cycle_leg_order(orders, exchange=exch_a, side=exit_side_a)
    exit_b = _select_cycle_leg_order(orders, exchange=exch_b, side=exit_side_b)

    leg_rows = {
        "entry_a": entry_a,
        "entry_b": entry_b,
        "exit_a": exit_a,
        "exit_b": exit_b,
    }
    missing = [name for name, order in leg_rows.items() if order is None]
    if missing:
        return {
            "cycle_id": cycle_id,
            "ready": False,
            "reason": "missing_filled_orders",
            "missing_legs": missing,
            "filled_order_count": sum(1 for order in orders if (_clean_text(order.get("status")) or "").lower() == "filled"),
        }

    entry_px_a = float(entry_a["fill_price"])
    entry_px_b = float(entry_b["fill_price"])
    exit_px_a = float(exit_a["fill_price"])
    exit_px_b = float(exit_b["fill_price"])

    entry_buy_px = entry_px_a if side_a == "buy" else entry_px_b
    entry_sell_px = entry_px_a if side_a == "sell" else entry_px_b
    exit_sell_px = exit_px_a if side_a == "buy" else exit_px_b
    exit_buy_px = exit_px_a if side_a == "sell" else exit_px_b

    gross_a = (exit_px_a - entry_px_a) * qty if side_a == "buy" else (entry_px_a - exit_px_a) * qty
    gross_b = (exit_px_b - entry_px_b) * qty if side_b == "buy" else (entry_px_b - exit_px_b) * qty
    gross_pnl = gross_a + gross_b

    fee_total = 0.0
    fee_details = []
    missing_fee_orders = []
    for leg_name, order in leg_rows.items():
        fee, fee_source = _extract_order_fee(order.get("raw_filled"), exchange=order.get("exchange"))
        if fee is None:
            fee = 0.0
            missing_fee_orders.append({
                "leg": leg_name,
                "order_id": order.get("order_id"),
                "exchange": order.get("exchange"),
            })
        fee_total += fee
        fee_details.append({
            "leg": leg_name,
            "order_row_id": order.get("id"),
            "exchange": order.get("exchange"),
            "side": order.get("side"),
            "fee": fee,
            "fee_source": fee_source,
        })

    notional_details = []
    volume_usd = 0.0
    for leg_name, order in leg_rows.items():
        leg_qty = _clean_float(order.get("qty")) or qty
        fill_price = float(order.get("fill_price") or 0.0)
        notional = abs(leg_qty * fill_price)
        volume_usd += notional
        notional_details.append({
            "leg": leg_name,
            "exchange": order.get("exchange"),
            "side": order.get("side"),
            "notional": notional,
        })

    exit_times = [
        _coerce_datetime(exit_a.get("filled_at") or exit_a.get("updated_at") or exit_a.get("ts")),
        _coerce_datetime(exit_b.get("filled_at") or exit_b.get("updated_at") or exit_b.get("ts")),
    ]
    exit_times = [value for value in exit_times if value is not None]

    return {
        "cycle_id": cycle_id,
        "ready": True,
        "reason": "ok",
        "coin": cycle_data.get("coin"),
        "exch_a": exch_a,
        "exch_b": exch_b,
        "side_a": side_a,
        "side_b": side_b,
        "qty": qty,
        "entry_px_a": entry_px_a,
        "entry_px_b": entry_px_b,
        "exit_px_a": exit_px_a,
        "exit_px_b": exit_px_b,
        "entry_fill_spread": _avg_denominator_spread(entry_sell_px, entry_buy_px),
        "exit_fill_spread": _avg_denominator_spread(exit_buy_px, exit_sell_px),
        "gross_pnl": gross_pnl,
        "gross_pnl_a": gross_a,
        "gross_pnl_b": gross_b,
        "fee_total": fee_total,
        "net_pnl": gross_pnl - fee_total,
        "volume_usd": volume_usd,
        "exit_time": max(exit_times) if exit_times else None,
        "entry_order_ids": [entry_a.get("id"), entry_b.get("id")],
        "exit_order_ids": [exit_a.get("id"), exit_b.get("id")],
        "fee_details": fee_details,
        "missing_fee_orders": missing_fee_orders,
        "notional_details": notional_details,
    }


def _prepare_raw_payloads(
    *,
    raw_data: Optional[Dict[str, Any]] = None,
    raw_update: Optional[Dict[str, Any]] = None,
    raw_filled: Optional[Dict[str, Any]] = None,
    status: Optional[str] = None,
    ingest_source: Optional[str] = None,
    exchange: Optional[str] = None,
    fill_price: Optional[float] = None,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    raw_submission_payload = None
    raw_update_payload = raw_update
    raw_filled_payload = raw_filled

    destination = _classify_raw_payload(status, ingest_source, exchange, raw_data, fill_price)
    if destination == "filled":
        raw_filled_payload = raw_filled_payload or raw_data
    elif destination == "update":
        raw_update_payload = raw_update_payload or raw_data
    elif destination == "submission":
        raw_submission_payload = raw_data

    return (
        _json_dumps_or_none(raw_submission_payload),
        _json_dumps_or_none(raw_update_payload),
        _json_dumps_or_none(raw_filled_payload),
    )


def _meaningful_order_type(order_type: Optional[str]) -> Optional[str]:
    text = _clean_text(order_type)
    if text is None:
        return None
    return None if text.lower() == "unknown" else text


def _extract_pac_order_type_from_raw(raw_text: Optional[str]) -> Optional[str]:
    if not raw_text:
        return None
    try:
        payload = json.loads(raw_text)
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    candidate = payload.get("ot") or payload.get("order_type")
    candidate = _clean_text(candidate)
    if candidate is None:
        return None
    candidate = candidate.lower()
    return candidate if candidate in {"limit", "market"} else None


def _ensure_event_loop():
    # used in synchronous contexts if needed
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    return loop


async def _get_pool() -> asyncpg.pool.Pool:
    global _pools
    loop = asyncio.get_running_loop()
    if loop not in _pools or _pools[loop]._closed:
        _pools[loop] = await asyncpg.create_pool(**DB_CONFIG)
    return _pools[loop]


async def save_order(exc: str, coin: str, side: str, order_type: str,
                     qty: float, order_price: Optional[float], status: str,
                     fill_price: Optional[float] = None,
                     order_id: Optional[str] = None,
                     client_order_id: Optional[str] = None,
                     cycle_id: Optional[int] = None,
                     source: str = "bot",
                     is_recovered: bool = False,
                     raw_data: Optional[Dict[str, Any]] = None,
                     raw_update: Optional[Dict[str, Any]] = None,
                     raw_filled: Optional[Dict[str, Any]] = None,
                     submitted_at: Optional[datetime] = None,
                     filled_at: Optional[datetime] = None,
                     updated_at: Optional[datetime] = None,
                     ingest_source: Optional[str] = None) -> int:
    pool = await _get_pool()
    now_local = datetime.now()
    normalized_status = _normalize_status(status)
    raw_json, raw_update_json, raw_filled_json = _prepare_raw_payloads(
        raw_data=raw_data,
        raw_update=raw_update,
        raw_filled=raw_filled,
        status=normalized_status,
        ingest_source=ingest_source,
        exchange=exc,
        fill_price=fill_price,
    )
    clean_submitted_at = _coerce_datetime(submitted_at)
    if clean_submitted_at is None and normalized_status == "submitted":
        clean_submitted_at = now_local
    clean_filled_at = _coerce_datetime(filled_at)
    if clean_filled_at is None and normalized_status == "filled":
        clean_filled_at = now_local
    clean_updated_at = _coerce_datetime(updated_at) or now_local
    
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO orders 
            (ts, exchange, coin, side, order_type, qty, order_price, fill_price, status, order_id, client_order_id, cycle_id, source, is_recovered, raw_submission, raw_update, raw_filled, submitted_at, filled_at, updated_at, ingest_source)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
            RETURNING id
            """,
            now_local,
            exc,
            _clean_text(coin),
            _clean_text(side),
            _clean_text(order_type),
            _clean_float(qty),
            _clean_float(order_price),
            _clean_float(fill_price),
            normalized_status,
            _clean_text(order_id),
            _clean_text(client_order_id),
            cycle_id,
            _clean_text(source) or "bot",
            is_recovered,
            raw_json,
            raw_update_json,
            raw_filled_json,
            clean_submitted_at,
            clean_filled_at,
            clean_updated_at,
            _clean_text(ingest_source),
        )
        return row['id']


async def insert_execution_snapshot(
    *,
    event_at: datetime,
    stage: str,
    scope: str,
    coin: str,
    cycle_id: Optional[int] = None,
    signal_id: Optional[str] = None,
    attempt_id: Optional[str] = None,
    monotonic_ms: Optional[float] = None,
    exchange_event_at: Optional[datetime] = None,
    leg: Optional[str] = None,
    exch_a: Optional[str] = None,
    exch_b: Optional[str] = None,
    exchange: Optional[str] = None,
    side_a: Optional[str] = None,
    side_b: Optional[str] = None,
    side: Optional[str] = None,
    qty: Optional[float] = None,
    order_id: Optional[str] = None,
    client_order_id: Optional[str] = None,
    bid_a: Optional[float] = None,
    ask_a: Optional[float] = None,
    bid_b: Optional[float] = None,
    ask_b: Optional[float] = None,
    age_a: Optional[float] = None,
    age_b: Optional[float] = None,
    age_diff: Optional[float] = None,
    bbo_source_a: Optional[str] = None,
    bbo_source_b: Optional[str] = None,
    spread: Optional[float] = None,
    target_spread: Optional[float] = None,
    spread_type: Optional[str] = None,
    spread_formula: Optional[str] = None,
    denominator_price: Optional[float] = None,
    long_close_px: Optional[float] = None,
    short_close_px: Optional[float] = None,
    reason: Optional[str] = None,
    blocked_reason: Optional[str] = None,
    raw_context: Optional[Dict[str, Any]] = None,
) -> int:
    """Insert a best-effort execution quality snapshot.

    Callers decide whether to wait for this coroutine. Strategy/order paths
    should normally use a non-blocking bridge wrapper so snapshot writes never
    gate order submission.
    """
    clean_event_at = _coerce_datetime(event_at)
    if clean_event_at is None:
        clean_event_at = datetime.now(timezone.utc)
    clean_exchange_event_at = _coerce_datetime(exchange_event_at)
    raw_context_json = _json_dumps_or_none(raw_context)

    pool = await _get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO execution_snapshots (
                event_at, monotonic_ms, exchange_event_at,
                cycle_id, signal_id, attempt_id, stage, scope, leg,
                coin, exch_a, exch_b, exchange, side_a, side_b, side, qty,
                order_id, client_order_id,
                bid_a, ask_a, bid_b, ask_b,
                age_a, age_b, age_diff, bbo_source_a, bbo_source_b,
                spread, target_spread, spread_type, spread_formula,
                denominator_price, long_close_px, short_close_px,
                reason, blocked_reason, raw_context
            )
            VALUES (
                $1, $2, $3,
                $4, $5, $6, $7, $8, $9,
                $10, $11, $12, $13, $14, $15, $16, $17,
                $18, $19,
                $20, $21, $22, $23,
                $24, $25, $26, $27, $28,
                $29, $30, $31, $32,
                $33, $34, $35,
                $36, $37, $38
            )
            RETURNING id
            """,
            clean_event_at,
            _clean_float(monotonic_ms),
            clean_exchange_event_at,
            cycle_id,
            _clean_text(signal_id),
            _clean_text(attempt_id),
            _clean_text(stage),
            _clean_text(scope),
            _clean_text(leg),
            _clean_text(coin),
            _clean_text(exch_a),
            _clean_text(exch_b),
            _clean_text(exchange),
            _clean_text(side_a),
            _clean_text(side_b),
            _clean_text(side),
            _clean_float(qty),
            _clean_text(order_id),
            _clean_text(client_order_id),
            _clean_float(bid_a),
            _clean_float(ask_a),
            _clean_float(bid_b),
            _clean_float(ask_b),
            _clean_float(age_a),
            _clean_float(age_b),
            _clean_float(age_diff),
            _clean_text(bbo_source_a),
            _clean_text(bbo_source_b),
            _clean_float(spread),
            _clean_float(target_spread),
            _clean_text(spread_type),
            _clean_text(spread_formula),
            _clean_float(denominator_price),
            _clean_float(long_close_px),
            _clean_float(short_close_px),
            _clean_text(reason),
            _clean_text(blocked_reason),
            raw_context_json,
        )
    return row["id"]


async def upsert_order(exc: str, coin: str, side: str, order_type: str,
                       qty: float, order_price: Optional[float], status: str,
                       fill_price: Optional[float] = None,
                       order_id: Optional[str] = None,
                       client_order_id: Optional[str] = None,
                       cycle_id: Optional[int] = None,
                       source: str = "bot",
                       is_recovered: bool = False,
                       raw_data: Optional[Dict[str, Any]] = None,
                       raw_update: Optional[Dict[str, Any]] = None,
                       raw_filled: Optional[Dict[str, Any]] = None,
                       submitted_at: Optional[datetime] = None,
                       filled_at: Optional[datetime] = None,
                       updated_at: Optional[datetime] = None,
                       ingest_source: Optional[str] = None) -> Optional[int]:
    """Software UPSERT: Check if row exists, UPDATE if found (preserving filled status), else INSERT."""
    pool = await _get_pool()
    
    async with pool.acquire() as conn:
        async with conn.transaction():
            # Advisory lock with namespace (12345) to prevent race conditions
            lock_key = client_order_id or order_id
            if lock_key:
                # Use two-integer version for better stability and namespace isolation
                await conn.fetchval("SELECT pg_advisory_xact_lock(12345, hashtext($1))", str(lock_key))

            now_local = datetime.now()
            row = None
            clean_order_id = _clean_text(order_id)
            clean_client_order_id = _clean_text(client_order_id)
            clean_coin = _clean_text(coin)
            clean_side = _clean_text(side)
            clean_order_type = _meaningful_order_type(order_type)
            clean_source = _clean_text(source) or "bot"
            clean_qty = _clean_float(qty)
            clean_order_price = _clean_float(order_price)
            clean_fill_price = _clean_float(fill_price)
            normalized_status = _normalize_status(status)
            raw_json, raw_update_json, raw_filled_json = _prepare_raw_payloads(
                raw_data=raw_data,
                raw_update=raw_update,
                raw_filled=raw_filled,
                status=normalized_status,
                ingest_source=ingest_source,
                exchange=exc,
                fill_price=fill_price,
            )
            clean_submitted_at = _coerce_datetime(submitted_at)
            if clean_submitted_at is None and normalized_status == "submitted":
                clean_submitted_at = now_local
            clean_filled_at = _coerce_datetime(filled_at)
            if clean_filled_at is None and normalized_status == "filled":
                clean_filled_at = now_local
            clean_updated_at = _coerce_datetime(updated_at) or now_local
            clean_ingest_source = _clean_text(ingest_source)

            if clean_client_order_id:
                row = await conn.fetchrow(
                    "SELECT id, status, source, is_recovered, raw_filled FROM orders WHERE client_order_id=$1",
                    clean_client_order_id,
                )
            if row is None and clean_order_id:
                row = await conn.fetchrow(
                    "SELECT id, status, source, is_recovered, raw_filled FROM orders WHERE order_id=$1",
                    clean_order_id,
                )
                
            if row:
                # UPDATE, but protect status if already 'filled' or 'cancelled'
                existing_status = _normalize_status(row['status'])
                new_status = existing_status if existing_status in ('filled', 'cancelled') else normalized_status
                merged_source = _merge_source(row['source'], clean_source)
                chosen_raw_filled = _choose_raw_filled_json(
                    row["raw_filled"],
                    raw_filled_json,
                    exchange=exc,
                )
                await conn.execute("""
                    UPDATE orders SET 
                        exchange=COALESCE(NULLIF($1, ''), orders.exchange),
                        coin=COALESCE(NULLIF($2, ''), orders.coin),
                        side=COALESCE(NULLIF($3, ''), orders.side),
                        order_type=COALESCE(NULLIF($4, ''), orders.order_type), 
                        qty=COALESCE($5, orders.qty),
                        order_price=COALESCE($6, orders.order_price),
                        fill_price=COALESCE($7, orders.fill_price),
                        status=$8,
                        order_id=COALESCE(orders.order_id, $9),
                        client_order_id=COALESCE(orders.client_order_id, $10),
                        cycle_id=COALESCE(orders.cycle_id, $11),
                        source=COALESCE($12, orders.source),
                        is_recovered=orders.is_recovered OR $13,
                        raw_submission=COALESCE(orders.raw_submission, $14),
                        raw_update=COALESCE($15, orders.raw_update),
                        raw_filled=COALESCE($16, orders.raw_filled),
                        submitted_at=COALESCE(orders.submitted_at, $17),
                        filled_at=COALESCE(orders.filled_at, $18),
                        updated_at=$19,
                        ingest_source=COALESCE($20, orders.ingest_source)
                    WHERE id=$21
                """,
                    exc,
                    clean_coin,
                    clean_side,
                    clean_order_type,
                    clean_qty,
                    clean_order_price,
                    clean_fill_price,
                    new_status,
                    clean_order_id,
                    clean_client_order_id,
                    cycle_id,
                    merged_source,
                    is_recovered,
                    raw_json,
                    raw_update_json,
                    chosen_raw_filled,
                    clean_submitted_at,
                    clean_filled_at,
                    clean_updated_at,
                    clean_ingest_source,
                    row['id'],
                )
                return row['id']
            else:
                # INSERT
                res = await conn.fetchrow("""
                    INSERT INTO orders 
                    (ts, exchange, coin, side, order_type, qty, order_price, fill_price, status, order_id, client_order_id, cycle_id, source, is_recovered, raw_submission, raw_update, raw_filled, submitted_at, filled_at, updated_at, ingest_source)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
                    RETURNING id
                """, now_local, exc, clean_coin, clean_side, clean_order_type, clean_qty, clean_order_price, clean_fill_price, normalized_status, clean_order_id, clean_client_order_id, cycle_id, clean_source, is_recovered, raw_json, raw_update_json, raw_filled_json, clean_submitted_at, clean_filled_at, clean_updated_at, clean_ingest_source)
                return res['id'] if res else None


async def update_order_after_submit(order_row_id: int, order_id: Optional[str], raw_data: Dict[str, Any]):
    pool = await _get_pool()
    raw_json = json.dumps(raw_data)
    now_local = datetime.now()
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE orders SET order_id=$1, raw_submission=$2, submitted_at=COALESCE(submitted_at, $3), updated_at=$4, ingest_source=COALESCE(ingest_source, $5) WHERE ts IS NOT NULL AND id=$6",
            _clean_text(order_id), raw_json, now_local, now_local, "submit_api", order_row_id
        )


async def update_order_status(order_id: Optional[str], status: str, 
                               fill_price: Optional[float] = None,
                               raw_data: Optional[Dict[str, Any]] = None,
                               client_order_id: Optional[str] = None,
                               exchange: Optional[str] = None,
                               coin: Optional[str] = None,
                               side: Optional[str] = None,
                               order_type: Optional[str] = None,
                               qty: Optional[float] = None,
                               order_price: Optional[float] = None,
                               cycle_id: Optional[int] = None,
                               source: Optional[str] = None,
                               is_recovered: bool = False,
                               submitted_at: Optional[datetime] = None,
                               filled_at: Optional[datetime] = None,
                               updated_at: Optional[datetime] = None,
                               ingest_source: Optional[str] = None):
    pool = await _get_pool()
    clean_order_id = _clean_text(order_id)
    clean_client_order_id = _clean_text(client_order_id)
    clean_exchange = _clean_text(exchange) or "UNKNOWN"
    clean_coin = _clean_text(coin)
    clean_side = _clean_text(side)
    clean_order_type = _meaningful_order_type(order_type)
    clean_source = _clean_text(source) or ("bot" if clean_client_order_id else "external")
    clean_qty = _clean_float(qty)
    clean_order_price = _clean_float(order_price)
    clean_fill_price = _clean_float(fill_price)
    normalized_status = _normalize_status(status)
    raw_submission_json, raw_update_json, raw_filled_json = _prepare_raw_payloads(
        raw_data=raw_data,
        status=normalized_status,
        ingest_source=ingest_source,
        exchange=clean_exchange,
        fill_price=fill_price,
    )
    now_local = datetime.now()
    clean_submitted_at = _coerce_datetime(submitted_at)
    if clean_submitted_at is None and normalized_status == "submitted":
        clean_submitted_at = now_local
    clean_filled_at = _coerce_datetime(filled_at)
    if clean_filled_at is None and normalized_status == "filled":
        clean_filled_at = now_local
    clean_updated_at = _coerce_datetime(updated_at) or now_local
    clean_ingest_source = _clean_text(ingest_source)

    async with pool.acquire() as conn:
        async with conn.transaction():
            row = None
            lock_key = clean_client_order_id or clean_order_id
            if lock_key:
                await conn.fetchval("SELECT pg_advisory_xact_lock(12345, hashtext($1))", str(lock_key))

            if clean_client_order_id:
                row = await conn.fetchrow(
                    "SELECT id, source, is_recovered, order_type, raw_filled FROM orders WHERE client_order_id=$1",
                    clean_client_order_id,
                )
            if row is None and clean_order_id:
                row = await conn.fetchrow(
                    "SELECT id, source, is_recovered, order_type, raw_filled FROM orders WHERE order_id=$1",
                    clean_order_id,
                )

            if row:
                merged_source = _merge_source(row["source"], clean_source)
                update_order_type = clean_order_type
                existing_order_type = (_clean_text(row["order_type"]) or "").lower()
                if (
                    clean_exchange.upper() == "NADO"
                    and clean_ingest_source in {"ws_fill", "rest_fill", "fill_event", "trade_fill"}
                    and existing_order_type == "limit"
                    and clean_order_type == "market"
                ):
                    update_order_type = None
                values = [
                    normalized_status,
                    clean_exchange,
                    clean_coin,
                    clean_side,
                    update_order_type,
                    clean_qty,
                    clean_order_price,
                    clean_fill_price,
                    merged_source,
                    is_recovered,
                    cycle_id,
                ]
                set_clause = [
                    "status=$1",
                    "exchange=COALESCE(NULLIF($2, ''), orders.exchange)",
                    "coin=COALESCE(NULLIF($3, ''), orders.coin)",
                    "side=COALESCE(NULLIF($4, ''), orders.side)",
                    "order_type=COALESCE(NULLIF($5, ''), orders.order_type)",
                    "qty=COALESCE($6, orders.qty)",
                    "order_price=COALESCE($7, orders.order_price)",
                    "fill_price=COALESCE($8, orders.fill_price)",
                    "source=COALESCE($9, orders.source)",
                    "is_recovered=orders.is_recovered OR $10",
                    "cycle_id=COALESCE(orders.cycle_id, $11)",
                    "submitted_at=COALESCE(orders.submitted_at, $12)",
                    "filled_at=COALESCE(orders.filled_at, $13)",
                    "updated_at=$14",
                    "ingest_source=COALESCE($15, orders.ingest_source)",
                ]
                values.extend([
                    clean_submitted_at,
                    clean_filled_at,
                    clean_updated_at,
                    clean_ingest_source,
                ])
                idx = 16

                if raw_submission_json is not None:
                    set_clause.append(f"raw_submission=COALESCE(orders.raw_submission, ${idx})")
                    values.append(raw_submission_json)
                    idx += 1

                if raw_update_json is not None:
                    set_clause.append(f"raw_update=${idx}")
                    values.append(raw_update_json)
                    idx += 1

                if raw_filled_json is not None:
                    chosen_raw_filled = _choose_raw_filled_json(
                        row["raw_filled"],
                        raw_filled_json,
                        exchange=clean_exchange,
                    )
                    if chosen_raw_filled != _json_text_or_none(row["raw_filled"]):
                        set_clause.append(f"raw_filled=${idx}")
                        values.append(chosen_raw_filled)
                        idx += 1

                if clean_order_id:
                    set_clause.append(f"order_id=COALESCE(orders.order_id, ${idx})")
                    values.append(clean_order_id)
                    idx += 1

                if clean_client_order_id:
                    set_clause.append(f"client_order_id=COALESCE(orders.client_order_id, ${idx})")
                    values.append(clean_client_order_id)
                    idx += 1

                stmt = f"UPDATE orders SET {', '.join(set_clause)} WHERE id=${idx}"
                values.append(row['id'])
                await conn.execute(stmt, *values)
            else:
                await conn.execute("""
                    INSERT INTO orders
                    (ts, exchange, coin, side, order_type, qty, order_price, fill_price, status, order_id, client_order_id, cycle_id, source, is_recovered, raw_submission, raw_update, raw_filled, submitted_at, filled_at, updated_at, ingest_source)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
                """,
                    now_local,
                    clean_exchange,
                    clean_coin,
                    clean_side,
                    clean_order_type,
                    clean_qty,
                    clean_order_price,
                    clean_fill_price,
                    normalized_status,
                    clean_order_id,
                    clean_client_order_id,
                    cycle_id,
                    clean_source,
                    is_recovered,
                    raw_submission_json,
                    raw_update_json,
                    raw_filled_json,
                    clean_submitted_at,
                    clean_filled_at,
                    clean_updated_at,
                    clean_ingest_source,
                )
 

async def update_order_by_row_id(row_id: int, status: str, 
                                fill_price: Optional[float] = None,
                                raw_data: Optional[Dict[str, Any]] = None,
                                raw_update: Optional[Dict[str, Any]] = None,
                                raw_filled: Optional[Dict[str, Any]] = None,
                                filled_at: Optional[datetime] = None,
                                updated_at: Optional[datetime] = None,
                                ingest_source: Optional[str] = None):
    """DB Primary Key (id)를 기반으로 주문 상태 및 체결가 업데이트"""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        existing_row = await conn.fetchrow(
            "SELECT exchange, raw_filled FROM orders WHERE id=$1",
            row_id,
        )
        normalized_status = _normalize_status(status)
        now_local = datetime.now()
        clean_filled_at = _coerce_datetime(filled_at)
        if clean_filled_at is None and normalized_status == "filled":
            clean_filled_at = now_local
        clean_updated_at = _coerce_datetime(updated_at) or now_local
        values = [normalized_status]
        set_clause = ["status=$1"]
        idx = 2
        
        clean_fill_price = _clean_float(fill_price)
        raw_submission_json, raw_update_json, raw_filled_json = _prepare_raw_payloads(
            raw_data=raw_data,
            raw_update=raw_update,
            raw_filled=raw_filled,
            status=normalized_status,
            ingest_source=ingest_source,
            fill_price=fill_price,
        )
        if clean_fill_price is not None:
            set_clause.append(f"fill_price=${idx}")
            values.append(clean_fill_price)
            idx += 1
        if raw_submission_json is not None:
            set_clause.append(f"raw_submission=COALESCE(raw_submission, ${idx})")
            values.append(raw_submission_json)
            idx += 1
        if raw_update_json is not None:
            set_clause.append(f"raw_update=${idx}")
            values.append(raw_update_json)
            idx += 1
        if raw_filled_json is not None:
            existing_raw_filled = existing_row["raw_filled"] if existing_row else None
            existing_exchange = existing_row["exchange"] if existing_row else None
            chosen_raw_filled = _choose_raw_filled_json(
                existing_raw_filled,
                raw_filled_json,
                exchange=existing_exchange,
            )
            if chosen_raw_filled != _json_text_or_none(existing_raw_filled):
                set_clause.append(f"raw_filled=${idx}")
                values.append(chosen_raw_filled)
                idx += 1
        set_clause.append(f"filled_at=COALESCE(filled_at, ${idx})")
        values.append(clean_filled_at)
        idx += 1
        set_clause.append(f"updated_at=${idx}")
        values.append(clean_updated_at)
        idx += 1
        set_clause.append(f"ingest_source=COALESCE(${idx}, ingest_source)")
        values.append(_clean_text(ingest_source))
        idx += 1
            
        stmt = f"UPDATE orders SET {', '.join(set_clause)} WHERE id=${idx}"
        values.append(row_id)
        await conn.execute(stmt, *values)


async def backfill_pac_unknown_order_types(lookback_days: int = 30) -> int:
    """PAC 주문 중 최근 lookback_days 동안 order_type='unknown'인 행을 raw payload로 보정."""
    pool = await _get_pool()
    cutoff = datetime.now() - timedelta(days=lookback_days)
    updated = 0

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, raw_submission, raw_filled
            FROM orders
            WHERE exchange = 'PAC'
              AND order_type = 'unknown'
              AND ts >= $1
            ORDER BY ts DESC
            """,
            cutoff,
        )

        for row in rows:
            recovered_order_type = (
                _extract_pac_order_type_from_raw(row["raw_submission"])
                or _extract_pac_order_type_from_raw(row["raw_filled"])
            )
            if not recovered_order_type:
                continue
            await conn.execute(
                "UPDATE orders SET order_type=$1 WHERE id=$2",
                recovered_order_type,
                row["id"],
            )
            updated += 1

    return updated


async def process_order_event(event: Dict[str, Any]):
    correlation_id = event.get("correlation_id") or event.get("client_order_id") or event.get("client_order_index")
    order_id = event.get("order_id") or event.get("order_index")
    status = event.get("status")
    fill_price = None
    if event.get("filled_quote_amount") or event.get("price"):
        try:
            # Lighter: filled_quote_amount / filled_base_amount = avg_price
            # 또는 간단히 'price' 필드 활용
            f_qty = float(event.get("filled_base_amount") or event.get("qty") or 0)
            f_quote = float(event.get("filled_quote_amount") or 0)
            
            if f_qty > 0 and f_quote > 0:
                fill_price = f_quote / f_qty
            else:
                fill_price = float(event.get("price") or 0)
                
            if fill_price == 0:
                fill_price = None
        except Exception:
            fill_price = None

    raw = event
    target_id = str(order_id) if order_id else None
    target_cid = str(correlation_id) if correlation_id else None
    event_source = event.get("source") or ("bot" if target_cid else "external")
    ingest_source = event.get("ingest_source") or event.get("event_source") or event.get("source_type")
    if ingest_source is None:
        ingest_source = "ws_fill" if _normalize_status(status) == "filled" else "ws_order"
    
    if target_id or target_cid:
        await update_order_status(
            order_id=target_id,
            status=status or "unknown",
            fill_price=fill_price,
            raw_data=raw,
            client_order_id=target_cid,
            exchange=event.get("exchange"),
            coin=event.get("coin") or event.get("symbol"),
            side=event.get("side"),
            order_type=event.get("order_type"),
            qty=event.get("qty"),
            order_price=event.get("order_price") or event.get("price"),
            cycle_id=event.get("cycle_id"),
            source=event_source,
            is_recovered=not bool(target_cid),
            ingest_source=ingest_source,
        )
    else:
        logger.warning("Order event missing identifier", extra={"event": event})


async def save_cycle(entry_time: datetime, coin: str, exch_a: str, exch_b: str,
                     side_a: str, side_b: str, qty: float,
                     entry_px_a: float, entry_px_b: float,
                     entry_spread: float,
                     entry_bid_a: float = 0.0, entry_ask_a: float = 0.0,
                     entry_bid_b: float = 0.0, entry_ask_b: float = 0.0) -> int:
    """진입 시 사이클 레코드 생성 → cycle_id 반환"""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO cycles 
            (entry_time, coin, exch_a, exch_b, side_a, side_b, qty, entry_px_a, entry_px_b, entry_spread,
             entry_bid_a, entry_ask_a, entry_bid_b, entry_ask_b)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            RETURNING id
            """,
            entry_time, coin, exch_a, exch_b, side_a, side_b, qty, entry_px_a, entry_px_b, entry_spread,
            entry_bid_a, entry_ask_a, entry_bid_b, entry_ask_b
        )
        return row['id']


async def close_cycle(cycle_id: int, exit_time: datetime,
                      exit_px_a: float, exit_px_b: float,
                      exit_spread: float, volume_usd: float,
                      gross_pnl: float, fee_total: float, net_pnl: float,
                      reason: str):
    """청산 시 사이클 업데이트"""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE cycles SET
            exit_time=$1, exit_px_a=$2, exit_px_b=$3,
            exit_spread=$4, volume_usd=$5, gross_pnl=$6,
            fee_total=$7, net_pnl=$8, reason=$9
            WHERE id=$10
            """,
            exit_time, exit_px_a, exit_px_b, exit_spread, volume_usd, gross_pnl, fee_total, net_pnl, reason, cycle_id
        )


async def backfill_cycle_entry_prices_from_orders(cycle_id: int) -> Dict[str, Any]:
    """Fill missing cycle entry prices from linked filled entry orders.

    Only updates entry_px_a/b when the existing cycle value is NULL or 0.0.
    Exit orders use the opposite side, so matching the cycle entry side keeps this
    scoped to entry fills.
    """
    pool = await _get_pool()
    async with pool.acquire() as conn:
        cycle = await conn.fetchrow(
            """
            SELECT id, exch_a, exch_b, side_a, side_b, entry_px_a, entry_px_b
            FROM cycles
            WHERE id=$1
            """,
            cycle_id,
        )
        if not cycle:
            return {"cycle_id": cycle_id, "updated": False, "reason": "cycle_not_found"}

        async def _find_entry_fill(exchange: str, side: str):
            return await conn.fetchrow(
                """
                SELECT fill_price, filled_at
                FROM orders
                WHERE cycle_id=$1
                  AND lower(exchange)=lower($2)
                  AND lower(side)=lower($3)
                  AND fill_price IS NOT NULL
                  AND fill_price <> 0.0
                ORDER BY filled_at DESC NULLS LAST,
                         updated_at DESC NULLS LAST,
                         ts DESC NULLS LAST,
                         id DESC
                LIMIT 1
                """,
                cycle_id,
                exchange,
                side,
            )

        fill_a = await _find_entry_fill(cycle["exch_a"], cycle["side_a"])
        fill_b = await _find_entry_fill(cycle["exch_b"], cycle["side_b"])
        px_a = fill_a["fill_price"] if fill_a else None
        px_b = fill_b["fill_price"] if fill_b else None
        filled_at_a = fill_a["filled_at"] if fill_a else None
        filled_at_b = fill_b["filled_at"] if fill_b else None
        old_a = float(cycle["entry_px_a"] or 0.0)
        old_b = float(cycle["entry_px_b"] or 0.0)
        new_a = float(px_a) if px_a is not None and old_a == 0.0 else old_a
        new_b = float(px_b) if px_b is not None and old_b == 0.0 else old_b
        fill_times = [t for t in (filled_at_a, filled_at_b) if t is not None]
        hold_start = max(fill_times) if fill_times else None

        updated = (new_a != old_a) or (new_b != old_b)
        if updated:
            await conn.execute(
                """
                UPDATE cycles
                SET entry_px_a=$2,
                    entry_px_b=$3
                WHERE id=$1
                  AND (COALESCE(entry_px_a, 0.0) = 0.0 OR COALESCE(entry_px_b, 0.0) = 0.0)
                """,
                cycle_id,
                new_a,
                new_b,
            )

        return {
            "cycle_id": cycle_id,
            "updated": updated,
            "entry_px_a": new_a,
            "entry_px_b": new_b,
            "found_px_a": float(px_a) if px_a is not None else None,
            "found_px_b": float(px_b) if px_b is not None else None,
            "filled_at_a": filled_at_a,
            "filled_at_b": filled_at_b,
            "hold_start": hold_start,
        }


async def calculate_cycle_summary_from_orders(cycle_id: int) -> Dict[str, Any]:
    """Read-only cycle summary calculation from linked filled order rows."""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        cycle = await conn.fetchrow(
            """
            SELECT id, entry_time, exit_time, coin, exch_a, exch_b,
                   side_a, side_b, qty, entry_px_a, entry_px_b, entry_spread
            FROM cycles
            WHERE id=$1
            """,
            cycle_id,
        )
        if not cycle:
            return {"cycle_id": cycle_id, "ready": False, "reason": "cycle_not_found"}

        orders = await conn.fetch(
            """
            SELECT id, ts, exchange, coin, side, order_type, qty, order_price,
                   fill_price, status, order_id, client_order_id, cycle_id,
                   source, is_recovered, raw_submission, raw_update, raw_filled,
                   submitted_at, filled_at, updated_at, ingest_source
            FROM orders
            WHERE cycle_id=$1
            ORDER BY id
            """,
            cycle_id,
        )

    return compute_cycle_summary_from_order_rows(dict(cycle), [dict(order) for order in orders])


async def update_cycle_with_summary(
    cycle_id: int,
    summary: Dict[str, Any],
    *,
    reason: Optional[str] = None,
    require_complete_fees: bool = True,
) -> Dict[str, Any]:
    """Persist a previously calculated cycle summary into cycles.

    This does not infer missing fees. When require_complete_fees is true, a
    summary with any missing fee payload is rejected to avoid storing a
    misleading net PnL.
    """
    if not summary.get("ready"):
        return {
            "cycle_id": cycle_id,
            "updated": False,
            "reason": summary.get("reason") or "summary_not_ready",
        }

    missing_fee_orders = summary.get("missing_fee_orders") or []
    fee_pending = bool(missing_fee_orders)
    if require_complete_fees and fee_pending:
        return {
            "cycle_id": cycle_id,
            "updated": False,
            "reason": "missing_fee_orders",
            "missing_fee_orders": missing_fee_orders,
        }
    fee_total = None if fee_pending else float(summary.get("fee_total") or 0.0)
    net_pnl = None if fee_pending else float(summary.get("net_pnl") or 0.0)

    pool = await _get_pool()
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            UPDATE cycles SET
                exit_px_a=$2,
                exit_px_b=$3,
                exit_spread=$4,
                volume_usd=$5,
                gross_pnl=$6,
                fee_total=$7,
                net_pnl=$8,
                reason=COALESCE($9, reason)
            WHERE id=$1
            """,
            cycle_id,
            float(summary.get("exit_px_a") or 0.0),
            float(summary.get("exit_px_b") or 0.0),
            float(summary.get("exit_fill_spread") or 0.0),
            float(summary.get("volume_usd") or 0.0),
            float(summary.get("gross_pnl") or 0.0),
            fee_total,
            net_pnl,
            reason,
        )

    return {
        "cycle_id": cycle_id,
        "updated": result.endswith(" 1"),
        "reason": "fee_pending" if fee_pending else "ok",
        "db_result": result,
        "missing_fee_orders": missing_fee_orders,
    }


async def get_daily_summary(target_date: date) -> Dict[str, Any]:
    """특정 날짜의 성과 요약 (PostgreSQL/TimescaleDB 버전)"""
    pool = await _get_pool()
    day_start = datetime.combine(target_date, datetime.min.time())
    day_end = datetime.combine(target_date + timedelta(days=1), datetime.min.time())

    async with pool.acquire() as conn:
        # 1. 사이클 집계 (PostgreSQL 문법: EXTRACT EPOCH 사용)
        row = await conn.fetchrow("""
            SELECT
                COUNT(*)                          AS total_cycles,
                SUM(CASE WHEN net_pnl >= 0 THEN 1 ELSE 0 END) AS win_cycles,
                SUM(CASE WHEN net_pnl < 0  THEN 1 ELSE 0 END) AS loss_cycles,
                SUM(CAST(volume_usd AS NUMERIC))  AS total_volume,
                SUM(CAST(gross_pnl AS NUMERIC))   AS total_gross,
                SUM(CAST(fee_total AS NUMERIC))   AS total_fee,
                SUM(CAST(net_pnl AS NUMERIC))     AS total_net,
                MAX(net_pnl)                      AS best_cycle,
                MIN(net_pnl)                      AS worst_cycle,
                AVG(EXTRACT(EPOCH FROM (exit_time - entry_time))) AS avg_hold_secs
            FROM cycles
            WHERE entry_time >= $1 AND entry_time < $2
              AND exit_time IS NOT NULL
        """, day_start, day_end)

        # 2. 코인별 집계
        coin_rows = await conn.fetch("""
            SELECT coin,
                   COUNT(*) AS cycles,
                   SUM(net_pnl) AS net_pnl,
                   SUM(volume_usd) AS volume
            FROM cycles
            WHERE entry_time >= $1 AND entry_time < $2
              AND exit_time IS NOT NULL
            GROUP BY coin
        """, day_start, day_end)

        # 3. 주문 집계
        order_row = await conn.fetchrow("""
            SELECT COUNT(*) AS total_orders,
                   SUM(CASE WHEN status='filled'    THEN 1 ELSE 0 END) AS filled,
                   SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END) AS cancelled,
                   SUM(CASE WHEN status='failed'    THEN 1 ELSE 0 END) AS failed,
                   SUM(CASE WHEN order_type='market' THEN 1 ELSE 0 END) AS market_orders,
                   SUM(CASE WHEN order_type='limit'  THEN 1 ELSE 0 END) AS limit_orders
            FROM orders
            WHERE ts >= $1 AND ts < $2
        """, day_start, day_end)

    total = row['total_cycles'] or 0
    wins = row['win_cycles'] or 0
    
    return {
        "date":          str(target_date),
        "cycles":        total,
        "win_cycles":    wins,
        "loss_cycles":   row['loss_cycles'] or 0,
        "win_rate":      wins / total if total else 0,
        "total_volume":  float(row['total_volume'] or 0),
        "total_gross":   float(row['total_gross'] or 0),
        "total_fee":     float(row['total_fee'] or 0),
        "total_net":     float(row['total_net'] or 0),
        "best_cycle":    float(row['best_cycle'] or 0),
        "worst_cycle":   float(row['worst_cycle'] or 0),
        "avg_hold_secs": float(row['avg_hold_secs'] or 0),
        "coins":         [dict(r) for r in coin_rows],
        "total_orders":  order_row['total_orders'] or 0,
        "filled_orders": order_row['filled'] or 0,
        "cancelled_orders": order_row['cancelled'] or 0,
        "failed_orders": order_row['failed'] or 0,
        "market_orders": order_row['market_orders'] or 0,
        "limit_orders":  order_row['limit_orders'] or 0,
    }



# --- 재시작 복구 헬퍼 함수 ---

async def get_open_cycles() -> Optional[Dict[str, Any]]:
    """DB에서 미청산(미종료) 사이클 1건 조회. 없으면 None 반환."""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT id, coin, exch_a, exch_b, side_a, side_b, qty,
                   entry_px_a, entry_px_b, entry_spread, entry_time,
                   entry_bid_a, entry_ask_a, entry_bid_b, entry_ask_b
            FROM cycles
            WHERE exit_time IS NULL
            ORDER BY entry_time DESC
            LIMIT 1
        """)
        return dict(row) if row else None


async def get_recent_problem_cycles(
    lookback_hours: int = 48,
    limit: int = 10,
) -> list[Dict[str, Any]]:
    """Return recently closed cycles that may need startup reconciliation.

    Read-only helper. This intentionally includes failed/ambiguous/emergency
    cycles because a timeout can later become a real filled position.
    """
    pool = await _get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, coin, exch_a, exch_b, side_a, side_b, qty,
                   entry_px_a, entry_px_b, entry_spread, entry_time,
                   exit_time, reason,
                   entry_bid_a, entry_ask_a, entry_bid_b, entry_ask_b
            FROM cycles
            WHERE exit_time IS NOT NULL
              AND entry_time >= (now() - ($1::int * interval '1 hour'))
              AND (
                lower(COALESCE(reason, '')) LIKE '%entry_failed%'
                OR lower(COALESCE(reason, '')) LIKE '%ambiguous%'
                OR lower(COALESCE(reason, '')) LIKE '%emergency%'
              )
            ORDER BY entry_time DESC
            LIMIT $2
            """,
            lookback_hours,
            limit,
        )
        return [dict(row) for row in rows]


async def get_orders_for_cycle(cycle_id: int) -> list[Dict[str, Any]]:
    """Return all order rows linked to a cycle. Read-only."""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, ts, exchange, coin, side, order_type, qty, order_price,
                   fill_price, status, order_id, client_order_id, cycle_id,
                   source, is_recovered, raw_submission, raw_update, raw_filled,
                   submitted_at, filled_at, updated_at, ingest_source
            FROM orders
            WHERE cycle_id=$1
            ORDER BY id
            """,
            cycle_id,
        )
        return [dict(row) for row in rows]


async def reopen_cycle_for_adoption(
    cycle_id: int,
    reason: str = "adopted_from_entry_failed (original: entry_failed)",
) -> bool:
    """Reopen a failed-but-filled cycle so normal HOLDING close flow can manage it.

    This is an explicit recovery action. It does not place orders.
    """
    pool = await _get_pool()
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            UPDATE cycles
            SET exit_time=NULL,
                exit_px_a=0.0,
                exit_px_b=0.0,
                exit_spread=0.0,
                volume_usd=0.0,
                gross_pnl=0.0,
                fee_total=0.0,
                net_pnl=0.0,
                reason=$2
            WHERE id=$1
              AND exit_time IS NOT NULL
              AND lower(COALESCE(reason, '')) LIKE '%entry_failed%'
            """,
            cycle_id,
            reason,
        )
        try:
            return int(result.split()[-1]) > 0
        except Exception:
            return False


async def has_bot_orders_for_cycle(cycle_id: int) -> bool:
    """cycle_id에 연결된 source='bot' 주문이 하나라도 있는지 확인."""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE cycle_id=$1 AND source='bot'",
            cycle_id
        )
        return (count or 0) > 0


async def close_orphan_cycle(cycle_id: int, reason: str = "recovered_on_restart"):
    """DB에 명시됨 미청산 사이클을 현재 시각으로 종료 정리 (exit_time 세팅)."""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE cycles SET exit_time=$1, reason=$2 WHERE id=$3",
            datetime.now(), reason, cycle_id
        )


async def close_pool():
    global _pools
    loop = asyncio.get_running_loop()
    pool = _pools.get(loop)
    if pool is not None:
        await pool.close()
        del _pools[loop]

async def close_all_pools():
    global _pools
    for loop, pool in list(_pools.items()):
        if not pool._closed:
            await pool.close()
    _pools.clear()
