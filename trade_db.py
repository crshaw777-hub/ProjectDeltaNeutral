"""
trade_db.py (Robust TimescaleDB Bridge)
Legacy SQLite 인터페이스를 유지하며, 멀티스레드/동시성 환경에서 데드락 없이 TimescaleDB를 호출합니다.
"""

import logging
import asyncio
import threading
import json
from datetime import datetime, date
from typing import Optional, Any

import timescale_orders

logger = logging.getLogger(__name__)

# --- Dedicated DB Bridge Thread ---
_db_loop: Optional[asyncio.AbstractEventLoop] = None
_db_thread: Optional[threading.Thread] = None
_init_lock = threading.Lock()

def _start_db_loop():
    global _db_loop
    _db_loop = asyncio.new_event_loop()
    asyncio.set_event_loop(_db_loop)
    _db_loop.run_forever()

def ensure_bridge():
    """DB 전용 스레드 및 루프가 구동 중인지 확인"""
    global _db_thread, _db_loop
    if _db_thread is None or not _db_thread.is_alive():
        with _init_lock:
            if _db_thread is None or not _db_thread.is_alive():
                _db_thread = threading.Thread(target=_start_db_loop, name="TradeDBBridge", daemon=True)
                _db_thread.start()
                # 루프가 시작될 때까지 잠시 대기
                import time
                while _db_loop is None:
                    time.sleep(0.01)
    return _db_loop

def _run_sync(coro):
    """비동기 코루틴을 전용 DB 루프에서 실행하고 결과를 기다림 (데드락 방지)"""
    loop = ensure_bridge()
    future = asyncio.run_coroutine_threadsafe(coro, loop)
    return future.result()

# --- Legacy Interface ---

def set_loop(loop):
    """(Deprecated) 이제 내부에 전용 루프를 사용하므로 설정이 필수는 아닙니다."""
    pass

def init_db():
    ensure_bridge()
    logger.info("TradeDB: TimescaleDB Bridge stabilized (Dedicated Thread)")

# --- Core Recording API ---


def _decode_raw_payload(payload: Optional[Any]) -> Optional[Any]:
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except Exception:
            return {"raw_str": payload}
    return payload


def insert_execution_snapshot(**kwargs) -> int:
    """Synchronously insert an execution snapshot via the DB bridge."""
    raw_context = _decode_raw_payload(kwargs.get("raw_context"))
    kwargs["raw_context"] = raw_context
    coro = timescale_orders.insert_execution_snapshot(**kwargs)
    return _run_sync(coro)


def thread_insert_execution_snapshot(**kwargs):
    """Submit an execution snapshot insert without waiting for completion."""
    raw_context = _decode_raw_payload(kwargs.get("raw_context"))
    kwargs["raw_context"] = raw_context
    coro = timescale_orders.insert_execution_snapshot(**kwargs)
    loop = ensure_bridge()
    return asyncio.run_coroutine_threadsafe(coro, loop)


def save_order(exchange: str, coin: str, side: str, order_type: str,
               qty: float, order_price: Optional[float] = None,
               fill_price: Optional[float] = None,
               status: str = "submitted",
               order_id: Optional[str] = None,
               client_order_id: Optional[str] = None,
               cycle_id: Optional[int] = None,
               source: str = "bot",
               raw_data: Optional[Any] = None,
               raw_update: Optional[Any] = None,
               raw_filled: Optional[Any] = None,
               submitted_at: Optional[datetime] = None,
               filled_at: Optional[datetime] = None,
               updated_at: Optional[datetime] = None,
               ingest_source: Optional[str] = None,
               note: str = "") -> int:
    # Legacy compatibility: `note` is accepted by old callers but is not
    # persisted by the Timescale writer in the current schema path.
    
    raw_dict = _decode_raw_payload(raw_data)
    raw_update_dict = _decode_raw_payload(raw_update)
    raw_filled_dict = _decode_raw_payload(raw_filled)

    coro = timescale_orders.save_order(
        exc=exchange, coin=coin, side=side, order_type=order_type,
        qty=qty, order_price=order_price, fill_price=fill_price,
        status=status, order_id=order_id, client_order_id=client_order_id,
        cycle_id=cycle_id, source=source, raw_data=raw_dict,
        raw_update=raw_update_dict, raw_filled=raw_filled_dict,
        submitted_at=submitted_at, filled_at=filled_at, updated_at=updated_at,
        ingest_source=ingest_source
    )
    return _run_sync(coro)

def upsert_order(exchange: str, coin: str, side: str, order_type: str,
                qty: float, order_price: Optional[float] = None,
                fill_price: Optional[float] = None,
                status: str = "submitted",
                order_id: Optional[str] = None,
                client_order_id: Optional[str] = None,
                cycle_id: Optional[int] = None,
                source: str = "bot",
                raw_data: Optional[Any] = None,
                raw_update: Optional[Any] = None,
                raw_filled: Optional[Any] = None,
                submitted_at: Optional[datetime] = None,
                filled_at: Optional[datetime] = None,
                updated_at: Optional[datetime] = None,
                ingest_source: Optional[str] = None,
                note: str = "") -> int:
    # Legacy compatibility: `note` is accepted by old callers but is not
    # persisted by the Timescale writer in the current schema path.
    
    raw_dict = _decode_raw_payload(raw_data)
    raw_update_dict = _decode_raw_payload(raw_update)
    raw_filled_dict = _decode_raw_payload(raw_filled)

    coro = timescale_orders.upsert_order(
        exc=exchange, coin=coin, side=side, order_type=order_type,
        qty=qty, order_price=order_price, fill_price=fill_price,
        status=status, order_id=order_id, client_order_id=client_order_id,
        cycle_id=cycle_id, source=source, raw_data=raw_dict,
        raw_update=raw_update_dict, raw_filled=raw_filled_dict,
        submitted_at=submitted_at, filled_at=filled_at, updated_at=updated_at,
        ingest_source=ingest_source
    )
    return _run_sync(coro)

def thread_save_order(exchange: str, coin: str, side: str, order_type: str,
               qty: float, order_price: Optional[float] = None,
               fill_price: Optional[float] = None,
               status: str = "submitted",
               order_id: Optional[str] = None,
               client_order_id: Optional[str] = None,
               cycle_id: Optional[int] = None,
               source: str = "bot",
               raw_data: Optional[Any] = None,
               raw_update: Optional[Any] = None,
               raw_filled: Optional[Any] = None,
               submitted_at: Optional[datetime] = None,
               filled_at: Optional[datetime] = None,
               updated_at: Optional[datetime] = None,
               ingest_source: Optional[str] = None,
               note: str = ""):
    """비동기 방식으로 DB 저장 코루틴을 백그라운드에서 실행하고 Future를 반환 (비블로킹)"""
    # Legacy compatibility: `note` is accepted by old callers but is not
    # persisted by the Timescale writer in the current schema path.
    raw_dict = _decode_raw_payload(raw_data)
    raw_update_dict = _decode_raw_payload(raw_update)
    raw_filled_dict = _decode_raw_payload(raw_filled)

    coro = timescale_orders.save_order(
        exc=exchange, coin=coin, side=side, order_type=order_type,
        qty=qty, order_price=order_price, fill_price=fill_price,
        status=status, order_id=order_id, client_order_id=client_order_id,
        cycle_id=cycle_id, source=source, raw_data=raw_dict,
        raw_update=raw_update_dict, raw_filled=raw_filled_dict,
        submitted_at=submitted_at, filled_at=filled_at, updated_at=updated_at,
        ingest_source=ingest_source
    )
    loop = ensure_bridge()
    return asyncio.run_coroutine_threadsafe(coro, loop)

def update_order_fill(order_row_id: int, fill_price: float, status: str = "filled",
                      raw_data: Optional[Any] = None,
                      raw_update: Optional[Any] = None,
                      raw_filled: Optional[Any] = None,
                      filled_at: Optional[datetime] = None,
                      updated_at: Optional[datetime] = None,
                      ingest_source: Optional[str] = None):
    raw_dict = _decode_raw_payload(raw_data)
    raw_update_dict = _decode_raw_payload(raw_update)
    raw_filled_dict = _decode_raw_payload(raw_filled)

    coro = timescale_orders.update_order_by_row_id(
        row_id=order_row_id, status=status, fill_price=fill_price,
        raw_data=raw_dict, raw_update=raw_update_dict, raw_filled=raw_filled_dict,
        filled_at=filled_at, updated_at=updated_at, ingest_source=ingest_source
    )
    _run_sync(coro)

def update_order_status(order_row_id: int, status: str,
                        updated_at: Optional[datetime] = None,
                        ingest_source: Optional[str] = None):
    coro = timescale_orders.update_order_by_row_id(
        row_id=order_row_id, status=status, updated_at=updated_at, ingest_source=ingest_source
    )
    _run_sync(coro)

def save_cycle(entry_time: datetime, coin: str, exch_a: str, exch_b: str,
               side_a: str, side_b: str, qty: float,
               entry_px_a: float, entry_px_b: float,
               entry_spread: float,
               entry_bid_a: float = 0.0, entry_ask_a: float = 0.0,
               entry_bid_b: float = 0.0, entry_ask_b: float = 0.0) -> int:
    coro = timescale_orders.save_cycle(
        entry_time=entry_time, coin=coin, exch_a=exch_a, exch_b=exch_b,
        side_a=side_a, side_b=side_b, qty=qty,
        entry_px_a=entry_px_a, entry_px_b=entry_px_b, entry_spread=entry_spread,
        entry_bid_a=entry_bid_a, entry_ask_a=entry_ask_a,
        entry_bid_b=entry_bid_b, entry_ask_b=entry_ask_b
    )
    return _run_sync(coro)

def close_cycle(cycle_id: int, exit_time: datetime,
                exit_px_a: float, exit_px_b: float,
                exit_spread: float, volume_usd: float,
                gross_pnl: float, fee_total: float, net_pnl: float,
                reason: str):
    coro = timescale_orders.close_cycle(
        cycle_id=cycle_id, exit_time=exit_time,
        exit_px_a=exit_px_a, exit_px_b=exit_px_b,
        exit_spread=exit_spread, volume_usd=volume_usd,
        gross_pnl=gross_pnl, fee_total=fee_total, net_pnl=net_pnl,
        reason=reason
    )
    _run_sync(coro)

def backfill_cycle_entry_prices_from_orders(cycle_id: int):
    coro = timescale_orders.backfill_cycle_entry_prices_from_orders(cycle_id)
    return _run_sync(coro)


def calculate_cycle_summary_from_orders(cycle_id: int) -> dict:
    """Read-only cycle summary calculation from linked order rows."""
    coro = timescale_orders.calculate_cycle_summary_from_orders(cycle_id)
    return _run_sync(coro)


def update_cycle_with_summary(
    cycle_id: int,
    summary: dict,
    reason: Optional[str] = None,
    require_complete_fees: bool = True,
) -> dict:
    coro = timescale_orders.update_cycle_with_summary(
        cycle_id,
        summary,
        reason=reason,
        require_complete_fees=require_complete_fees,
    )
    return _run_sync(coro)


def mark_cycle_failed(cycle_id: int, reason: str = "entry_failed"):
    """진입 실패 시 incomplete cycle row를 명시적으로 실패 처리.
    exit_time을 현재 시각으로, reason을 'entry_failed'로 기록하여
    정상 종료된 cycle과 구분할 수 있도록 한다."""
    coro = timescale_orders.close_cycle(
        cycle_id=cycle_id,
        exit_time=datetime.now(),
        exit_px_a=0.0,
        exit_px_b=0.0,
        exit_spread=0.0,
        volume_usd=0.0,
        gross_pnl=0.0,
        fee_total=0.0,
        net_pnl=0.0,
        reason=reason,
    )
    _run_sync(coro)


def daily_summary(target_date: Optional[date] = None) -> dict:
    """특정 날짜의 성과 요약 → TimescaleDB 중계"""
    if target_date is None:
        target_date = date.today()
    
    coro = timescale_orders.get_daily_summary(target_date)
    return _run_sync(coro)


def format_daily_summary(summary: dict) -> str:
    """기존 포맷터 로직 복구 (데이터가 TimescaleDB에서 오므로 동일 구조)"""
    d = summary
    win_rate = d['win_rate'] * 100
    avg_h = int(d['avg_hold_secs']) // 60

    lines = [
        f"📅 <b>Daily Report — {d['date']}</b>",
        "",
        f"📊 <b>Cycles</b>",
        f"  Total: {d['cycles']} | Win: {d['win_cycles']} ({win_rate:.0f}%) | Loss: {d['loss_cycles']}",
        f"  Best: ${d['best_cycle']:+.4f} | Worst: ${d['worst_cycle']:+.4f}",
        f"  Avg hold: {avg_h}m",
        "",
        f"💰 <b>P&L</b>",
        f"  Gross: ${d['total_gross']:+.4f}",
        f"  Fee:   ${d['total_fee']:.4f}",
        f"  <b>Net:   ${d['total_net']:+.4f}</b>",
        f"  Volume: ${d['total_volume']:,.0f}",
        "",
        f"📋 <b>Orders</b>",
        f"  Total: {d['total_orders']} | Filled: {d['filled_orders']} | "
        f"Cancelled: {d['cancelled_orders']} | Failed: {d['failed_orders']}",
        f"  Limit: {d['limit_orders']} | Market: {d['market_orders']}",
    ]

    if d['coins']:
        lines += ["", "🪙 <b>By Coin</b>"]
        for c in d['coins']:
            lines.append(
                f"  {c['coin']}: {c['cycles']}cycles "
                f"Net ${c['net_pnl']:+.4f} Vol ${c['volume']:,.0f}"
            )

    return "\n".join(lines)
