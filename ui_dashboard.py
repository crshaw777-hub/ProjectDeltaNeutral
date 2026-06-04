"""
Delta Neutral Bot — PyQt6 Dashboard
# Delta-Neutral Arbitrage Bot Live Monitoring & Control UI
"""

import sys
import os
import time
import logging
import json
from datetime import datetime
from typing import Optional

from PyQt6.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QGridLayout, QLabel, QPushButton, QTableWidget, QTableWidgetItem,
    QGroupBox, QSplitter, QFrame, QHeaderView, QMessageBox, QStatusBar,
    QComboBox
)
from PyQt6.QtCore import Qt, QTimer, QThread, pyqtSignal, QObject
from PyQt6.QtGui import QFont, QColor, QPalette, QLinearGradient, QKeySequence, QShortcut

logger = logging.getLogger(__name__)

from runtime_boundary_guard import assert_nado_boundary


# ══════════════════════════════════════════════════════════════
# Coin configuration
# ══════════════════════════════════════════════════════════════
COIN_CONFIG = {
    "BTC":  {"grvt": "BTC_USDT_Perp",  "pac": "BTC",  "label": "BTC",  "decimals": 2},
    "HYPE": {"grvt": "HYPE_USDT_Perp", "pac": "HYPE", "label": "HYPE", "decimals": 4},
}
DEFAULT_COIN  = "BTC"
WATCHED_COINS = list(COIN_CONFIG.keys())   # ["BTC", "HYPE"]
UI_DEBUG_CONFIRM_LOGS = False


# ══════════════════════════════════════════════════════════════
# Color palette (dark theme)
# ══════════════════════════════════════════════════════════════
class Colors:
    BG_MAIN      = "#0d0f14"
    BG_CARD      = "#161a22"
    BG_CARD2     = "#1c2130"
    BORDER       = "#2a2f3d"
    TEXT_PRIMARY = "#e8eaf0"
    TEXT_SECONDARY = "#9aa3b2"
    TEXT_MUTED   = "#8b95a8"
    ACCENT_BLUE  = "#3b82f6"
    ACCENT_CYAN  = "#06b6d4"
    GREEN        = "#22c55e"
    GREEN_DIM    = "#15803d"
    RED          = "#ef4444"
    RED_DIM      = "#991b1b"
    YELLOW       = "#f59e0b"
    PURPLE       = "#a855f7"


# ══════════════════════════════════════════════════════════════
# Background worker — runs bot logic in a separate thread
# ══════════════════════════════════════════════════════════════
class BotWorker(QObject):
    """
    Runs strategy engine in QThread and emits UI update signals
    """
    # Signal definitions
    prices_updated   = pyqtSignal(dict)     # {"grvt_bid","grvt_ask","pac_bid","pac_ask","spread","direction"}
    orderbook_updated = pyqtSignal(dict)    # {"grvt": {"bids":...,"asks":...}, "pac": {...}}
    position_updated = pyqtSignal(dict)     # {"state","grvt_side","pac_side","hold_secs","pnl"}
    cycle_completed  = pyqtSignal(dict)     # CycleResult serialized
    stats_updated    = pyqtSignal(dict)     # {"cycles","volume","pnl","runtime_h"}
    coin_switched    = pyqtSignal(str)      # coin name on switch complete
    log_message      = pyqtSignal(str)      # Log text
    error_occurred   = pyqtSignal(str)
    status_text_ready = pyqtSignal(str)     # For Telegram /status reply
    auto_stopped     = pyqtSignal()         # Emitted after auto-stop (1 cycle complete)

    READINESS_RETRY_INTERVAL_MS = 1000
    READINESS_RETRY_MAX_ATTEMPTS = 3
    PAC_PREFLIGHT_SAMPLE_INTERVAL_MS = 10_000
    PAC_PREFLIGHT_SAMPLE_COUNT = 24
    PAC_PREFLIGHT_SAMPLE_LOG = os.path.join("logs", "pac_preflight_sampler.jsonl")

    def __init__(self):
        super().__init__()
        self.strategy         = None
        self._running         = False
        self._display_running = False
        self._timer           = None
        self._current_coin    = DEFAULT_COIN
        self._last_debug_confirm_log = {}
        self._emitted_completed_cycles = set()
        self._last_exit_pnl_signature = None
        self._last_exit_pnl_estimate = {"available": False, "reason": "not calculated"}
        self._pac_preflight_sampling = False
        self._pac_preflight_sample_index = 0

    def _emit_and_log(self, msg: str):
        logger.info(msg)
        self.log_message.emit(msg)

    def _run_when_order_ready(
        self,
        *,
        action: str,
        purpose: str,
        on_ready,
        auto_execute: bool,
        attempt: int = 0,
    ):
        """Retry fast order readiness without blocking the worker event loop."""
        if not self.strategy:
            return

        if attempt == 0 and hasattr(self.strategy, "request_lighter_readiness_warmup"):
            self.strategy.request_lighter_readiness_warmup(purpose, include_auth=True)

        readiness = {"ok": True}
        if hasattr(self.strategy, "check_order_readiness"):
            readiness = self.strategy.check_order_readiness(purpose=purpose, include_nado_minimal=True)

        if readiness.get("ok"):
            if attempt > 1:
                self.log_message.emit(
                    f"[LIGHTER READINESS READY] action={action} elapsed_retry_attempts={attempt}"
                )
            if auto_execute:
                on_ready()
            else:
                self.log_message.emit(f"[LIGHTER READINESS READY] action={action} click_again_required=true")
            return

        reason = readiness.get("reason") or "order_readiness_failed"
        if attempt < self.READINESS_RETRY_MAX_ATTEMPTS:
            next_attempt = attempt + 1
            self.log_message.emit(
                f"[LIGHTER READINESS PREPARING] action={action} "
                f"retry={next_attempt}/{self.READINESS_RETRY_MAX_ATTEMPTS} reason={reason}"
            )
            QTimer.singleShot(
                self.READINESS_RETRY_INTERVAL_MS,
                lambda: self._run_when_order_ready(
                    action=action,
                    purpose=purpose,
                    on_ready=on_ready,
                    auto_execute=auto_execute,
                    attempt=next_attempt,
                ),
            )
            return

        self.log_message.emit(
            f"[LIGHTER READINESS NOT READY] action={action} "
            f"retry={attempt}/{self.READINESS_RETRY_MAX_ATTEMPTS} reason={reason}"
        )
        if auto_execute:
            self.error_occurred.emit(f"{action} refused: order readiness check failed ({reason})")
            self.auto_stopped.emit()
        else:
            self.error_occurred.emit(
                f"{action} not ready: {reason}. Wait for readiness or use exchange UI if urgent."
            )

    def init_strategy(self):
        """Initialize strategy engine (called inside thread)"""
        import asyncio
        import threading
        try:
            # 1. 전용 백그라운드 이벤트 루프 생성 및 실행
            self._loop = asyncio.new_event_loop()
            
            def run_async_loop(loop):
                asyncio.set_event_loop(loop)
                loop.run_forever()
            
            self._loop_thread = threading.Thread(target=run_async_loop, args=(self._loop,), daemon=True)
            self._loop_thread.start()
            
            # TimescaleDB Bridge 전역 루프 등록
            import trade_db
            trade_db.set_loop(self._loop)
            
            # 2. 전략 엔진 초기화 (루프 전달)
            assert_nado_boundary()
            from config import load_config, validate_config
            from strategy_base import DeltaNeutralStrategy

            config = load_config()
            validate_config(config)
            self.strategy = DeltaNeutralStrategy(config, self.log_message.emit)
            
            # NADO 커넥터 등에 루프 설정 강제
            if hasattr(self.strategy, 'nado') and self.strategy.nado:
                self.strategy.nado._ws_loop = self._loop

            # 3. WebSocket 및 구독 시작 (백그라운드 루프에서 실행)
            self._loop.call_soon_threadsafe(self.strategy.start_websockets)
            try:
                import asyncio
                import concurrent.futures
                future = asyncio.run_coroutine_threadsafe(
                    self.strategy._recover_state_on_startup(),
                    self._loop,
                )
                future.result(timeout=12.0)
            except concurrent.futures.TimeoutError:
                self.log_message.emit("⚠️ Startup recovery timed out — check logs and open positions")
            except Exception as e:
                self.log_message.emit(f"⚠️ Startup recovery skipped/failed: {e}")
            
            # 4. 초기 잔고 정보 출력 (루프가 어느 정도 안정된 후 별도 스레드에서 호출하여 데드락 방지)
            import threading
            threading.Timer(3.0, self.strategy.print_init_info).start()

            self.log_message.emit("✅ Strategy engine initialized — Async loop running")
            return True
        except Exception as e:
            self.error_occurred.emit(f"Initialization failed: {e}")
            return False

    def start_display(self):
        """Auto-start on init: prices/position/stats only, no trading."""
        self._display_running = True
        self._display_tick()
        self.log_message.emit("📡 Live price feed started")

    def stop_display(self):
        """Stop display loop and WebSockets (called on window close)."""
        self._display_running = False
        if self.strategy:
            self.strategy.stop_websockets(reason="ui_closed")

    def _start_bot_with_mode(self, mode: str, label: str):
        """Start automated trading in the requested execution mode."""
        if self.strategy:
            from strategy_base import BotState
            state = getattr(self.strategy, 'state', None)
            recovery_decision = getattr(self.strategy, "startup_recovery_decision", None)
            recovery_state = getattr(recovery_decision, "state", None)
            if recovery_state and recovery_state != "clean_idle":
                self.error_occurred.emit(
                    f"Start rejected: startup recovery state is {recovery_state}. Resolve it before trading."
                )
                self.auto_stopped.emit()
                return
            if state == BotState.EMERGENCY or not getattr(self.strategy, 'trade_enabled', True):
                self.error_occurred.emit("Start rejected: emergency state or trading disabled. Review positions and restart after resolution.")
                self.auto_stopped.emit()
                return
            if state in (BotState.ENTERING, BotState.HOLDING, BotState.EXITING):
                self.error_occurred.emit(f"Start rejected: strategy is {state.name}. Resolve the active cycle first.")
                self.auto_stopped.emit()
                return

        self._run_when_order_ready(
            action=label,
            purpose=mode,
            on_ready=lambda: self._start_bot_with_mode_ready(mode, label),
            auto_execute=True,
        )

    def _start_bot_with_mode_ready(self, mode: str, label: str):
        """Start trading after readiness retry has passed."""
        self.log_message.emit(f"🤖 {label} started")
        if self.strategy:
            self.strategy.set_execution_mode(mode)
            if hasattr(self.strategy, "reset_entry_confirm_state"):
                self.strategy.reset_entry_confirm_state(f"ui_{mode}")
            try:
                from strategy_base import MIN_ENTRY_SPREAD, TRADEABLE_COINS, TRADEABLE_PAIRS
            except Exception:
                MIN_ENTRY_SPREAD = {}
                TRADEABLE_COINS = []
                TRADEABLE_PAIRS = []
            coin = getattr(self.strategy, '_active_coin', None) or ", ".join(TRADEABLE_COINS)
            threshold_text = ", ".join(
                f"{ea.upper()} ↔ {eb.upper()} {MIN_ENTRY_SPREAD.get((ea, eb), 0.0):.3%}"
                for (ea, eb) in TRADEABLE_PAIRS
            ) or "n/a"
            self.strategy.notifier.send(
                f"🤖 <b>{label} started</b> (UI)\n"
                f"Coin: {coin} | "
                f"Threshold: {threshold_text} | {self.strategy.notifier._now_str()}"
            )
        self._running = True
        self._trade_tick()

    def start_auto_cycle(self):
        self._start_bot_with_mode("auto_cycle", "Auto Cycle")

    def start_entry_only(self):
        self._start_bot_with_mode("entry_only", "Entry Only")

    def start_bot(self):
        """Backward-compatible remote start: auto cycle mode."""
        self.start_auto_cycle()

    def check_preflight_status(self, pair_key: str = "lighter_nado", attempt: int = 0):
        """Read-only warm-up + preflight status check. No orders, DB writes, or state changes."""
        if not self.strategy:
            self.error_occurred.emit("Preflight Check failed: strategy not initialized")
            return

        pair_map = {
            "lighter_nado": ("lighter", "nado"),
            "lighter_pac": ("lighter", "pac"),
        }
        pair = pair_map.get(pair_key, ("lighter", "nado"))
        pair_label = f"{pair[0].upper()}<->{pair[1].upper()}"

        if attempt == 0:
            self.log_message.emit(f"[PREFLIGHT CHECK START] coin=HYPE pair={pair_label} action=read_only_warmup")
            if "lighter" in pair and hasattr(self.strategy, "request_lighter_readiness_warmup"):
                self.strategy.request_lighter_readiness_warmup("preflight_check", include_auth=True)

        result = {}
        if hasattr(self.strategy, "get_preflight_status_readonly"):
            result = self.strategy.get_preflight_status_readonly(
                coin="HYPE",
                pair=pair,
                emit_log=True,
            )
        else:
            self.error_occurred.emit("Preflight Check failed: strategy method unavailable")
            return

        if result.get("signer_ready") or attempt >= self.READINESS_RETRY_MAX_ATTEMPTS:
            return

        next_attempt = attempt + 1
        reason = result.get("signer_reason") or "lighter_signer_not_ready"
        self.log_message.emit(
            f"[PREFLIGHT CHECK PREPARING] retry={next_attempt}/{self.READINESS_RETRY_MAX_ATTEMPTS} "
            f"reason={reason} action=no_order_read_only"
        )
        QTimer.singleShot(
            self.READINESS_RETRY_INTERVAL_MS,
            lambda: self.check_preflight_status(pair_key, next_attempt),
        )

    def start_pac_preflight_sampler(self):
        """Run read-only Lighter-PAC preflight samples into a dedicated JSONL log."""
        if not self.strategy:
            self.error_occurred.emit("PAC sampler failed: strategy not initialized")
            return
        if self._pac_preflight_sampling:
            self._emit_and_log("[PAC PREFLIGHT SAMPLE] already_running=true")
            return

        os.makedirs(os.path.dirname(self.PAC_PREFLIGHT_SAMPLE_LOG), exist_ok=True)
        self._pac_preflight_sampling = True
        self._pac_preflight_sample_index = 0
        self._emit_and_log(
            f"[PAC PREFLIGHT SAMPLE START] interval={self.PAC_PREFLIGHT_SAMPLE_INTERVAL_MS // 1000}s "
            f"count={self.PAC_PREFLIGHT_SAMPLE_COUNT} log={self.PAC_PREFLIGHT_SAMPLE_LOG} "
            "action=no_order_read_only"
        )
        if hasattr(self.strategy, "request_lighter_readiness_warmup"):
            self.strategy.request_lighter_readiness_warmup("pac_preflight_sampler", include_auth=True)
        self._run_pac_preflight_sample()

    def stop_pac_preflight_sampler(self):
        if not self._pac_preflight_sampling:
            self._emit_and_log("[PAC PREFLIGHT SAMPLE STOP] already_running=false")
            return
        self._pac_preflight_sampling = False
        self._emit_and_log(
            f"[PAC PREFLIGHT SAMPLE STOP] samples={self._pac_preflight_sample_index} "
            f"log={self.PAC_PREFLIGHT_SAMPLE_LOG}"
        )

    def _run_pac_preflight_sample(self):
        if not self._pac_preflight_sampling:
            return
        if not self.strategy:
            self._pac_preflight_sampling = False
            self.error_occurred.emit("PAC sampler stopped: strategy unavailable")
            return

        result = self.strategy.get_preflight_status_readonly(
            coin="HYPE",
            pair=("lighter", "pac"),
            emit_log=False,
        )
        self._pac_preflight_sample_index += 1
        record = self._build_pac_preflight_sample_record(result)
        try:
            with open(self.PAC_PREFLIGHT_SAMPLE_LOG, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        except OSError as exc:
            self._pac_preflight_sampling = False
            self.error_occurred.emit(f"PAC sampler log write failed: {exc}")
            return

        if self._pac_preflight_sample_index >= self.PAC_PREFLIGHT_SAMPLE_COUNT:
            self._pac_preflight_sampling = False
            self._emit_and_log(
                f"[PAC PREFLIGHT SAMPLE DONE] samples={self._pac_preflight_sample_index} "
                f"log={self.PAC_PREFLIGHT_SAMPLE_LOG}"
            )
            return

        QTimer.singleShot(self.PAC_PREFLIGHT_SAMPLE_INTERVAL_MS, self._run_pac_preflight_sample)

    def _build_pac_preflight_sample_record(self, result: dict) -> dict:
        def _float_or_none(value):
            try:
                return None if value is None else float(value)
            except (TypeError, ValueError):
                return None

        def _pct_or_none(value):
            value = _float_or_none(value)
            return None if value is None else value * 100.0

        lighter_status = result.get("lighter_status") or {}
        pac_status = result.get("pac_status") or {}
        pac_readiness = result.get("pac_readiness") or {}
        pac_ws = pac_readiness.get("ws") or {}

        return {
            "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " KST",
            "sample": self._pac_preflight_sample_index,
            "coin": result.get("coin"),
            "pair": "LIGHTER<->PAC",
            "signer_ready": bool(result.get("signer_ready")),
            "signer_reason": result.get("signer_reason"),
            "lighter_age": _float_or_none(lighter_status.get("age_seconds")),
            "lighter_fresh": lighter_status.get("fresh"),
            "pac_ready": pac_readiness.get("ready"),
            "pac_reason": pac_readiness.get("reason"),
            "pac_ws_age": _float_or_none(pac_ws.get("age_seconds")),
            "pac_ws_ready": pac_ws.get("ready"),
            "pac_age": _float_or_none(pac_status.get("age_seconds")),
            "pac_fresh": pac_status.get("fresh"),
            "age_diff": _float_or_none(result.get("age_diff")),
            "entry_spread_pct": _pct_or_none(result.get("entry_spread")),
            "entry_threshold_pct": _pct_or_none(result.get("entry_threshold")),
            "entry_threshold_ok": bool(result.get("entry_threshold_ok")),
            "would_entry_pass": bool(result.get("would_entry_pass")),
            "would_exit_pass": bool(result.get("would_exit_pass")),
            "reasons": list(result.get("reasons") or []),
            "action": "no_order_read_only",
        }

    def stop_bot(self):
        """Stop trading only. Display keeps running."""
        self._running = False
        if self.strategy:
            if getattr(self.strategy, "manual_exit_armed", False):
                self.strategy.disarm_manual_exit()
            self.strategy.notifier.notify_stop("ui_stop_bot")
        self.log_message.emit("🛑 Bot stopped — display still active")

    def request_status(self):
        """Build status string for Telegram /status (called from worker thread)."""
        if not self.strategy:
            self.status_text_ready.emit("❌ Strategy not initialized.")
            return
        from strategy_base import BotState
        state = getattr(self.strategy, "state", None)
        state_str = state.name if state else "—"
        runtime = (datetime.now() - self.strategy.start_time).total_seconds() / 3600
        completed_cycles = [c for c in getattr(self.strategy, "cycles", []) if c.exit_time is not None]
        cycles = len(completed_cycles)
        vol = getattr(self.strategy, "total_volume", 0)
        net_pnl = sum(c.net_pnl for c in completed_cycles)
        trading = "🟢 Running" if self._running else "⏸ Stopped"
        msg = (
            f"📊 <b>Bot status</b>\n"
            f"Trading: {trading} | State: {state_str}\n"
            f"Coin: {getattr(self.strategy, 'pac_symbol', '—')}\n"
            f"Runtime: {runtime:.1f}h | Cycles: {cycles} | Vol: ${vol:,.0f}\n"
            f"Net PnL: {format_pnl(net_pnl)}"
        )
        self.status_text_ready.emit(msg)

    def switch_coin(self, coin: str):
        """Coin switch (display only, not during trading)"""
        if self._running:
            self.error_occurred.emit("Cannot switch coin while bot is trading — stop the bot first")
            return
        if not self.strategy:
            return
        if coin == self._current_coin:
            return
        try:
            self._current_coin = coin
            self.log_message.emit(f"🔄 Switching to {coin}...")
            self.strategy.switch_coin(coin)
            self.coin_switched.emit(coin)
            self.log_message.emit(f"✅ Now trading {coin}")
        except Exception as e:
            self.error_occurred.emit(f"Coin switch failed: {e}")

    def emergency_close(self):
        if self.strategy:
            try:
                from strategy_base import BotState
                self._running = False
                if self.strategy.state == BotState.HOLDING:
                    closed = self.strategy.do_exit("emergency_ui")
                    if closed:
                        self.log_message.emit("⚡ Bot cycle emergency close submitted")
                    else:
                        self.log_message.emit("⚠️ Emergency close refused — no active bot cycle context")
                elif self.strategy.state == BotState.ENTERING:
                    self.log_message.emit("⚠️ 봇이 현재 진입(ENTERING) 중입니다. 포지션 구축이 끝난 후 다시 시도해주세요.")
                else:
                    self.log_message.emit("⚠️ [보호 조치] 활성 포지션(HOLDING)이 없어 맹목적 청산을 거부합니다. (손매매 보호)")
                self.auto_stopped.emit()
            except Exception as e:
                self.error_occurred.emit(f"Emergency close failed: {e}")

    def close_position(self):
        if self.strategy:
            try:
                from strategy_base import BotState
                if self.strategy.state != BotState.HOLDING:
                    self.log_message.emit("⚠️ Close Position refused — no active HOLDING cycle")
                    try:
                        state_name = getattr(getattr(self.strategy, "state", None), "name", "UNKNOWN")
                        self.strategy.notifier.send(
                            f"⛔ <b>Close Position refused</b>\n"
                            f"Reason: no active HOLDING cycle\n"
                            f"State: {state_name}"
                        )
                    except Exception as e:
                        logger.warning("Telegram close position refused alert failed: %s", e)
                    return
                if hasattr(self.strategy, "request_lighter_readiness_warmup"):
                    self.strategy.request_lighter_readiness_warmup("manual_close", include_auth=True)
                if hasattr(self.strategy, "check_order_readiness"):
                    self.log_message.emit("[READINESS START] purpose=manual_close")
                    readiness = self.strategy.check_order_readiness(purpose="manual_close", include_nado_minimal=True)
                    if not readiness.get("ok"):
                        reason = readiness.get("reason") or "order_readiness_failed"
                        self.error_occurred.emit(
                            f"Close not ready: order readiness check failed ({reason}). Preparing signer; click Close again after ready."
                        )
                        try:
                            coin = getattr(self.strategy, "_active_coin", None) or "n/a"
                            pair = getattr(self.strategy, "current_pair", ("", ""))
                            if isinstance(pair, tuple) and len(pair) == 2:
                                pair_text = f"{str(pair[0]).upper()} ↔ {str(pair[1]).upper()}"
                            else:
                                pair_text = str(pair)
                            cycle_id = getattr(self.strategy, "active_cycle_id", None) or getattr(self.strategy, "_current_cycle_id", None)
                            self.strategy.notifier.send(
                                f"⛔ <b>Close Position not ready</b>\n"
                                f"Coin: {coin} | Pair: {pair_text}\n"
                                f"Cycle: #{cycle_id} | Reason: {reason}\n"
                                f"Signer/readiness preparation started. Click Close again after ready."
                            )
                        except Exception as e:
                            logger.warning("Telegram close position not-ready alert failed: %s", e)
                        self._monitor_close_readiness(attempt=0)
                        return
                self._running = False
                try:
                    coin = getattr(self.strategy, "_active_coin", None) or "n/a"
                    pair = getattr(self.strategy, "current_pair", ("", ""))
                    if isinstance(pair, tuple) and len(pair) == 2:
                        pair_text = f"{str(pair[0]).upper()} ↔ {str(pair[1]).upper()}"
                    else:
                        pair_text = str(pair)
                    cycle_id = getattr(self.strategy, "active_cycle_id", None) or getattr(self.strategy, "_current_cycle_id", None)
                    qty = float(getattr(self.strategy, "_qty", 0.0) or 0.0)
                    self.strategy.notifier.send(
                        f"🟡 <b>Close Position requested</b>\n"
                        f"Coin: {coin} | Pair: {pair_text}\n"
                        f"Cycle: #{cycle_id} | Qty: {qty:g}\n"
                        f"Submitting manual market close orders."
                    )
                except Exception as e:
                    logger.warning("Telegram close position requested alert failed: %s", e)
                closed = self.strategy.do_exit("manual_market_close")
                if closed:
                    self.log_message.emit("🟡 Close Position submitted (manual_market_close)")
                else:
                    self.log_message.emit("⚠️ Close Position refused or failed — check strategy logs")
                    try:
                        coin = getattr(self.strategy, "_active_coin", None) or "n/a"
                        pair = getattr(self.strategy, "current_pair", ("", ""))
                        if isinstance(pair, tuple) and len(pair) == 2:
                            pair_text = f"{str(pair[0]).upper()} ↔ {str(pair[1]).upper()}"
                        else:
                            pair_text = str(pair)
                        cycle_id = getattr(self.strategy, "active_cycle_id", None) or getattr(self.strategy, "_current_cycle_id", None)
                        self.strategy.notifier.send(
                            f"⛔ <b>Close Position not submitted</b>\n"
                            f"Coin: {coin} | Pair: {pair_text}\n"
                            f"Cycle: #{cycle_id}\n"
                            f"Reason: do_exit returned false. Check strategy logs."
                        )
                    except Exception as e:
                        logger.warning("Telegram close position not-submitted alert failed: %s", e)
                self.auto_stopped.emit()
            except Exception as e:
                self.error_occurred.emit(f"Close Position failed: {e}")

    def _monitor_close_readiness(self, attempt: int):
        if not self.strategy:
            return
        readiness = {"ok": True}
        if hasattr(self.strategy, "check_order_readiness"):
            readiness = self.strategy.check_order_readiness(purpose="manual_close", include_nado_minimal=True)

        if readiness.get("ok"):
            self.log_message.emit("[LIGHTER READINESS READY] action=Close Position click_again_required=true")
            return

        reason = readiness.get("reason") or "order_readiness_failed"
        if attempt < self.READINESS_RETRY_MAX_ATTEMPTS:
            next_attempt = attempt + 1
            self.log_message.emit(
                f"[LIGHTER READINESS PREPARING] action=Close Position "
                f"retry={next_attempt}/{self.READINESS_RETRY_MAX_ATTEMPTS} reason={reason}"
            )
            QTimer.singleShot(
                self.READINESS_RETRY_INTERVAL_MS,
                lambda: self._monitor_close_readiness(next_attempt),
            )
            return

        self.log_message.emit(
            f"[LIGHTER READINESS NOT READY] action=Close Position "
            f"retry={attempt}/{self.READINESS_RETRY_MAX_ATTEMPTS} reason={reason}"
        )

    def apply_exit_target(self, threshold: float):
        if not self.strategy:
            return
        self.strategy.set_manual_exit_target(threshold)

    def toggle_arm_exit(self):
        if not self.strategy:
            return
        if getattr(self.strategy, "manual_exit_armed", False):
            self.strategy.disarm_manual_exit()
            if getattr(getattr(self.strategy, "execution_mode", None), "value", "") != "auto_cycle":
                self._running = False
            return

        self._run_when_order_ready(
            action="Arm Exit",
            purpose="arm_exit",
            on_ready=self._toggle_arm_exit_ready,
            auto_execute=True,
        )

    def _toggle_arm_exit_ready(self):
        if not self.strategy:
            return
        if self.strategy.arm_manual_exit() and not self._running:
            self._running = True
            self._trade_tick()

    def _display_tick(self):
        """Refresh prices/position/stats every 100ms (High Speed) — no trading logic."""
        if not self._display_running or not self.strategy:
            return
        try:
            self._emit_prices()
            self._emit_orderbook()
            
            now_t = time.time()
            if not hasattr(self, '_last_pos_emit') or now_t - self._last_pos_emit >= 0.5:
                self._emit_position()
                self._last_pos_emit = now_t
                
            if not hasattr(self, '_last_stats_emit') or now_t - self._last_stats_emit >= 1.0:
                self._emit_stats()
                self._last_stats_emit = now_t
        except Exception as e:
            self.error_occurred.emit(f"Display tick error: {e}")
        if self._display_running:
            QTimer.singleShot(100, self._display_tick)

    def _trade_tick(self):
        """Run one trading cycle every 500ms (independent of display)."""
        if not self._running or not self.strategy:
            return
        try:
            self._run_cycle()
        except Exception as e:
            self.error_occurred.emit(f"Tick error: {e}")
        if self._running:
            QTimer.singleShot(50, self._trade_tick)

    def _run_cycle(self):
        from strategy_base import BotState
        self.strategy.run_one_cycle()

        # ── 4-B: EMERGENCY 상태 감지 시 UI worker도 즉시 중단 ──
        if self.strategy.state == BotState.EMERGENCY:
            self._running = False
            ctx = getattr(self.strategy, '_emergency_context', {})
            if ctx:
                self.log_message.emit(f"🛑 [EMERGENCY STOP] {ctx.get('coin', '')} {ctx.get('pair', '')} | Submitted: {ctx.get('submitted') or 'none'} (rollback: {ctx.get('rollback')}) | Ambiguous: {ctx.get('ambiguous')}")
            else:
                self.log_message.emit("🛑 [EMERGENCY STOP] 자동매매가 중단되었습니다.")
            self.log_message.emit("⛔ 반드시 수동으로 포지션을 확인하고 조치한 후 봇을 재시작하세요.")
            self.auto_stopped.emit()
            return

        if (
            self.strategy.state == BotState.HOLDING
            and getattr(self.strategy, "execution_mode", None)
            and getattr(self.strategy.execution_mode, "value", "") == "entry_only"
            and not getattr(self.strategy, "manual_exit_armed", False)
        ):
            self._running = False
            try:
                coin = getattr(self.strategy, "_active_coin", None) or "n/a"
                pair = getattr(self.strategy, "current_pair", ("", ""))
                if isinstance(pair, tuple) and len(pair) == 2:
                    pair_text = f"{str(pair[0]).upper()} ↔ {str(pair[1]).upper()}"
                else:
                    pair_text = str(pair)
                cycle_id = getattr(self.strategy, "active_cycle_id", None) or getattr(self.strategy, "_current_cycle_id", None)
                qty = float(getattr(self.strategy, "_qty", 0.0) or 0.0)
                self.strategy.notifier.send(
                    f"🟡 <b>Entry Only filled</b>\n"
                    f"Coin: {coin} | Pair: {pair_text}\n"
                    f"Cycle: #{cycle_id} | Qty: {qty:g}\n"
                    f"Auto trading stopped. Manual Close or Arm Exit required."
                )
            except Exception as e:
                logger.warning("Telegram entry-only auto-stop alert failed: %s", e)
            self.log_message.emit("🟡 Entry Only filled — auto trading stopped; manual close or Arm Exit required")
            self.auto_stopped.emit()
            return

        self._emit_completed_cycle_if_needed()

    def _emit_completed_cycle_if_needed(self):
        if not self.strategy or not self.strategy.cycles:
            return
        last = self.strategy.cycles[-1]
        if not last.exit_time:
            return
        cycle_key = id(last)
        if cycle_key in self._emitted_completed_cycles:
            return
        self._emitted_completed_cycles.add(cycle_key)
        hold_secs = float(getattr(last, "hold_secs", 0.0) or 0.0)
        if hold_secs <= 0.0:
            try:
                entry_time = last.entry_time
                exit_time = last.exit_time
                if entry_time.tzinfo is not None and exit_time.tzinfo is None:
                    exit_time = exit_time.replace(tzinfo=entry_time.tzinfo)
                elif entry_time.tzinfo is None and exit_time.tzinfo is not None:
                    entry_time = entry_time.replace(tzinfo=exit_time.tzinfo)
                hold_secs = max(0.0, (exit_time - entry_time).total_seconds())
            except Exception:
                hold_secs = 0.0
        self.cycle_completed.emit({
            "entry_time":   last.entry_time.strftime("%H:%M:%S"),
            "exit_time":    last.exit_time.strftime("%H:%M:%S"),
            "coin":         last.coin,
            "exch_a":       last.exch_a,
            "exch_b":       last.exch_b,
            "side_a":       last.side_a.upper() if last.side_a else "-",
            "side_b":       last.side_b.upper() if last.side_b else "-",
            "qty":          f"{last.qty}",
            "entry_spread": f"{last.entry_spread:.4%}",
            "exit_spread":  f"{last.exit_spread:.4%}",
            "volume_usd":   f"${last.volume_usd:,.2f}",
            "gross_pnl":    format_pnl(last.gross_pnl),
            "fee":          f"${last.fee_total:.4f}",
            "net_pnl":      format_pnl(last.net_pnl),
            "hold_secs":    f"{hold_secs:.0f}s",
            "reason":       last.reason,
        })
        self.log_message.emit(
            f"🔁 [{last.coin}] Vol:${last.volume_usd:,.0f} | "
            f"Gross:{format_pnl(last.gross_pnl)} Fee:${last.fee_total:.4f} "
            f"→ Net:{format_pnl(last.net_pnl)} | {last.reason}"
        )
        self._running = False
        self.log_message.emit("🛑 Cycle complete — bot stopped (press Start Bot to run again)")
        self.auto_stopped.emit()


    def _emit_prices(self):
        try:
            from strategy_base import MIN_ENTRY_SPREAD, ENTRY_CONFIRM_TICKS, TRADEABLE_PAIRS
        except Exception:
            MIN_ENTRY_SPREAD = {}
            ENTRY_CONFIRM_TICKS    = 3
            TRADEABLE_PAIRS = []

        coins_data = {}
        for coin in WATCHED_COINS:
            try:
                # UI는 stale이어도 마지막 호가 표시 (_get_prices는 매매용으로 None 반환 가능)
                p = self.strategy._get_prices_snapshot_for_ui(coin)
            except Exception:
                continue
            if not p:
                continue
            # NADO만 Redis depth 위주라 BBO 콜백이 빠질 수 있음 → 커넥터 BBO 캐시로 보강
            try:
                nado = getattr(self.strategy, "nado", None)
                if nado:
                    n_ob = nado.get_best_prices(coin)
                    cache_recv_ts = n_ob.get("recv_ts", 0)
                    p_nado_recv_ts = getattr(p, "nado_recv_ts", 0.0)

                    if n_ob.get("bid") and n_ob.get("ask") and cache_recv_ts > p_nado_recv_ts:
                        p.nado_bid = float(n_ob["bid"])
                        p.nado_ask = float(n_ob["ask"])
                        p.nado_ts = n_ob.get("ts", cache_recv_ts)
                        p.nado_recv_ts = cache_recv_ts
            except Exception:
                pass
            spread, g_side, p_side = self.strategy._calc_spread(p, coin)
            decimals = COIN_CONFIG.get(coin, {}).get("decimals", 2)
            all_pair_result = self.strategy._get_all_pair_spreads(coin, p) or {}
            coins_data[coin] = {
                "grvt_bid":  p.grvt_bid,
                "grvt_ask":  p.grvt_ask,
                "pac_bid":   p.pac_bid,
                "pac_ask":   p.pac_ask,
                "nado_bid":  p.nado_bid,
                "nado_ask":  p.nado_ask,
                "nado_fresh": p.is_nado_fresh() if hasattr(p, "is_nado_fresh") else False,
                "lighter_bid": p.lighter_bid,
                "lighter_ask": p.lighter_ask,
                "lighter_fresh": p.is_lighter_fresh() if hasattr(p, "is_lighter_fresh") else False,
                "spread":    spread,
                "direction": f"LIGT {g_side.upper()} / NADO {p_side.upper()}",
                "fresh":     p.is_fresh(),
                "decimals":  decimals,
                # 3쌍 스프레드
                "pair_spreads": {
                    f"{ea}_{eb}": sp
                    for (ea, eb), (sp, _, _)
                    in all_pair_result.items()
                },
            }
            # Build (ea,eb)->spread dict for buffer
            all_pair_spreads = {
                (ea, eb): sp
                for (ea, eb), (sp, _, _)
                in all_pair_result.items()
            }
            if not self._running:
                try:
                    self.strategy._update_bbo_buffer(coin, p, all_pair_spreads)
                except Exception as e:
                    self.error_occurred.emit(f"BBO buffer error [{coin}]: {e}")

        # Debug: log confirm values (key is now (coin, ea, eb))
        confirm_now = dict(getattr(self.strategy, "_spread_confirm", {}))
        if UI_DEBUG_CONFIRM_LOGS and any(v > 0 for v in confirm_now.values()):
            now_ts = time.time()
            for key, v in confirm_now.items():
                if v > 0:
                    if isinstance(key, tuple) and len(key) == 3:
                        coin_k, ea, eb = key
                    else:
                        coin_k, ea, eb = key, "grvt", "pac"
                    if coin_k in coins_data:
                        cd = coins_data[coin_k]
                        pair_spreads = cd.get("pair_spreads", {})
                        sp = pair_spreads.get(f"{ea}_{eb}", 0.0)
                        
                        # 각 거래소 가격 추출 (bid/ask 중 어느 것을 쓸지는 spread 논리에 따라 다름)
                        # 여기서는 단순화를 위해 BBO 기준으로 가독성 있게 표시
                        p_a = cd.get(f"{ea}_bid", 0) or cd.get(f"{ea}_ask", 0)
                        p_b = cd.get(f"{eb}_bid", 0) or cd.get(f"{eb}_ask", 0)
                        diff = abs(p_a - p_b)
                        
                        pair_label = f"{ea.upper()}(${p_a:,.4f}) ↔ {eb.upper()}(${p_b:,.4f})"
                        is_tradeable_pair = (ea, eb) in TRADEABLE_PAIRS
                        if not is_tradeable_pair:
                            continue
                        pair_threshold = MIN_ENTRY_SPREAD.get((ea, eb), 0.0)
                        debug_signature = (
                            v,
                            round(float(sp or 0.0), 8),
                            round(float(p_a or 0.0), 6),
                            round(float(p_b or 0.0), 6),
                            sp >= pair_threshold,
                        )
                        last_ts, last_signature = self._last_debug_confirm_log.get(key, (0.0, None))
                        # UI refresh can observe the same strategy state repeatedly.
                        # Log immediately on meaningful changes, otherwise emit at most once every 5s.
                        if debug_signature == last_signature and now_ts - last_ts < 5.0:
                            continue
                        self._last_debug_confirm_log[key] = (now_ts, debug_signature)
                        self.log_message.emit(
                            f"[DEBUG] [{coin_k}] {pair_label} diff=${diff:,.4f} confirm={v} "
                            f"spread={sp:.4%} threshold={pair_threshold:.4%} "
                            f"above={sp >= pair_threshold} tradeable=true"
                        )

        if coins_data:
            # 현재 ongoing 에피소드의 전체 통계를 반영
            now_ts = time.time()
            ep_totals = getattr(self.strategy, "_episode_total_ticks", {})
            ep_starts = getattr(self.strategy, "_episode_start_ts", {})
            
            episode_ticks = {
                f"{coin}_{ea}_{eb}": ep_totals.get((coin, ea, eb), 0)
                for (coin, ea, eb), ep
                in getattr(self.strategy, "_episode_buf", {}).items()
                if ep_totals.get((coin, ea, eb), 0) > 0 and (ea, eb) in TRADEABLE_PAIRS
            }
            episode_durations = {
                f"{coin}_{ea}_{eb}": max(0.0, now_ts - ep_starts.get((coin, ea, eb), now_ts))
                for (coin, ea, eb), ep
                in getattr(self.strategy, "_episode_buf", {}).items()
                if ep_starts.get((coin, ea, eb), 0) > 0 and (ea, eb) in TRADEABLE_PAIRS
            }
            self.prices_updated.emit({
                "coins":          coins_data,
                "threshold":      MIN_ENTRY_SPREAD.get(("lighter", "nado"), 0.0),
                "active":         getattr(self.strategy, "_active_coin", None),
                # UI entry-ready 표시는 실제 매매 페어 기준으로만 집계한다.
                "confirm":        {
                    coin: max(
                        (v for k, v in getattr(self.strategy, "_spread_confirm", {}).items()
                         if isinstance(k, tuple) and k[0] == coin and (k[1], k[2]) in TRADEABLE_PAIRS),
                        default=0
                    )
                    for coin in WATCHED_COINS
                },
                "confirm_needed": ENTRY_CONFIRM_TICKS,
                "episode_ticks":  episode_ticks,
                "episode_durations": episode_durations,
            })

    def _emit_orderbook(self):
        try:
            coins_ob = {}
            for coin in WATCHED_COINS:
                grvt_sym = f"{coin}_USDT_Perp"
                grvt_depth = self.strategy.grvt.get_orderbook_depth(grvt_sym)
                pac_depth  = self.strategy.pacifica.get_orderbook_depth(coin)
                nado_depth = {}
                try:
                    if self.strategy.nado:
                        nado_depth = self.strategy.nado.get_orderbook_depth(coin)
                except Exception:
                    pass
                coins_ob[coin] = {"grvt": grvt_depth, "pac": pac_depth, "nado": nado_depth}
            if coins_ob:
                self.orderbook_updated.emit({"coins": coins_ob})
        except Exception:
            pass

    def _emit_position(self):
        from strategy_base import BotState
        hold_secs = 0
        if self.strategy._hold_start:
            hold_secs = max(0.0, time.time() - self.strategy._hold_start)

        notional = getattr(self.strategy, "_notional", 0.0)
        if self.strategy.state == BotState.HOLDING:
            try:
                coin = getattr(self.strategy, "_active_coin", None) or getattr(self.strategy, "_coin", None)
                qty = float(getattr(self.strategy, "_qty", 0.0) or 0.0)
                pair = getattr(self.strategy, "current_pair", None)
                mids = []
                if coin and qty > 0.0 and isinstance(pair, tuple) and len(pair) == 2:
                    p = self.strategy._get_prices_snapshot_for_ui(coin)
                    if p:
                        for exch in pair:
                            bid, ask = p.get_bbo(exch)
                            if bid > 0.0 and ask > 0.0:
                                mids.append((bid + ask) / 2.0)
                    if not mids and getattr(self.strategy, "cycles", None):
                        last = self.strategy.cycles[-1]
                        mids = [px for px in (last.entry_px_a, last.entry_px_b) if px and px > 0.0]
                    if mids:
                        notional = qty * (sum(mids) / len(mids))
                        self.strategy._notional = notional
            except Exception:
                pass

        exit_estimate = {"available": False, "reason": "not holding"}
        if self.strategy.state == BotState.HOLDING:
            try:
                estimate = self.strategy.estimate_active_exit_pnl()
                signature = estimate.get("bbo_signature")
                if signature and signature == self._last_exit_pnl_signature:
                    exit_estimate = dict(self._last_exit_pnl_estimate)
                    exit_estimate["hold_secs"] = hold_secs
                else:
                    exit_estimate = estimate
                    self._last_exit_pnl_signature = signature
                    self._last_exit_pnl_estimate = dict(estimate)
                if exit_estimate.get("notional"):
                    notional = float(exit_estimate.get("notional") or notional)
            except Exception as e:
                exit_estimate = {"available": False, "reason": f"estimate error: {e}"}
        else:
            self._last_exit_pnl_signature = None
            self._last_exit_pnl_estimate = exit_estimate

        # PnL estimate (only when holding)
        pnl = 0.0
        active_sides = getattr(self.strategy, "active_sides", {})
        if self.strategy.state == BotState.HOLDING:
            try:
                # Pacifica (항상 체크)
                pp = self.strategy.pacifica.get_position(self.strategy.pac_symbol)
                if pp: pnl += pp.get("unrealized_pnl", 0)
                
                # NADO (IPC)
                if "nado" in active_sides and hasattr(self.strategy, "nado"):
                    np_list = self.strategy.nado.get_positions_sync()
                    for np in np_list:
                        if np["symbol"] == self.strategy._coin:
                             pnl += np.get("unrealized_pnl", 0)
                
                # Lighter (asyncio.run 블로킹 제거)
                if "lighter" in active_sides and hasattr(self.strategy, "lighter") and self.strategy.lighter:
                    # 백그라운드 태스크에서 주기적으로 업데이트된 캐시를 읽도록 향후 보강 필요
                    if hasattr(self.strategy.lighter, "_cached_pnl"):
                        pnl += self.strategy.lighter._cached_pnl
            except: pass

        self.position_updated.emit({
            "state":        self.strategy.state.name,
            "recovery_decision": self._format_recovery_decision(),
            "active_sides": active_sides,
            "notional":     notional,
            "hold_secs":    hold_secs,
            "pnl":          pnl,
            "exit_estimate": exit_estimate,
            "execution_mode": getattr(getattr(self.strategy, "execution_mode", None), "value", "manual"),
            "manual_exit_armed": bool(getattr(self.strategy, "manual_exit_armed", False)),
            "manual_exit_spread_threshold": float(getattr(self.strategy, "manual_exit_spread_threshold", 0.0) or 0.0),
        })

    def _format_recovery_decision(self) -> dict:
        decision = getattr(self.strategy, "startup_recovery_decision", None)
        if not decision:
            return {}
        return {
            "state": getattr(decision, "state", None),
            "reason": getattr(decision, "reason", None),
            "cycle_id": getattr(decision, "cycle_id", None),
            "coin": getattr(decision, "coin", None),
            "pair": getattr(decision, "pair", None),
            "sides": getattr(decision, "sides", None) or {},
            "qty": float(getattr(decision, "qty", 0.0) or 0.0),
        }

    def _emit_stats(self):
        runtime_h = (datetime.now() - self.strategy.start_time).total_seconds() / 3600
        completed_cycles = [c for c in self.strategy.cycles if c.exit_time is not None]
        total_pnl = sum(c.net_pnl for c in completed_cycles)
        self.stats_updated.emit({
            "cycles":    len(completed_cycles),
            "volume":    self.strategy.total_volume,
            "pnl":       total_pnl,
            "runtime_h": runtime_h,
        })


# ══════════════════════════════════════════════════════════════
# Common widget helpers
# ══════════════════════════════════════════════════════════════

def make_card(title: str) -> tuple[QGroupBox, QVBoxLayout]:
    box = QGroupBox(title)
    box.setStyleSheet(f"""
        QGroupBox {{
            background: {Colors.BG_CARD};
            border: 1px solid {Colors.BORDER};
            border-radius: 8px;
            margin-top: 14px;
            padding: 10px;
            font-size: 11px;
            font-weight: 600;
            color: {Colors.TEXT_PRIMARY};
        }}
        QGroupBox::title {{
            subcontrol-origin: margin;
            left: 12px;
            padding: 0 6px;
        }}
    """)
    layout = QVBoxLayout(box)
    layout.setContentsMargins(10, 14, 10, 10)
    layout.setSpacing(6)
    return box, layout


def make_value_label(value: str = "—", size: int = 22, bold: bool = True) -> QLabel:
    lbl = QLabel(value)
    lbl.setStyleSheet(
        f"color: {Colors.TEXT_PRIMARY}; font-size: {size}px;"
        + (" font-weight: 700;" if bold else "")
    )
    lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
    return lbl


def format_duration_compact(seconds: float) -> str:
    seconds = max(0, int(seconds or 0))
    if seconds < 60:
        return f"{seconds}s"
    minutes, sec = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m {sec:02d}s"
    hours, minute = divmod(minutes, 60)
    if hours < 24:
        return f"{hours}h {minute:02d}m"
    days, hour = divmod(hours, 24)
    return f"{days}d {hour:02d}h"


def make_sub_label(text: str) -> QLabel:
    lbl = QLabel(text)
    lbl.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 10px;")
    lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
    return lbl


def format_pnl(val: float) -> str:
    return f"+${val:.4f}" if val >= 0 else f"-${abs(val):.4f}"


def format_pct_of_notional(value: float, notional: float, signed: bool = True) -> str:
    if notional <= 0.0:
        return "—"
    pct = value / notional
    return f"{pct:+.4%}" if signed else f"{abs(pct):.4%}"


def format_pnl_with_pct(value: float, notional: float) -> str:
    pct = format_pct_of_notional(value, notional, signed=True)
    return f"{format_pnl(value)} ({pct})" if pct != "—" else format_pnl(value)


def make_button(text: str, color: str, hover: str, height: int = 40) -> QPushButton:
    btn = QPushButton(text)
    btn.setFixedHeight(height)
    btn.setMinimumWidth(64)
    btn.setCursor(Qt.CursorShape.PointingHandCursor)
    btn.setStyleSheet(f"""
        QPushButton {{
            background: {color};
            color: white;
            border: none;
            border-radius: 6px;
            font-size: 11px;
            font-weight: 700;
            padding: 0 8px;
        }}
        QPushButton:hover {{ background: {hover}; }}
        QPushButton:disabled {{
            background: {Colors.BG_CARD2};
            color: {Colors.TEXT_MUTED};
        }}
    """)
    return btn


# ══════════════════════════════════════════════════════════════
# Panel: Live Prices (Multi-coin)
# ══════════════════════════════════════════════════════════════
class PricePanel(QWidget):
    def __init__(self):
        super().__init__()
        from PyQt6.QtWidgets import QSizePolicy
        card, layout = make_card("📡  Live Prices")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        self._coin_rows = {}   # coin → {grvt_bid, grvt_ask, pac_bid, pac_ask, spread_val, spread_status}

        h_coins = QHBoxLayout()
        h_coins.setSpacing(8)

        for i, coin in enumerate(WATCHED_COINS):
            coin_widget = QWidget()
            coin_layout = QVBoxLayout(coin_widget)
            coin_layout.setContentsMargins(0, 0, 0, 0)
            coin_layout.setSpacing(3)

            # Divider between coins (skip first)
            if i > 0:
                div = QFrame()
                div.setFrameShape(QFrame.Shape.VLine)
                div.setStyleSheet(f"color: {Colors.BORDER};")
                h_coins.addWidget(div)

            # Coin title
            title = QLabel(f"● {coin}")
            title.setStyleSheet(
                f"color: {Colors.ACCENT_CYAN}; font-size: 11px; font-weight: 700;"
            )
            coin_layout.addWidget(title)

            # BID/ASK grid
            grid = QGridLayout()
            grid.setSpacing(3)
            grid.setColumnStretch(1, 1)
            grid.setColumnStretch(2, 1)

            for col, text in enumerate(["", "BID", "ASK"]):
                lbl = QLabel(text)
                lbl.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px; font-weight: 600;")
                lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
                grid.addWidget(lbl, 0, col)

            bid_g = QLabel("—"); ask_g = QLabel("—")
            bid_p = QLabel("—"); ask_p = QLabel("—")
            bid_n = QLabel("—"); ask_n = QLabel("—")
            bid_l = QLabel("—"); ask_l = QLabel("—")
            
            for lbl, color in [(bid_g, Colors.GREEN), (ask_g, Colors.RED),
                               (bid_p, Colors.GREEN), (ask_p, Colors.RED),
                               (bid_n, Colors.GREEN), (ask_n, Colors.RED),
                               (bid_l, Colors.GREEN), (ask_l, Colors.RED)]:
                lbl.setStyleSheet(f"color: {color}; font-size: 12px; font-weight: 700;")
                lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
                lbl.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
            
            grid.addWidget(QLabel("GRVT"), 1, 0); grid.addWidget(bid_g, 1, 1); grid.addWidget(ask_g, 1, 2)
            grid.addWidget(QLabel("PAC"),  2, 0); grid.addWidget(bid_p, 2, 1); grid.addWidget(ask_p, 2, 2)
            grid.addWidget(QLabel("NADO"), 3, 0); grid.addWidget(bid_n, 3, 1); grid.addWidget(ask_n, 3, 2)
            grid.addWidget(QLabel("LIGT"), 4, 0); grid.addWidget(bid_l, 4, 1); grid.addWidget(ask_l, 4, 2)
            coin_layout.addLayout(grid)

            # Spread
            spread_row = QHBoxLayout()
            sp_lbl = QLabel("Spread")
            sp_lbl.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px;")
            sp_val = QLabel("0.0000%")
            sp_val.setStyleSheet(f"color: {Colors.ACCENT_CYAN}; font-size: 13px; font-weight: 700;")
            sp_val.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
            sp_dir = QLabel("")
            sp_dir.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px;")
            sp_dir.setWordWrap(True)
            sp_status = QLabel("⏳")
            sp_status.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 10px;")
            spread_row.addWidget(sp_lbl)
            spread_row.addWidget(sp_val)
            spread_row.addWidget(sp_dir)
            spread_row.addWidget(sp_status)
            coin_layout.addLayout(spread_row)

            self._coin_rows[coin] = {
                "grvt_bid": bid_g, "grvt_ask": ask_g,
                "pac_bid":  bid_p, "pac_ask":  ask_p,
                "nado_bid": bid_n, "nado_ask": ask_n,
                "lighter_bid": bid_l, "lighter_ask": ask_l,
                "spread_val": sp_val, "spread_dir": sp_dir, "spread_status": sp_status,
            }
            h_coins.addWidget(coin_widget)

        layout.addLayout(h_coins)

    def update_prices(self, data: dict):
        coins_data     = data.get("coins", {})
        threshold      = data.get("threshold", 0.0)
        active         = data.get("active")
        confirm_map    = data.get("confirm", {})
        confirm_needed = data.get("confirm_needed", 3)
        episode_ticks  = data.get("episode_ticks", {})

        for coin, row in self._coin_rows.items():
            cd = coins_data.get(coin)
            if not cd:
                continue
            d = cd.get("decimals", 2)
            def fmt(v, _d=d): return f"{v:,.{_d}f}"

            row["grvt_bid"].setText(fmt(cd["grvt_bid"]))
            row["grvt_ask"].setText(fmt(cd["grvt_ask"]))
            row["pac_bid"].setText(fmt(cd["pac_bid"]))
            row["pac_ask"].setText(fmt(cd["pac_ask"]))
            nb = cd.get("nado_bid", 0)
            na = cd.get("nado_ask", 0)
            # 표시: 유효 호가만 보면 됨 (stale이면 회색 대신 — 는 수치 0일 때만)
            row["nado_bid"].setText(fmt(nb) if nb > 0 else "—")
            row["nado_ask"].setText(fmt(na) if na > 0 else "—")

            lb = cd.get("lighter_bid", 0)
            la = cd.get("lighter_ask", 0)
            row["lighter_bid"].setText(fmt(lb) if lb > 0 else "—")
            row["lighter_ask"].setText(fmt(la) if la > 0 else "—")

            spread  = cd["spread"]
            confirm = confirm_map.get(coin, 0)
            episode_durations = data.get("episode_durations", {})
            row["spread_val"].setText(f"{spread:.4%}")
            row["spread_dir"].setText(cd.get("direction", ""))

            if spread >= threshold:
                row["spread_val"].setStyleSheet(
                    f"color: {Colors.GREEN}; font-size: 13px; font-weight: 700;")

                # 현재 ongoing 에피소드 지속시간 표시
                # 가장 긴 페어 기준으로 표시
                max_ep_ticks = 0
                max_ep_duration = 0.0
                for pair_key, ep_t in episode_ticks.items():
                    if pair_key.startswith(coin + "_"):
                        max_ep_ticks = max(max_ep_ticks, ep_t)
                        max_ep_duration = max(max_ep_duration, episode_durations.get(pair_key, 0.0))

                if confirm >= confirm_needed:
                    # 진입 조건 충족 이후 — confirm 숫자 + 지속시간 함께 표시
                    dur_s = max_ep_duration if max_ep_duration > 0 else 0
                    if dur_s >= 30:
                        status_color = Colors.RED
                    elif dur_s >= 10:
                        status_color = Colors.YELLOW
                    else:
                        status_color = Colors.GREEN
                    label = f"✅{confirm}" if dur_s == 0 else f"✅{confirm} {dur_s:.0f}s"
                    row["spread_status"].setText(label)
                    row["spread_status"].setStyleSheet(
                        f"color: {status_color}; font-size: 10px; font-weight: 700;")
                elif confirm > 0:
                    # 진입 조건 미충족 진행중
                    row["spread_status"].setText(f"{confirm}/{confirm_needed}")
                    row["spread_status"].setStyleSheet(
                        f"color: {Colors.ACCENT_CYAN}; font-size: 10px; font-weight: 700;")
                else:
                    row["spread_status"].setText("✅")
                    row["spread_status"].setStyleSheet(f"color: {Colors.GREEN}; font-size: 10px;")
            else:
                row["spread_val"].setStyleSheet(
                    f"color: {Colors.ACCENT_CYAN}; font-size: 13px; font-weight: 700;")
                row["spread_status"].setText("⏳")
                row["spread_status"].setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 10px;")


# ══════════════════════════════════════════════════════════════
# Panel: Position Status
# ══════════════════════════════════════════════════════════════
class PositionPanel(QWidget):
    def __init__(self):
        super().__init__()
        card, layout = make_card("📊  Position Status")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        # State badge
        self.state_badge = QLabel("IDLE")
        self.state_badge.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.state_badge.setFixedHeight(32)
        self.state_badge.setStyleSheet(self._badge_style(Colors.TEXT_MUTED))
        layout.addWidget(self.state_badge)

        # Position direction
        dir_row = QHBoxLayout()
        for label_text, attr in [("LIGT", "lighter_dir"), ("NADO", "nado_dir"), ("PAC", "pac_dir")]:
            col = QVBoxLayout()
            col.addWidget(QLabel(label_text,
                                  alignment=Qt.AlignmentFlag.AlignCenter,
                                  styleSheet=f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 600;"))
            val = make_value_label("—", 18)
            setattr(self, attr, val)
            col.addWidget(val)
            dir_row.addLayout(col)
        layout.addLayout(dir_row)

        # Notional & Hold time
        bottom_row = QHBoxLayout()
        for label_text, attr in [("Notional (USD)", "notional_lbl"), ("Hold Time", "hold_lbl")]:
            col = QVBoxLayout()
            col.addWidget(QLabel(label_text,
                                  alignment=Qt.AlignmentFlag.AlignCenter,
                                  styleSheet=f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 600;"))
            val = make_value_label("—", 14)
            setattr(self, attr, val)
            col.addWidget(val)
            bottom_row.addLayout(col)
        layout.addLayout(bottom_row)

        # Exit estimate PnL
        sep = QFrame(); sep.setFrameShape(QFrame.Shape.HLine)
        sep.setStyleSheet(f"color: {Colors.BORDER};")
        layout.addWidget(sep)

        pnl_col = QGridLayout()
        pnl_col.setHorizontalSpacing(10)
        pnl_col.setVerticalSpacing(4)
        pnl_container = QWidget()
        pnl_container.setMinimumHeight(60)
        self.pnl_title_lbl = QLabel("Est. Exit PnL",
                                     alignment=Qt.AlignmentFlag.AlignCenter,
                                     styleSheet=f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 600;")
        self.arm_title_lbl = QLabel("Armed Exit <=",
                                     alignment=Qt.AlignmentFlag.AlignCenter,
                                     styleSheet=f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 700;")
        self.pnl_lbl = make_value_label("$0.0000", 16)
        self.arm_lbl = make_value_label("OFF", 16)
        self.pnl_reason_lbl = QLabel("—", alignment=Qt.AlignmentFlag.AlignCenter)
        self.pnl_reason_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px;")
        pnl_col.addWidget(self.pnl_title_lbl, 0, 0)
        pnl_col.addWidget(self.arm_title_lbl, 0, 1)
        pnl_col.addWidget(self.pnl_lbl, 1, 0)
        pnl_col.addWidget(self.arm_lbl, 1, 1)
        pnl_col.addWidget(self.pnl_reason_lbl, 2, 0, 1, 2)
        pnl_container.setLayout(pnl_col)
        layout.addWidget(pnl_container)

    def _badge_style(self, color: str) -> str:
        return (
            f"background: {color}22; color: {color}; border: 1px solid {color}44;"
            f"border-radius: 6px; font-size: 13px; font-weight: 700;"
        )

    def update(self, data: dict):
        recovery = data.get("recovery_decision") or {}
        recovery_state = recovery.get("state")
        recovery_locked = bool(recovery_state and recovery_state != "clean_idle")
        recovery_required = recovery_state == "recovery_required"
        state = "RECOVERY_REQUIRED" if recovery_required else ("RECOVERY_CHECK_FAILED" if recovery_locked else data["state"])
        color_map = {
            "IDLE":     "#a0aabb",
            "ENTERING": Colors.YELLOW,
            "HOLDING":  Colors.GREEN,
            "EXITING":  Colors.ACCENT_BLUE,
            "EMERGENCY":Colors.RED,
            "RECOVERY_REQUIRED": Colors.RED,
            "RECOVERY_CHECK_FAILED": Colors.RED,
        }
        color = color_map.get(state, Colors.TEXT_MUTED)
        self.state_badge.setText("RECOVERY REQUIRED" if recovery_required else ("RECOVERY CHECK FAILED" if recovery_locked else state))
        self.state_badge.setStyleSheet(self._badge_style(color))

        if recovery_locked:
            sides = recovery.get("sides") or {}
            for attr, exch_key in [("lighter_dir", "lighter"), ("nado_dir", "nado"), ("pac_dir", "pac")]:
                side = str(sides.get(exch_key, "-")).upper()
                lbl = getattr(self, attr)
                side_color = Colors.GREEN if side == "BUY" else (Colors.RED if side == "SELL" else Colors.TEXT_SECONDARY)
                lbl.setText(side)
                lbl.setStyleSheet(f"color: {side_color}; font-size: 18px; font-weight: 800;")
            self.notional_lbl.setText("Review")
            self.hold_lbl.setText(f"Cycle #{recovery.get('cycle_id') or '?'}")
        elif state == "HOLDING":
            sides = data.get("active_sides", {})
            for attr, exch_key in [("lighter_dir", "lighter"), ("nado_dir", "nado"), ("pac_dir", "pac")]:
                side = sides.get(exch_key, "-").upper()
                lbl = getattr(self, attr)
                color = Colors.GREEN if side == "BUY" else (Colors.RED if side == "SELL" else Colors.TEXT_SECONDARY)
                lbl.setText(side)
                lbl.setStyleSheet(f"color: {color}; font-size: 18px; font-weight: 700;")
            
            self.notional_lbl.setText(f"${data['notional']:,.2f}")
            self.hold_lbl.setText(format_duration_compact(data["hold_secs"]))
        else:
            for attr in ["lighter_dir", "nado_dir", "pac_dir"]:
                lbl = getattr(self, attr)
                lbl.setText("—")
                lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 18px; font-weight: 700;")
            self.notional_lbl.setText("—")
            self.hold_lbl.setText("—")

        exit_estimate = data.get("exit_estimate") or {}
        armed = bool(data.get("manual_exit_armed"))
        armed_target = float(data.get("manual_exit_spread_threshold") or 0.0)
        if recovery_locked:
            self.arm_title_lbl.setText("Armed Exit")
            self.arm_title_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 700;")
            self.arm_lbl.setText("LOCKED")
            self.arm_lbl.setStyleSheet(f"color: {Colors.RED}; font-size: 16px; font-weight: 800;")
        elif state == "HOLDING":
            arm_color = Colors.YELLOW if armed else Colors.TEXT_SECONDARY
            self.arm_title_lbl.setText("Armed Exit <=" if armed else "Armed Exit")
            self.arm_title_lbl.setStyleSheet(f"color: {arm_color}; font-size: 10px; font-weight: 800;")
            self.arm_lbl.setText(f"{armed_target:.2%}" if armed else "OFF")
            self.arm_lbl.setStyleSheet(f"color: {arm_color}; font-size: 16px; font-weight: 800;")
        else:
            self.arm_title_lbl.setText("Armed Exit")
            self.arm_title_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 700;")
            self.arm_lbl.setText("OFF")
            self.arm_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 16px; font-weight: 800;")

        if recovery_locked:
            self.pnl_lbl.setText("Adopt deferred" if recovery_required else "Check failed")
            self.pnl_lbl.setStyleSheet(f"color: {Colors.RED}; font-size: 16px; font-weight: 800;")
            pair = recovery.get("pair") or ("?", "?")
            if recovery_required:
                self.pnl_reason_lbl.setText(
                    f"cycle #{recovery.get('cycle_id') or '?'} {recovery.get('coin') or ''} "
                    f"{pair[0]}↔{pair[1]} qty={recovery.get('qty') or 0:g}"
                )
            else:
                self.pnl_reason_lbl.setText(str(recovery.get("reason") or "startup recovery check failed"))
        elif state == "HOLDING":
            if exit_estimate.get("available"):
                pnl = float(exit_estimate.get("net_pnl_est") or 0.0)
                gross = float(exit_estimate.get("gross_pnl") or 0.0)
                fee = float(exit_estimate.get("fee_est") or 0.0)
                notional = float(exit_estimate.get("notional") or data.get("notional") or 0.0)
                pnl_color = Colors.GREEN if pnl >= 0 else Colors.RED
                self.pnl_lbl.setText(format_pnl_with_pct(pnl, notional))
                self.pnl_lbl.setStyleSheet(f"color: {pnl_color}; font-size: 16px; font-weight: 700;")
                self.pnl_reason_lbl.setText(
                    f"gross {format_pnl_with_pct(gross, notional)} | "
                    f"fee ${fee:.4f} ({format_pct_of_notional(fee, notional, signed=False)})"
                )
            else:
                self.pnl_lbl.setText("—")
                self.pnl_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 16px; font-weight: 700;")
                self.pnl_reason_lbl.setText(str(exit_estimate.get("reason") or "unavailable"))
        else:
            self.pnl_lbl.setText("—")
            self.pnl_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 16px; font-weight: 700;")
            self.pnl_reason_lbl.setText("—")


class ExitPreviewPanel(QWidget):
    def __init__(self):
        super().__init__()
        card, layout = make_card("🟡  Exit Preview")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        self.summary_lbl = QLabel("No active cycle")
        self.summary_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.summary_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 12px; font-weight: 700;")
        layout.addWidget(self.summary_lbl)

        grid = QGridLayout()
        grid.setHorizontalSpacing(8)
        grid.setVerticalSpacing(4)
        self.fields = {}
        rows = [
            ("Entry Signal", "entry_signal_lbl"),
            ("Entry Fill", "entry_fill_lbl"),
            ("Exit Now", "exit_now_lbl"),
            ("Gross", "gross_lbl"),
            ("Fee", "fee_lbl"),
            ("Net", "net_lbl"),
            ("Status", "status_lbl"),
        ]
        for row, (label, attr) in enumerate(rows):
            name = QLabel(label)
            name.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 600;")
            val = QLabel("—")
            val.setStyleSheet(f"color: {Colors.TEXT_PRIMARY}; font-size: 11px; font-weight: 600;")
            val.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
            grid.addWidget(name, row, 0)
            grid.addWidget(val, row, 1)
            setattr(self, attr, val)
        layout.addLayout(grid)

    def update(self, data: dict):
        state = data.get("state")
        est = data.get("exit_estimate") or {}
        if state != "HOLDING":
            self.summary_lbl.setText("No active cycle")
            for attr in ["entry_signal_lbl", "entry_fill_lbl", "exit_now_lbl", "gross_lbl", "fee_lbl", "net_lbl", "status_lbl"]:
                getattr(self, attr).setText("—")
            return

        self.summary_lbl.setText(
            f"{est.get('coin', '—')} {est.get('pair', '—')} qty={est.get('qty', '—')}"
        )
        if not est.get("available"):
            for attr in ["entry_signal_lbl", "entry_fill_lbl", "exit_now_lbl", "gross_lbl", "fee_lbl", "net_lbl"]:
                getattr(self, attr).setText("—")
            self.status_lbl.setText(str(est.get("reason") or "unavailable"))
            self.status_lbl.setStyleSheet(f"color: {Colors.YELLOW}; font-size: 11px; font-weight: 600;")
            return

        def fmt_spread_row(px_a_key: str, px_b_key: str, spread_key: str) -> str:
            px_a = float(est.get(px_a_key) or 0.0)
            px_b = float(est.get(px_b_key) or 0.0)
            spread = float(est.get(spread_key) or 0.0)
            if px_a <= 0.0 or px_b <= 0.0:
                return "—"
            return f"{px_a:.4f} / {px_b:.4f} ({spread:.4%})"

        self.entry_signal_lbl.setText(fmt_spread_row("entry_signal_px_a", "entry_signal_px_b", "entry_signal_spread"))
        self.entry_fill_lbl.setText(fmt_spread_row("entry_px_a", "entry_px_b", "entry_fill_spread"))
        self.exit_now_lbl.setText(fmt_spread_row("exit_px_a", "exit_px_b", "exit_now_spread"))
        gross = float(est.get("gross_pnl") or 0.0)
        fee = float(est.get("fee_est") or 0.0)
        net = float(est.get("net_pnl_est") or 0.0)
        notional = float(est.get("notional") or 0.0)
        net_color = Colors.GREEN if net >= 0 else Colors.RED
        self.gross_lbl.setText(format_pnl_with_pct(gross, notional))
        self.fee_lbl.setText(f"${fee:.4f} ({format_pct_of_notional(fee, notional, signed=False)})")
        self.net_lbl.setText(format_pnl_with_pct(net, notional))
        self.net_lbl.setStyleSheet(f"color: {net_color}; font-size: 11px; font-weight: 700;")
        self.status_lbl.setText(str(est.get("reason") or "ok"))
        self.status_lbl.setStyleSheet(f"color: {Colors.GREEN}; font-size: 11px; font-weight: 600;")


# ══════════════════════════════════════════════════════════════
# Panel: Statistics
# ══════════════════════════════════════════════════════════════
class StatsPanel(QWidget):
    def __init__(self):
        super().__init__()
        card, layout = make_card("📈  Cumulative Stats")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        grid = QGridLayout()
        grid.setSpacing(10)

        items = [
            ("Completed Cycles", "cycles_lbl",  Colors.ACCENT_CYAN),
            ("Total Volume",    "volume_lbl",  Colors.ACCENT_BLUE),
            ("Cumulative PnL",  "pnl_lbl",     Colors.GREEN),
            ("Runtime",         "runtime_lbl", Colors.PURPLE),
        ]
        for i, (label, attr, color) in enumerate(items):
            col = QVBoxLayout()
            col.setContentsMargins(6, 6, 6, 6)
            col.setSpacing(2)
            title = QLabel(label)
            title.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 600; background: transparent;")
            title.setAlignment(Qt.AlignmentFlag.AlignCenter)
            title.setWordWrap(True)
            val = QLabel("—")
            val.setStyleSheet(f"color: {color}; font-size: 15px; font-weight: 700; background: transparent;")
            val.setAlignment(Qt.AlignmentFlag.AlignCenter)
            setattr(self, attr, val)
            col.addWidget(title)
            col.addWidget(val)
            row, c = divmod(i, 2)
            container = QWidget()
            container.setObjectName(f"stat_card_{i}")
            container.setLayout(col)
            container.setStyleSheet(
                f"QWidget#stat_card_{i} {{ background: {Colors.BG_CARD2}; border-radius: 6px; }}"
            )
            grid.addWidget(container, row, c)

        layout.addLayout(grid)

    def update(self, data: dict):
        self.cycles_lbl.setText(str(data["cycles"]))
        self.volume_lbl.setText(f"${data['volume']:,.0f}")
        pnl = data["pnl"]
        pnl_color = Colors.GREEN if pnl >= 0 else Colors.RED
        self.pnl_lbl.setText(f"${pnl:+,.4f}")
        self.pnl_lbl.setStyleSheet(f"color: {pnl_color}; font-size: 15px; font-weight: 700; background: transparent;")
        h = data["runtime_h"]
        if h < 1:
            self.runtime_lbl.setText(f"{h*60:.0f}m")
        else:
            self.runtime_lbl.setText(f"{h:.1f}h")


# ══════════════════════════════════════════════════════════════
# Panel: Control Buttons
# ══════════════════════════════════════════════════════════════
class ControlPanel(QWidget):
    start_requested     = pyqtSignal()
    auto_cycle_requested = pyqtSignal()
    entry_only_requested = pyqtSignal()
    stop_requested      = pyqtSignal()
    close_position_requested = pyqtSignal()
    apply_exit_target_requested = pyqtSignal(float)
    arm_exit_requested = pyqtSignal()
    preflight_check_requested = pyqtSignal(str)
    pac_preflight_sample_requested = pyqtSignal()
    pac_preflight_sample_stop_requested = pyqtSignal()
    exit_target_selected = pyqtSignal(float, float)
    emergency_requested = pyqtSignal()

    def __init__(self):
        super().__init__()
        card, layout = make_card("🎮  Bot Control")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        self._radio_btns = {}

        # ── Divider ──
        sep = QFrame()
        sep.setFrameShape(QFrame.Shape.HLine)
        sep.setStyleSheet(f"color: {Colors.BORDER}; margin: 4px 0;")
        layout.addWidget(sep)

        self._selected_exit_threshold = 0.0

        # ── Control buttons ──
        self.btn_start = make_button("Auto", Colors.GREEN_DIM, Colors.GREEN, height=34)
        self.btn_entry_only = make_button("Entry", "#14532d", Colors.GREEN, height=34)
        self.btn_stop  = make_button("Stop", "#1e3a5f", Colors.ACCENT_BLUE, height=34)
        self.btn_close = make_button("Close", "#92400e", Colors.YELLOW, height=34)
        self.btn_arm_exit = make_button("Arm", "#713f12", Colors.YELLOW, height=34)
        self.btn_preflight = make_button("Check", "#334155", Colors.ACCENT_BLUE, height=34)
        self.btn_pac_sample = make_button("PAC Run", "#334155", Colors.ACCENT_BLUE, height=34)
        self.btn_pac_sample_stop = make_button("Stop", "#334155", Colors.TEXT_MUTED, height=34)
        self.btn_start.setToolTip("Start Auto Cycle")
        self.btn_entry_only.setToolTip("Start Entry Only")
        self.btn_stop.setToolTip("Stop Bot")
        self.btn_close.setToolTip("Close Position")
        self.btn_arm_exit.setToolTip("Arm Exit at the selected target")
        self.btn_preflight.setToolTip("Run read-only preflight check for selected pair")
        self.btn_pac_sample.setToolTip("Start PAC preflight sampler")
        self.btn_pac_sample_stop.setToolTip("Stop PAC preflight sampler")
        self.preflight_pair_combo = QComboBox()
        self.preflight_pair_combo.addItem("LIGT-NADO", "lighter_nado")
        self.preflight_pair_combo.addItem("LIGT-PAC", "lighter_pac")
        self.preflight_pair_combo.setFixedHeight(34)
        self.preflight_pair_combo.setStyleSheet(
            f"""
            QComboBox {{
                background: {Colors.BG_CARD2};
                color: {Colors.TEXT_PRIMARY};
                border: 1px solid {Colors.BORDER};
                border-radius: 6px;
                padding: 4px 8px;
                font-size: 12px;
                font-weight: 700;
            }}
            QComboBox::drop-down {{
                border: 0;
                width: 18px;
            }}
            QComboBox QAbstractItemView {{
                background: {Colors.BG_CARD2};
                color: {Colors.TEXT_PRIMARY};
                selection-background-color: {Colors.ACCENT_BLUE};
            }}
            """
        )
        self.btn_emerg = make_button("E-Close", Colors.RED_DIM, Colors.RED, height=34)
        self.btn_exit_minus = make_button("−", "#334155", Colors.ACCENT_BLUE, height=30)
        self.btn_exit_plus = make_button("+", "#334155", Colors.ACCENT_BLUE, height=30)
        self.btn_apply_exit = make_button("Apply Exit <=", "#334155", Colors.ACCENT_BLUE, height=32)
        self.btn_emerg.setToolTip("Emergency Close")
        self.btn_apply_exit.setToolTip("Apply selected Armed Exit target")

        self.exit_selected_lbl = QLabel("Selected Exit <= 0.00%")
        self.exit_selected_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.exit_selected_lbl.setStyleSheet(f"color: {Colors.TEXT_PRIMARY}; font-size: 12px; font-weight: 700;")

        self.btn_stop.setEnabled(False)
        self.btn_close.setEnabled(False)
        self.btn_arm_exit.setEnabled(False)
        self.btn_preflight.setEnabled(False)
        self.btn_pac_sample.setEnabled(False)
        self.btn_pac_sample_stop.setEnabled(False)
        self.btn_emerg.setEnabled(False)
        self.btn_apply_exit.setEnabled(False)

        self.btn_start.clicked.connect(self._on_auto_cycle)
        self.btn_entry_only.clicked.connect(self._on_entry_only)
        self.btn_stop.clicked.connect(self._on_stop)
        self.btn_close.clicked.connect(self.close_position_requested.emit)
        self.btn_arm_exit.clicked.connect(self.arm_exit_requested.emit)
        self.btn_preflight.clicked.connect(self._on_preflight_check)
        self.btn_pac_sample.clicked.connect(self.pac_preflight_sample_requested.emit)
        self.btn_pac_sample_stop.clicked.connect(self.pac_preflight_sample_stop_requested.emit)
        self.btn_exit_minus.clicked.connect(lambda: self._adjust_exit_target(-0.0001))
        self.btn_exit_plus.clicked.connect(lambda: self._adjust_exit_target(0.0001))
        self.btn_apply_exit.clicked.connect(self._on_apply_exit_target)
        self.btn_emerg.clicked.connect(self._on_emergency)

        grid = QGridLayout()
        grid.setHorizontalSpacing(5)
        grid.setVerticalSpacing(5)
        for col in range(4):
            grid.setColumnStretch(col, 1)
        grid.addWidget(self.btn_start, 0, 0)
        grid.addWidget(self.btn_entry_only, 0, 1)
        grid.addWidget(self.btn_stop, 0, 2)
        grid.addWidget(self.btn_close, 0, 3)
        grid.addWidget(self.btn_arm_exit, 1, 0)
        grid.addWidget(self.btn_emerg, 1, 1)
        grid.addWidget(self.preflight_pair_combo, 1, 2)
        grid.addWidget(self.btn_preflight, 1, 3)
        grid.addWidget(self.btn_exit_minus, 2, 0)
        grid.addWidget(self.exit_selected_lbl, 2, 1, 1, 2)
        grid.addWidget(self.btn_exit_plus, 2, 3)
        grid.addWidget(self.btn_apply_exit, 3, 0, 1, 2)
        grid.addWidget(self.btn_pac_sample, 3, 2)
        grid.addWidget(self.btn_pac_sample_stop, 3, 3)
        layout.addLayout(grid)

        # Quit button
        self.btn_quit = make_button("✕ Quit", "#1a1a2e", Colors.TEXT_MUTED, height=32)
        self.btn_quit.clicked.connect(self._on_quit)
        layout.addWidget(self.btn_quit)

        # Connection status
        self.conn_label = QLabel("● Initializing...")
        self.conn_label.setStyleSheet(f"color: {Colors.YELLOW}; font-size: 11px;")
        self.conn_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(self.conn_label)

        self.setMinimumHeight(210)

    def _on_preflight_check(self):
        self.preflight_check_requested.emit(self.preflight_pair_combo.currentData())

    def set_running(self, running: bool):
        self.btn_start.setEnabled(not running)
        self.btn_entry_only.setEnabled(not running)
        self.btn_stop.setEnabled(running)
        self.btn_close.setEnabled(False)
        self.btn_arm_exit.setEnabled(False)
        self.btn_preflight.setEnabled(True)
        self.btn_pac_sample.setEnabled(True)
        self.btn_pac_sample_stop.setEnabled(True)
        self.btn_emerg.setEnabled(running)
        # Disable coin selector while bot is running
        for rb in self._radio_btns.values():
            rb.setEnabled(not running)

    def set_strategy_state(self, state: str, trading_running: bool = False):
        """Reflect strategy state in controls without treating HOLDING as restartable."""
        state = state or "IDLE"
        if state in ("RECOVERY_REQUIRED", "RECOVERY_CHECK_FAILED"):
            self.btn_start.setEnabled(False)
            self.btn_entry_only.setEnabled(False)
            self.btn_stop.setEnabled(False)
            self.btn_close.setEnabled(False)
            self.btn_arm_exit.setEnabled(False)
            self.btn_preflight.setEnabled(False)
            self.btn_pac_sample.setEnabled(False)
            self.btn_pac_sample_stop.setEnabled(False)
            self.btn_emerg.setEnabled(False)
            self.btn_apply_exit.setEnabled(False)
            for rb in self._radio_btns.values():
                rb.setEnabled(False)
            self.conn_label.setText("● Recovery required" if state == "RECOVERY_REQUIRED" else "● Recovery check failed")
            self.conn_label.setStyleSheet(f"color: {Colors.RED}; font-size: 11px; font-weight: 700;")
            return
        emergency = state == "EMERGENCY"
        can_start = (state == "IDLE") and not trading_running and not emergency

        self.btn_start.setEnabled(can_start)
        self.btn_entry_only.setEnabled(can_start)
        self.btn_stop.setEnabled(trading_running)
        self.btn_close.setEnabled(state == "HOLDING")
        self.btn_arm_exit.setEnabled(state == "HOLDING")
        self.btn_preflight.setEnabled(not emergency)
        self.btn_pac_sample.setEnabled(not emergency)
        self.btn_pac_sample_stop.setEnabled(not emergency)
        self.btn_emerg.setEnabled(state == "HOLDING")
        self.btn_apply_exit.setEnabled(state == "HOLDING")

        for rb in self._radio_btns.values():
            rb.setEnabled(can_start)

    def set_arm_state(self, armed: bool, target: float):
        self.btn_arm_exit.setText(f"◉  Armed <= {target:.2%}" if armed else "◎  Arm Exit <=")

    def set_connected(self, ok: bool):
        if ok:
            if self.conn_label.text() not in ("● Recovery required", "● Recovery check failed"):
                self.conn_label.setText("● WebSocket connected")
                self.conn_label.setStyleSheet(f"color: {Colors.GREEN}; font-size: 11px;")
                self.btn_start.setEnabled(True)
                self.btn_entry_only.setEnabled(True)
                self.btn_preflight.setEnabled(True)
                self.btn_pac_sample.setEnabled(True)
                self.btn_pac_sample_stop.setEnabled(True)
        else:
            self.conn_label.setText("● Connection error")
            self.conn_label.setStyleSheet(f"color: {Colors.RED}; font-size: 11px;")

    def _on_auto_cycle(self):
        self.set_running(True)
        self.auto_cycle_requested.emit()

    def _on_entry_only(self):
        self.set_running(True)
        self.entry_only_requested.emit()

    def _adjust_exit_target(self, delta: float):
        old = self._selected_exit_threshold
        self._selected_exit_threshold = round(self._selected_exit_threshold + delta, 4)
        self.exit_selected_lbl.setText(f"Selected Exit <= {self._selected_exit_threshold:.2%}")
        self.exit_target_selected.emit(self._selected_exit_threshold, old)

    def _on_apply_exit_target(self):
        self.apply_exit_target_requested.emit(self._selected_exit_threshold)

    def _on_stop(self):
        self.set_running(False)
        self.stop_requested.emit()

    def _on_emergency(self):
        reply = QMessageBox.question(
            self, "Confirm Bot Cycle Close",
            "Close only the active bot cycle positions?\nManual/web positions on other exchanges will not be touched.",
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
        )
        if reply == QMessageBox.StandardButton.Yes:
            self.emergency_requested.emit()

    def _on_quit(self):
        reply = QMessageBox.question(
            self, "Confirm Quit",
            "Exit the application?",
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
        )
        if reply == QMessageBox.StandardButton.Yes:
            from PyQt6.QtWidgets import QApplication
            QApplication.instance().quit()


# ══════════════════════════════════════════════════════════════
# Panel: Order Book (Multi-coin)
# ══════════════════════════════════════════════════════════════
class OrderbookPanel(QWidget):
    DEPTH = 5

    def __init__(self):
        super().__init__()
        card, layout = make_card("📖  Order Book")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        # Per-coin widgets: {coin: {grvt: widget, pac: widget}}
        self._coin_widgets = {}

        h_all = QHBoxLayout()
        h_all.setSpacing(12)

        for i, coin in enumerate(WATCHED_COINS):
            if i > 0:
                vdiv = QFrame()
                vdiv.setFrameShape(QFrame.Shape.VLine)
                vdiv.setStyleSheet(f"color: {Colors.BORDER};")
                h_all.addWidget(vdiv)

            coin_widget = QWidget()
            coin_layout = QVBoxLayout(coin_widget)
            coin_layout.setContentsMargins(0, 0, 0, 0)
            coin_layout.setSpacing(3)

            coin_title = QLabel(f"● {coin}")
            coin_title.setStyleSheet(
                f"color: {Colors.ACCENT_CYAN}; font-size: 11px; font-weight: 700;"
            )
            coin_layout.addWidget(coin_title)

            h = QHBoxLayout()
            h.setSpacing(4)
            grvt_w = self._make_side_widget("GRVT")
            pac_w  = self._make_side_widget("Pacifica")
            nado_w = self._make_side_widget("NADO")
            for w in [grvt_w, pac_w, nado_w]:
                h.addWidget(w)
                if w is not nado_w:
                    vd = QFrame()
                    vd.setFrameShape(QFrame.Shape.VLine)
                    vd.setStyleSheet(f"color: {Colors.BORDER};")
                    h.addWidget(vd)
            coin_layout.addLayout(h)
            h_all.addWidget(coin_widget)
            self._coin_widgets[coin] = {"grvt": grvt_w, "pac": pac_w, "nado": nado_w}

        layout.addLayout(h_all)

    def _make_side_widget(self, name: str) -> QWidget:
        w = QWidget()
        v = QVBoxLayout(w)
        v.setSpacing(1)
        v.setContentsMargins(0, 0, 0, 0)

        title = QLabel(name)
        title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        title.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px; font-weight: 700;")
        v.addWidget(title)

        hdr = QHBoxLayout()
        for txt, align in [("Price", Qt.AlignmentFlag.AlignLeft),
                            ("Size",  Qt.AlignmentFlag.AlignRight)]:
            lbl = QLabel(txt)
            lbl.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px;")
            lbl.setAlignment(align)
            hdr.addWidget(lbl)
        v.addLayout(hdr)

        ask_rows = []
        for _ in range(self.DEPTH):
            row = self._make_row()
            v.addWidget(row["widget"])
            ask_rows.append(row)

        mid = QFrame()
        mid.setFrameShape(QFrame.Shape.HLine)
        mid.setStyleSheet(f"color: {Colors.BORDER};")
        v.addWidget(mid)

        bid_rows = []
        for _ in range(self.DEPTH):
            row = self._make_row()
            v.addWidget(row["widget"])
            bid_rows.append(row)

        setattr(w, "_ask_rows", ask_rows)
        setattr(w, "_bid_rows", bid_rows)
        return w

    def _make_row(self) -> dict:
        widget = QWidget()
        h = QHBoxLayout(widget)
        h.setContentsMargins(2, 0, 2, 0)
        h.setSpacing(0)
        price_lbl = QLabel("—")
        price_lbl.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px; font-family: monospace;")
        size_lbl  = QLabel("—")
        size_lbl.setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px; font-family: monospace;")
        size_lbl.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
        h.addWidget(price_lbl)
        h.addWidget(size_lbl)
        return {"widget": widget, "price": price_lbl, "size": size_lbl}

    def _fill_rows(self, rows: list, levels: list, color: str, decimals: int = 2):
        for i, row in enumerate(rows):
            if i < len(levels):
                px, sz = levels[i]
                row["price"].setText(f"{px:,.{decimals}f}")
                row["price"].setStyleSheet(f"color: {color}; font-size: 9px; font-family: monospace;")
                row["size"].setText(f"{sz:.4f}")
                row["size"].setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 9px; font-family: monospace;")
            else:
                row["price"].setText("—")
                row["price"].setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px; font-family: monospace;")
                row["size"].setText("—")
                row["size"].setStyleSheet(f"color: {Colors.TEXT_MUTED}; font-size: 9px; font-family: monospace;")
    def update(self, data: dict):
        coins_ob = data.get("coins", {})
        for coin, widgets in self._coin_widgets.items():
            decimals = COIN_CONFIG.get(coin, {}).get("decimals", 2)
            coin_data = coins_ob.get(coin, {})
            for key, widget in [
                ("grvt", widgets["grvt"]),
                ("pac",  widgets["pac"]),
                ("nado", widgets.get("nado")),
            ]:
                if widget is None:
                    continue
                depth = coin_data.get(key, {})
                bids  = depth.get("bids", [])
                asks  = depth.get("asks", [])
                asks_display = list(reversed(asks[:self.DEPTH]))
                self._fill_rows(widget._ask_rows, asks_display, Colors.RED, decimals)
                self._fill_rows(widget._bid_rows, bids[:self.DEPTH], Colors.GREEN, decimals)


class SpreadChartPanel(QWidget):
    """
    3거래소 쌍별 스프레드 차트 — 가로 3개 나란히.
    각 차트: 코인 탭(BTC/HYPE) × 거래소 쌍(GRVT ↔ PAC, GRVT ↔ NADO, PAC ↔ NADO).
    """
    WINDOW_SEC = 3600  # 1시간 표시
    PAIR_LABELS = [("lighter", "nado"), ("lighter", "pac"), ("pac", "nado")]
    PAIR_DISPLAY = ["LIGT ↔ NADO", "LIGT ↔ PAC", "PAC ↔ NADO"]
    PAIR_COLORS  = [
        (QColor(59, 130, 246),  QColor(248, 250, 109)),   # GRVT ↔ PAC:  blue BTC / yellow HYPE
        (QColor(59, 130, 246),  QColor(248, 250, 109)),   # GRVT ↔ NADO: blue BTC / yellow HYPE
        (QColor(59, 130, 246),  QColor(248, 250, 109)),   # PAC ↔ NADO:  blue BTC / yellow HYPE
    ]

    def __init__(self):
        super().__init__()
        card, layout = make_card("📈  Spread Monitor")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        # 히스토리: {(coin, ea, eb): [(ts, spread)]}
        self._histories: dict = {}
        self._last_ts = 0.0
        self._threshold = float(os.getenv("SPREAD_CHART_ALERT_THRESHOLD", "0.0"))

        # 상단 정보 레이블
        self._info_lbl = QLabel("Waiting for spread data...")
        self._info_lbl.setStyleSheet(f"color: {Colors.TEXT_SECONDARY}; font-size: 10px;")
        layout.addWidget(self._info_lbl)

        # 3개 캔버스 가로 배치
        h = QHBoxLayout()
        h.setSpacing(6)
        self._canvases = []
        self._canvas_titles = []
        for i, (ea, eb) in enumerate(self.PAIR_LABELS):
            col_widget = QWidget()
            col_layout = QVBoxLayout(col_widget)
            col_layout.setContentsMargins(0, 0, 0, 0)
            col_layout.setSpacing(2)

            title_lbl = QLabel(self.PAIR_DISPLAY[i])
            title_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
            title_lbl.setStyleSheet(
                f"color: {Colors.TEXT_SECONDARY}; font-size: 9px; font-weight: 600;"
            )
            col_layout.addWidget(title_lbl)
            self._canvas_titles.append(title_lbl)

            canvas = QWidget()
            canvas.setMinimumHeight(90)
            canvas.installEventFilter(self)
            col_layout.addWidget(canvas, stretch=1)
            self._canvases.append(canvas)
            h.addWidget(col_widget)

            if i < len(self.PAIR_LABELS) - 1:
                div = QFrame()
                div.setFrameShape(QFrame.Shape.VLine)
                div.setStyleSheet(f"color: {Colors.BORDER};")
                h.addWidget(div)

        layout.addLayout(h)

    def update(self, data: dict):
        coins_data = data.get("coins", {})
        self._threshold = data.get("threshold", self._threshold)
        now = time.time()
        self._last_ts = now
        cutoff = now - self.WINDOW_SEC

        for coin, cd in coins_data.items():
            pair_spreads = cd.get("pair_spreads", {})
            for ea, eb in self.PAIR_LABELS:
                key = (coin, ea, eb)
                sp = pair_spreads.get(f"{ea}_{eb}", None)
                if sp is None:
                    continue
                if key not in self._histories:
                    self._histories[key] = []
                # [최적화] 차트에는 1초에 한 번만 데이터를 추가 (메모리 팽창 및 가비지컬렉션 병목 방지)
                if not self._histories[key] or (now - self._histories[key][-1][0]) >= 1.0:
                    self._histories[key].append((now, sp))
                    # 배열 재구성은 데이터를 추가했을 때만 실행하도록 이동
                    self._histories[key] = [(t, s) for t, s in self._histories[key] if t >= cutoff]

        # 정보 레이블 업데이트
        parts = []
        for i, (ea, eb) in enumerate(self.PAIR_LABELS):
            pair_maxes = []
            for coin in WATCHED_COINS:
                hist = self._histories.get((coin, ea, eb), [])
                if hist:
                    mx = max(s for _, s in hist)
                    pair_maxes.append(f"{coin}:{mx:.3%}")
            if pair_maxes:
                parts.append(f"{self.PAIR_DISPLAY[i]} [{' '.join(pair_maxes)}]")
        if parts:
            self._info_lbl.setText("1h  |  " + "  ".join(parts))

        for canvas in self._canvases:
            canvas.update()

    def eventFilter(self, obj, event):
        from PyQt6.QtCore import QEvent
        from PyQt6.QtGui import QPainter
        if event.type() == QEvent.Type.Paint and obj in self._canvases:
            idx = self._canvases.index(obj)
            painter = QPainter(obj)
            self._draw_pair_chart(painter, obj, idx)
            painter.end()
            return True
        return super().eventFilter(obj, event)

    def _draw_pair_chart(self, painter, canvas, pair_idx: int):
        """단일 페어 차트 그리기 (BTC + HYPE 2개 라인)."""
        from PyQt6.QtGui import QFont
        ea, eb = self.PAIR_LABELS[pair_idx]
        rect = canvas.rect()
        w, h = rect.width(), rect.height()
        if w <= 0 or h <= 0:
            return

        painter.setRenderHint(painter.RenderHint.Antialiasing)
        painter.fillRect(rect, QColor(13, 15, 20))

        ml, mr, mt, mb = 36, 6, 8, 16
        pw = max(10, w - ml - mr)
        ph = max(10, h - mt - mb)
        px0, py0 = rect.left() + ml, rect.top() + mt

        # 이 쌍의 모든 데이터 수집
        all_pts = []
        for coin in WATCHED_COINS:
            all_pts += self._histories.get((coin, ea, eb), [])

        if not all_pts:
            painter.setPen(QColor(80, 88, 100))
            painter.drawText(rect, Qt.AlignmentFlag.AlignCenter, "No data")
            return

        t_min = min(t for t, _ in all_pts)
        t_max = max(t for t, _ in all_pts)
        if t_max == t_min: t_max = t_min + 1.0
        s_min = min(s for _, s in all_pts)
        s_max = max(s for _, s in all_pts)
        if s_max == s_min: s_max = s_min + 1e-6

        # threshold 선
        if s_min <= self._threshold <= s_max:
            ty = int(py0 + (1 - (self._threshold - s_min) / (s_max - s_min)) * ph)
            painter.setPen(QColor(239, 68, 68, 120))  # 반투명 빨강
            painter.drawLine(px0, ty, px0 + pw, ty)

        # 축 박스
        painter.setPen(QColor(42, 47, 61))
        painter.drawRect(px0, py0, pw, ph)

        # Y 눈금
        font = QFont(); font.setPointSize(7); painter.setFont(font)
        for frac, val in [(0.0, s_max), (0.5, (s_min + s_max) / 2), (1.0, s_min)]:
            y = int(py0 + frac * ph)
            painter.setPen(QColor(42, 47, 61))
            painter.drawLine(px0, y, px0 + pw, y)
            painter.setPen(QColor(110, 118, 135))
            painter.drawText(rect.left() + 1, y + 3, f"{val:.2%}")

        # X 눈금
        painter.setPen(QColor(110, 118, 135))
        for frac in [0.0, 0.5, 1.0]:
            x = int(px0 + frac * pw)
            t = t_min + frac * (t_max - t_min)
            dm = int((self._last_ts - t) / 60)
            lbl = f"-{dm}m" if dm > 0 else "now"
            painter.drawText(x - 10, rect.bottom() - 2, lbl)

        # 라인 그리기 (코인별)
        coin_colors = self.PAIR_COLORS[pair_idx]
        for ci, coin in enumerate(WATCHED_COINS):
            hist = self._histories.get((coin, ea, eb), [])
            if len(hist) < 2:
                continue
            color = coin_colors[ci] if ci < len(coin_colors) else QColor(148, 163, 184)
            painter.setPen(color)
            pts = []
            for t, s in hist:
                x = int(px0 + (t - t_min) / (t_max - t_min) * pw)
                y = int(py0 + (1 - (s - s_min) / (s_max - s_min)) * ph)
                pts.append((x, y))
            for i in range(1, len(pts)):
                painter.drawLine(pts[i-1][0], pts[i-1][1], pts[i][0], pts[i][1])

        # 범례
        lx = px0 + pw - 52; ly = py0 + 3
        for ci, coin in enumerate(WATCHED_COINS):
            cy = ly + ci * 11
            color = coin_colors[ci] if ci < len(coin_colors) else QColor(148, 163, 184)
            painter.setPen(color)
            painter.drawLine(lx, cy, lx + 10, cy)
            painter.setPen(QColor(200, 210, 220))
            painter.drawText(lx + 13, cy + 3, coin)

    def showEvent(self, event):
        super().showEvent(event)


# ══════════════════════════════════════════════════════════════
# Panel: Cycle History Table
# ══════════════════════════════════════════════════════════════
class HistoryPanel(QWidget):
    def __init__(self):
        super().__init__()
        card, layout = make_card("🔁  Cycle History")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        cols = [
            "Time", "Coin", "Side",
            "Qty", "Vol($)",
            "Entry Sprd", "Exit Sprd",
            "Gross PnL", "Fee", "Net PnL",
            "Hold", "Reason"
        ]

        self.table = QTableWidget(0, len(cols))
        self.table.setHorizontalHeaderLabels(cols)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.verticalHeader().setVisible(False)
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.setAlternatingRowColors(True)
        self.table.setStyleSheet(f"""
            QTableWidget {{
                background: {Colors.BG_CARD};
                border: none;
                color: {Colors.TEXT_PRIMARY};
                font-size: 11px;
                gridline-color: {Colors.BORDER};
            }}
            QTableWidget::item:alternate {{ background: {Colors.BG_CARD2}; }}
            QHeaderView::section {{
                background: {Colors.BG_MAIN};
                color: {Colors.TEXT_MUTED};
                border: none;
                border-bottom: 1px solid {Colors.BORDER};
                padding: 4px 6px;
                font-size: 10px;
                font-weight: 600;
            }}
            QTableWidget::item:selected {{ background: {Colors.ACCENT_BLUE}44; }}
        """)
        layout.addWidget(self.table)

    def add_cycle(self, data: dict):
        self.table.insertRow(0)

        def pnl_color(val_str: str) -> str:
            try:
                v = float(val_str.replace("$", "").replace("+", ""))
                return Colors.GREEN if v >= 0 else Colors.RED
            except:
                return Colors.TEXT_PRIMARY

        side_a = data.get('side_a', '-')
        side_b = data.get('side_b', '-')
        ea = data.get('exch_a', 'G')[:1].upper()
        eb = data.get('exch_b', 'P')[:1].upper()
        side_str = f"{side_a}▸{ea} / {side_b}▸{eb}"

        col_data = [
            (f"{data['entry_time']}→{data['exit_time']}",  None),
            (data["coin"],                                  Colors.ACCENT_CYAN),
            (side_str,                                      None),
            (data["qty"],                                   Colors.TEXT_SECONDARY),
            (data["volume_usd"],                            Colors.TEXT_SECONDARY),
            (data["entry_spread"],                          Colors.ACCENT_BLUE),
            (data["exit_spread"],                           Colors.TEXT_MUTED),
            (data["gross_pnl"],                             pnl_color(data["gross_pnl"])),
            (data["fee"],                                   Colors.YELLOW),
            (data["net_pnl"],                               pnl_color(data["net_pnl"])),
            (data["hold_secs"],                             Colors.TEXT_MUTED),
            (data["reason"],                                Colors.TEXT_MUTED),
        ]

        for col, (text, color) in enumerate(col_data):
            item = QTableWidgetItem(str(text))
            item.setTextAlignment(Qt.AlignmentFlag.AlignCenter)
            if color:
                item.setForeground(QColor(color))
            self.table.setItem(0, col, item)


# ══════════════════════════════════════════════════════════════
# Panel: Log
# ══════════════════════════════════════════════════════════════
class LogPanel(QWidget):
    def __init__(self):
        super().__init__()
        card, layout = make_card("📋  Log")
        self.setLayout(QVBoxLayout())
        self.layout().setContentsMargins(0, 0, 0, 0)
        self.layout().addWidget(card)

        from PyQt6.QtWidgets import QTextEdit
        self.log_view = QTextEdit()
        self.log_view.document().setMaximumBlockCount(300)
        self.log_view.setReadOnly(True)
        self.log_view.setStyleSheet(f"""
            QTextEdit {{
                background: #111827;
                color: #e5e7eb;
                border: 1px solid {Colors.BORDER};
                border-radius: 6px;
                font-family: 'Consolas', 'Courier New', monospace;
                font-size: 12px;
                padding: 6px;
            }}
        """)
        self.log_view.setFixedHeight(200)
        layout.addWidget(self.log_view)

    def append(self, msg: str):
        import re
        ts = datetime.now().strftime("%H:%M:%S")

        # Strip Telegram HTML tags (<b>, </b> etc.) before color classification
        clean_msg = re.sub(r'<[^>]+>', '', msg)

        # Color classification by message type
        if any(k in clean_msg for k in ("✅", "filled", "Entry complete", "Exit complete", "Bot started", "initialized")):
            color = "#7ee787"
        elif any(k in clean_msg for k in ("❌", "FAILED", "🚨", "EMERGENCY", "emergency")):
            color = "#ff7b72"
        elif any(k in clean_msg for k in ("⏰", "timeout", "⚠️", "unfilled", "market hedge", "stop_loss")):
            color = "#f2cc60"
        elif any(k in clean_msg for k in ("📋", "order submit", "Limit entry", "Limit exit", "Market entry", "market")):
            color = "#79c0ff"
        elif any(k in clean_msg for k in ("🔄", "Exit initiated", "EXITING")):
            color = "#d2a8ff"
        elif any(k in clean_msg for k in ("📡", "Spread detected", "TRADEABLE ENTRY CANDIDATE", "TRADE ENTRY")):
            color = "#56d4dd"
        elif any(k in clean_msg for k in ("📊", "MONITOR WINDOW CLOSE", "📉", "RAW EPISODE END")):
            color = "#c9d1d9"
        elif any(k in clean_msg for k in ("🛑", "stopped", "Bot stopped")):
            color = "#d0d7de"
        else:
            color = "#d0d7de"

        self.log_view.append(
            f"<span style='color:#b6c2d1'>[{ts}]</span> "
            f"<span style='color:{color}'>{clean_msg}</span>"
        )
        sb = self.log_view.verticalScrollBar()
        sb.setValue(sb.maximum())


# ══════════════════════════════════════════════════════════════
# Main Window
# ══════════════════════════════════════════════════════════════
class MainWindow(QMainWindow):
    # Telegram remote control: emitted when /start, /stop, /status received (from listener thread)
    telegram_remote_start  = pyqtSignal()
    telegram_remote_stop   = pyqtSignal()
    telegram_remote_status = pyqtSignal()
    close_position_confirmed = pyqtSignal()
    apply_exit_target_confirmed = pyqtSignal(float)
    arm_exit_confirmed = pyqtSignal()

    def __init__(self):
        super().__init__()
        self.setWindowTitle("Delta Neutral Bot")
        self.setMinimumSize(1100, 780)
        self.resize(1280, 900)
        # self.resize(1280, 860)

        self._apply_global_style()

        # Worker & Thread
        self.worker = BotWorker()
        self.thread = QThread()
        self.worker.moveToThread(self.thread)
        self.thread.started.connect(self._init_worker)
        self.thread.start()

        self._build_ui()
        self._connect_signals()

    # ──────────────────────────────────────────────
    # UI Layout
    # ──────────────────────────────────────────────
    def _build_ui(self):
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setContentsMargins(14, 10, 14, 10)
        root.setSpacing(10)

        # ── Header ──
        header = QHBoxLayout()
        title = QLabel("🤖  Delta Neutral Bot")
        title.setStyleSheet(
            f"color: {Colors.TEXT_PRIMARY}; font-size: 20px; font-weight: 700;"
        )
        self.time_lbl = QLabel()
        self.time_lbl.setStyleSheet(
            f"color: {Colors.TEXT_SECONDARY}; font-size: 12px;"
        )
        header.addWidget(title)
        header.addStretch()
        header.addWidget(self.time_lbl)
        root.addLayout(header)

        # ── Main area (left/right split) ──
        splitter = QSplitter(Qt.Orientation.Horizontal)

        # Left: Prices + Position + Exit preview + Control
        left = QWidget()
        left_layout = QVBoxLayout(left)
        left_layout.setContentsMargins(0, 0, 0, 0)
        left_layout.setSpacing(8)

        self.price_panel   = PricePanel()
        self.pos_panel     = PositionPanel()
        self.exit_preview_panel = ExitPreviewPanel()
        self.stats_panel   = StatsPanel()
        self.control_panel = ControlPanel()
        self.control_panel.btn_start.setEnabled(False)  # Disabled before init
        self.quit_shortcut = QShortcut(QKeySequence("Ctrl+Q"), self)
        self.quit_shortcut.activated.connect(self.control_panel.btn_quit.click)

        left_layout.addWidget(self.price_panel)
        left_layout.addWidget(self.pos_panel)
        left_layout.addWidget(self.exit_preview_panel)
        left_layout.addWidget(self.control_panel)
        left_layout.addStretch()

        # Right: Spread chart + Orderbook + History + Log
        right = QWidget()
        right_layout = QVBoxLayout(right)
        right_layout.setContentsMargins(0, 0, 0, 0)
        right_layout.setSpacing(8)

        self.spread_panel    = SpreadChartPanel()
        self.orderbook_panel = OrderbookPanel()
        self.history_panel   = HistoryPanel()
        self.log_panel       = LogPanel()

        right_layout.addWidget(self.spread_panel)
        right_layout.addWidget(self.orderbook_panel)

        history_stats_row = QHBoxLayout()
        history_stats_row.setSpacing(8)
        history_stats_row.addWidget(self.history_panel, stretch=3)
        history_stats_row.addWidget(self.stats_panel, stretch=1)
        right_layout.addLayout(history_stats_row, stretch=1)
        right_layout.addWidget(self.log_panel)

        splitter.addWidget(left)
        splitter.addWidget(right)
        splitter.setSizes([420, 700])

        root.addWidget(splitter)

        # ── Status bar ──
        sb = QStatusBar()
        sb.setStyleSheet(
            f"background: {Colors.BG_CARD}; color: {Colors.TEXT_SECONDARY}; font-size: 11px;"
        )
        self.setStatusBar(sb)
        self.statusBar().showMessage("Initializing...")

        # Clock timer
        clock = QTimer(self)
        clock.timeout.connect(self._update_clock)
        clock.start(1000)
        self._update_clock()

    def _update_clock(self):
        self.time_lbl.setText(datetime.now().strftime("%Y-%m-%d  %H:%M:%S"))

    # ──────────────────────────────────────────────
    # Signal Connections
    # ──────────────────────────────────────────────
    def _connect_signals(self):
        # Worker → UI
        self.worker.prices_updated.connect(self.price_panel.update_prices)
        self.worker.prices_updated.connect(self.spread_panel.update)
        self.worker.orderbook_updated.connect(self.orderbook_panel.update)
        self.worker.position_updated.connect(self.pos_panel.update)
        self.worker.position_updated.connect(self.exit_preview_panel.update)
        self.worker.position_updated.connect(self._sync_control_state)
        self.worker.stats_updated.connect(self.stats_panel.update)
        self.worker.cycle_completed.connect(self.history_panel.add_cycle)
        self.worker.coin_switched.connect(self._on_coin_switched)
        self.worker.log_message.connect(self._on_log)
        self.worker.error_occurred.connect(self._on_error)
        self.worker.auto_stopped.connect(self._on_auto_stopped)

        # Control buttons → Worker
        self.control_panel.auto_cycle_requested.connect(self.worker.start_auto_cycle)
        self.control_panel.entry_only_requested.connect(self.worker.start_entry_only)
        self.control_panel.stop_requested.connect(self.worker.stop_bot)
        self.control_panel.close_position_requested.connect(self._on_close_position_requested)
        self.close_position_confirmed.connect(self.worker.close_position)
        self.control_panel.apply_exit_target_requested.connect(self._on_apply_exit_target_requested)
        self.apply_exit_target_confirmed.connect(self.worker.apply_exit_target)
        self.control_panel.arm_exit_requested.connect(self._on_arm_exit_requested)
        self.arm_exit_confirmed.connect(self.worker.toggle_arm_exit)
        self.control_panel.preflight_check_requested.connect(self.worker.check_preflight_status)
        self.control_panel.pac_preflight_sample_requested.connect(self.worker.start_pac_preflight_sampler)
        self.control_panel.pac_preflight_sample_stop_requested.connect(self.worker.stop_pac_preflight_sampler)
        self.control_panel.exit_target_selected.connect(self._on_exit_target_selected)
        self.control_panel.emergency_requested.connect(self.worker.emergency_close)

        # Telegram remote control → Worker (listener runs in its own thread, signals are thread-safe)
        self.telegram_remote_start.connect(self.worker.start_bot)
        self.telegram_remote_start.connect(self._on_remote_start_signal)
        self.telegram_remote_stop.connect(self.worker.stop_bot)
        self.telegram_remote_stop.connect(self._on_remote_stop_signal)
        self.telegram_remote_status.connect(self.worker.request_status)
        self.worker.status_text_ready.connect(self._on_telegram_status_reply)
    def _on_remote_start_signal(self):
        self.control_panel.set_running(True)

    def _on_remote_stop_signal(self):
        self.control_panel.set_running(False)

    def _on_exit_target_selected(self, selected: float, previous: float):
        strategy = getattr(self.worker, "strategy", None)
        applied = float(getattr(strategy, "manual_exit_spread_threshold", 0.0) or 0.0)
        armed = bool(getattr(strategy, "manual_exit_armed", False))
        self._on_log(
            f"[EXIT TARGET SELECTED] selected={selected:.4%} previous_selected={previous:.4%} "
            f"applied_active_target={applied:.4%} armed={str(armed).lower()}"
        )

    def _format_exit_trigger_preview_log(self, tag: str, source: str, preview: dict, extra: str = "") -> str:
        active_target = float(preview.get("active_target") or 0.0)
        target = float(preview.get("target") or 0.0)
        exit_now = preview.get("exit_now_spread")
        exit_now_text = f"{float(exit_now):.4%}" if exit_now is not None else "n/a"
        return (
            f"[{tag}] source={source} {extra}"
            f"exit_now_spread={exit_now_text} selected_target={target:.4%} "
            f"active_target={active_target:.4%} coin={preview.get('coin', '')} "
            f"pair={preview.get('pair', '')} fresh={str(bool(preview.get('fresh'))).lower()} "
            f"reason={preview.get('reason')}"
        )

    def _confirm_exit_would_trigger(self, target: float, source: str) -> bool:
        strategy = getattr(self.worker, "strategy", None)
        if not strategy or not hasattr(strategy, "preview_manual_exit_trigger"):
            return True

        preview = strategy.preview_manual_exit_trigger(target)
        if not preview.get("available") or not preview.get("would_trigger"):
            return True

        msg = self._format_exit_trigger_preview_log(
            "ARM EXIT WOULD TRIGGER",
            source,
            preview,
            "action=confirm_required ",
        )
        logger.warning(msg)
        self._on_log(msg)

        reply = QMessageBox.question(
            self,
            "Confirm Armed Exit",
            (
                "Current Exit Now is already <= selected target.\n\n"
                f"Exit Now: {float(preview.get('exit_now_spread') or 0.0):.4%}\n"
                f"Target:   {float(preview.get('target') or 0.0):.4%}\n\n"
                "If you continue, Armed Exit may submit close orders on the next tick.\n"
                "Continue?"
            ),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
        )
        if reply == QMessageBox.StandardButton.Yes:
            approved = self._format_exit_trigger_preview_log(
                "ARM EXIT WOULD TRIGGER APPROVED",
                source,
                preview,
            )
            logger.info(approved)
            self._on_log(approved)
            return True

        cancelled = self._format_exit_trigger_preview_log(
            "ARM EXIT WOULD TRIGGER CANCELLED",
            source,
            preview,
            "active_target_unchanged=true ",
        )
        logger.warning(cancelled)
        self._on_log(cancelled)
        return False

    def _confirm_zero_exit_target_arm(self, target: float) -> bool:
        if abs(float(target)) > 1e-12:
            return True

        strategy = getattr(self.worker, "strategy", None)
        cycle_id = getattr(strategy, "active_cycle_id", None) or getattr(strategy, "_current_cycle_id", None)
        coin = getattr(strategy, "_active_coin", None) if strategy else None
        current_pair = getattr(strategy, "current_pair", ("", "")) if strategy else ("", "")
        pair = f"{str(current_pair[0]).upper()}<->{str(current_pair[1]).upper()}"

        msg = (
            "[ARM EXIT ZERO TARGET CONFIRM] "
            f"target={target:.4%} cycle_id={cycle_id} coin={coin} pair={pair} "
            "action=confirm_required"
        )
        logger.warning(msg)
        self._on_log(msg)

        reply = QMessageBox.question(
            self,
            "Confirm 0.0000% Armed Exit",
            (
                "The selected exit target is 0.0000%.\n\n"
                "If you arm exit at this target, close orders may be submitted as soon as "
                "Exit Now reaches or crosses 0.0000%.\n\n"
                "Continue?"
            ),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
        )
        if reply == QMessageBox.StandardButton.Yes:
            approved = (
                "[ARM EXIT ZERO TARGET APPROVED] "
                f"target={target:.4%} cycle_id={cycle_id} coin={coin} pair={pair}"
            )
            logger.info(approved)
            self._on_log(approved)
            return True

        cancelled = (
            "[ARM EXIT ZERO TARGET CANCELLED] "
            f"target={target:.4%} cycle_id={cycle_id} coin={coin} pair={pair}"
        )
        logger.warning(cancelled)
        self._on_log(cancelled)
        return False

    def _on_apply_exit_target_requested(self, threshold: float):
        strategy = getattr(self.worker, "strategy", None)
        if (
            strategy
            and bool(getattr(strategy, "manual_exit_armed", False))
            and not self._confirm_exit_would_trigger(threshold, "apply_exit_target")
        ):
            return
        self.apply_exit_target_confirmed.emit(threshold)

    def _on_arm_exit_requested(self):
        strategy = getattr(self.worker, "strategy", None)
        if strategy and not bool(getattr(strategy, "manual_exit_armed", False)):
            target = float(getattr(strategy, "manual_exit_spread_threshold", 0.0) or 0.0)
            if not self._confirm_zero_exit_target_arm(target):
                return
            if not self._confirm_exit_would_trigger(target, "arm_exit"):
                return
        self.arm_exit_confirmed.emit()

    def _on_auto_stopped(self):
        strategy = getattr(self.worker, "strategy", None)
        state = getattr(getattr(strategy, "state", None), "name", "IDLE") if strategy else "IDLE"
        self.control_panel.set_strategy_state(
            state,
            trading_running=getattr(self.worker, "_running", False),
        )

    def _on_close_position_requested(self):
        estimate = getattr(self.worker, "_last_exit_pnl_estimate", {}) or {}
        if estimate.get("available"):
            pnl = float(estimate.get("net_pnl_est") or 0.0)
            gross = float(estimate.get("gross_pnl") or 0.0)
            fee = float(estimate.get("fee_est") or 0.0)
            detail = (
                f"Estimated net PnL: {format_pnl(pnl)}\n"
                f"Gross: {format_pnl(gross)} | Fee est.: ${fee:.4f}\n"
                f"{estimate.get('pair', '')} {estimate.get('coin', '')} qty={estimate.get('qty', '')}"
            )
        else:
            detail = f"Exit estimate unavailable: {estimate.get('reason', 'unknown')}"

        reply = QMessageBox.question(
            self,
            "Confirm Close Position",
            f"{detail}\n\nSubmit market close orders for the active bot cycle?",
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
        )
        if reply == QMessageBox.StandardButton.Yes:
            self.close_position_confirmed.emit()

    def _on_telegram_command(self, cmd: str):
        """Called from Telegram listener thread on /start, /stop, /status."""
        strategy = getattr(self.worker, "strategy", None)
        notifier = strategy.notifier if strategy else None
        
        if cmd == "start":
            if strategy:
                from strategy_base import BotState
                state = getattr(strategy, 'state', None)
                recovery_decision = getattr(strategy, "startup_recovery_decision", None)
                recovery_state = getattr(recovery_decision, "state", None)
                if recovery_state and recovery_state != "clean_idle":
                    if notifier:
                        notifier.send(f"⛔ <b>Start Rejected</b>: Startup recovery state is {recovery_state}. Resolve it before trading.")
                    return
                if state == BotState.EMERGENCY or not getattr(strategy, 'trade_enabled', True):
                    if notifier:
                        notifier.send("⛔ <b>Start Rejected</b>: Bot is in EMERGENCY state or trading is disabled. Check UI/logs and restart bot completely.")
                    return
                if state in (BotState.ENTERING, BotState.HOLDING, BotState.EXITING):
                    if notifier:
                        notifier.send(f"⛔ <b>Start Rejected</b>: Bot is currently {state.name}; close or resolve the active cycle first.")
                    return
                if hasattr(strategy, "check_order_readiness"):
                    readiness = strategy.check_order_readiness(purpose="telegram_start", include_nado_minimal=True)
                    if not readiness.get("ok"):
                        reason = readiness.get("reason") or "order_readiness_failed"
                        if notifier:
                            notifier.send(f"⛔ <b>Start Rejected</b>: Order readiness check failed ({reason}).")
                        return

            self.telegram_remote_start.emit()
            if notifier:
                notifier.send("✅ <b>Bot started</b> (remote).")
        elif cmd == "stop":
            self.telegram_remote_stop.emit()
            if notifier:
                notifier.send("🛑 <b>Bot stopped</b> (remote).")
        elif cmd == "status":
            self.telegram_remote_status.emit()

    def _on_telegram_status_reply(self, text: str):
        """Send status text back to Telegram (e.g. after /status)."""
        if getattr(self.worker, "strategy", None) and getattr(self.worker.strategy, "notifier", None):
            self.worker.strategy.notifier.send(text)

    def _sync_control_state(self, data: dict):
        recovery = data.get("recovery_decision") or {}
        recovery_state = recovery.get("state")
        if recovery_state and recovery_state != "clean_idle":
            ui_state = "RECOVERY_REQUIRED" if recovery_state == "recovery_required" else "RECOVERY_CHECK_FAILED"
            self.control_panel.set_strategy_state(ui_state, trading_running=False)
            self.control_panel.set_arm_state(False, 0.0)
            return
        self.control_panel.set_strategy_state(
            data.get("state", "IDLE"),
            trading_running=getattr(self.worker, "_running", False),
        )
        if (
            data.get("state") == "HOLDING"
            and data.get("execution_mode") == "auto_cycle"
            and getattr(self.worker, "_running", False)
        ):
            self.control_panel.btn_arm_exit.setEnabled(False)
            self.control_panel.btn_apply_exit.setEnabled(False)
        self.control_panel.set_arm_state(
            bool(data.get("manual_exit_armed")),
            float(data.get("manual_exit_spread_threshold") or 0.0),
        )

    def _init_worker(self):
        """Initialize strategy when QThread starts, then auto-start display."""
        ok = self.worker.init_strategy()
        self.control_panel.set_connected(ok)
        if ok:
            recovery_decision = getattr(self.worker.strategy, "startup_recovery_decision", None)
            recovery_state = getattr(recovery_decision, "state", None)
            if recovery_state and recovery_state != "clean_idle":
                ui_state = "RECOVERY_REQUIRED" if recovery_state == "recovery_required" else "RECOVERY_CHECK_FAILED"
                self.control_panel.set_strategy_state(ui_state, trading_running=False)
                self.statusBar().showMessage(f"Startup recovery state: {recovery_state}")
            else:
                strategy_state = getattr(getattr(self.worker.strategy, "state", None), "name", "IDLE")
                if strategy_state == "HOLDING":
                    self.control_panel.set_strategy_state("HOLDING", trading_running=False)
                    self.statusBar().showMessage("Holding cycle recovered — auto trading is off")
            self.worker.start_display()
            notifier = getattr(self.worker.strategy, "notifier", None)
            if notifier and getattr(notifier, "start_command_listener", None):
                notifier.start_command_listener(self._on_telegram_command)
            strategy_state = getattr(getattr(self.worker.strategy, "state", None), "name", "IDLE")
            if not (recovery_state and recovery_state != "clean_idle") and strategy_state != "HOLDING":
                self.statusBar().showMessage("✅ Live feed active — press Start Bot to begin trading")
        else:
            self.statusBar().showMessage("❌ Initialization failed — check config")

    def _on_log(self, msg: str):
        self.log_panel.append(msg)
        self.statusBar().showMessage(msg)

    def _on_error(self, msg: str):
        self.log_panel.append(f"<span style='color:{Colors.RED}'>❌ {msg}</span>")
        self.statusBar().showMessage(f"Error: {msg}")

    def _on_coin_switched(self, coin: str):
        """Coin switched — update window title and status bar."""
        self.setWindowTitle(f"Delta Neutral Bot   [{coin}]")
        self.statusBar().showMessage(f"✅ Switched to {coin} — live feed active")

    # ──────────────────────────────────────────────
    # Global Style
    # ──────────────────────────────────────────────
    def _apply_global_style(self):
        self.setStyleSheet(f"""
            QMainWindow, QWidget {{
                background: {Colors.BG_MAIN};
                color: {Colors.TEXT_PRIMARY};
                font-family: 'Segoe UI', 'Apple SD Gothic Neo', sans-serif;
            }}
            QSplitter::handle {{
                background: {Colors.BORDER};
                width: 2px;
            }}
            QScrollBar:vertical {{
                background: {Colors.BG_CARD};
                width: 6px;
                border-radius: 3px;
            }}
            QScrollBar::handle:vertical {{
                background: {Colors.BORDER};
                border-radius: 3px;
            }}
        """)

    def closeEvent(self, event):
        """Clean up bot when window closes"""
        if self.worker._running:
            reply = QMessageBox.question(
                self, "Confirm Exit",
                "Bot is running. Are you sure you want to quit?\n(Open positions must be closed manually)",
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
            )
            if reply != QMessageBox.StandardButton.Yes:
                event.ignore()
                return

        self.worker.stop_bot()
        self.worker.stop_display()
        notifier = getattr(self.worker, "strategy", None) and getattr(self.worker.strategy, "notifier", None)
        if notifier and getattr(notifier, "stop_command_listener", None):
            notifier.stop_command_listener()
        self.thread.quit()
        self.thread.wait(3000)
        event.accept()


# ══════════════════════════════════════════════════════════════
# Entry point
# ══════════════════════════════════════════════════════════════
def main():
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[logging.FileHandler(os.getenv("BOT_LOG_PATH", "bot.log")), logging.StreamHandler()]
    )

    # Suppress verbose internal logs from pysdk and HTTP layer
    for noisy_logger in [
        "pysdk",
        "pysdk.grvt_ccxt",
        "pysdk.grvt_ccxt_env",
        "pysdk.grvt_raw_sync",
        "pysdk.grvt_raw_types",
        "urllib3",
        "urllib3.connectionpool",
        "requests",
    ]:
        logging.getLogger(noisy_logger).setLevel(logging.WARNING)

    app = QApplication(sys.argv)
    app.setApplicationName("Delta Neutral Bot")

    # High-DPI support
    # app.setAttribute(Qt.ApplicationAttribute.AA_UseHighDpiPixmaps, True)

    window = MainWindow()
    window.show()

    sys.exit(app.exec())


if __name__ == "__main__":
    main()
