"""
NADO Protocol Connector (v2) - Redis IPC Version (0415 Legacy Logic)
====================================================================
이 커넥터는 메인 봇 프로세스에서 실행되며, 0415 버전의 오더북 처리 엔진을 상속한
nado_worker.py로부터 정제된 데이터를 Redis로 수신하여 UI와 전략에 전달합니다.
"""

from __future__ import annotations

import json
import asyncio
import logging
import time
import os
import uuid
import threading
from typing import Dict, List, Optional, Callable
import redis.asyncio as aioredis
import timescale_orders

logger = logging.getLogger(__name__)

# Redis 설정
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
# Redis 채널 기본 이름 (__init__에서 testnet 여부에 따라 접두어 추가됨)
BASE_COMMAND_CHANNEL = "nado.commands"
BASE_EVENT_CHANNEL = "nado.events"
BASE_HEARTBEAT_CHANNEL = "nado.heartbeat"
BASE_QUOTES_CHANNEL = "nado.quotes"


class NadoConnector:
    def __init__(
        self,
        testnet: Optional[bool] = None,
        private_key: Optional[str] = None,
        subaccount_name: str = "default",
    ):
        env_testnet = os.getenv("NADO_TESTNET", "false").lower()
        self.testnet = env_testnet in ("true", "1", "yes") if testnet is None else testnet
        self.private_key = private_key or os.getenv("NADO_PRIVATE_KEY", "")
        self.subaccount_name = subaccount_name

        self._bbo_by_symbol: Dict[str, Dict] = {}
        self._depth_by_symbol: Dict[str, Dict] = {}
        self._subscribed_symbols: List[str] = []
        self._ob_callbacks: Dict[str, Callable] = {}
        self._depth_callbacks: Dict[str, Callable] = {}
        self._fill_callback: Optional[Callable] = None

        self._quotes_redis = None
        self._events_redis = None
        self._command_redis_by_loop: Dict[asyncio.AbstractEventLoop, aioredis.Redis] = {}
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_running = False
        self._pending_requests: Dict[str, asyncio.Future] = {}
        self._pending_request_cmds: Dict[str, str] = {}
        self._pending_requests_lock = threading.Lock()
        self._events_listener_ready = threading.Event()
        self._order_meta_by_digest: Dict[str, Dict] = {}
        self._exec_quality_logged: set[tuple[str, str]] = set()

        # 환경별 Redis 채널 분리 (치명적 사고 방지)
        prefix = "testnet." if self.testnet else "mainnet."
        self.COMMAND_CHANNEL = prefix + BASE_COMMAND_CHANNEL
        self.EVENT_CHANNEL = prefix + BASE_EVENT_CHANNEL
        self.HEARTBEAT_CHANNEL = prefix + BASE_HEARTBEAT_CHANNEL
        self.QUOTES_CHANNEL = prefix + BASE_QUOTES_CHANNEL

        logger.info(f"NadoConnector (Redis IPC) initialized (testnet={self.testnet})")

    @staticmethod
    def _from_x18(value) -> Optional[float]:
        if value is None:
            return None
        try:
            num = float(value)
        except (TypeError, ValueError):
            return None
        if abs(num) > 1_000_000_000_000:
            num /= 1e18
        return num

    @staticmethod
    def _pid_to_symbol(product_id: Optional[int]) -> Optional[str]:
        mapping = {2: "BTC", 4: "ETH", 8: "SOL", 16: "HYPE"}
        try:
            pid = int(product_id) if product_id is not None else None
        except (TypeError, ValueError):
            return None
        return mapping.get(pid)

    @staticmethod
    def _safe_float(value) -> Optional[float]:
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def _log_execution_quality(self, event: Dict, meta: Optional[Dict], source: str) -> None:
        """Log NADO execution quality versus decision-time BBO."""
        order_id = event.get("order_id")
        if not order_id:
            return
        dedupe_key = (str(order_id), source)
        if dedupe_key in self._exec_quality_logged:
            return

        merged = {**(meta or {}), **event}
        fill_price = self._safe_float(merged.get("price"))
        qty = self._safe_float(merged.get("qty") or merged.get("filled_qty") or merged.get("amount"))
        side = (merged.get("side") or "").lower()
        bbo_bid = self._safe_float(merged.get("bbo_bid"))
        bbo_ask = self._safe_float(merged.get("bbo_ask"))
        protect_price = self._safe_float(merged.get("protect_price") or merged.get("order_price") or merged.get("price"))
        bbo_age = self._safe_float(merged.get("bbo_age"))
        fee = self._safe_float(merged.get("fee"))
        cycle_id = merged.get("cycle_id")
        coin = merged.get("coin") or merged.get("symbol")

        if fill_price is None or side not in ("buy", "sell"):
            return

        ref_label = "ask" if side == "buy" else "bid"
        ref_price = bbo_ask if side == "buy" else bbo_bid
        slippage_pct = None
        if ref_price and ref_price > 0:
            # Negative means adverse execution for both buy and sell.
            slippage_pct = (ref_price - fill_price) / ref_price if side == "buy" else (fill_price - ref_price) / ref_price

        self._exec_quality_logged.add(dedupe_key)
        logger.info(
            "NADO EXEC %s %s qty=%s source=%s bbo=%s/%s protect=%s fill=%s "
            "slippage_vs_%s=%s bbo_age_ms=%s fee=%s cycle_id=%s order_id=%s",
            coin,
            side,
            qty,
            source,
            bbo_bid,
            bbo_ask,
            protect_price,
            fill_price,
            ref_label,
            f"{slippage_pct:.4%}" if slippage_pct is not None else "n/a",
            f"{bbo_age * 1000:.0f}" if bbo_age is not None else "n/a",
            fee,
            cycle_id,
            str(order_id)[:12],
        )

    async def _backfill_external_order(self, event: Dict):
        digest = event.get("order_id")
        if not digest:
            return
        try:
            response = None
            for attempt in range(2):
                if attempt:
                    await asyncio.sleep(1.0)
                response = await self._send_command(
                    "get_order_by_digest",
                    {
                        "order_id": digest,
                        "product_id": event.get("raw", {}).get("product_id"),
                    },
                    timeout=5.0,
                )
                if response.get("status") == "success":
                    break
            if not response or response.get("status") != "success":
                logger.debug("NADO order backfill unavailable for %s: %s", digest, response)
                return

            order = response.get("order") or {}
            product_id = order.get("product_id") or event.get("raw", {}).get("product_id")
            raw_amount = order.get("amount")
            if raw_amount is None:
                raw_amount = event.get("raw", {}).get("amount")
            qty = self._from_x18(raw_amount)
            side = order.get("side") or event.get("side")
            if side is None and order.get("amount") is not None:
                try:
                    signed_amount = float(order.get("amount"))
                    if signed_amount > 0:
                        side = "buy"
                    elif signed_amount < 0:
                        side = "sell"
                except (TypeError, ValueError):
                    pass
            if qty is not None:
                qty = abs(qty)
            order_price = self._from_x18(order.get("price_x18")) or event.get("order_price")
            order_type = order.get("order_type") or event.get("order_type")
            if order_type is None and (event.get("status") in ("placed", "cancelled") or order_price is not None):
                order_type = "limit"

            raw_submission = {
                "digest": order.get("digest", digest),
                "product_id": product_id,
                "price_x18": order.get("price_x18"),
                "amount": raw_amount,
                "timestamp": order.get("timestamp"),
                "submission_idx": order.get("submission_idx"),
                "nonce": order.get("nonce"),
                "raw_repr": order.get("raw_repr"),
            }

            await timescale_orders.upsert_order(
                exc="NADO",
                coin=event.get("coin") or self._pid_to_symbol(product_id),
                side=side,
                order_type=order_type,
                qty=qty,
                order_price=order_price,
                status=event.get("status") or "unknown",
                order_id=digest,
                client_order_id=event.get("client_order_id"),
                source="external",
                is_recovered=True,
                raw_data=raw_submission,
                submitted_at=order.get("timestamp"),
                ingest_source="rest_backfill",
            )
        except Exception:
            logger.exception("NADO external order backfill failed for %s", digest)

    async def recover_open_orders_to_db(
        self,
        ingest_source: str = "startup_recovery",
        per_product_timeout: float = 3.0,
    ) -> int:
        """Backfill currently open NADO orders into TimescaleDB."""
        response = None
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(1.0)
            response = await self._send_command(
                "recover_open_orders",
                {"per_product_timeout": per_product_timeout},
                timeout=90.0,
            )
            if response and response.get("status") != "error":
                break
            if response and response.get("reason") != "events_listener_not_ready":
                break
        if not response or response.get("status") != "success":
            logger.warning("NADO open-order recovery unavailable: %s", response)
            return 0

        recovered = 0
        for order in response.get("orders") or []:
            digest = order.get("digest")
            if not digest:
                continue
            product_id = order.get("product_id")
            raw_amount = order.get("amount")
            qty = self._from_x18(raw_amount)
            side = order.get("side")
            if side is None and raw_amount is not None:
                try:
                    signed_amount = float(raw_amount)
                    if signed_amount > 0:
                        side = "buy"
                    elif signed_amount < 0:
                        side = "sell"
                except (TypeError, ValueError):
                    pass
            if qty is not None:
                qty = abs(qty)

            row_id = await timescale_orders.upsert_order(
                exc="NADO",
                coin=order.get("coin") or self._pid_to_symbol(product_id),
                side=side,
                order_type=order.get("order_type") or "limit",
                qty=qty,
                order_price=self._from_x18(order.get("price_x18")),
                status=order.get("status") or "submitted",
                order_id=digest,
                source="external",
                is_recovered=True,
                raw_data=order,
                submitted_at=order.get("timestamp"),
                ingest_source=ingest_source,
            )
            if row_id is None:
                logger.warning(
                    "NADO open-order recovery upsert returned no row digest=%s coin=%s price=%s qty=%s",
                    str(digest)[:16],
                    order.get("coin") or self._pid_to_symbol(product_id),
                    self._from_x18(order.get("price_x18")),
                    qty,
                )
                continue
            logger.info(
                "NADO open-order recovery upsert row=%s digest=%s coin=%s price=%s qty=%s",
                row_id,
                str(digest)[:16],
                order.get("coin") or self._pid_to_symbol(product_id),
                self._from_x18(order.get("price_x18")),
                qty,
            )
            recovered += 1

        if recovered:
            logger.info("NADO recovered %s open order(s) into DB", recovered)
        return recovered

    def set_fill_callback(self, callback: Callable):
        self._fill_callback = callback
        logger.info("NADO fill callback registered via IPC.")

    def _ensure_background_listeners(self):
        if not self._ws_loop:
            return
        if not hasattr(self, "_quotes_listener_task") or self._quotes_listener_task.done():
            self._quotes_listener_task = self._ws_loop.create_task(self._redis_quotes_subscriber())
        if not hasattr(self, "_events_listener_task") or self._events_listener_task.done():
            self._events_listener_ready.clear()
            self._events_listener_task = self._ws_loop.create_task(self._redis_events_listener())

    def _ensure_background_listeners_threadsafe(self):
        loop = self._ws_loop
        if loop is None or not loop.is_running():
            logger.warning("NADO ws_loop not available for listener ensure")
            return
        try:
            current_loop = asyncio.get_running_loop()
        except RuntimeError:
            current_loop = None
        if current_loop is loop:
            self._ensure_background_listeners()
        else:
            loop.call_soon_threadsafe(self._ensure_background_listeners)

    async def _wait_for_events_listener_ready(self, timeout: float = 10.0) -> bool:
        if self._events_listener_ready.is_set():
            return True
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._events_listener_ready.wait, timeout)

    def get_best_prices(self, symbol: Optional[str] = None) -> Dict:
        """Redis에서 받은 BBO 캐시 (심볼: BTC, HYPE …). UI 보강용."""
        if symbol:
            return dict(self._bbo_by_symbol.get(symbol.upper(), {}))
        return dict(self._bbo_by_symbol)

    def subscribe_orderbook(self, symbol: str, callback: Callable, depth_callback: Optional[Callable] = None):
        self._ob_callbacks[symbol] = callback
        if depth_callback:
            self._depth_callbacks[symbol] = depth_callback
        if symbol not in self._subscribed_symbols:
            self._subscribed_symbols.append(symbol)
        logger.info(f"NADO IPC subscription added: {symbol}")

    def start_ws(self):
        if self._ws_running:
            return
        self._ws_running = True

        print(f"DEBUG: NADO start_ws called. Loop assigned: {self._ws_loop is not None}")

        if not self._ws_loop:
            try:
                self._ws_loop = asyncio.get_running_loop()
            except RuntimeError:
                self._ws_loop = asyncio.get_event_loop()

        # 루프가 실행 중인지 확인 후 작업 등록
        if self._ws_loop.is_running():
            print("DEBUG: NADO scheduling task via call_soon_threadsafe")
            self._ws_loop.call_soon_threadsafe(
                self._ensure_background_listeners
            )
        else:
            print("DEBUG: NADO scheduling background listeners via create_task (loop not running yet)")
            self._ensure_background_listeners()

    async def _redis_quotes_subscriber(self):
        logger.info("NADO _redis_quotes_subscriber: Task started")
        try:
            if not self._quotes_redis:
                logger.info(f"NADO connecting to Redis: {REDIS_URL}")
                self._quotes_redis = aioredis.from_url(REDIS_URL, decode_responses=True)

            pubsub = self._quotes_redis.pubsub()
            logger.info(f"NADO subscribing to channel: {self.QUOTES_CHANNEL}")
            await pubsub.subscribe(self.QUOTES_CHANNEL)
            logger.info(f"NADO successfully subscribed to {self.QUOTES_CHANNEL}")

            async for msg in pubsub.listen():
                if not self._ws_running:
                    logger.info("NADO listener: ws_running is False, stopping")
                    break
                if msg["type"] != "message":
                    continue

                try:
                    raw_data = msg.get("data")
                    if not raw_data:
                        continue
                    data = json.loads(raw_data)

                    symbol = data.get("symbol")
                    if not symbol:
                        continue

                    symbol = symbol.upper()
                    if symbol not in self._subscribed_symbols:
                        continue

                    msg_type = data.get("type", "bbo")
                    recv_ts = time.time()
                    current_ts = data.get("ts") or recv_ts

                    if msg_type == "bbo":
                        bid, ask = data.get("bid"), data.get("ask")
                        if bid is not None and ask is not None:
                            # logger.info(f"NADO BBO Recv: {symbol} {bid}/{ask}")
                            bbo = {"bid": float(bid), "ask": float(ask), "ts": current_ts, "ex_ts": current_ts, "recv_ts": recv_ts}
                            self._bbo_by_symbol[symbol] = bbo
                            if symbol in self._ob_callbacks:
                                self._ob_callbacks[symbol](bbo)

                    elif msg_type == "depth":
                        # Worker may send one-sided updates; merge with cache (like GRVT partial book).
                        prev = self._depth_by_symbol.get(symbol, {})
                        if "bids" in data:
                            new_bids = data.get("bids") or []
                        else:
                            new_bids = list(prev.get("bids") or [])
                        if "asks" in data:
                            new_asks = data.get("asks") or []
                        else:
                            new_asks = list(prev.get("asks") or [])
                        if not new_bids and not new_asks:
                            continue
                        depth = {"bids": new_bids, "asks": new_asks, "ts": current_ts, "recv_ts": recv_ts}
                        self._depth_by_symbol[symbol] = depth
                        if symbol in self._depth_callbacks:
                            self._depth_callbacks[symbol](depth)
                        # 전략/UI는 subscribe_orderbook의 BBO 콜백만 갱신했음 — depth만 올 때 호가가 멈춤
                        if new_bids and new_asks:
                            bb = float(new_bids[0][0])
                            ba = float(new_asks[0][0])
                            bbo = {"bid": bb, "ask": ba, "ts": current_ts, "ex_ts": current_ts, "recv_ts": recv_ts}
                            self._bbo_by_symbol[symbol] = bbo
                            if symbol in self._ob_callbacks:
                                self._ob_callbacks[symbol](bbo)

                except Exception as e:
                    logger.error(f"NADO IPC parse error: {e}")
        except Exception as e:
            logger.error(f"NADO Quotes Listener Critical Error: {e}", exc_info=True)
        finally:
            logger.info("NADO _redis_quotes_subscriber: Task exiting")
            self._ws_running = False

    async def _send_command(
        self,
        cmd_type: str,
        params: Dict,
        timeout: float = 15.0,
        listener_ready_timeout: float = 10.0,
    ) -> Dict:
        response_loop = asyncio.get_running_loop()
        command_redis = self._command_redis_by_loop.get(response_loop)
        if command_redis is None:
            command_redis = aioredis.from_url(REDIS_URL, decode_responses=True)
            self._command_redis_by_loop[response_loop] = command_redis
        self._ensure_background_listeners_threadsafe()
        listener_ready = await self._wait_for_events_listener_ready(timeout=listener_ready_timeout)
        if not listener_ready:
            logger.warning("NADO events listener not ready; skip command publish cmd=%s", cmd_type)
            return {"status": "error", "reason": "events_listener_not_ready"}

        correlation_id = str(uuid.uuid4())
        future = response_loop.create_future()
        with self._pending_requests_lock:
            self._pending_requests[correlation_id] = future
            self._pending_request_cmds[correlation_id] = cmd_type

        command_payload = dict(params)
        command_payload.update({"type": cmd_type, "correlation_id": correlation_id})
        await command_redis.publish(self.COMMAND_CHANNEL, json.dumps(command_payload))

        try:
            response = await asyncio.wait_for(future, timeout=timeout)
            if cmd_type == "recover_open_orders":
                logger.info(
                    "NADO command response received cmd=%s corr=%s status=%s count=%s mode=%s elapsed_ms=%s",
                    cmd_type,
                    correlation_id[:8],
                    response.get("status"),
                    response.get("count"),
                    response.get("mode"),
                    response.get("elapsed_ms"),
                )
            return response
        except asyncio.TimeoutError:
            with self._pending_requests_lock:
                self._pending_requests.pop(correlation_id, None)
                self._pending_request_cmds.pop(correlation_id, None)
                pending_count = len(self._pending_requests)
            listener_state = "missing"
            listener_task = getattr(self, "_events_listener_task", None)
            if listener_task is not None:
                try:
                    listener_state = "done" if listener_task.done() else "alive"
                except Exception:
                    listener_state = "unknown"
            logger.warning(
                "NADO command timeout cmd=%s corr=%s pending=%s events_listener=%s",
                cmd_type,
                correlation_id[:8],
                pending_count,
                listener_state,
            )
            return {"status": "error", "reason": "timeout"}

    async def _redis_events_listener(self):
        pubsub = None
        try:
            if not self._events_redis:
                self._events_redis = aioredis.from_url(REDIS_URL, decode_responses=True)
            pubsub = self._events_redis.pubsub()
            await pubsub.subscribe(self.EVENT_CHANNEL)
            self._events_listener_ready.set()
            logger.info("NADO events listener subscribed to %s", self.EVENT_CHANNEL)
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg:
                    try:
                        data = json.loads(msg["data"])
                        cid = data.get("correlation_id")

                        # 1. 커맨드 응답(Future) 처리
                        future = None
                        cmd_type = None
                        if cid:
                            with self._pending_requests_lock:
                                future = self._pending_requests.pop(cid, None)
                                cmd_type = self._pending_request_cmds.pop(cid, None)
                        if future is not None and not future.done():
                            future.get_loop().call_soon_threadsafe(future.set_result, data)
                            if cmd_type == "recover_open_orders":
                                logger.info(
                                    "NADO command response matched cmd=%s corr=%s status=%s count=%s mode=%s",
                                    cmd_type,
                                    str(cid)[:8],
                                    data.get("status"),
                                    data.get("count"),
                                    data.get("mode"),
                                )

                        # 2. 실시간 주문 체결/상태 업데이트 처리
                        if data.get("type") == "order_update":
                            digest = data.get("order_id")
                            meta = self._order_meta_by_digest.get(digest) if digest else None
                            if meta:
                                data = {**data}
                                data["client_order_id"] = data.get("client_order_id") or meta.get("client_order_id")
                                data["correlation_id"] = data.get("correlation_id") or meta.get("client_order_id")
                                data["side"] = data.get("side") or meta.get("side")
                                data["order_type"] = data.get("order_type") or meta.get("order_type")
                                data["order_price"] = data.get("order_price") or meta.get("price")
                                data["protect_price"] = data.get("protect_price") or meta.get("protect_price")
                                data["bbo_bid"] = data.get("bbo_bid") or meta.get("bbo_bid")
                                data["bbo_ask"] = data.get("bbo_ask") or meta.get("bbo_ask")
                                data["bbo_age"] = data.get("bbo_age") or meta.get("bbo_age")
                                data["slippage_limit"] = data.get("slippage_limit") or meta.get("slippage_limit")
                                data["coin"] = data.get("coin") or meta.get("symbol")
                                data["cycle_id"] = data.get("cycle_id") or meta.get("cycle_id")

                            # timescale_orders 정책에 따라 DB 상태 업데이트 (filled 등)
                            if data.get("status") in ("filled", "partial") and data.get("price") is not None:
                                self._log_execution_quality(data, meta, source="ws")
                            data["ingest_source"] = data.get("ingest_source") or (
                                "ws_fill" if data.get("status") in ("filled", "partial") else "ws_order"
                            )
                            asyncio.create_task(timescale_orders.process_order_event(data))
                            if (
                                data.get("order_id")
                                and not data.get("client_order_id")
                                and data.get("status") not in {"cancelled", "canceled", "expired", "failed", "rejected"}
                            ):
                                asyncio.create_task(self._backfill_external_order(data))

                    except Exception as e:
                        logger.debug(f"NADO Event processing error: {e}")
                await asyncio.sleep(0.01)
        except Exception as e:
            logger.error("NADO Events Listener Critical Error: %s", e, exc_info=True)
        finally:
            self._events_listener_ready.clear()
            if pubsub is not None:
                try:
                    await pubsub.unsubscribe(self.EVENT_CHANNEL)
                except Exception:
                    pass
            logger.info("NADO _redis_events_listener: Task exiting")

    # --- Public Interface ---
    def get_orderbook_depth(self, symbol: Optional[str] = None) -> Dict:
        if symbol:
            return self._depth_by_symbol.get(symbol, {"bids": [], "asks": []})
        return self._depth_by_symbol

    async def get_balance(self) -> Dict[str, float]:
        res = await self._send_command("get_balance", {})
        if res.get("status") == "success":
            return {
                "available": res.get("available", 0.0),
                "total": res.get("total", 0.0),
                "USDC": res.get("available", 0.0),
            }
        return {"available": 0.0, "total": 0.0, "USDC": 0.0}

    def get_balance_sync(self) -> Dict[str, float]:
        if not self._ws_loop or not self._ws_loop.is_running():
            return {"available": 0.0, "total": 0.0, "USDC": 0.0}

        # 데드락 방지: 현재 스레드가 이벤트 루프 스레드인 경우 직접 실행 금지
        try:
            import threading

            current_thread = threading.current_thread()
            if hasattr(self._ws_loop, "_thread_id") and current_thread.ident == self._ws_loop._thread_id:
                logger.error("NADO get_balance_sync called from within the loop thread - deadlock avoided")
                return {"available": 0.0, "total": 0.0, "USDC": 0.0}

            future = asyncio.run_coroutine_threadsafe(self.get_balance(), self._ws_loop)
            return future.result(timeout=10)
        except Exception as e:
            logger.error(f"NADO get_balance_sync error: {e}")
            return {"available": 0.0, "total": 0.0, "USDC": 0.0}

    async def get_positions(self) -> List[Dict]:
        res = await self._send_command("get_positions", {})
        positions = res.get("positions", [])
        for pos in positions or []:
            if not pos.get("symbol") and not pos.get("coin"):
                symbol = self._pid_to_symbol(pos.get("product_id"))
                if symbol:
                    pos["symbol"] = symbol
                    pos["coin"] = symbol
        return positions

    def get_positions_sync(self) -> List[Dict]:
        if not self._ws_loop or not self._ws_loop.is_running():
            return []
        try:
            future = asyncio.run_coroutine_threadsafe(self.get_positions(), self._ws_loop)
            return future.result(timeout=10)
        except Exception:
            return []

    async def get_bbo_status(
        self,
        symbol: str,
        max_age_seconds: float = 2.0,
        timeout: float = 0.2,
    ) -> Dict:
        return await self._send_command(
            "get_bbo_status",
            {
                "symbol": symbol,
                "max_age_seconds": max_age_seconds,
            },
            timeout=timeout,
            listener_ready_timeout=timeout,
        )

    def get_bbo_status_sync(
        self,
        symbol: str,
        max_age_seconds: float = 2.0,
        timeout: float = 0.2,
    ) -> Dict:
        if not self._ws_loop or not self._ws_loop.is_running():
            return {"status": "error", "reason": "nado_ws_loop_not_running", "fresh": False}
        try:
            future = asyncio.run_coroutine_threadsafe(
                self.get_bbo_status(symbol, max_age_seconds=max_age_seconds, timeout=timeout),
                self._ws_loop,
            )
            return future.result(timeout=timeout + 0.1)
        except Exception as e:
            return {"status": "error", "reason": f"nado_bbo_status_timeout_or_error: {e}", "fresh": False}

    async def place_market_order(self, symbol: str, side: str, qty: float, cycle_id: Optional[int] = None) -> Dict:
        """전략 엔진에서 호출하는 시장가 주문 wrapper.
        내부적으로 place_order(symbol, side, amount, price=0, order_type='market')를 사용한다."""
        return await self.place_order(symbol, side, qty, 0, "market", cycle_id=cycle_id)

    async def place_order(self, symbol: str, side: str, amount: float, price: float, order_type: str = "market", cycle_id: Optional[int] = None) -> Dict:

        client_order_id = str(uuid.uuid4())

        raw_request = {
            "symbol": symbol,
            "side": side,
            "amount": amount,
            "price": price,
            "order_type": order_type,
            "client_order_id": client_order_id,
        }

        try:
            # 1. 주문 최우선 전송 (Redis IPC)
            response = await self._send_command("place_order", raw_request)

            # 2. DB 작업은 완전 비동기 (Fire-and-Forget Upsert)
            order_id = response.get("order_id")
            status = "failed" if response.get("status") == "error" else "submitted"
            raw_sub = response.get("raw_submission") or response
            submitted_price = price
            if isinstance(raw_sub, dict):
                submitted_price = raw_sub.get("price", submitted_price)
            if order_id:
                self._order_meta_by_digest[order_id] = {
                    "client_order_id": client_order_id,
                    "symbol": symbol,
                    "side": side,
                    "amount": amount,
                    "price": submitted_price,
                    "protect_price": raw_sub.get("protect_price") if isinstance(raw_sub, dict) else submitted_price,
                    "bbo_bid": raw_sub.get("bbo_bid") if isinstance(raw_sub, dict) else None,
                    "bbo_ask": raw_sub.get("bbo_ask") if isinstance(raw_sub, dict) else None,
                    "bbo_age": raw_sub.get("bbo_age") if isinstance(raw_sub, dict) else None,
                    "slippage_limit": raw_sub.get("slippage_limit") if isinstance(raw_sub, dict) else None,
                    "order_type": order_type,
                    "cycle_id": cycle_id,
                }

            asyncio.create_task(
                timescale_orders.upsert_order(
                    exc="NADO",
                    coin=symbol,
                    side=side,
                    order_type=order_type,
                    qty=amount,
                    order_price=submitted_price,
                    status=status,
                    order_id=order_id,
                    client_order_id=client_order_id,
                    cycle_id=cycle_id,
                    raw_data=raw_sub,
                    submitted_at=(raw_sub.get("timestamp") if isinstance(raw_sub, dict) else None),
                    ingest_source="submit_api",
                )
            )
            # 이슈 B-2: NADO 체결가 REST backfill (WS 이벤트 누락 대비)
            if order_id and status == "submitted":
                asyncio.create_task(
                    self._backfill_fill_after_delay(order_id, symbol, cycle_id, delay=8.0)
                )

            return response

        except Exception as e:
            logger.error(f"NADO place_order error: {e}")
            asyncio.create_task(
                timescale_orders.upsert_order(
                    exc="NADO",
                    coin=symbol,
                    side=side,
                    order_type=order_type,
                    qty=amount,
                    order_price=price if order_type != "market" else 0,
                    status="failed",
                    order_id=None,
                    client_order_id=client_order_id,
                    ingest_source="submit_api",
                    cycle_id=cycle_id,
                    raw_data=raw_request,
                )
            )
            return {"status": "error", "reason": str(e)}

    async def _backfill_fill_after_delay(self, order_id: str, coin: str, cycle_id: Optional[int], delay: float = 8.0):
        """주문 제출 후 delay초 뒤 REST로 fill 정보를 조회하여 DB backfill."""
        await asyncio.sleep(delay)
        try:
            result = await self._send_command("get_order_by_digest", {
                "order_id": order_id,
            })
            if result and result.get("status") == "success":
                order = result.get("order") or {}
                # get_order_by_digest 응답에서 fill_price가 있으면 업데이트 이벤트 발생
                if order.get("status") in ("filled", "cancelled") and order.get("fill_price") is not None:
                    event = {
                        "type": "order_update",
                        "exchange": "NADO",
                        "coin": coin,
                        "order_id": order_id,
                        "status": order.get("status"),
                        "price": order.get("fill_price"),
                        "qty": order.get("filled_qty"),
                        "raw": {**order, "backfill": True},
                        "source": "backfill",
                    }
                    
                    # _redis_events_listener 와 동일하게 meta 병합
                    meta = self._order_meta_by_digest.get(order_id)
                    if meta:
                        event["client_order_id"] = event.get("client_order_id") or meta.get("client_order_id")
                        event["correlation_id"] = event.get("correlation_id") or meta.get("client_order_id")
                        event["side"] = event.get("side") or meta.get("side")
                        event["order_type"] = event.get("order_type") or meta.get("order_type")
                        event["order_price"] = event.get("order_price") or meta.get("price")
                        event["protect_price"] = event.get("protect_price") or meta.get("protect_price")
                        event["bbo_bid"] = event.get("bbo_bid") or meta.get("bbo_bid")
                        event["bbo_ask"] = event.get("bbo_ask") or meta.get("bbo_ask")
                        event["bbo_age"] = event.get("bbo_age") or meta.get("bbo_age")
                        event["slippage_limit"] = event.get("slippage_limit") or meta.get("slippage_limit")
                        event["cycle_id"] = event.get("cycle_id") or meta.get("cycle_id")
                        
                    self._log_execution_quality(event, meta, source="backfill")
                    event["ingest_source"] = "rest_backfill"
                    asyncio.create_task(timescale_orders.process_order_event(event))
                    logger.info(f"NADO backfill OK: {coin} {order_id[:12]} status={order.get('status')} fill_price={order.get('fill_price')}")
                    return
                    
            logger.warning(f"NADO backfill: no filled result for {order_id[:12]}")
        except Exception as e:
            logger.error(f"NADO backfill failed: {e}")

    def get_market_price(self, symbol: str) -> float:
        bbo = self.get_best_prices(symbol)
        if bbo.get("bid") and bbo.get("ask"):
            return (bbo["bid"] + bbo["ask"]) / 2
        return 0.0

    def stop_ws(self):
        self._ws_running = False

    def stop_orderbook(self):
        self.stop_ws()
