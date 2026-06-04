"""
Pacifica exchange connector
Supports real-time quotes via WebSocket
"""

import json
import os
import time
import asyncio
import logging
import threading
import requests
import uuid
import websockets
from typing import Dict, Optional, List, Callable
from solders.keypair import Keypair

from utils import sign_message, sign_order
import timescale_orders

logger = logging.getLogger(__name__)


class PacificaConnector:
    """Pacifica exchange connection and trading management"""

    WS_URL_PROD    = "wss://ws.pacifica.fi/ws"
    WS_URL_TESTNET = "wss://test-ws.pacifica.fi/ws"

    def __init__(self, main_private_key: str, agent_private_key: str, testnet: bool = False):
        self.main_keypair  = Keypair.from_base58_string(main_private_key)
        self.agent_keypair = Keypair.from_base58_string(agent_private_key)
        self.public_key    = str(self.main_keypair.pubkey())

        self.base_url = (
            "https://test-api.pacifica.fi/api/v1" if testnet
            else "https://api.pacifica.fi/api/v1"
        ).rstrip('/')

        # WebSocket state
        self._ws_url = self.WS_URL_TESTNET if testnet else self.WS_URL_PROD
        self._orderbook: Dict = {}
        self._orderbook_depth: Dict = {}  # 마지막 depth
        self._depth_by_symbol:  Dict = {}  # 심볼별 depth 캐시
        self._bbo_by_symbol:    Dict = {}  # 심볼별 BBO 캐시
        self._ob_callbacks:    Dict[str, Callable] = {}
        self._depth_callbacks: Dict[str, Callable] = {}
        self._ob_callback:     Optional[Callable] = None
        self._depth_callback:  Optional[Callable] = None
        self._subscribed_symbols: list = []
        self._last_trades: list = []        # account_trades WS 캐시 (최근 100건)
        self._last_order_updates: list = []  # account_order_updates WS 캐시 (최근 100건)
        self._fill_callback: Optional[Callable] = None  # 실시간 체결 알림 콜백
        self._ws_thread: Optional[threading.Thread] = None
        self._ws_running = False
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        self._last_ws_msg_ts: float = 0.0
        self._order_meta_by_id: Dict[str, Dict] = {}      # order_id → meta
        self._order_meta_by_client: Dict[str, Dict] = {}   # client_order_id → meta
        self._ws_field_logged: bool = False  # WS 원문 1회 로그 플래그

        logger.info("Pacifica connector initialized.")

    # ──────────────────────────────────────────────
    # WebSocket real-time quotes
    # ──────────────────────────────────────────────

    def subscribe_orderbook(self, symbol: str, callback: Callable, depth_callback: Optional[Callable] = None):
        """콜백 등록만 수행. WebSocket 시작은 start_ws()로."""
        self._ob_callbacks[symbol] = callback
        self._ob_callback = callback
        if depth_callback:
            self._depth_callbacks[symbol] = depth_callback
            self._depth_callback = depth_callback
        if symbol not in self._subscribed_symbols:
            self._subscribed_symbols.append(symbol)
        logger.info(f"Pacifica 구독 등록: {symbol} (누적: {self._subscribed_symbols})")

    def set_fill_callback(self, callback: Callable):
        """실시간 체결·주문 업데이트 알림 콜백 등록"""
        self._fill_callback = callback
        logger.info("Pacifica fill callback registered.")

    def start_ws(self):
        """등록된 모든 심볼로 WebSocket 연결 시작 (한 번만 호출)."""
        if self._ws_running or (self._ws_thread and self._ws_thread.is_alive()):
            self.stop_orderbook()
            if self._ws_thread:
                self._ws_thread.join(timeout=5)
        if not self._subscribed_symbols:
            return
        self._ws_running = True
        self._ws_thread = threading.Thread(
            target=self._run_ws_loop,
            args=(list(self._subscribed_symbols),),
            daemon=True,
            name="pacifica-ws"
        )
        self._ws_thread.start()
        logger.info(f"Pacifica WebSocket subscription started: {self._subscribed_symbols}")

    def stop_orderbook(self):
        """Stop WebSocket subscription — force event-loop shutdown"""
        self._ws_running = False
        if self._ws_loop and self._ws_loop.is_running():
            self._ws_loop.call_soon_threadsafe(self._ws_loop.stop)

    def get_best_prices(self, symbol: Optional[str] = None) -> Dict:
        """Return latest cached bid/ask. If symbol given, return that symbol's cache."""
        if symbol:
            return dict(self._bbo_by_symbol.get(symbol, {}))
        return dict(self._orderbook)

    def get_orderbook_depth(self, symbol: Optional[str] = None) -> Dict:
        """Return latest cached orderbook depth. If symbol given, return that symbol's depth."""
        if symbol:
            return dict(self._depth_by_symbol.get(symbol, {}))
        return dict(self._orderbook_depth)

    def _run_ws_loop(self, symbols):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._ws_loop = loop
        try:
            try:
                loop.run_until_complete(self._ws_handler(symbols))
            except RuntimeError as e:
                # Expected when stop_orderbook() stops the loop while handler is running
                if "Event loop stopped before Future completed" in str(e):
                    logger.debug("Pacifica WS loop stopped before completion during shutdown.")
                else:
                    logger.exception("Pacifica WS loop runtime error", exc_info=True)

            # Gracefully cancel remaining tasks to avoid
            # 'Task was destroyed but it is pending!' warnings
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                try:
                    loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True)
                    )
                except Exception:
                    pass
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception:
                pass
        finally:
            self._ws_loop = None
            loop.close()

    async def _ws_handler(self, symbols):
        """
        Pacifica WebSocket — 멀티심볼 BBO 구독
        """
        if isinstance(symbols, str):
            symbols = [symbols]

        subscribe_msgs = []
        for s in symbols:
            subscribe_msgs.append(json.dumps({"method": "subscribe", "params": {"source": "bbo", "symbol": s}}))
            subscribe_msgs.append(json.dumps({"method": "subscribe", "params": {"source": "book", "symbol": s, "agg_level": 1}}))
        # account_trades: 실시간 체결 스트림 (체결가 p 필드)
        subscribe_msgs.append(json.dumps({
            "method": "subscribe",
            "params": {"source": "account_trades", "account": self.public_key}
        }))
        # account_order_updates: 주문 상태 업데이트 (avg fill price p 필드)
        subscribe_msgs.append(json.dumps({
            "method": "subscribe",
            "params": {"source": "account_order_updates", "account": self.public_key}
        }))
        ping_msg = json.dumps({"method": "ping"})

        while self._ws_running:
            try:
                async with websockets.connect(self._ws_url, ping_interval=None) as ws:
                    for msg in subscribe_msgs:
                        await ws.send(msg)
                    logger.info(f"Pacifica WebSocket connected: {symbols} + account_trades")

                    last_ping = asyncio.get_running_loop().time()
                    last_msg_ts = last_ping

                    while self._ws_running:
                        try:
                            # 5초마다 깨어나서 Health check 진행
                            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                            last_msg_ts = asyncio.get_running_loop().time()
                            self._last_ws_msg_ts = last_msg_ts
                            
                            try:
                                msg = json.loads(raw)
                                ch = msg.get("channel", "")
                                if ch == "bbo":
                                    self._parse_bbo(msg)
                                elif ch == "book":
                                    self._parse_book(msg)
                                elif ch == "account_trades":
                                    self._parse_account_trades(msg)
                                elif ch == "account_order_updates":
                                    self._parse_account_order_updates(msg)
                            except Exception as e:
                                logger.debug(f"Pacifica WS parse error: {e}")

                        except asyncio.TimeoutError:
                            now = asyncio.get_running_loop().time()
                            # 15초 이상 어떠한 메시지(bbo, ping 등)도 오지 않으면 좀비 소켓으로 간주
                            if now - last_msg_ts > 15:
                                logger.warning("⚠️ Pacifica WS stale for 15s (Zombie connection). Force reconnecting...")
                                break  # inner loop 탈출 -> socket close -> reconnect

                        # Timeout 여부와 상관없이 주기적으로 Ping 전송
                        now = asyncio.get_running_loop().time()
                        if now - last_ping > 15:
                            await ws.send(ping_msg)
                            last_ping = now

            except Exception as e:
                if self._ws_running:
                    # Exponential Backoff (3s -> 60s)
                    if not hasattr(self, '_retry_delay'): self._retry_delay = 3
                    logger.warning(f"Pacifica WS reconnecting in {self._retry_delay}s... ({e})")
                    await asyncio.sleep(self._retry_delay)
                    self._retry_delay = min(self._retry_delay * 2, 60)
                else:
                    break
            else:
                self._retry_delay = 3

    def _parse_bbo(self, msg: dict):
        """
        Extract bid/ask from BBO channel message
        {"channel":"bbo","data":{"s":"BTC","b":"67126","B":"0.14897","a":"67140","A":"0.08615",...}}
        s=symbol, b=bid price, B=bid size, a=ask price, A=ask size
        Store per-symbol so Live Prices and Order Book show both BTC and HYPE.
        """
        data = msg.get("data", {})
        symbol = (data.get("s") or data.get("symbol") or "").strip()
        bid = data.get("b")
        ask = data.get("a")
        bid_sz = data.get("B", "0")
        ask_sz = data.get("A", "0")

        # Pacifica BBO data.t = timestamp (ms)
        ts_ms = data.get("t")
        ex_ts = int(ts_ms) / 1000 if ts_ms else None

        recv_ts = time.time()
        ob = {"bid": float(bid), "ask": float(ask), "ex_ts": ex_ts, "recv_ts": recv_ts}
        self._orderbook = ob
        # BBO does not update depth; depth comes from "book" channel only (so we don't overwrite multi-level with 1-level)
        if not symbol:
            self._orderbook_depth = {"bids": [[float(bid), float(bid_sz)]], "asks": [[float(ask), float(ask_sz)]]}

        if symbol:
            self._bbo_by_symbol[symbol] = ob
            if symbol in self._ob_callbacks:
                self._ob_callbacks[symbol](dict(ob))
            return
        # No symbol: legacy single-symbol path
        if self._ob_callback:
            self._ob_callback(dict(ob))
        if self._depth_callback and not symbol:
            self._depth_callback(dict(self._orderbook_depth))

    def get_orderbook_status(self, symbol: str, max_age_seconds: float = 2.0) -> Dict:
        """Return cached BBO freshness status without network calls."""
        now = time.time()
        ob = dict(self._bbo_by_symbol.get(symbol, {}))
        if not ob:
            return {
                "status": "missing",
                "fresh": False,
                "reason": "orderbook_missing",
                "symbol": symbol,
            }

        bid = float(ob.get("bid") or 0.0)
        ask = float(ob.get("ask") or 0.0)
        recv_ts = ob.get("recv_ts")
        age_seconds = None
        if recv_ts is not None:
            try:
                age_seconds = max(0.0, now - float(recv_ts))
            except (TypeError, ValueError):
                age_seconds = None

        reason = None
        fresh = False
        status = "success"
        if bid <= 0.0 or ask <= 0.0:
            reason = "invalid_bbo"
        elif age_seconds is None:
            reason = "recv_ts_missing"
        elif age_seconds > max_age_seconds:
            reason = "orderbook_stale"
        else:
            fresh = True

        return {
            "status": status,
            "fresh": fresh,
            "reason": reason,
            "symbol": symbol,
            "bid": bid,
            "ask": ask,
            "ex_ts": ob.get("ex_ts"),
            "recv_ts": recv_ts,
            "age_seconds": age_seconds,
            "max_age_seconds": max_age_seconds,
        }

    def get_ws_status(self, max_age_seconds: float = 15.0) -> Dict:
        """Return WebSocket health status without network calls."""
        loop_running = bool(self._ws_loop and self._ws_loop.is_running())
        ws_running = bool(self._ws_running)
        now_monotonic = time.monotonic()
        last_msg_ts = float(self._last_ws_msg_ts or 0.0)
        age_seconds = None
        if last_msg_ts > 0.0:
            age_seconds = max(0.0, now_monotonic - last_msg_ts)

        reason = None
        fresh = False
        if not ws_running:
            reason = "ws_not_running"
        elif not loop_running:
            reason = "ws_loop_not_running"
        elif age_seconds is None:
            reason = "ws_no_messages"
        elif age_seconds > max_age_seconds:
            reason = "ws_stale"
        else:
            fresh = True

        return {
            "status": "success",
            "fresh": fresh,
            "ready": fresh,
            "reason": reason,
            "ws_running": ws_running,
            "ws_loop_running": loop_running,
            "last_msg_ts": last_msg_ts or None,
            "age_seconds": age_seconds,
            "max_age_seconds": max_age_seconds,
        }

    def get_readiness(
        self,
        symbol: str,
        max_bbo_age_seconds: float = 2.0,
        max_ws_age_seconds: float = 15.0,
    ) -> Dict:
        """Return PAC order-readiness inputs without REST calls or warm-up."""
        ws = self.get_ws_status(max_age_seconds=max_ws_age_seconds)
        bbo = self.get_orderbook_status(symbol, max_age_seconds=max_bbo_age_seconds)
        signing_key_loaded = bool(self.main_keypair and self.agent_keypair)

        reason = None
        ready = False
        if not signing_key_loaded:
            reason = "signing_key_missing"
        elif not ws.get("ready"):
            reason = ws.get("reason") or "ws_not_ready"
        elif not bbo.get("fresh"):
            reason = bbo.get("reason") or "bbo_not_fresh"
        else:
            ready = True

        return {
            "ready": ready,
            "reason": reason,
            "exchange": "pac",
            "symbol": symbol,
            "signing_key_loaded": signing_key_loaded,
            "ws": ws,
            "bbo": bbo,
        }

    def _parse_book(self, msg: dict):
        """
        Parse Pacifica "book" channel for multi-level orderbook.
        Docs: channel "book", data.l = [Bids, Asks], each level has 'p' (price), 'a' (amount); data.s = symbol.
        """
        if msg.get("channel") != "book":
            return
        data = msg.get("data", {})
        symbol = (data.get("s") or data.get("symbol") or "").strip()
        raw_levels = data.get("l") or data.get("levels")
        if isinstance(raw_levels, (list, tuple)) and len(raw_levels) >= 2:
            raw_bids, raw_asks = raw_levels[0], raw_levels[1]
        else:
            raw_bids = data.get("bids") or data.get("b", [])
            raw_asks = data.get("asks") or data.get("a", [])

        def parse_level(levels, max_n=20):
            result = []
            for lv in (levels or [])[:max_n]:
                if isinstance(lv, dict):
                    px = float(lv.get("p") or lv.get("price") or lv.get("px", 0))
                    sz = float(lv.get("a") or lv.get("s") or lv.get("size") or lv.get("sz", 0))
                elif isinstance(lv, (list, tuple)) and len(lv) >= 2:
                    px, sz = float(lv[0]), float(lv[1])
                else:
                    continue
                if px > 0:
                    result.append([px, sz])
            return result

        bids = parse_level(raw_bids, 20)
        asks = parse_level(raw_asks, 20)
        if not bids and not asks:
            return
        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])
        depth = {"bids": bids[:5], "asks": asks[:5]}
        self._orderbook_depth = depth
        if symbol:
            self._depth_by_symbol[symbol] = depth
            if symbol in self._depth_callbacks:
                self._depth_callbacks[symbol](dict(depth))
            return
        if self._depth_callback:
            self._depth_callback(dict(depth))

    def _parse_account_trades(self, msg: dict):
        """
        account_trades WS 채널 파싱 — 실시간 체결 캐시 업데이트
        문서 필드:
          s: symbol, p: price(체결가), a: amount
          ts: trade_side (open_long/close_long/open_short/close_short)
          te: fulfill_maker|fulfill_taker
          t: timestamp(ms)
        """
        data_list = msg.get("data", [])
        if not isinstance(data_list, list):
            data_list = [data_list]

        for trade in data_list:
            if not trade:
                continue
            symbol     = trade.get("s", "")
            price      = float(trade.get("p") or 0)
            trade_side = trade.get("ts", "")
            ts_ms      = int(trade.get("t") or 0)
            if price <= 0:
                continue
            entry = {
                "s": symbol, "p": price, "a": trade.get("a", "0"),
                "ts": trade_side, "te": trade.get("te", ""), "t": ts_ms,
            }
            self._last_trades.append(entry)
            logger.info(
                f"Pacifica fill [account_trades]: {symbol} {trade_side} @ {price:,.4f}"
            )
            # 실시간 콜백 전송
            if self._fill_callback:
                try:
                    self._fill_callback({
                        "exchange": "PAC",
                        "symbol": symbol,
                        "side": "buy" if "long" in trade_side.lower() else "sell",
                        "price": price,
                        "amount": float(trade.get("a", 0)),
                        "order_id": trade.get("i") or trade.get("order_id"), # trade에 i가 있는지 확인 필요
                        "raw_data": json.dumps(trade),
                    })
                except Exception as e:
                    logger.error(f"Pacifica fill callback error: {e}")
                    
            # TimescaleDB 연동
            order_id = str(trade.get("i") or trade.get("order_id") or "")
            meta = self._order_meta_by_id.get(order_id, {})
            client_order_id = meta.get("client_order_id")
            source = "bot" if client_order_id else "external"
            side = "buy" if "long" in trade_side.lower() else "sell"
            
            asyncio.create_task(timescale_orders.update_order_status(
                order_id=order_id or None,
                status="filled",
                fill_price=price,
                raw_data=trade,
                client_order_id=client_order_id,
                exchange="PAC",
                coin=symbol,
                side=side,
                source=source,
                filled_at=trade.get("t"),
                ingest_source="ws_fill",
            ))

        # 최근 100건만 유지
        if len(self._last_trades) > 100:
            self._last_trades = self._last_trades[-100:]

    def _parse_account_order_updates(self, msg: dict):
        """
        account_order_updates WS 채널 파싱 — 주문 상태 업데이트 캐시
        문서 필드:
          s: symbol, p: avg_fill_price, d: side(bid/ask), os: status, ut: updated_at_ms
        """
        data_list = msg.get("data", [])
        if not isinstance(data_list, list):
            data_list = [data_list]

        for o in data_list:
            if not o:
                continue
                
            if not getattr(self, "_ws_field_logged", False):
                logger.info(f"[PAC WS DEBUG] account_order_updates raw: {json.dumps(o)}")
                self._ws_field_logged = True
                
            price  = float(o.get("p") or 0)
            status = o.get("os", "")
            if status in {"cancelled", "rejected", "failed", "expired"}:
                logger.info(
                    "PAC order state change [%s]: id=%s symbol=%s event=%s",
                    status,
                    o.get("i") or o.get("order_id") or "",
                    o.get("s", ""),
                    o.get("oe", ""),
                )
            
            # TimescaleDB 연동
            order_id = str(o.get("i") or o.get("order_id") or "")
            meta = self._order_meta_by_id.get(order_id, {})
            client_order_id = meta.get("client_order_id")
            source = "bot" if client_order_id else "external"
            side_raw = o.get("d", "")
            side = "buy" if side_raw == "bid" else "sell"
            
            qty = float(o.get("a") or o.get("q") or meta.get("amount") or 0) or None
            limit_price = float(o.get("ip") or o.get("lp") or meta.get("price") or 0) or None
            order_type = (
                o.get("ot")
                or o.get("order_type")
                or meta.get("order_type")
                or "unknown"
            )
            
            asyncio.create_task(timescale_orders.upsert_order(
                exc="PAC",
                coin=o.get("s", ""),
                side=side,
                order_type=order_type,
                qty=qty,
                order_price=limit_price,
                status=status,
                fill_price=price if status == "filled" else None,
                order_id=order_id or None,
                client_order_id=client_order_id,
                source=source,
                raw_data=o,
                submitted_at=o.get("ct"),
                filled_at=o.get("ut") if status == "filled" else None,
                ingest_source="ws_order",
            ))
            
            if price <= 0 or status != "filled":
                continue
            entry = {
                "symbol":   o.get("s", ""),
                "price":    price,
                "side":     o.get("d", ""),   # bid or ask
                "order_id": o.get("i") or o.get("order_id"),
                "ts_ms":    int(o.get("ut") or 0),
            }
            self._last_order_updates.append(entry)
            # 실시간 콜백 전송 (order_id 매칭용)
            if self._fill_callback:
                try:
                    self._fill_callback({
                        "exchange": "PAC",
                        "symbol": entry["symbol"],
                        "side": "buy" if entry["side"] == "bid" else "sell",
                        "price": entry["price"],
                        "amount": 0.0, # order_update에는 보통 잔여수량/체결수량이 msg 마다 다름
                        "order_id": entry["order_id"],
                        "status": status,
                        "raw_data": json.dumps(o),
                    })
                except Exception as e:
                    logger.error(f"Pacifica order update callback error: {e}")
            if len(self._last_order_updates) > 100:
                self._last_order_updates = self._last_order_updates[-100:]
            logger.debug(
                f"Pacifica fill [account_order_updates]: "
                f"{entry['symbol']} {entry['side']} FILLED @ {price:,.4f}"
            )

    def _parse_depth(self, msg: dict):
        """
        Legacy: extract depth from "orderbook" channel (if used elsewhere).
        Expected: {"channel":"orderbook","data":{"bids":[{"p":"66569","s":"0.15"},...], "asks":[...]}}
        """
        if msg.get("channel") != "orderbook":
            return
        data = msg.get("data", {})
        raw_bids = data.get("bids") or data.get("b", [])
        raw_asks = data.get("asks") or data.get("a", [])

        def parse_level(levels):
            result = []
            for lv in levels[:5]:
                if isinstance(lv, dict):
                    px = float(lv.get("p") or lv.get("price") or lv.get("px", 0))
                    sz = float(lv.get("s") or lv.get("size") or lv.get("sz", 0))
                elif isinstance(lv, (list, tuple)) and len(lv) >= 2:
                    px, sz = float(lv[0]), float(lv[1])
                else:
                    continue
                if px > 0:
                    result.append([px, sz])
            return result

        bids = parse_level(raw_bids)
        asks = parse_level(raw_asks)
        if bids or asks:
            bids.sort(key=lambda x: x[0], reverse=True)
            asks.sort(key=lambda x: x[0])
            self._orderbook_depth = {"bids": bids[:5], "asks": asks[:5]}
            if self._depth_callback:
                self._depth_callback(dict(self._orderbook_depth))

    # ──────────────────────────────────────────────
    # REST helpers
    # ──────────────────────────────────────────────

    def _sign_request(self, method: str, path: str, timestamp: int, body: Optional[Dict] = None) -> tuple:
        signature_header = {"alg": "Ed25519", "typ": "JWT"}
        signature_payload = {
            "method": method,
            "path": path,
            "timestamp": timestamp,
            "public_key": self.public_key
        }
        if body:
            signature_payload["body"] = json.dumps(body, separators=(',', ':'))
        return sign_message(signature_header, signature_payload, self.agent_keypair)

    def _request(self, method: str, path: str, params: Optional[Dict] = None,
                 body: Optional[Dict] = None) -> Optional[Dict]:
        timestamp = int(time.time() * 1000)
        if params:
            query_string = '&'.join([f"{k}={v}" for k, v in params.items()])
            full_path = f"{path}?{query_string}"
        else:
            full_path = path

        message, signature = self._sign_request(method, full_path, timestamp, body)

        headers = {
            "Content-Type": "application/json",
            "X-PACIFICA-SIGNATURE": signature,
            "X-PACIFICA-TIMESTAMP": str(timestamp),
            "X-PACIFICA-APIKEY": self.public_key,
            "X-PACIFICA-AGENT": str(self.agent_keypair.pubkey()),
        }
        url = f"{self.base_url}{full_path}"

        try:
            if method == "GET":
                response = requests.get(url, headers=headers, timeout=10)
            elif method == "POST":
                response = requests.post(url, headers=headers, json=body, timeout=10)
            elif method == "DELETE":
                response = requests.delete(url, headers=headers, timeout=10)
            else:
                logger.error(f"Unsupported HTTP method: {method}")
                return None

            if response.status_code == 200:
                return response.json()
            else:
                logger.error(f"API request failed [{response.status_code}]: {response.text}")
                return None
        except Exception as e:
            logger.error(f"API request error: {e}")
            return None

    def get_market_prices(self) -> Dict[str, float]:
        try:
            response = requests.get(f"{self.base_url}/info/prices", timeout=10)
            if response.status_code == 200:
                data = response.json()
                tickers = data.get('data', [])
                return {t['symbol']: float(t.get('mark', 0)) for t in tickers}
        except Exception as e:
            logger.error(f"Price fetch error: {e}")
        return {}

    def get_market_info(self) -> Dict[str, Dict]:
        try:
            response = requests.get(f"{self.base_url}/info/prices", timeout=10)
            if response.status_code == 200:
                data = response.json()
                return {
                    t['symbol']: {
                        'mark': float(t.get('mark', 0)),
                        'funding': float(t.get('funding', 0)) * 100,
                        'next_funding': float(t.get('next_funding', 0)) * 100,
                    }
                    for t in data.get('data', [])
                }
        except Exception as e:
            logger.error(f"Market info fetch error: {e}")
        return {}

    def get_balance(self):
        params = {"account": self.public_key}
        result = self._request("GET", "/account", params=params)
        if result and result.get('success') and 'data' in result:
            data = result['data']
            return {
                'USDC': float(data.get('available_to_spend', 0)),
                'total': float(data.get('account_equity', 0)),
                'available_to_withdraw': float(data.get('available_to_withdraw', 0)),
                'margin_used': float(data.get('total_margin_used', 0))
            }
        return {'USDC': 0, 'total': 0}

    def get_positions(self) -> List[Dict]:
        params = {"account": self.public_key}
        result = self._request("GET", "/positions", params=params)
        if result and 'data' in result:
            positions = result['data'] if isinstance(result['data'], list) else []
            prices = self.get_market_prices()
            formatted_positions = []
            for pos in positions:
                symbol = pos.get('symbol', '')
                size = float(pos.get('amount', 0))
                entry_price = float(pos.get('entry_price', 0))
                mark_price = prices.get(symbol, 0)
                pnl = 0
                roi = 0
                if mark_price > 0 and entry_price > 0:
                    pnl = (mark_price - entry_price) * size
                    roi = (pnl / (entry_price * abs(size))) * 100 if size != 0 else 0
                formatted_positions.append({
                    'symbol': symbol,
                    'side': 'long' if size > 0 else 'short',
                    'size': abs(size),
                    'entry_price': entry_price,
                    'mark_price': mark_price,
                    'unrealized_pnl': pnl,
                    'roi': roi
                })
            return formatted_positions
        return []

    def get_position(self, symbol: str) -> Optional[Dict]:
        # Prefer WebSocket cache, fall back to REST
        positions = self.get_positions()
        for pos in positions:
            if pos['symbol'] == symbol:
                return pos
        return None

    def get_market_price(self, symbol: str) -> float:
        ob = self.get_best_prices()
        if ob.get("bid") and ob.get("ask"):
            return (ob["bid"] + ob["ask"]) / 2
        prices = self.get_market_prices()
        return prices.get(symbol, 0.0)

    def get_funding_rate(self, symbol: str) -> float:
        try:
            response = requests.get(f"{self.base_url}/info/prices", timeout=10)
            if response.status_code == 200:
                data = response.json()
                for item in data.get('data', []):
                    if item.get('symbol') == symbol:
                        return float(item.get('funding', 0)) * 100
        except Exception as e:
            logger.error(f"Funding rate fetch failed: {e}")
        return 0.0

    def _place_order_signed(self, endpoint: str, sign_type: str, order_data: dict) -> Optional[Dict]:
        timestamp = int(time.time() * 1000)
        expiry_window = 5000

        sign_payload = {
            "timestamp": timestamp,
            "expiry_window": expiry_window,
            "type": sign_type,
            "data": order_data,
        }
        sig = sign_order(sign_payload, self.agent_keypair)

        body = {
            "account": self.public_key,
            "agent_wallet": str(self.agent_keypair.pubkey()),
            "signature": sig,
            "timestamp": timestamp,
            "expiry_window": expiry_window,
            **order_data,
        }

        try:
            response = requests.post(
                f"{self.base_url}{endpoint}",
                json=body,
                headers={"Content-Type": "application/json"},
                timeout=10,
            )
            if response.status_code == 200:
                return response.json()
            else:
                logger.error(f"Order failed [{response.status_code}]: {response.text}")
                return None
        except Exception as e:
            logger.error(f"Order request error: {e}")
            return None

    async def _place_order_signed_async(self, endpoint: str, sign_type: str, order_data: dict) -> Optional[Dict]:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._place_order_signed, endpoint, sign_type, order_data)

    async def place_order(self, symbol: str, side: str, order_type: str, amount: float,
                    price: Optional[float] = None, reduce_only: bool = False,
                    post_only: bool = False) -> Optional[Dict]:
        pac_side = "bid" if side.lower() == "buy" else "ask"
        client_order_id = str(uuid.uuid4())
        
        if order_type.lower() == "market":
            order_data = {
                "symbol": symbol,
                "amount": str(amount),
                "side": pac_side,
                "slippage_percent": os.getenv("PACIFICA_MARKET_ORDER_SLIPPAGE_PERCENT", "0"),
                "reduce_only": reduce_only,
                "client_order_id": client_order_id,
            }
            result = await self._place_order_signed_async("/orders/create_market", "create_market_order", order_data)

        elif order_type.lower() == "limit":
            if price is None:
                logger.error("Limit order requires a price")
                return None
            tif = "TOB" if post_only else "GTC"
            order_data = {
                "symbol": symbol,
                "amount": str(amount),
                "price": str(price),
                "side": pac_side,
                "tif": tif,
                "reduce_only": reduce_only,
                "client_order_id": client_order_id,
            }
            result = await self._place_order_signed_async("/orders/create", "create_order", order_data)
        else:
            logger.error(f"Unsupported order type: {order_type}")
            return None

        if result:
            tif_note = " [TOB]" if post_only and order_type.lower() == "limit" else ""
            logger.info(f"Order executed: {side} {amount} {symbol} @ {price if price else 'MARKET'}{tif_note}")

        order_id = str(result.get("i") or result.get("order_id") or "") if result else ""
        status = "submitted" if result else "failed"

        if order_id:
            meta = {
                "client_order_id": client_order_id,
                "symbol": symbol,
                "side": pac_side,
                "order_type": order_type,
                "amount": amount,
                "price": price
            }
            self._order_meta_by_id[order_id] = meta
            self._order_meta_by_client[client_order_id] = meta

        asyncio.create_task(timescale_orders.upsert_order(
            exc="PAC",
            coin=symbol,
            side=side,
            order_type=order_type,
            qty=amount,
            order_price=price,
            status=status,
            order_id=order_id or None,
            client_order_id=client_order_id,
            source="bot",
            raw_data=result or {"symbol": symbol, "side": side, "amount": amount, "price": price},
            submitted_at=(result or {}).get("ct") if isinstance(result, dict) else None,
            ingest_source="submit_api",
        ))
        return result

    async def recover_open_orders_to_db(self) -> int:
        """봇 기동 시 Pacifica open orders를 TimescaleDB와 동기화"""
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(
            None, lambda: self._request("GET", "/orders", params={"account": self.public_key})
        )
        count = 0
        if result and result.get("success") and isinstance(result.get("data"), list):
            for o in result["data"]:
                order_id = str(o.get("i") or o.get("order_id") or "")
                side_raw = o.get("side") or o.get("d", "")
                side = "buy" if side_raw == "bid" else "sell"
                await timescale_orders.upsert_order(
                    exc="PAC",
                    coin=o.get("symbol") or o.get("s", ""),
                    side=side,
                    order_type=o.get("order_type", "limit"),
                    qty=float(o.get("initial_amount") or o.get("amount") or o.get("a") or 0) or None,
                    order_price=float(o.get("price") or o.get("p") or 0) or None,
                    status="submitted",
                    order_id=order_id or None,
                    source="external",
                    is_recovered=True,
                    raw_data=o,
                    submitted_at=o.get("ct") or o.get("created_at"),
                    ingest_source="startup_recovery",
                )
                count += 1
        logger.info(f"Pacifica open-order recovery: {count}건 DB 동기화 완료")
        return count

    async def backfill_unknown_order_types_to_db(self, lookback_days: int = 30) -> int:
        """최근 PAC 주문 중 order_type='unknown' 행을 raw payload 기반으로 보정."""
        count = await timescale_orders.backfill_pac_unknown_order_types(
            lookback_days=lookback_days
        )
        logger.info(
            "Pacifica order_type backfill completed: %s건 (최근 %s일)",
            count,
            lookback_days,
        )
        return count

    def get_recent_fill_price(self, symbol: str, side: str,
                               after_ts: float = 0.0, after_ts_ms: float = 0.0) -> float:
        """
        실제 체결가 반환.
        1. WS account_trades 캐시 (_last_trades) — trade_side로 방향 필터링
        2. WS account_order_updates 캐시 (_last_order_updates) — bid/ask 필터링
        3. REST /orders/history — average_filled_price 필드 (confirmed working)

        side: 'buy' or 'sell'
        after_ts:    epoch seconds
        after_ts_ms: epoch milliseconds (after_ts보다 우선)
        """
        if after_ts_ms > 0:
            after_ms = after_ts_ms
        else:
            after_ms = after_ts * 1000 if after_ts > 0 else 0

        # 1. account_trades WS 캐시 — trade_side로 방향 필터
        # buy  → open_long / close_short
        # sell → open_short / close_long
        wanted_sides = ({"open_long", "close_short"} if side.lower() == "buy"
                        else {"open_short", "close_long"})
        trades_cache = getattr(self, '_last_trades', [])
        matched = [
            t for t in trades_cache
            if t.get('s') == symbol
            and t.get('ts', '') in wanted_sides
            and float(t.get('t', 0)) >= after_ms
        ]
        if matched:
            latest = max(matched, key=lambda x: float(x.get('t', 0)))
            price = float(latest.get('p', 0))
            if price > 0:
                logger.info(f"PAC fill price from WS cache: {side.upper()} {symbol} @ {price:,.4f}")
                return price

        # 2. account_order_updates WS 캐시 fallback
        ws_side = "bid" if side.lower() == "buy" else "ask"
        updates_cache = getattr(self, '_last_order_updates', [])
        matched2 = [
            o for o in updates_cache
            if o.get('symbol') == symbol
            and o.get('side') == ws_side
            and float(o.get('ts_ms', 0)) >= after_ms
        ]
        if matched2:
            latest2 = max(matched2, key=lambda x: float(x.get('ts_ms', 0)))
            price = float(latest2.get('price', 0))
            if price > 0:
                logger.info(f"PAC fill price from order_updates: {side.upper()} {symbol} @ {price:,.4f}")
                return price

        # 3. REST /orders/history — average_filled_price (confirmed working)
        try:
            result = self._request("GET", "/orders/history",
                                   params={"account": self.public_key})
            if result and result.get("success") and isinstance(result.get("data"), list):
                rest_side = "bid" if side.lower() == "buy" else "ask"
                filtered = [
                    o for o in result["data"]
                    if o.get("symbol") == symbol
                    and o.get("side") == rest_side
                    and o.get("order_status") == "filled"
                    and int(o.get("created_at", 0)) >= after_ms
                ]
                if filtered:
                    latest3 = max(filtered, key=lambda x: int(x.get("created_at", 0)))
                    price = float(latest3.get("average_filled_price") or
                                  latest3.get("avg_fill_price") or
                                  latest3.get("p") or 0)
                    if price > 0:
                        logger.info(f"PAC fill price from REST history: {side.upper()} {symbol} @ {price:,.4f}")
                        return price
        except Exception as e:
            logger.debug(f"PAC get_recent_fill_price REST failed: {e}")
        return 0.0

    def cancel_order(self, order_id: str) -> bool:
        order_data = {"order_id": int(order_id)}
        result = self._place_order_signed("/orders/cancel", "cancel_order", order_data)
        if result:
            logger.info(f"Order cancelled: {order_id}")
            return True
        return False

    def cancel_all_orders(self, symbol: Optional[str] = None) -> bool:
        # Pacifica cancel_all uses a different signing payload — no client_order_id
        order_data = {
            "all_symbols": symbol is None,
            "exclude_reduce_only": False,
        }
        if symbol:
            order_data["symbol"] = symbol

        timestamp = int(time.time() * 1000)
        expiry_window = 5000
        sign_payload = {
            "timestamp": timestamp,
            "expiry_window": expiry_window,
            "type": "cancel_all_orders",
            "data": order_data,
        }
        sig = sign_order(sign_payload, self.agent_keypair)

        body = {
            "account": self.public_key,
            "agent_wallet": str(self.agent_keypair.pubkey()),
            "signature": sig,
            "timestamp": timestamp,
            "expiry_window": expiry_window,
            **order_data,
        }

        try:
            response = requests.post(
                f"{self.base_url}/orders/cancel_all",
                json=body,
                headers={"Content-Type": "application/json"},
                timeout=10,
            )
            if response.status_code == 200:
                logger.info(f"Cancel all orders completed (symbol: {symbol or 'ALL'})")
                return True
            else:
                logger.error(f"Cancel all orders failed [{response.status_code}]: {response.text}")
                return False
        except Exception as e:
            logger.error(f"Cancel all orders request error: {e}")
            return False

    def close_position(self, symbol: str) -> bool:
        position = self.get_position(symbol)
        if not position:
            logger.info("No position to close")
            return True
        side = 'sell' if position['side'] == 'long' else 'buy'
        order = self.place_order(
            symbol=symbol, side=side, order_type='market',
            amount=position['size'], reduce_only=True
        )
        if order:
            logger.info(f"Position closed: {position['side']} {position['size']}")
            return True
        return False

    def close_all_positions(self) -> bool:
        positions = self.get_positions()
        if not positions:
            logger.info("No positions to close")
            return True
        success = True
        for pos in positions:
            symbol = pos['symbol']
            side = 'sell' if pos['side'] == 'long' else 'buy'
            logger.info(f"Closing: {symbol} | {pos['side']} | {pos['size']}")
            result = self.place_order(
                symbol=symbol, side=side, order_type='market',
                amount=pos['size'], reduce_only=True
            )
            if not result:
                logger.error(f"Close failed: {symbol}")
                success = False
        return success
