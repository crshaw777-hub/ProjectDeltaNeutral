"""
GRVT exchange connector
Supports real-time quotes via WebSocket
"""

import os
import json
import time
import asyncio
import logging
import threading
import websockets
from typing import Dict, List, Optional, Callable

logger = logging.getLogger(__name__)


class GRVTConnector:
    """GRVT exchange connection and trading management"""

    # GRVT WebSocket endpoints
    # Market data (public): v1.mini.d, v1.book.d
    WS_URL_TESTNET = "wss://market-data.testnet.grvt.io/ws/full"
    WS_URL_PROD    = "wss://market-data.grvt.io/ws/full"
    # Trading (authenticated): v1.fill(체결), v1.state(주문상태), v1.position(포지션)
    # API 문서: https://api-docs.grvt.io/trading_streams/#fill
    WS_TRADE_URL_TESTNET = "wss://trades.testnet.grvt.io/ws/full"
    WS_TRADE_URL_PROD    = "wss://trades.grvt.io/ws/full"

    def __init__(self, config):
        self.config = config

        if hasattr(config, 'private_key') and config.private_key:
            os.environ['GRVT_PRIVATE_KEY'] = config.private_key

        from pysdk.grvt_ccxt import GrvtCcxt
        from pysdk.grvt_ccxt_env import GrvtEnv

        # Environment must come from config (.env GRVT_ENVIRONMENT). Do not hardcode TESTNET/PROD.
        grvt_env = GrvtEnv.TESTNET if config.is_testnet else GrvtEnv.PROD
        self.client = GrvtCcxt(
            env=grvt_env,
            parameters={
                "api_key": config.api_key,
                "private_key": config.private_key[2:] if config.private_key.startswith("0x") else config.private_key,
                "trading_account_id": config.sub_account_id,
            },
        )
        self.client._trading_account_id = config.sub_account_id

        # WebSocket URL from config (.env); do not hardcode testnet
        self._ws_url = self.WS_URL_TESTNET if config.is_testnet else self.WS_URL_PROD
        # 심볼별 BBO 캐시: {"BTC_USDT_Perp": {"bid": .., "ask": ..}}
        self._orderbook:        Dict = {}  # 마지막 BBO
        self._orderbook_depth:  Dict = {}  # 마지막 depth
        self._depth_by_symbol:  Dict = {}  # 심볼별 depth 캐시
        # 멀티심볼 콜백: {"BTC_USDT_Perp": callback, ...}
        self._ob_callbacks:    Dict[str, Callable] = {}
        self._depth_callbacks: Dict[str, Callable] = {}
        # 하위 호환 단일 콜백 (단일 심볼 사용 시)
        self._ob_callback:     Optional[Callable] = None
        self._depth_callback:  Optional[Callable] = None
        self._subscribed_symbols: list = []
        self._fill_callback: Optional[Callable] = None  # 추가
        self._order_callback: Optional[Callable] = None # 추가 (v1.state용)
        self._ws_thread: Optional[threading.Thread] = None
        self._ws_running = False
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        # 체결 실시간 캐시 (v1.fill 수신 시 갱신). 형식: [{"symbol": str, "side": "buy"|"sell", "price": float, "ts": float}, ...]
        self._last_fills: list = []
        # Trading WebSocket (v1.fill) — 인증 필요
        self._trade_ws_url = self.WS_TRADE_URL_TESTNET if config.is_testnet else self.WS_TRADE_URL_PROD
        self._trade_ws_thread: Optional[threading.Thread] = None
        self._trade_ws_running = False
        self._trade_ws_loop: Optional[asyncio.AbstractEventLoop] = None
        self._trade_ws = None  # 종료 시 close() 호출용 (루프 정지 대신 연결만 닫아 깔끔 종료)
        self._v1_fill_log_count = 0  # v1.fill 원본 로그는 처음 몇 건만 (파싱 맞추기용)
        self._trade_ws_raw_log_count = 0  # 거래 WS 수신 메시지 처음 5건 (형식 확인용)
        # 수동/자동 매매 메타데이터 캐시: {order_id: {symbol, side, price, amount}}
        self._orders_meta: Dict[str, Dict[str, Any]] = {}

        logger.info(f"GRVT connector initialized (environment: {config.environment})")

    # ──────────────────────────────────────────────
    # WebSocket real-time quotes / Fill callbacks
    # ──────────────────────────────────────────────

    def set_fill_callback(self, callback: Callable):
        """실시간 체결 알림 콜백 등록"""
        self._fill_callback = callback
        logger.info("GRVT fill callback registered.")

    def set_order_callback(self, callback: Callable):
        """실시간 주문 상태 알림 콜백 등록 (v1.state)"""
        self._order_callback = callback
        logger.info("GRVT order callback registered.")

    def subscribe_orderbook(self, symbol: str, callback: Callable, depth_callback: Optional[Callable] = None):
        """콜백 등록만 수행. WebSocket 시작은 start_ws()로."""
        self._ob_callbacks[symbol] = callback
        self._ob_callback = callback
        if depth_callback:
            self._depth_callbacks[symbol] = depth_callback
            self._depth_callback = depth_callback
        if symbol not in self._subscribed_symbols:
            self._subscribed_symbols.append(symbol)
        logger.info(f"GRVT 구독 등록: {symbol} (누적: {self._subscribed_symbols})")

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
            name="grvt-ws"
        )
        self._ws_thread.start()
        # Trading WebSocket (v1.fill) — 체결 실시간 수신
        self._trade_ws_running = True
        self._trade_ws_thread = threading.Thread(
            target=self._run_trade_ws_loop,
            daemon=True,
            name="grvt-trade-ws"
        )
        self._trade_ws_thread.start()
        logger.info(f"GRVT WebSocket subscription started: {self._subscribed_symbols} (+ v1.fill)")

    def stop_orderbook(self):
        """WebSocket 구독 전체 중단 (시세 + v1.fill). 거래 WS는 연결만 닫아 루프가 자연 종료되도록 함."""
        self._ws_running = False
        self._trade_ws_running = False
        if self._ws_loop and self._ws_loop.is_running():
            self._ws_loop.call_soon_threadsafe(self._ws_loop.stop)
        # 거래 WS: loop.stop() 시 종료 중 RuntimeError 방지 — 연결만 닫아 handler가 정상 종료되게 함
        if self._trade_ws_loop and self._trade_ws_loop.is_running() and self._trade_ws:
            try:
                self._trade_ws_loop.call_soon_threadsafe(
                    lambda: self._trade_ws_loop.create_task(self._trade_ws.close())
                )
            except Exception:
                pass



    def get_best_prices(self) -> Dict:
        """Return latest cached bid/ask"""
        return dict(self._orderbook)

    def get_orderbook_depth(self, symbol: str = None) -> Dict:
        """Return orderbook depth: WebSocket cache first, fallback to REST (GrvtCcxt.fetch_order_book)."""
        if symbol:
            cached = self._depth_by_symbol.get(symbol, {})
            if cached.get("bids") or cached.get("asks"):
                return dict(cached)
            try:
                # GRVT full book REST API expects a minimum/valid depth; use 10 and keep top 5 for UI
                ob = self.client.fetch_order_book(symbol, 10)
                bids = [[float(p), float(s)] for p, s in (ob.get("bids") or [])[:5]]
                asks = [[float(p), float(s)] for p, s in (ob.get("asks") or [])[:5]]
                depth = {"bids": bids, "asks": asks}
                self._depth_by_symbol[symbol] = depth
                return depth
            except Exception as e:
                logger.debug(f"GRVT fetch_order_book fallback failed [{symbol}]: {e}")
            return dict(cached)
        return dict(self._orderbook_depth)

    def _run_ws_loop(self, symbols):
        """Run asyncio loop in a dedicated thread (symbols: str or list)"""
        if isinstance(symbols, str):
            symbols = [symbols]
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._ws_loop = loop
        try:
            try:
                loop.run_until_complete(self._ws_handler(symbols))
            except RuntimeError as e:
                # Expected when stop_orderbook() stops the loop while handler is running
                if "Event loop stopped before Future completed" in str(e):
                    logger.debug("GRVT WS loop stopped before completion during shutdown.")
                else:
                    logger.exception("GRVT WS loop runtime error", exc_info=True)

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

    async def _ws_handler(self, symbols: list):
        """
        WebSocket connection — 여러 심볼 동시 구독
        Subscribed streams:
          v1.mini.d  → mark_price (BBO 대용)
          v1.book.d  → orderbook depth
        """
        selectors_mini = [f"{s}@500" for s in symbols]
        # Orderbook snapshot stream v1.book.s
        # Snapshot selector pattern per docs: instrument@rate-depth (depth in {10,50,100,500})
        # We request depth 50 and display top 5.
        selectors_book = [f"{s}@500-50" for s in symbols]

        subscribe_mini = json.dumps({
            "jsonrpc": "2.0", "method": "subscribe",
            "params": {"stream": "v1.mini.d", "selectors": selectors_mini}, "id": 1
        })
        # Use v1.book.s (snapshot) instead of v1.book.d (delta) for simpler, stable UI orderbook
        subscribe_book = json.dumps({
            "jsonrpc": "2.0", "method": "subscribe",
            "params": {"stream": "v1.book.s", "selectors": selectors_book}, "id": 2
        })

        while self._ws_running:
            try:
                async with websockets.connect(self._ws_url, ping_interval=20) as ws:
                    await ws.send(subscribe_mini)
                    await ws.send(subscribe_book)
                    logger.info(f"GRVT WebSocket connected: {symbols}")

                    async for raw in ws:
                        if not self._ws_running:
                            break
                        try:
                            msg = json.loads(raw)
                            stream = msg.get("stream", "")
                            if stream == "v1.mini.d":
                                self._parse_ticker(msg)
                            # Accept both snapshot and delta orderbook streams
                            elif stream in ("v1.book.s", "v1.book.d"):
                                self._parse_depth(msg)
                        except Exception as e:
                            logger.debug(f"GRVT WS parse error: {e}")

            except Exception as e:
                if self._ws_running:
                    # Exponential Backoff (3s -> 60s)
                    if not hasattr(self, '_retry_delay'): self._retry_delay = 3
                    logger.warning(f"GRVT WS reconnecting in {self._retry_delay}s... ({e})")
                    await asyncio.sleep(self._retry_delay)
                    self._retry_delay = min(self._retry_delay * 2, 60)
                else:
                    break
            else:
                self._retry_delay = 3

    def _get_trade_ws_headers(self) -> Dict[str, str]:
        """
        v1.fill 구독용 거래 WebSocket 인증 헤더 (Cookie + X-Grvt-Account-Id).
        SDK 쿠키는 dict {'gravity': '...', 'expires': ..., 'X-Grvt-Account-Id': '...'} 이므로
        HTTP Cookie 헤더 형식(gravity=값)으로 변환해야 WS 서버가 401을 반환하지 않음.
        """
        headers = {}
        for cookie_attr in ("_cookie", "cookie", "_session_cookie", "session_cookie"):
            raw = getattr(self.client, cookie_attr, None)
            if not raw:
                continue
            if isinstance(raw, dict):
                gravity = raw.get("gravity") or raw.get("Gravity")
                if gravity:
                    headers["Cookie"] = f"gravity={gravity}"
                if "X-Grvt-Account-Id" not in headers:
                    acct = raw.get("X-Grvt-Account-Id") or raw.get("x-grvt-account-id")
                    if acct:
                        headers["X-Grvt-Account-Id"] = str(acct)
            elif isinstance(raw, str) and "gravity=" in raw:
                headers["Cookie"] = raw
            else:
                headers["Cookie"] = str(raw)
            break
        for acct_attr in ("_account_id", "account_id", "_grvt_account_id"):
            acct = getattr(self.client, acct_attr, None)
            if acct:
                headers["X-Grvt-Account-Id"] = str(acct)
                break
        if "X-Grvt-Account-Id" not in headers and self.config.sub_account_id:
            headers["X-Grvt-Account-Id"] = str(self.config.sub_account_id)
        return headers

    def _parse_fill(self, msg: dict):
        """
        v1.fill 피드 파싱 — API 문서 Fill 스키마 (full/lite).
        feed: instrument(i), is_buyer(ib), price(p), size(s), event_time(et, ns).
        """
        stream = msg.get("stream", "") or msg.get("s", "")
        if stream != "v1.fill":
            return
        feed = msg.get("feed", {}) or msg.get("f", {})
        if not feed:
            return
        instrument = feed.get("instrument", "") or feed.get("i", "")
        is_buyer = feed.get("is_buyer", feed.get("ib", False))
        price_str = feed.get("price", "") or feed.get("p", "0")
        event_ns = feed.get("event_time", "") or feed.get("et", "0")
        try:
            price = float(price_str)
            ts_sec = int(event_ns) / 1e9 if event_ns else 0.0
        except (TypeError, ValueError):
            return
        if not instrument or price <= 0:
            return
        side = "buy" if is_buyer else "sell"
        entry = {"symbol": instrument, "side": side, "price": price, "ts": ts_sec}
        self._last_fills.append(entry)
        if len(self._last_fills) > 50:
            self._last_fills = self._last_fills[-50:]
        logger.info(f"GRVT fill [v1.fill]: {instrument} {side.upper()} @ {price:,.4f}")

        # 실시간 콜백 호출
        if self._fill_callback:
            try:
                # Public strategy callback payload.
                self._fill_callback({
                    "exchange": "GRVT",
                    "symbol": instrument,
                    "side": side,
                    "price": price,
                    "amount": float(feed.get("size", feed.get("s", 0))),
                    "order_id": feed.get("order_id", feed.get("o", "")),
                    "client_order_id": feed.get("client_order_id") or feed.get("c") or "",
                    "is_taker": feed.get("is_taker", True),
                    "ingest_source": "ws_fill",
                    "raw_data": json.dumps(msg)
                })
            except Exception as e:
                logger.error(f"GRVT fill callback execution error: {e}")

    def _run_trade_ws_loop(self):
        """거래 WebSocket 루프: 인증 연결 후 v1.fill 구독, 체결 푸시를 _last_fills에 적재."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._trade_ws_loop = loop
        try:
            loop.run_until_complete(self._trade_ws_handler())
        except Exception as e:
            logger.debug(f"GRVT trade WS loop exit: {e}")
        finally:
            self._trade_ws_loop = None
            loop.close()

    async def _trade_ws_handler(self):
        """
        Trading WebSocket: wss://trades.grvt.io/ws/full 인증 연결 후 v1.fill 구독.
        API 문서: 전계정 구독 시 selector = sub_account_id 만 (예: "2345123"), 특정 심볼은 "2345123-BTC_USDT_Perp".
        """
        sub_id = str(self.config.sub_account_id)
        
        selector = sub_id
        subscribe_fill = json.dumps({
            "jsonrpc": "2.0",
            "method": "subscribe",
            "params": {"stream": "v1.fill", "selectors": [selector]},
            "id": 1,
        })
        subscribe_order = json.dumps({
            "jsonrpc": "2.0",
            "method": "subscribe",
            "params": {"stream": "v1.order", "selectors": [selector], "is_full": True},
            "id": 2,
        })
        subscribe_state = json.dumps({
            "jsonrpc": "2.0",
            "method": "subscribe",
            "params": {"stream": "v1.state", "selectors": [selector], "is_full": True},
            "id": 3,
        })
        while self._trade_ws_running:
            try:
                headers = self._get_trade_ws_headers()
                if not headers.get("Cookie"):
                    logger.warning("GRVT trade WS: no session cookie, skip v1.fill (REST fallback only)")
                    await asyncio.sleep(30)
                    continue
                async with websockets.connect(
                    self._trade_ws_url,
                    ping_interval=20,
                    extra_headers=headers,
                ) as ws:
                    self._trade_ws = ws
                    try:
                        await ws.send(subscribe_fill)
                        await ws.send(subscribe_order)
                        await ws.send(subscribe_state)
                        logger.info("GRVT trade WebSocket connected (v1.fill + v1.order + v1.state)")

                        async for raw in ws:
                            if not self._trade_ws_running:
                                break
                            try:
                                msg = json.loads(raw)
                                # 거래 WS 수신 메시지 처음 5건 로그 (subscribe ack, v1.fill 등 형식 확인)
                                rn = getattr(self, "_trade_ws_raw_log_count", 0)
                                if rn < 5:
                                    self._trade_ws_raw_log_count = rn + 1
                                    logger.info(
                                        "GRVT trade WS raw[%s]: %s",
                                        rn + 1,
                                        json.dumps(msg, default=str)[:600],
                                    )
                                if msg.get("stream") == "v1.fill" or msg.get("s") == "v1.fill":
                                    # v1.fill 원본 로그 (처음 3건만) — 파싱/필드 맞출 때 참고
                                    n = getattr(self, "_v1_fill_log_count", 0)
                                    if n < 3:
                                        self._v1_fill_log_count = n + 1
                                        logger.info(
                                            "GRVT v1.fill raw[%s]: %s",
                                            n + 1,
                                            json.dumps(msg, default=str)[:800],
                                        )
                                    self._parse_fill(msg)
                                elif msg.get("stream") in ("v1.order", "v1.state") or msg.get("s") in ("v1.order", "v1.state"):
                                    self._parse_order(msg)
                                # subscribe response / errors: no-op
                            except Exception as e:
                                logger.debug(f"GRVT trade WS parse error: {e}")
                    finally:
                        self._trade_ws = None
            except Exception as e:
                if not self._trade_ws_running:
                    break
                # Exponential Backoff for Trade WS (5s -> 60s)
                if not hasattr(self, '_trade_retry_delay'): self._trade_retry_delay = 5
                logger.warning(f"GRVT trade WS reconnecting in {self._trade_retry_delay}s... ({e})")
                await asyncio.sleep(self._trade_retry_delay)
                self._trade_retry_delay = min(self._trade_retry_delay * 2, 60)
            else:
                self._trade_retry_delay = 5

    def _parse_order(self, msg: dict):
        """v1.order / v1.state: 주문 상세 정보 및 상태 변경 피드 파싱"""
        feed = msg.get("feed") or msg.get("f", {})
        if not feed: return

        # 상태 매핑: 1:PENDING, 2:OPEN, 3:FILLED, 4:REJECTED, 5:CANCELLED (또는 문자열)
        status_map = {
            1: "pending", "PENDING": "pending",
            2: "submitted", "OPEN": "submitted",
            3: "filled", "FILLED": "filled",
            4: "failed", "REJECTED": "failed",
            5: "cancelled", "CANCELLED": "cancelled"
        }
        # v1.order 구조에서 상태는 feed['state']['status'] 또는 feed['status']에 있음
        order_state = feed.get("state") or feed.get("order_state") or {}
        raw_status = feed.get("status") or order_state.get("status")
        
        # 상태값이 명시되지 않았을 때의 처리 (특히 v1.order)
        if not raw_status:
            # reject_reason이 있으면 실패 또는 취소로 간주
            reason = feed.get("reject_reason") or order_state.get("reject_reason")
            if reason:
                status = "cancelled" if "CANCEL" in str(reason).upper() else "failed"
            elif msg.get("stream") == "v1.order":
                status = "submitted" # 주문 상세가 왔는데 사유도 없으면 보통 신규 생성을 의미
            else:
                status = "unknown"
        else:
            status = status_map.get(raw_status, "unknown")
        
        # Perp/Option 주문 상세 (legs 배열) 처리
        legs = feed.get("legs") or feed.get("l", [])
        if legs:
            leg = legs[0]
            instrument = leg.get("instrument") or leg.get("i", "")
            side = "buy" if leg.get("is_buying_asset") else "sell"
            price = float(leg.get("limit_price") or leg.get("p") or 0)
            amount = float(leg.get("size") or leg.get("s") or 0)
        else:
            instrument = feed.get("instrument") or feed.get("i") or order_state.get("instrument") or ""
            side = (feed.get("side") or feed.get("S") or order_state.get("side") or "").lower()
            price = float(feed.get("price") or feed.get("p") or order_state.get("price") or 0)
            amount = float(feed.get("size") or feed.get("s") or order_state.get("size") or 0)

        order_id = feed.get("order_id") or feed.get("o") or ""
        
        # [Cache Sync] 파편화된 메시지 보강 로직
        if order_id:
            if instrument and price > 0:
                # 온전한 정보가 있으면 캐시 갱신
                self._orders_meta[order_id] = {
                    "symbol": instrument, "side": side, "price": price, "amount": amount
                }
            elif not instrument and order_id in self._orders_meta:
                # 정보가 없는데 캐시에 있으면 보강
                meta = self._orders_meta[order_id]
                instrument = meta["symbol"]
                side = meta["side"]
                price = meta["price"]
                amount = meta["amount"]
        
        # client_order_id: v1.state(top-level) vs v1.order(nested in metadata)
        client_order_id = feed.get("client_order_id") or feed.get("c") or (feed.get("metadata") or {}).get("client_order_id") or ""
        
        # 실시간 콜백 호출
        if self._order_callback:
            try:
                # 필드가 부족하면 기록 불가하므로 최소한의 필드 체크
                if not instrument and not order_id:
                    return

                self._order_callback({
                    "exchange": "GRVT",
                    "symbol": instrument,
                    "order_id": order_id,
                    "client_order_id": client_order_id,
                    "status": status,
                    "order_type": "market" if feed.get("is_market") else "limit",
                    "side": side,
                    "price": price,
                    "amount": amount,
                    "ingest_source": "ws_state" if msg.get("stream") == "v1.state" else "ws_order",
                    "raw_data": json.dumps(msg)
                })
            except Exception as e:
                logger.error(f"GRVT order callback execution error: {e}")

    def _parse_ticker(self, msg: dict):
        """v1.mini.d: mark_price 저장만 수행 — bid/ask는 v1.book.d에서 가져옴.
        mark_price를 bid/ask로 사용하면 실제 오더북 호가와 괴리가 생겨
        잘못된 지정가 주문이 나가는 문제가 있으므로 오더북 업데이트에 사용하지 않음."""
        feed = msg.get("feed", {})
        mark = feed.get("mark_price")
        selector = msg.get("selector", "")
        symbol   = selector.split("@")[0] if selector else ""
        if not symbol:
            symbol = feed.get("instrument", "") or feed.get("i", "")

        # mark_price는 내부 캐시에만 저장 (참고용, 오더북 콜백 호출 안 함)
        if mark and symbol:
            if not hasattr(self, '_mark_prices'):
                self._mark_prices = {}
            self._mark_prices[symbol] = float(mark)

    def _parse_depth(self, msg: dict):
        """
        Extract orderbook depth from v1.book.d message.
        GRVT API uses "price" and "size" (not px/sz). Full snapshot, @500 = 500 levels.
        We parse and keep top 5 levels for UI.
        """
        feed = msg.get("feed", {})
        raw_bids = feed.get("bids") or feed.get("b", [])
        raw_asks = feed.get("asks") or feed.get("a", [])

        def parse_level(levels, max_n=100):
            result = []
            for lv in (levels or [])[:max_n]:
                if isinstance(lv, dict):
                    # GRVT returns "price" and "size" (strings)
                    px = float(lv.get("price") or lv.get("px") or lv.get("p", 0))
                    sz = float(lv.get("size") or lv.get("sz") or lv.get("s", 0))
                elif isinstance(lv, (list, tuple)) and len(lv) >= 2:
                    px, sz = float(lv[0]), float(lv[1])
                else:
                    continue
                if px > 0:
                    result.append([px, sz])
            return result

        bids = parse_level(raw_bids, 100)
        asks = parse_level(raw_asks, 100)

        if bids or asks:
            bids.sort(key=lambda x: x[0], reverse=True)
            asks.sort(key=lambda x: x[0])
            new_bids = bids[:5]
            new_asks = asks[:5]

            # 심볼 추출
            selector = msg.get("selector", "")
            symbol   = selector.split("@")[0] if selector else ""
            if not symbol:
                symbol = msg.get("feed", {}).get("instrument", "") or msg.get("feed", {}).get("i", "")

            # Merge with existing depth when API sends only one side (bids or asks) in this message
            if symbol and symbol in self._depth_by_symbol:
                prev = self._depth_by_symbol[symbol]
                if not new_bids and prev.get("bids"):
                    new_bids = prev["bids"]
                if not new_asks and prev.get("asks"):
                    new_asks = prev["asks"]
            depth = {"bids": new_bids, "asks": new_asks}
            self._orderbook_depth = depth

            if symbol:
                self._depth_by_symbol[symbol] = depth

                # BBO for Live Prices / strategy
                if new_bids and new_asks:
                    event_ns = feed.get("event_time") or feed.get("et", 0)
                    ex_ts = int(event_ns) / 1e9 if event_ns else None
                    best_bid = new_bids[0][0]
                    best_ask = new_asks[0][0]
                    ob = {"bid": best_bid, "ask": best_ask, "ex_ts": ex_ts}
                    self._orderbook = ob
                    if symbol in self._ob_callbacks:
                        self._ob_callbacks[symbol](dict(ob))
                    else:
                        for sym, cb in self._ob_callbacks.items():
                            if symbol.startswith(sym.split("_")[0]):
                                cb(dict(ob))
                                break
                        else:
                            if self._ob_callback:
                                self._ob_callback(dict(ob))

            if symbol and symbol in self._depth_callbacks:
                self._depth_callbacks[symbol](dict(depth))
            elif self._depth_callback:
                self._depth_callback(dict(depth))

    # ──────────────────────────────────────────────
    # REST helpers
    # ──────────────────────────────────────────────

    def get_balance(self) -> Dict[str, float]:
        try:
            balance = self.client.fetch_balance()
            # logger.info(f"GRVT get_balance raw: {json.dumps(balance, indent=2)}") # Debug용
            
            # 1. 지갑 잔고 (Wallet Balance)
            wallet_bal = 0.0
            free       = 0.0
            # CCXT 스타일 필드 우선 확인
            if 'USDT' in balance:
                wallet_bal = float(balance['USDT'].get('total', 0))
                free       = float(balance['USDT'].get('free', 0))
            
            # raw info에서 더 정확한 값 추출 시도
            for item in balance.get('info', []):
                if item.get('currency') == 'USDT':
                    wallet_bal = float(item.get('balance', 0))
                    free       = float(item.get('available_to_transfer', 0))
                    break

            # 2. 모든 포지션의 미실현 손익(UPnL) 합산
            total_upnl = 0.0
            try:
                positions = self.client.fetch_positions()
                for p in positions:
                    total_upnl += float(p.get('unrealized_pnl', 0))
            except Exception as e:
                logger.warning(f"Failed to fetch positions for UPnL calculation: {e}")

            # 3. Equity = Wallet Balance + Total Position UPnL
            equity = wallet_bal + total_upnl
            
            return {
                'Available USDT': free,
                'Total USDT': equity,
                'Wallet Balance': wallet_bal,
                'Unrealized P&L': total_upnl
            }
        except Exception as e:
            logger.error(f"Balance fetch failed: {e}")
            return {'USDC': 0, 'total': 0}

    def get_positions(self) -> List[Dict]:
        try:
            positions = self.client.fetch_positions()
            if not positions:
                return []

            formatted = []
            for p in positions:
                raw_size = float(p.get('size', 0))
                if abs(raw_size) < 1e-8:
                    continue

                symbol = p.get('instrument') or p.get('symbol', '')
                entry_px = float(p.get('entry_price', 0))
                mark_px = float(p.get('mark_price', 0))
                upnl = float(p.get('unrealized_pnl', 0))
                notional = abs(float(p.get('notional', 0)))
                leverage = float(p.get('leverage', 0))

                formatted.append({
                    'symbol':         symbol,
                    'side':           'long' if raw_size > 0 else 'short',
                    'size':           abs(raw_size),
                    'raw_size':       raw_size,
                    'notional':       notional,
                    'entry_price':    entry_px,
                    'mark_price':     mark_px,
                    'unrealized_pnl': upnl,
                    'leverage':       leverage,
                })
            return formatted
        except Exception as e:
            logger.error(f"Positions fetch failed: {e}")
            return []

    def get_position(self, symbol: str) -> Optional[Dict]:

        try:
            positions = self.client.fetch_positions([symbol])
            if not positions:
                return None

            # pysdk returns raw GRVT fields:
            #   'instrument' (not 'symbol'), 'size' (not 'contracts'),
            #   'entry_price' (not 'entryPrice')
            pos = None
            for p in positions:
                sym = p.get("instrument") or p.get("symbol", "")
                if symbol in str(sym) or str(sym) in symbol:
                    pos = p
                    break
            if not pos and len(positions) == 1:
                pos = positions[0]
            if not pos:
                return None

            raw_size   = float(pos.get('size', 0))
            entry_px   = float(pos.get('entry_price', 0))
            mark_px    = float(pos.get('mark_price', 0))
            upnl       = float(pos.get('unrealized_pnl', 0))
            notional   = abs(float(pos.get('notional', 0)))
            leverage   = float(pos.get('leverage', 0))

            return {
                'symbol':         symbol,
                'side':           'long' if raw_size > 0 else 'short',
                'size':           abs(raw_size),
                'raw_size':       raw_size,
                'notional':       notional,
                'entry_price':    entry_px,
                'mark_price':     mark_px,
                'unrealized_pnl': upnl,
                'leverage':       leverage,
            }
        except Exception as e:
            logger.error(f"Position fetch failed: {e}")
            return None

    def is_market_order_filled(self, symbol: str) -> bool:
        """
        Check if a market order has been filled by polling open orders.
        fetch_open_orders reflects fill in ~0.4s vs fetch_positions which can take 20s+.
        Returns True if no open orders exist (= market order consumed).
        """
        try:
            open_orders = self.client.fetch_open_orders(symbol)
            return len(open_orders) == 0
        except Exception as e:
            logger.debug(f"is_market_order_filled check failed: {e}")
            return False

    def get_funding_rate(self, symbol: str) -> float:
        try:
            ticker = self.client.fetch_ticker(symbol)
            funding_rate = float(ticker.get('info', {}).get('funding_rate_8h_curr', 0))
            return funding_rate * 100
        except Exception as e:
            logger.error(f"Funding rate fetch failed: {e}")
            return 0.0

    def get_market_price(self, symbol: str) -> float:
        # Prefer WebSocket cache, fall back to REST
        ob = self.get_best_prices()
        if ob.get("bid") and ob.get("ask"):
            return (ob["bid"] + ob["ask"]) / 2
        try:
            ticker = self.client.fetch_ticker(symbol)
            return float(ticker.get('last', 0))
        except Exception as e:
            logger.error(f"Market price fetch failed: {e}")
            return 0.0

    def place_market_order(self, symbol: str, side: str, amount: float, reduce_only: bool = False):
        side = side.lower()
        if side not in ["buy", "sell"]:
            raise ValueError("side must be 'buy' or 'sell'")
        try:
            order = self.client.create_order(
                symbol=symbol,
                order_type="market",
                side=side,
                amount=str(amount),
                price=None,
                params={"reduce_only": reduce_only},
            )
            logger.info(f"Market order succeeded: {side} {amount}")
            return order
        except Exception as e:
            logger.error(f"Order failed: {e}", exc_info=True)
            return None

    def place_limit_order(self, symbol: str, side: str, amount: float, price: float,
                          reduce_only: bool = False, post_only: bool = True) -> Optional[Dict]:
        try:
            # pysdk create_order ignores postOnly in params — must pass via extra_params
            # or use monkey-patch approach on the order before signing
            params = {'reduceOnly': reduce_only}
            if post_only:
                # pysdk GrvtCcxt respects 'post_only' key (snake_case) in some versions
                # Try both forms; pysdk will use whichever it recognizes
                params['postOnly']  = True
                params['post_only'] = True

            order = self.client.create_order(
                symbol=symbol,
                order_type="limit",
                side=side,
                amount=str(amount),
                price=price,
                params=params,
            )
            if not order:
                logger.warning(f"GRVT limit order returned None: {side} {amount} @ {price}")
                return None

            # Detect immediate rejection (post_only crossed spread / price out of range)
            state = order.get('info', {}).get('state', {})
            status = order.get('status', '')
            reject_reason = state.get('reject_reason', 'UNSPECIFIED') if isinstance(state, dict) else 'UNSPECIFIED'

            if status == 'rejected' or (reject_reason not in ('UNSPECIFIED', '', None)):
                logger.warning(f"GRVT limit order rejected: {reject_reason} | {side} {amount} @ {price}")
                return None

            logger.info(f"Limit order: {side} {amount} @ {price}")
            # GRVT raw response has client_order_id in order['metadata']['client_order_id']
            cloid = (
                order.get("clientOrderId") or
                order.get("client_order_id") or
                order.get("metadata", {}).get("client_order_id") or
                order.get("info", {}).get("metadata", {}).get("client_order_id", "")
            )
            if cloid:
                order["clientOrderId"] = cloid
            return order
        except Exception as e:
            logger.error(f"Order failed: {e}")
            return None

    def get_order_status(self, order_id: str, symbol: str) -> Optional[Dict]:
        """Order status query. Uses client_order_id via params (GRVT requirement)."""
        try:
            # GRVT requires client_order_id passed as params, not as positional order_id
            order = self.client.fetch_order(
                "0x00", symbol,
                params={"client_order_id": order_id}
            )
            return order
        except Exception as e:
            logger.debug(f"get_order_status failed: {e}")
            return None

    def is_order_filled(self, order: Dict, qty: float) -> bool:
        """Check fill status from order object."""
        if not order:
            return False
        status = order.get('status', '')
        if status == 'closed':
            return True
        # Also check traded_size from raw GRVT response
        traded = order.get('info', {}).get('state', {}).get('traded_size', ['0'])
        if traded and float(traded[0]) >= qty * 0.99:
            return True
        filled = float(order.get('filled', 0) or 0)
        return filled >= qty * 0.99

    def get_recent_fill_price(self, symbol: str, side: str, after_ts: float = 0.0) -> float:
        """
        실제 체결가 반환. 1) v1.fill 캐시(_last_fills) 우선, 2) 없으면 REST order_history.
        after_ts: epoch seconds — 이 시각 이후 체결만 대상.
        반환: 체결가 (0.0이면 실패)
        """
        # 1. v1.fill 연동 시 쌓이는 실시간 체결 캐시 우선 (Pacifica account_trades와 동일 방식)
        fills = getattr(self, "_last_fills", [])
        want_buy = side.lower() == "buy"
        matched = [
            f for f in fills
            if f.get("symbol") == symbol
            and f.get("side", "").lower() == side.lower()
            and float(f.get("ts", 0)) >= after_ts
        ]
        if matched:
            latest = max(matched, key=lambda x: float(x.get("ts", 0)))
            price = float(latest.get("price", 0))
            if price > 0:
                logger.info(
                    f"GRVT fill price from WS cache: "
                    f"{'BUY' if want_buy else 'SELL'} {symbol} @ {price:,.4f}"
                )
                return price

        # 2. REST order_history
        try:
            import requests as _req
            base = ("https://trades.testnet.grvt.io"
                    if self.config.is_testnet
                    else "https://trades.grvt.io")

            # start_time: nanoseconds
            start_ns = str(int(after_ts * 1e9)) if after_ts > 0 else "0"
            base_asset = symbol.split("_")[0]  # "BTC_USDT_Perp" → "BTC"

            payload = {
                "sub_account_id": str(self.config.sub_account_id),
                "kind": ["PERPETUAL"],
                "base": [base_asset],
                "quote": ["USDT"],
                "start_time": start_ns,
                "limit": 10,
            }

            # pysdk 인증 헤더 추출 — 여러 속성명 시도
            headers = {"Content-Type": "application/json"}
            for cookie_attr in ('_cookie', 'cookie', '_session_cookie', 'session_cookie'):
                cookie = getattr(self.client, cookie_attr, None)
                if cookie:
                    headers["Cookie"] = cookie
                    break
            for acct_attr in ('_account_id', 'account_id', '_grvt_account_id'):
                acct = getattr(self.client, acct_attr, None)
                if acct:
                    headers["X-Grvt-Account-Id"] = str(acct)
                    break
            # sub_account_id는 config에서 항상 가져올 수 있음
            if "X-Grvt-Account-Id" not in headers and self.config.sub_account_id:
                headers["X-Grvt-Account-Id"] = str(self.config.sub_account_id)

            resp = _req.post(
                f"{base}/full/v1/order_history",
                json=payload, headers=headers, timeout=5
            )
            if not resp.ok:
                logger.debug(f"GRVT order_history failed: {resp.status_code} {resp.text[:100]}")
                return 0.0

            data = resp.json()
            orders = data.get("result", [])
            if not orders:
                return 0.0

            # is_buying_asset 기준으로 side 필터
            want_buy = side.lower() == "buy"
            for order in reversed(orders):  # 최신순
                state = order.get("state", {})
                status = state.get("status", "")
                if status not in ("FILLED", "PARTIALLY_FILLED"):
                    continue
                legs = order.get("legs", [])
                if not legs:
                    continue
                is_buying = legs[0].get("is_buying_asset", False)
                if is_buying != want_buy:
                    continue
                avg_fill = state.get("avg_fill_price", [])
                if avg_fill and float(avg_fill[0]) > 0:
                    price = float(avg_fill[0])
                    traded = state.get("traded_size", ["0"])
                    logger.info(
                        f"GRVT fill price from order_history: "
                        f"{'BUY' if want_buy else 'SELL'} @ {price:,.4f} "
                        f"(traded={traded[0] if traded else '?'})"
                    )
                    return price

        except Exception as e:
            logger.debug(f"GRVT get_recent_fill_price failed: {e}")
        return 0.0

    def cancel_all_orders(self, symbol: Optional[str] = None) -> bool:
        """
        Cancel all orders and verify cancellation.
        GRVT cancel_all returns ack:True immediately but cancellation is async.
        We retry up to 3 times and confirm via fetch_open_orders.
        """
        MAX_RETRIES   = 3
        CONFIRM_WAIT  = 1.0   # seconds between cancel attempt and verification

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                if symbol:
                    self.client.cancel_all_orders(symbol)
                else:
                    markets = self.client.fetch_markets()
                    for market in markets:
                        try:
                            self.client.cancel_all_orders(market['symbol'])
                        except:
                            pass
            except Exception as e:
                logger.error(f"Cancel all orders failed (attempt {attempt}): {e}")

            # Wait briefly for async cancellation to propagate
            time.sleep(CONFIRM_WAIT)

            # Verify: check open orders are gone
            try:
                open_orders = self.client.fetch_open_orders(symbol) if symbol else []
                if not open_orders:
                    logger.info(f"All orders cancelled and confirmed (attempt {attempt})")
                    return True
                else:
                    logger.warning(
                        f"Cancel attempt {attempt}: {len(open_orders)} order(s) still open — retrying..."
                    )
            except Exception as e:
                # fetch_open_orders not supported or failed — assume cancelled
                logger.debug(f"Cannot verify cancellation (fetch_open_orders error): {e}")
                logger.info("All orders cancelled (unverified)")
                return True

        logger.error(f"❌ Cancel all orders FAILED after {MAX_RETRIES} attempts — manual check required")
        return False

    def close_position(self, symbol: str) -> bool:
        try:
            position = self.get_position(symbol)
            if not position:
                logger.info("No position to close")
                return True
            side = 'sell' if position['side'] == 'long' else 'buy'
            order = self.place_market_order(symbol=symbol, side=side,
                                             amount=position['size'], reduce_only=True)
            if order:
                logger.info(f"Position closed: {position['side']} {position['size']}")
                return True
            return False
        except Exception as e:
            logger.error(f"Position close failed: {e}")
            return False

    def close_all_positions(self):
        positions = self.client.fetch_positions()
        if not positions:
            print("No open positions")
            return
        for position in positions:
            size = float(position["size"])
            if abs(size) < 1e-8:
                continue
            symbol = position["instrument"]
            side = "sell" if size > 0 else "buy"
            print(f"Closing: {symbol} | size={size}")
            self.client.create_order(
                symbol=symbol, order_type="market", side=side,
                amount=str(abs(size)), price=None, params={"reduce_only": True},
            )
