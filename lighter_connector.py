"""
Lighter Perp DEX Connector (v1)
================================
Supports real-time quotes via WebSocket (unauthenticated) 
and trading via SDK (authenticated).

Official Endpoints:
  - WS: wss://api.lighter.xyz/v1/ws (or wss://mainnet.zklighter.elliot.ai/stream?readonly=true)
  - RPC: https://arb1.arbitrum.io/rpc (Arbitrum One)
"""

import json
import asyncio
import logging
import threading
import time
from typing import Dict, List, Optional, Callable, Any
import aiohttp
import os
# from lighter.signer_client import SignerClient  <-- 상단 임포트 제거
from lighter_auth import LighterAuthGenerator
import timescale_orders

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

# Fallback map for Spot markets. Runtime metadata refresh below should be the
# source of truth, but these IDs keep DB backfill safe if metadata is unavailable.
DEFAULT_SPOT_MARKET_INDICES: Dict[str, int] = {
    "ETH/USDC": 2048,
    "LIT/USDC": 2049,
    "LINK/USDC": 2050,
    "UNI/USDC": 2051,
    "AAVE/USDC": 2052,
    "LDO/USDC": 2054,
}

# --- Endpoints ---
# Mainnet
WS_URL_MAINNET = "wss://mainnet.zklighter.elliot.ai/stream"
RPC_URL_MAINNET = "https://arb1.arbitrum.io/rpc"
API_URL_MAINNET = "https://mainnet.zklighter.elliot.ai"

# Testnet
WS_URL_TESTNET = "wss://testnet.zklighter.elliot.ai/stream"
API_URL_TESTNET = "https://testnet.zklighter.elliot.ai"

LIGHTER_SIGNER_CHECK_MAX_AGE_SECONDS = 300.0
LIGHTER_AUTH_TOKEN_TTL_SECONDS = 10 * 60
LIGHTER_AUTH_TOKEN_REFRESH_MARGIN_SECONDS = 60
LIGHTER_ORDERBOOK_MAX_AGE_SECONDS = 2.0

SIGNER_STATE_NOT_STARTED = "NOT_STARTED"
SIGNER_STATE_WARMING = "WARMING"
SIGNER_STATE_READY = "READY"
SIGNER_STATE_STALE = "STALE"
SIGNER_STATE_FAILED = "FAILED"


class LighterConnector:
    """
    Lighter Perp DEX Connector.
    Provides real-time BBO (Best Bid/Offer) and order execution.
    """

    def __init__(self, config=None, testnet: bool = False, wallet_private_key: str = None, api_private_key: str = None,account_index: int = None, api_key_index: Optional[int] = None):
        """
        Initialize the connector.
        """
        if config:
            self.testnet = config.lighter.is_testnet if hasattr(config, 'lighter') else False
            self.api_private_key = config.lighter.api_private_key if hasattr(config.lighter, 'api_private_key') else None
            self.wallet_private_key = config.lighter.wallet_private_key if hasattr(config.lighter, 'wallet_private_key') else None
            self.account_index = config.lighter.account_index if hasattr(config.lighter, 'account_index') else None
            self.api_key_index = getattr(config.lighter, 'api_key_index', 0)
            self.rpc_url = getattr(config.lighter, 'rpc_url', RPC_URL_MAINNET)
            self.orderbook_id = getattr(config.lighter, 'orderbook_id', 4)
        else:
            self.testnet = testnet
            self.api_private_key = api_private_key
            self.wallet_private_key = wallet_private_key
            self.account_index = account_index
            self.api_key_index = api_key_index if api_key_index is not None else 0
            self.rpc_url = RPC_URL_MAINNET
            self.orderbook_id = 4

        self.api_url = API_URL_TESTNET if self.testnet else API_URL_MAINNET

        # Auth Generator (Lazy init)
        self.auth_generator = None
        self.signer_client = None # Lazy init
        self._signer_owner_label: Optional[str] = None
        self._signer_owner_loop_id: Optional[int] = None
        self._signer_owner_thread: Optional[str] = None
        self.signer_state = SIGNER_STATE_NOT_STARTED
        self.signer_ready_at: Optional[float] = None
        self.signer_last_check_at: Optional[float] = None
        self.signer_last_check_latency_ms: Optional[float] = None
        self.last_signer_warmup_latency_ms: Optional[float] = None
        self.last_signer_check_error: Optional[str] = None
        self.signer_last_error: Optional[str] = None
        self._signer_warmup_task: Optional[asyncio.Task] = None
        self._signer_state_lock = threading.RLock()

        self._auth_token: Optional[str] = None
        self._auth_token_expires_at: Optional[float] = None
        self.auth_last_refresh_at: Optional[float] = None
        self.auth_last_error: Optional[str] = None
        self.auth_last_refresh_latency_ms: Optional[float] = None
        
        # Market Data Cache
        self._orderbook: Dict[str, Dict] = {} # {symbol: {"bid": float, "ask": float, "ex_ts": float, "recv_ts": float}}
        self._ob_callbacks: Dict[str, Callable] = {}
        self._subscribed_symbols: List[str] = []
        
        # WebSocket state
        self._ws_url = WS_URL_TESTNET if self.testnet else WS_URL_MAINNET
        self._ws_running = False
        self._ws_thread: Optional[threading.Thread] = None
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        
        # Order/Fill Callbacks
        self._order_callbacks: List[Callable] = []

        # Mapping for Market Indices (Confirmed from API)
        self.market_indices: Dict[str, int] = {
            "ETH": 0,
            "BTC": 1,
            "SOL": 2,
            "DOGE": 3,
            "WIF": 5,
            "LINK": 8,
            "AVAX": 9,
            "HYPE": 24,
            "BNB": 25,
            "SUI": 16,
        }
        self.market_indices.update(DEFAULT_SPOT_MARKET_INDICES)
        self._symbol_by_market_index: Dict[int, str] = {
            idx: symbol for symbol, idx in self.market_indices.items()
        }
        self._market_metadata_loaded_at = 0.0
        
        # Scaling Multipliers for orders (size_multiplier, price_multiplier)
        self.market_multipliers: Dict[str, Dict[str, int]] = {
            "BTC": {"size": 100000, "price": 10},
            "ETH": {"size": 10000, "price": 100},
            "SOL": {"size": 1000, "price": 1000},
            "DOGE": {"size": 1, "price": 1000000},
            "WIF": {"size": 10, "price": 100000},
            "LINK": {"size": 10, "price": 100000},
            "AVAX": {"size": 100, "price": 10000},
            "HYPE": {"size": 100, "price": 10000},
            "BNB": {"size": 100, "price": 10000},
            "SUI": {"size": 10, "price": 100000},
        }

        # Ensure api_private_key is assigned before logging
        logger.info(f"Lighter initialized (testnet={self.testnet}, auth={'YES' if self.api_private_key else 'NO'})")

    def _get_api_url(self):
        return API_URL_TESTNET if self.testnet else API_URL_MAINNET

    def _register_market_mapping(self, symbol: Any, market_index: Any):
        if symbol is None or market_index is None:
            return
        try:
            idx = int(market_index)
        except (TypeError, ValueError):
            return
        clean_symbol = str(symbol).strip()
        if not clean_symbol:
            return
        self.market_indices[clean_symbol] = idx
        self._symbol_by_market_index[idx] = clean_symbol

    def _iter_market_entries(self, payload: Any):
        if isinstance(payload, list):
            for item in payload:
                yield item
            return
        if not isinstance(payload, dict):
            return
        for key in (
            "markets",
            "perp_markets",
            "spot_markets",
            "order_books",
            "order_book_details",
            "spot_order_book_details",
        ):
            entries = payload.get(key)
            if isinstance(entries, list):
                for item in entries:
                    yield item

    def _ingest_market_metadata(self, payload: Any) -> int:
        added = 0
        for entry in self._iter_market_entries(payload):
            if not isinstance(entry, dict):
                continue
            symbol = (
                entry.get("symbol")
                or entry.get("name")
                or entry.get("order_book_symbol")
                or entry.get("market_symbol")
            )
            market_index = (
                entry.get("market_id")
                or entry.get("market_index")
                or entry.get("order_book_id")
                or entry.get("index")
            )
            before = len(self._symbol_by_market_index)
            self._register_market_mapping(symbol, market_index)
            if len(self._symbol_by_market_index) > before:
                added += 1
        return added

    async def _raw_get(self, path: str, params: Optional[Dict] = None, use_auth: bool = False) -> Dict:
        """GET helper for non-/api/v1 Lighter endpoints."""
        url = f"{self._get_api_url()}{path}"
        if params:
            qs = "&".join([f"{k}={v}" for k, v in params.items() if v is not None])
            if qs:
                url += f"?{qs}"

        headers = {}
        if use_auth:
            token = self._get_auth_token()
            if token:
                headers["Auth"] = token
                headers["Authorization"] = token

        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers, timeout=10) as resp:
                if resp.status != 200:
                    text = await resp.text()
                    raise Exception(f"Lighter API Error ({resp.status}): {text}")
                return await resp.json()

    async def _refresh_market_metadata(self, force: bool = False) -> int:
        """Refresh market_id -> symbol mappings from Lighter metadata endpoints."""
        now = time.time()
        if not force and now - self._market_metadata_loaded_at < 300:
            return 0

        added = 0
        # /v1/perp/markets and /v1/spot/markets are returning 403 (Cloudflare/WAF) on some environments.
        # orderBookDetails and orderBooks are more reliable public endpoints.
        for path in ("/orderBookDetails", "/orderBooks"):
            try:
                added += self._ingest_market_metadata(await self._api_get(path))
            except Exception as e:
                logger.debug("Lighter market metadata endpoint unavailable (%s): %s", path, e)

        self._market_metadata_loaded_at = now
        if added:
            logger.info("Lighter market metadata refreshed (%s new mapping(s))", added)
        return added

    def _get_auth_token(self) -> str:
        """Generate auth token for REST endpoints using standalone signer."""
        if not self.api_private_key or self.account_index is None:
            return ""

        now = time.time()
        if (
            self._auth_token
            and self._auth_token_expires_at
            and now < self._auth_token_expires_at - LIGHTER_AUTH_TOKEN_REFRESH_MARGIN_SECONDS
        ):
            return self._auth_token
        
        if not self.auth_generator:
            path = os.getenv(
                "LIGHTER_SIGNER_PATH",
                "venv/lib/python3.12/site-packages/lighter/signers/lighter-signer-linux-amd64.so",
            )
            if not os.path.exists(path):
                logger.warning(f"Lighter signer not found at {path}. Auth may fail.")
                self.auth_last_error = f"signer_library_missing:{path}"
                return ""
            try:
                self.auth_generator = LighterAuthGenerator(path)
            except Exception as e:
                self.auth_last_error = str(e)
                raise
            
        # 디버그 로깅 추가
        # logger.debug(f"Generating auth token with: url={self._get_api_url()}, chain_id={304 if not self.testnet else 300}, "
        #              f"api_key={'<REDACTED>' if self.api_private_key else 'None'}, api_key_index={self.api_key_index}, "
        #              f"account_index={self.account_index}")

        started = time.perf_counter()
        try:
            token = self.auth_generator.generate_token(
                url=self._get_api_url(),
                chain_id=304 if not self.testnet else 300,
                api_key=self.api_private_key,
                api_key_index=self.api_key_index,
                account_index=self.account_index
            )
            latency_ms = (time.perf_counter() - started) * 1000.0
            now = time.time()
            self._auth_token = token
            self._auth_token_expires_at = now + LIGHTER_AUTH_TOKEN_TTL_SECONDS
            self.auth_last_refresh_at = now
            self.auth_last_error = None
            self.auth_last_refresh_latency_ms = latency_ms
            logger.info(
                "[LIGHTER AUTH TOKEN REFRESH OK] expires_at=%.3f latency_ms=%.1f",
                self._auth_token_expires_at,
                latency_ms,
            )
            return token
        except Exception as e:
            latency_ms = (time.perf_counter() - started) * 1000.0
            self.auth_last_error = str(e)
            self.auth_last_refresh_latency_ms = latency_ms
            logger.error("[LIGHTER AUTH TOKEN REFRESH FAILED] latency_ms=%.1f error=%s", latency_ms, e)
            raise

    def get_auth_readiness(self, min_ttl_seconds: float = LIGHTER_AUTH_TOKEN_REFRESH_MARGIN_SECONDS) -> Dict[str, Any]:
        """Return cached auth token readiness without refreshing it."""
        now = time.time()
        expires_at = self._auth_token_expires_at
        ttl_remaining = (expires_at - now) if expires_at else None
        ready = bool(self._auth_token and ttl_remaining is not None and ttl_remaining > min_ttl_seconds)

        if not self.api_private_key or self.account_index is None:
            reason = "auth_not_configured"
        elif self.auth_last_error:
            reason = "auth_refresh_failed"
        elif not self._auth_token:
            reason = "auth_not_started"
        elif ttl_remaining is not None and ttl_remaining <= min_ttl_seconds:
            reason = "auth_token_expiring"
        else:
            reason = None

        return {
            "ready": ready,
            "reason": reason,
            "expires_at": expires_at,
            "ttl_remaining_seconds": ttl_remaining,
            "last_refresh_at": self.auth_last_refresh_at,
            "last_refresh_latency_ms": self.auth_last_refresh_latency_ms,
            "last_error": self.auth_last_error,
        }

    async def ensure_auth_token_fresh_async(
        self,
        min_ttl_seconds: float = LIGHTER_AUTH_TOKEN_REFRESH_MARGIN_SECONDS,
    ) -> Dict[str, Any]:
        """Refresh auth token in a worker thread if cached token is absent or expiring."""
        readiness = self.get_auth_readiness(min_ttl_seconds=min_ttl_seconds)
        if readiness["ready"]:
            return {**readiness, "started_refresh": False}

        try:
            await asyncio.to_thread(self._get_auth_token)
        except Exception:
            pass
        readiness = self.get_auth_readiness(min_ttl_seconds=min_ttl_seconds)
        return {**readiness, "started_refresh": True}

    # ── WebSocket Market Data ─────────────────────────────────

    def get_orderbook_status(
        self,
        symbol: str,
        max_age_seconds: float = LIGHTER_ORDERBOOK_MAX_AGE_SECONDS,
    ) -> Dict[str, Any]:
        """Return local Lighter WS orderbook cache freshness without network I/O."""
        normalized_symbol = str(symbol or "").upper()
        if not normalized_symbol:
            return {
                "status": "error",
                "fresh": False,
                "reason": "symbol_required",
                "symbol": normalized_symbol,
                "max_age_seconds": max_age_seconds,
            }

        cache = self._orderbook.get(normalized_symbol)
        if not cache:
            return {
                "status": "missing",
                "fresh": False,
                "reason": "orderbook_missing",
                "symbol": normalized_symbol,
                "max_age_seconds": max_age_seconds,
            }

        bid = cache.get("bid")
        ask = cache.get("ask")
        recv_ts = cache.get("recv_ts")
        ex_ts = cache.get("ex_ts")
        try:
            bid_float = float(bid)
            ask_float = float(ask)
        except (TypeError, ValueError):
            bid_float = 0.0
            ask_float = 0.0

        now = time.time()
        age_seconds = (now - float(recv_ts)) if recv_ts is not None else None
        reason = None
        if bid_float <= 0.0 or ask_float <= 0.0 or bid_float >= ask_float:
            reason = "bid_ask_invalid"
        elif recv_ts is None:
            reason = "orderbook_timestamp_missing"
        elif age_seconds is None or age_seconds > max_age_seconds:
            reason = "orderbook_stale"

        return {
            "status": "success" if reason is None else "stale",
            "fresh": reason is None,
            "reason": reason,
            "symbol": normalized_symbol,
            "bid": bid_float,
            "ask": ask_float,
            "recv_ts": recv_ts,
            "ex_ts": ex_ts,
            "age_seconds": age_seconds,
            "age_ms": age_seconds * 1000.0 if age_seconds is not None else None,
            "max_age_seconds": max_age_seconds,
        }

    def subscribe_orderbook(self, symbol: str, callback: Callable):
        """ Register callback for symbol. """
        self._ob_callbacks[symbol] = callback
        if symbol not in self._subscribed_symbols:
            self._subscribed_symbols.append(symbol)
        logger.info(f"Lighter subscription added: {symbol}")

    def subscribe_orders(self, callback: Callable):
        """ Register callback for order/fill updates. """
        self._order_callbacks.append(callback)
        logger.info("Lighter order subscription added.")

    def start_ws(self):
        """Start the WebSocket monitoring thread."""
        if self._ws_running:
            return
        self._ws_running = True
        self._ws_thread = threading.Thread(target=self._run_ws_loop, daemon=True)
        self._ws_thread.start()
        logger.info("Lighter WebSocket thread started.")

    def stop_ws(self):
        """Stop the WebSocket thread."""
        self._ws_running = False
        if self._ws_loop:
            self._ws_loop.call_soon_threadsafe(self._ws_loop.stop)

    def _run_ws_loop(self):
        """The actual event loop for WebSocket."""
        self._ws_loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._ws_loop)
        try:
            self._ws_loop.run_until_complete(self._ws_handler())
        except Exception as e:
            logger.error(f"Lighter WS loop exited with error: {e}")

    async def _ws_handler(self):
        """Connect and handle WebSocket messages."""
        url = f"{self._ws_url}?readonly=true"
        
        async with aiohttp.ClientSession() as session:
            while self._ws_running:
                try:
                    await self._refresh_market_metadata()
                    async with session.ws_connect(url, heartbeat=30) as ws:
                        logger.info(f"Lighter WS connected: {url}")
                        self._retry_delay = 5 # Reset on success
                        
                        # Subscribe to all pending symbols
                        for symbol in self._subscribed_symbols:
                            m_idx = self.market_indices.get(symbol)
                            if m_idx is None: 
                                logger.error(f"Unknown Market Index for {symbol}")
                                continue
                            sub_msg = {
                                "type": "subscribe",
                                "channel": f"ticker/{m_idx}"
                            }
                            await ws.send_json(sub_msg)
                            logger.debug(f"Lighter subscription sent: {sub_msg['channel']} ({symbol})")
                            
                        # Subscribe to account order updates whenever authenticated.
                        if self.api_private_key and self.account_index is not None:
                            token = self._get_auth_token()
                            if token:
                                sub_msg = {
                                    "type": "subscribe",
                                    "channel": f"account_all_orders/{self.account_index}",
                                    "auth": token
                                }
                                await ws.send_json(sub_msg)
                                logger.debug("Lighter account_all_orders subscription sent")

                        # Start a background ping task if needed (some Elliot.ai forks need JSON ping)
                        async def _send_json_ping():
                            while not ws.closed:
                                try:
                                    await asyncio.sleep(20)
                                    if not ws.closed:
                                        await ws.send_json({"type": "ping"})
                                except: break

                        ping_task = asyncio.create_task(_send_json_ping())

                        try:
                            async for msg in ws:
                                if not self._ws_running:
                                    break
                                if msg.type == aiohttp.WSMsgType.TEXT:
                                    data = json.loads(msg.data)
                                    await self._handle_msg(data)
                                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                    break
                        finally:
                            ping_task.cancel()
                            
                except Exception as e:
                    logger.error(f"Lighter WS connection lost: {e}")
                    if self._ws_running:
                        # Exponential Backoff (5s -> 60s)
                        if not hasattr(self, '_retry_delay'): self._retry_delay = 5
                        logger.info(f"Lighter WS retrying in {self._retry_delay}s...")
                        await asyncio.sleep(self._retry_delay)
                        self._retry_delay = min(self._retry_delay * 2, 60)
                    else:
                        break
                else:
                    # Reset delay on successful exit of the context manager (if it ever does)
                    self._retry_delay = 5

    async def _handle_msg(self, data: Dict):
        """Parse Lighter WS messages (Snapshot & Updates)."""
        msg_type = data.get("type")
        
        # Handle Pong if any
        if msg_type == "pong":
            return

        # Log first few messages for debugging
        if not hasattr(self, '_msg_count'): self._msg_count = 0
        if self._msg_count < 2:
            logger.info(f"Lighter Sample MSG: {str(data)[:150]}...")
            self._msg_count += 1

        channel = data.get("channel", "")
        # Handle Account Orders channel updates
        if channel.startswith("account_all_orders"):
            orders_payload = data.get("orders", {})
            for market_orders in orders_payload.values():
                for order in market_orders:
                    if not self._symbol_for_order(order):
                        await self._refresh_market_metadata(force=True)
                    normalized = self._normalize_order_payload(order, source="external")
                    normalized["ingest_source"] = (
                        "ws_fill" if normalized.get("status") == "filled" else "ws_order"
                    )
                    for cb in self._order_callbacks:
                        cb(normalized)
                    asyncio.create_task(timescale_orders.process_order_event(normalized))
            return

        # Lighter V1 Ticker structure: { "channel": "ticker/1", "ticker": { "b": {"price": "X", ...}, "a": {"price": "Y", ...} } }
        ticker = data.get("ticker")
        
        if ticker and ("a" in ticker) and ("b" in ticker):
            try:
                # Extract market index from channel (handle ticker/1 or ticker:1)
                m_sep = ":" if ":" in channel else "/"
                m_idx_str = channel.split(m_sep)[-1]
                m_idx = int(m_idx_str)
                symbol = self._symbol_by_market_index.get(m_idx)
                if not symbol:
                    return

                best_ask = float(ticker["a"].get("price", 0))
                best_bid = float(ticker["b"].get("price", 0))
                
                if best_ask > 0 and best_bid > 0:
                    recv_at = time.time()
                    # ticker internally has last_updated_at in microseconds
                    ex_ts_raw = ticker.get("last_updated_at")
                    ex_ts = (ex_ts_raw / 1e6) if ex_ts_raw else recv_at
                    
                    self._orderbook[symbol] = {
                        "bid": best_bid,
                        "ask": best_ask,
                        "ex_ts": ex_ts,
                        "recv_ts": recv_at,
                    }
                    
                    # Callback
                    if symbol in self._ob_callbacks:
                        self._ob_callbacks[symbol](symbol, self._orderbook[symbol], recv_at)
            except Exception as e:
                logger.debug(f"Lighter ticker parse error: {e}")

    def _symbol_for_order(self, order: Dict) -> Optional[str]:
        market_index = order.get("market_index")
        try:
            market_index_int = int(market_index) if market_index is not None else None
        except (TypeError, ValueError):
            market_index_int = None
        return (
            order.get("symbol")
            or order.get("order_book_symbol")
            or self._symbol_by_market_index.get(market_index_int)
        )

    def _normalize_order_payload(self, order: Dict, source: str = "external") -> Dict:
        symbol = self._symbol_for_order(order)
        raw_side = str(order.get("side") or "").strip().lower()
        if raw_side in ("buy", "bid"):
            side = "buy"
        elif raw_side in ("sell", "ask"):
            side = "sell"
        elif order.get("is_ask") is not None:
            side = "sell" if bool(order.get("is_ask")) else "buy"
        else:
            side = None

        qty = order.get("initial_base_amount") or order.get("base_amount") or order.get("amount")
        price = order.get("price") or order.get("order_price") or order.get("limit_price")
        status = order.get("status") or order.get("order_status") or "unknown"
        order_type = order.get("type") or order.get("order_type")
        order_id = order.get("order_id") or order.get("order_index")
        client_order_id = order.get("client_order_id") or order.get("client_order_index")

        return {
            "type": "order_update",
            "exchange": "Lighter",
            "coin": symbol,
            "symbol": symbol,
            "side": side,
            "status": status,
            "order_id": str(order_id) if order_id is not None else None,
            "client_order_id": str(client_order_id) if client_order_id is not None else None,
            "order_type": order_type,
            "qty": qty,
            "order_price": price,
            "price": order.get("avg_price") or order.get("filled_price"),
            "filled_base_amount": order.get("filled_base_amount"),
            "filled_quote_amount": order.get("filled_quote_amount"),
            "source": source,
            "raw": order,
        }

    # ── REST API (Trading & Balances) ─────────────────────────

    async def _api_get(self, path: str, params: Optional[Dict] = None, use_auth: bool = False) -> Dict:
        """Helper for Lighter REST API GET requests."""
        base = self._get_api_url() + "/api/v1"
        url = f"{base}{path}"
        
        # Build query string
        if params:
            qs = "&".join([f"{k}={v}" for k, v in params.items() if v is not None])
            if qs: url += f"?{qs}"

        headers = {}
        if use_auth:
            token = self._get_auth_token()
            if token:
                headers["Auth"] = token
                headers["Authorization"] = token

        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers, timeout=10) as resp:
                if resp.status != 200:
                    text = await resp.text()
                    raise Exception(f"Lighter API Error ({resp.status}): {text}")
                return await resp.json()

    async def _api_post(self, path: str, data: Dict, use_auth: bool = True) -> Dict:
        """Helper for Lighter REST API POST requests."""
        base = self._get_api_url() + "/api/v1"
        url = f"{base}{path}"
        
        headers = {"Content-Type": "application/json"}
        if use_auth:
            token = self._get_auth_token()
            if token:
                headers["Auth"] = token
                headers["Authorization"] = token
        
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=data, headers=headers, timeout=10) as resp:
                if resp.status not in [200, 201]:
                    text = await resp.text()
                    raise Exception(f"Lighter API Error ({resp.status}): {text}")
                return await resp.json()

    async def place_order(self, symbol: str, side: str, qty: float, price: float, 
                          order_type: str = "limit", db_module=None,
                          cycle_id: Optional[int] = None) -> Dict:
        """Place a new order using SignerClient and log to DB."""
        self._ensure_signer_client()
        if self.account_index is None:
            raise Exception("Account index not set")

        size_mul = self.market_multipliers.get(symbol, {}).get("size", 100)
        price_mul = self.market_multipliers.get(symbol, {}).get("price", 10000)

        base_amount = int(qty * size_mul)
        client_order_idx = int(time.time() * 1000)

        raw_request = {
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "price": price,
            "order_type": order_type,
            "client_order_index": client_order_idx,
        }

        # 1. 주문 최우선 제출 (DB 작업 상관없이 실행)
        try:
            market_idx = self.market_indices.get(symbol)

            if order_type == "market":
                # [OPTIMIZATION] REST 재조회 대신 로컬 WS 캐시(_orderbook) 사용
                cache = self._orderbook.get(symbol)
                if not cache:
                    logger.warning(f"Lighter WS cache missing for {symbol}, falling back to REST lookup")
                    ob_orders = await self.signer_client.order_api.order_book_orders(market_idx, 1)
                    bid_px = float(ob_orders.bids[0].price) if ob_orders.bids else 0
                    ask_px = float(ob_orders.asks[0].price) if ob_orders.asks else 0
                else:
                    bid_px = cache["bid"]
                    ask_px = cache["ask"]

                if bid_px == 0 or ask_px == 0:
                    raise Exception(f"Lighter orderbook price invalid: bid={bid_px}, ask={ask_px}")

                # 슬리피지 1% 적용
                if side == "sell":
                    execution_price = int(bid_px * price_mul * 0.99)
                else:
                    execution_price = int(ask_px * price_mul * 1.01)
                
                logger.info(f"Lighter Market Order: {symbol} {side} exec_price={execution_price} (internal, cached={cache is not None})")

                response = await self.signer_client.create_market_order(
                    market_index=market_idx,
                    client_order_index=client_order_idx,
                    base_amount=base_amount,
                    avg_execution_price=execution_price,
                    is_ask=(side == "sell")
                )
            else:
                response = await self.signer_client.create_order(
                    market_index=market_idx,
                    client_order_index=client_order_idx,
                    base_amount=base_amount,
                    price=int(price * price_mul),
                    is_ask=(side == "sell"),
                    order_type=self.signer_client.ORDER_TYPE_LIMIT,
                    time_in_force=self.signer_client.ORDER_TIME_IN_FORCE_GOOD_TILL_TIME
                )

            # tx_hash 추출 (Lighter 응답 튜플: (CreateOrder, RespSendTx, None))
            resp_obj = response[1] if isinstance(response, (list, tuple)) and len(response) > 1 else None
            tx_hash  = str(getattr(resp_obj, "tx_hash", None) or "") or None
            order_id = tx_hash

        except Exception as e:
            logger.error(f"Lighter place_order error: {e}")
            if db_module:
                raw_update = {
                    "event": "lighter_submit_failed",
                    "error": str(e),
                    "raw_request": raw_request,
                }
                asyncio.create_task(timescale_orders.upsert_order(
                    exc="Lighter",
                    coin=symbol,
                    side=side,
                    order_type=order_type,
                    qty=qty,
                    order_price=price,
                    status="failed",
                    order_id=None,
                    client_order_id=str(client_order_idx),
                    cycle_id=cycle_id,
                    source="bot",
                    raw_data=raw_request,
                    raw_update=raw_update,
                    ingest_source="submit_api",
                ))
            raise e

        # 2. 주문 응답 수신 후 DB 기록 (통신 블로킹 없는 Fire-and-Forget Upsert 방식)
        if db_module:
            raw_sub = {**raw_request, "tx_hash": tx_hash} if tx_hash else raw_request
            asyncio.create_task(timescale_orders.upsert_order(
                exc="Lighter",
                coin=symbol,
                side=side,
                order_type=order_type,
                qty=qty,
                order_price=price,
                status="submitted",
                order_id=order_id,
                client_order_id=str(client_order_idx),
                cycle_id=cycle_id,
                raw_data=raw_sub,
                ingest_source="submit_api",
            ))
        return {
            "order_id":        order_id,
            "client_order_id": str(client_order_idx),
            "status":          "submitted",
            "raw_response":    str(response),
        }



    async def get_account_state(self, index: Optional[int] = None) -> Dict:
        """Fetch full account state (balances, positions, etc)."""
        idx = index if index is not None else self.account_index
        if idx is None: 
            logger.warning("Account index is not set for get_account_state. Cannot fetch account state.")
            return {}
        # Ensure authentication is used and parameters are passed correctly
        return await self._api_get("/account", params={"by": "index", "value": idx}, use_auth=True)

    def _ensure_signer_client(self):
        """Lazy initialization of SignerClient to avoid blocking on startup."""
        with self._signer_state_lock:
            if self.signer_client is not None:
                return

            logger.info(f"Lighter: Lazy-initializing SignerClient for API: {self.api_url}")

            # Ensure event loop is active and properly set for this thread.
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)

            from lighter.signer_client import SignerClient
            api_keys_dict = {self.api_key_index: self.api_private_key}

            self.signer_client = SignerClient(
                url=self.api_url,
                account_index=self.account_index,
                api_private_keys=api_keys_dict
            )
            self._signer_owner_label = "legacy_connector"
            try:
                self._signer_owner_loop_id = id(asyncio.get_running_loop())
            except RuntimeError:
                self._signer_owner_loop_id = None
            self._signer_owner_thread = threading.current_thread().name
            logger.info("Lighter SignerClient created successfully.")

    def _warmup_signer_blocking(self, verify_client: bool = True, quiet_success: bool = False) -> Dict[str, Any]:
        """Blocking signer warm-up body. Call through asyncio.to_thread from async paths."""
        started = time.perf_counter()
        if not quiet_success:
            logger.info("[LIGHTER SIGNER WARMUP START] api=%s verify_client=%s", self.api_url, verify_client)
        with self._signer_state_lock:
            self.signer_state = SIGNER_STATE_WARMING
            self.signer_last_error = None
        try:
            self._ensure_signer_client()
            check_error = None
            check_latency_ms = None
            if verify_client and self.signer_client is not None and hasattr(self.signer_client, "check_client"):
                check_started = time.perf_counter()
                check_error = self.signer_client.check_client()
                check_latency_ms = (time.perf_counter() - check_started) * 1000.0
                if check_error:
                    raise Exception(f"SignerClient check failed: {check_error}")

            latency_ms = (time.perf_counter() - started) * 1000.0
            now = time.time()
            with self._signer_state_lock:
                self.signer_state = SIGNER_STATE_READY
                self.signer_ready_at = now
                self.signer_last_check_at = now if verify_client else self.signer_last_check_at
                self.signer_last_check_latency_ms = check_latency_ms
                self.last_signer_warmup_latency_ms = latency_ms
                self.last_signer_check_error = None
                self.signer_last_error = None
            if not quiet_success:
                logger.info("[LIGHTER SIGNER WARMUP OK] latency_ms=%.1f ready_at=%.3f", latency_ms, now)
            if verify_client and not quiet_success:
                logger.info("[LIGHTER SIGNER CHECK OK] latency_ms=%.1f last_ok_at=%.3f", check_latency_ms or 0.0, now)
            return {
                "ok": True,
                "latency_ms": latency_ms,
                "ready_at": now,
                "verify_client": verify_client,
                "check_latency_ms": check_latency_ms,
            }
        except Exception as e:
            latency_ms = (time.perf_counter() - started) * 1000.0
            with self._signer_state_lock:
                self.signer_state = SIGNER_STATE_FAILED
                self.last_signer_warmup_latency_ms = latency_ms
                self.last_signer_check_error = str(e)
                self.signer_last_error = str(e)
            logger.error("[LIGHTER SIGNER WARMUP FAILED] latency_ms=%.1f error=%s", latency_ms, e)
            return {
                "ok": False,
                "latency_ms": latency_ms,
                "error": str(e),
                "verify_client": verify_client,
            }

    async def warmup_signer(self, verify_client: bool = True, quiet_success: bool = False) -> Dict[str, Any]:
        """Diagnostic-only legacy signer warm-up.

        Real order readiness must be managed by OrderExecutionBridge /
        LighterOrderExecutor so signer create/check/submit share one loop.
        """
        logger.warning(
            "[LIGHTER SIGNER WARMUP DIAGNOSTIC ONLY] diagnostic_only=true deprecated=true "
            "real_order_readiness=order_execution_bridge"
        )
        return await asyncio.to_thread(self._run_warmup_signer_in_thread_loop, verify_client, quiet_success)

    def _run_warmup_signer_in_thread_loop(self, verify_client: bool = True, quiet_success: bool = False) -> Dict[str, Any]:
        """Run signer warm-up in a worker thread that has an active asyncio loop."""
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)

            async def _run():
                return self._warmup_signer_blocking(verify_client, quiet_success=quiet_success)

            return loop.run_until_complete(_run())
        finally:
            try:
                loop.close()
            finally:
                asyncio.set_event_loop(None)

    def get_signer_readiness(
        self,
        max_check_age_seconds: float = LIGHTER_SIGNER_CHECK_MAX_AGE_SECONDS,
    ) -> Dict[str, Any]:
        """Return signer readiness without starting warm-up or network checks."""
        now = time.time()
        with self._signer_state_lock:
            state = self.signer_state
            ready_at = self.signer_ready_at
            last_check_at = self.signer_last_check_at
            last_error = self.signer_last_error or self.last_signer_check_error
            warmup_task_running = bool(self._signer_warmup_task and not self._signer_warmup_task.done())

        ready_age = (now - ready_at) if ready_at else None
        check_age = (now - last_check_at) if last_check_at else None

        reason = None
        ready = False
        if warmup_task_running or state == SIGNER_STATE_WARMING:
            state = SIGNER_STATE_WARMING
            reason = "signer_warming"
        elif state == SIGNER_STATE_READY:
            if check_age is not None and check_age <= max_check_age_seconds:
                ready = True
            else:
                state = SIGNER_STATE_STALE
                reason = "signer_check_stale"
        elif state == SIGNER_STATE_FAILED:
            reason = "signer_failed"
        elif self.signer_client is None:
            reason = "signer_not_started"
        else:
            reason = "signer_not_ready"

        return {
            "ready": ready,
            "state": state,
            "reason": reason,
            "ready_at": ready_at,
            "ready_age_seconds": ready_age,
            "last_check_at": last_check_at,
            "last_check_age_seconds": check_age,
            "last_check_latency_ms": self.signer_last_check_latency_ms,
            "last_warmup_latency_ms": self.last_signer_warmup_latency_ms,
            "last_error": last_error,
        }

    def check_signer_readiness_fast(
        self,
        max_check_age_seconds: float = LIGHTER_SIGNER_CHECK_MAX_AGE_SECONDS,
    ) -> Dict[str, Any]:
        """Fast read-only signer readiness check for preflight paths."""
        return self.get_signer_readiness(max_check_age_seconds=max_check_age_seconds)

    async def ensure_signer_warmup_async(
        self,
        verify_client: bool = True,
        max_check_age_seconds: float = LIGHTER_SIGNER_CHECK_MAX_AGE_SECONDS,
        quiet_success: bool = False,
    ) -> Dict[str, Any]:
        """Start signer warm-up in the background if current readiness is not fresh."""
        readiness = self.get_signer_readiness(max_check_age_seconds=max_check_age_seconds)
        if readiness["ready"]:
            return {**readiness, "started_warmup": False}

        started_warmup = False
        with self._signer_state_lock:
            if self._signer_warmup_task and not self._signer_warmup_task.done():
                task = self._signer_warmup_task
            else:
                self.signer_state = SIGNER_STATE_WARMING
                task = asyncio.create_task(self.warmup_signer(verify_client=verify_client, quiet_success=quiet_success))
                self._signer_warmup_task = task
                started_warmup = True

        warmup_result = await task
        return {
            **self.get_signer_readiness(max_check_age_seconds=max_check_age_seconds),
            "started_warmup": started_warmup,
            "warmup_result": warmup_result,
        }

    async def get_balance(self) -> Dict[str, float]:
        """Get account balances for the configured account_index."""
        try:
            state_data = await self.get_account_state()
            
            accounts = []
            if isinstance(state_data, dict) and "accounts" in state_data:
                accounts = state_data["accounts"]
            elif isinstance(state_data, list):
                accounts = state_data
            else:
                logger.warning(f"Unexpected account state data structure: {state_data}")
                return {}

            balances = {}
            target_account_index = self.account_index

            if target_account_index is None:
                logger.warning("Account index is not set. Cannot fetch specific account balance.")
                # Optionally, if a single account response is expected when index is None, handle that here.
                # For now, returning empty if index is not specified.
                return {}

            found_account = False
            for acc in accounts:
                # Match the account using the configured account_index
                if acc.get("account_index") == target_account_index:
                    found_account = True
                    # Extract details from the matched account
                    available_balance = float(acc.get("available_balance", 0))
                    collateral = float(acc.get("collateral", 0))
                    total_asset_value = float(acc.get("total_asset_value", 0))
                    
                    balances["available_balance"] = available_balance
                    balances["collateral"] = collateral
                    balances["total_asset_value"] = total_asset_value

                    # Extract individual asset balances
                    for asset in acc.get("assets", []):
                        symbol = asset.get("symbol")
                        asset_balance = float(asset.get("balance", 0))
                        if symbol:
                            balances[symbol] = asset_balance
                    
                    # Found the target account, no need to check further
                    break 
            
            if not found_account:
                logger.warning(f"Account with index {target_account_index} not found in the response.")
                return {}

            return balances
        except Exception as e:
            logger.error(f"Lighter get_balance error: {e}")
            return {}

    async def get_positions(self) -> List[Dict]:
        """Get open positions."""
        try:
            data = await self.get_account_state()
            accounts = data.get("accounts", []) if isinstance(data, dict) and "accounts" in data else (data if isinstance(data, list) else [data])
            
            positions = []
            for acc in accounts:
                if int(acc.get("account_index", -1)) == int(self.account_index):
                    for pos in acc.get("positions", []):
                        # Filter out empty positions
                        size = float(pos.get("position", 0))
                        if abs(size) > 1e-8:
                            positions.append({
                                "symbol": pos.get("symbol"),
                                "size": size,
                                "pnl": float(pos.get("unrealized_pnl", 0)),
                                "value": float(pos.get("position_value", 0))
                            })
            return positions
        except Exception as e:
            logger.error(f"Lighter get_positions error: {e}")
            return []

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict]:
        """Get open/inactive orders."""
        try:
            if self.account_index is None: return []
            
            params = {"account_index": self.account_index, "status": "OPEN"}
            if symbol:
                params["order_book_symbol"] = symbol
                
            # https://mainnet.zklighter.elliot.ai/api/v1/accountActiveOrders
            orders_data = await self._api_get("/accountActiveOrders", params, use_auth=True)
            if isinstance(orders_data, dict) and "orders" in orders_data:
                return orders_data["orders"]
            if isinstance(orders_data, list):
                return orders_data
            return []
        except Exception as e:
            logger.error(f"Lighter get_open_orders error: {e}")
            return []

    async def recover_open_orders_to_db(self) -> int:
        """Backfill current open orders that may have been placed outside the bot."""
        await self._refresh_market_metadata()
        orders = await self.get_open_orders()
        recovered = 0
        for order in orders:
            event = self._normalize_order_payload(order, source="external")
            event["is_recovered"] = True
            await timescale_orders.upsert_order(
                exc="Lighter",
                coin=event.get("coin"),
                side=event.get("side"),
                order_type=event.get("order_type"),
                qty=event.get("qty"),
                order_price=event.get("order_price"),
                status=event.get("status") or "unknown",
                order_id=event.get("order_id"),
                client_order_id=event.get("client_order_id"),
                source="external",
                is_recovered=True,
                raw_data=order,
                ingest_source="startup_recovery",
            )
            recovered += 1
        if recovered:
            logger.info("Lighter recovered %s open order(s) into DB", recovered)
        return recovered

    async def get_all_account_states(self) -> List[Dict]:
        """Fetch states for all accounts associated with the wallet_private_key."""
        try:
            if not self.wallet_private_key:
                logger.warning("wallet_private_key is not set. Cannot fetch all account states by L1 address.")
                return []
            
            # Derive L1 address from wallet_private_key
            # This requires 'eth-account' library
            try:
                from eth_account import Account
                pk = self.wallet_private_key
                if not pk.startswith("0x"): pk = "0x" + pk
                l1_acc = Account.from_key(pk)
                derived_l1 = l1_acc.address
            except Exception as e:
                logger.error(f"Failed to derive L1 address from wallet_private_key: {e}")
                return []

            # Fetch all accounts associated with this L1 address
            data = await self._api_get("/account", params={"by": "l1_address", "value": derived_l1}, use_auth=True) 
            
            accounts = data.get("accounts", []) if isinstance(data, dict) and "accounts" in data else (data if isinstance(data, list) else [])
            return accounts
        except Exception as e:
            logger.error(f"Lighter get_all_account_states error: {e}")
            return []

if __name__ == "__main__":
    # Test
    logging.basicConfig(level=logging.INFO)
    class MockConfig:
        lighter = type('obj', (object,), {'is_testnet': False, 'private_key': None, 'account_index': None})
    
    conn = LighterConnector(MockConfig())
    def ob_cb(sym, data, recv):
        print(f"[{sym}] BID: {data['bid']} | ASK: {data['ask']}")


    conn.subscribe_orderbook("BTC", ob_cb)
    conn.subscribe_orderbook("HYPE", ob_cb)
    conn.start_ws()
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        conn.stop_ws()
