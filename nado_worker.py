import asyncio
import json
import os
import logging
import uuid
import time
from datetime import datetime
from typing import Any, Dict, List, Optional
import redis.asyncio as aioredis
import websockets
import aiohttp
from dotenv import load_dotenv
load_dotenv()

from eth_account.messages import encode_structured_data
from nado_protocol.contracts.eip712.domain import get_nado_eip712_domain, get_eip712_domain_type

from nado_protocol.client import create_nado_client
from nado_protocol.engine_client.types.execute import OrderParams, PlaceOrderParams
from nado_protocol.utils.bytes32 import subaccount_to_hex, subaccount_to_bytes32
from nado_protocol.utils.expiration import OrderType, get_expiration_timestamp
from nado_protocol.utils.math import to_x18
from nado_protocol.utils.nonce import gen_order_nonce
from nado_protocol.utils.subaccount import SubaccountParams
from nado_protocol.utils.order import build_appendix

# 로깅 설정
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("nado_worker")

from logging.handlers import RotatingFileHandler
os.makedirs("logs", exist_ok=True)
_perf_logger = logging.getLogger("perf.lock")
_perf_logger.setLevel(logging.WARNING)
_perf_handler = RotatingFileHandler(
    "logs/lock_profiling.log",
    maxBytes=5 * 1024 * 1024,
    backupCount=3,
)
_perf_handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
_perf_logger.addHandler(_perf_handler)
_perf_logger.propagate = False

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
# Redis 채널 기본 이름 (__init__에서 모드에 따라 접두어 추가됨)
BASE_COMMAND_CHANNEL = "nado.commands"
BASE_EVENT_CHANNEL = "nado.events"
BASE_HEARTBEAT_CHANNEL = "nado.heartbeat"
BASE_QUOTES_CHANNEL = "nado.quotes"


def _build_order_update_event(data: dict, product_ids: Optional[Dict[int, str]] = None) -> dict:
    """NADO WS order_update 이벤트를 공통 포맷으로 변환.
    
    실제 NADO 이벤트 필드:
      - digest       → order_id
      - reason       → status ("filled", "cancelled" 등)
      - filled_price → x18 인코딩 (÷ 1e18)
      - filled_qty   → x18 인코딩 (÷ 1e18)
    """
    _X18 = 1e18

    order_id = data.get("digest") or data.get("order_id")
    status   = data.get("reason") or data.get("status") or "filled"
    side = (data.get("side") or data.get("direction") or "").strip().lower() or None
    coin = None
    try:
        pid = int(data.get("product_id")) if data.get("product_id") is not None else None
    except (TypeError, ValueError):
        pid = None
    if pid is not None and product_ids:
        coin = product_ids.get(pid)

    # x18 디코딩
    raw_filled_price = data.get("filled_price")
    raw_order_price = data.get("price") or data.get("price_x18") or data.get("limit_price")
    raw_filled_qty   = data.get("filled_qty")   or data.get("amount")
    try:
        filled_price = float(raw_filled_price) / _X18 if raw_filled_price else None
    except (TypeError, ValueError):
        filled_price = None
    try:
        order_price = float(raw_order_price) / _X18 if raw_order_price else None
    except (TypeError, ValueError):
        order_price = None
    try:
        filled_qty = float(raw_filled_qty) / _X18 if raw_filled_qty else None
    except (TypeError, ValueError):
        filled_qty = None
    if filled_qty is not None:
        filled_qty = abs(filled_qty)

    filled_quote = (filled_price * filled_qty) if (filled_price and filled_qty) else None

    return {
        "type":                "order_update",
        "exchange":            "NADO",
        "coin":                coin,
        "side":                side,
        "status":              status,
        "order_id":            str(order_id) if order_id else None,
        "client_order_id":     data.get("client_order_id"),
        "order_type":          data.get("order_type") or ("limit" if status in ("placed", "cancelled") else None),
        "price":               filled_price,
        "order_price":         order_price,
        "qty":                 filled_qty,
        "filled_base_amount":  filled_qty,
        "filled_quote_amount": filled_quote,
        "correlation_id":      data.get("client_order_id") or data.get("nonce"),
        "raw":                 data,
    }


def _build_fill_event(data: dict, product_ids: Optional[Dict[int, str]] = None) -> dict:
    """NADO fill 이벤트를 공통 주문 업데이트 포맷으로 변환.

    fill stream payload:
      - order_digest → order_id
      - price        → 실제 체결가 x18
      - filled_qty   → 체결 수량 x18
      - is_bid       → True=buy, False=sell
      - fee          → 수수료 x18
    """
    order_id = data.get("order_digest") or data.get("digest") or data.get("order_id")
    try:
        pid = int(data.get("product_id")) if data.get("product_id") is not None else None
    except (TypeError, ValueError):
        pid = None
    coin = product_ids.get(pid) if (pid is not None and product_ids) else None

    price = _from_x18_value(data.get("price"))
    filled_qty = _from_x18_value(data.get("filled_qty"))
    remaining_qty = _from_x18_value(data.get("remaining_qty"))
    original_qty = _from_x18_value(data.get("original_qty"))
    fee = _from_x18_value(data.get("fee"))
    if filled_qty is not None:
        filled_qty = abs(filled_qty)

    is_bid = data.get("is_bid")
    side = "buy" if is_bid is True else "sell" if is_bid is False else None
    status = "filled" if remaining_qty in (None, 0, 0.0) else "partial"
    filled_quote = (price * filled_qty) if (price is not None and filled_qty is not None) else None
    is_taker = data.get("is_taker")
    order_type = data.get("order_type")
    if order_type is None and is_taker is False:
        order_type = "limit"

    return {
        "type": "order_update",
        "exchange": "NADO",
        "coin": coin,
        "side": side,
        "status": status,
        "order_id": str(order_id) if order_id else None,
        # fill.id is a fill event id, not our order client id. Keep it
        # separate so nado_connector can merge client_order_id by digest.
        "client_order_id": data.get("client_order_id"),
        "fill_id": data.get("id"),
        "order_type": order_type,
        "price": price,
        "qty": filled_qty,
        "filled_base_amount": filled_qty,
        "filled_quote_amount": filled_quote,
        "fee": fee,
        "is_taker": is_taker,
        "remaining_qty": remaining_qty,
        "original_qty": original_qty,
        "submission_idx": data.get("submission_idx"),
        "timestamp_ns": data.get("timestamp"),
        "correlation_id": data.get("client_order_id"),
        "raw": data,
    }


def _from_x18_value(val) -> Optional[float]:
    try:
        v = float(val)
        if abs(v) > 1_000_000_000_000:
            return v / 1e18
        return v
    except (TypeError, ValueError, OverflowError):
        return None


def _derive_fill_price_from_base_quote_fee(base_filled, quote_filled, fee) -> Optional[float]:
    """Derive NADO average fill price from historical order x18 fields."""
    base = _from_x18_value(base_filled)
    quote = _from_x18_value(quote_filled)
    fee_value = _from_x18_value(fee) or 0.0
    if base is None or quote is None or abs(base) <= 0:
        return None
    # Observed historical order semantics:
    # sell: quote_filled is net after fee, buy: quote_filled includes fee outflow.
    sign = 1.0 if base > 0 else -1.0
    notional_before_fee = abs(quote) - (sign * fee_value)
    if notional_before_fee <= 0:
        notional_before_fee = abs(quote)
    return notional_before_fee / abs(base)


class NadoWorker:
    def __init__(self):
        env_testnet = os.getenv("NADO_TESTNET", "false").lower()
        self.mode = "testnet" if env_testnet in ("true", "1", "yes") else "mainnet"
        
        # 테스트넷 모드일 때 전용 키 우선 적용
        if self.mode == "testnet":
            self.private_key = os.getenv("NADO_TESTNET_PRIVATE_KEY") or os.getenv("NADO_PRIVATE_KEY")
        else:
            self.private_key = os.getenv("NADO_PRIVATE_KEY")
            
        self.subaccount_name = os.getenv("NADO_SUBACCOUNT_NAME", os.getenv("NADO_SUBACCOUNT", "default"))
        
        self.client = None
        self.redis = None
        self.is_running = True
        
        # 환경별 Redis 채널 분리
        prefix = "testnet." if self.mode == "testnet" else "mainnet."
        self.COMMAND_CHANNEL = prefix + BASE_COMMAND_CHANNEL
        self.EVENT_CHANNEL = prefix + BASE_EVENT_CHANNEL
        self.HEARTBEAT_CHANNEL = prefix + BASE_HEARTBEAT_CHANNEL
        self.QUOTES_CHANNEL = prefix + BASE_QUOTES_CHANNEL
        
        # 0415 스타일 로컬북 상태 관리
        # product_ids: all known perp product ids, used to decode account events.
        # market_product_ids: watched market-data products only, used for BBO/book subscriptions.
        self.product_ids = {2: "BTC", 16: "HYPE"}
        raw_market_symbols = os.getenv("NADO_MARKET_SYMBOLS", "BTC,HYPE")
        self.market_symbols = {
            item.strip().upper()
            for item in raw_market_symbols.split(",")
            if item.strip()
        }
        self.market_product_ids = {
            pid: symbol
            for pid, symbol in self.product_ids.items()
            if symbol in self.market_symbols
        }
        self._fallback_market_product_ids = dict(self.market_product_ids)
        self._local_books = {} # {symbol: {"bids": {}, "asks": {}}}
        self._last_ts = {}     # {symbol: last_timestamp}
        self._last_bbo = {}    # {symbol: {"bid": 0.0, "ask": 0.0}}
        self._symbol_to_pid: Dict[str, int] = {}
        # book_depth: Nado docs — apply only max_timestamp > snapshot ts; gap via last_max_timestamp
        self._depth_snapshot_ns: Dict[str, int] = {}
        self._depth_enforce_cutoff: Dict[str, bool] = {}
        self._depth_prev_max_ns: Dict[str, Optional[int]] = {}

    @staticmethod
    def _parse_ns_int(val) -> Optional[int]:
        """Parse nanosecond timestamps from WS/REST (int or string); avoid float precision loss."""
        if val is None:
            return None
        try:
            if isinstance(val, bool):
                return None
            if isinstance(val, int):
                return val
            s = str(val).strip()
            if not s:
                return None
            if s[0] in "+-":
                s = s[1:]
            if "." in s:
                s = s.split(".", 1)[0]
            return int(s)
        except (ValueError, TypeError, OverflowError):
            return None

    def _reset_depth_sync(self, symbol: str, snapshot_ts_ns: int):
        self._depth_snapshot_ns[symbol] = int(snapshot_ts_ns)
        self._depth_enforce_cutoff[symbol] = True
        self._depth_prev_max_ns[symbol] = None

    def _reconcile_book_top_with_bbo(self, symbol: str, best_bid: float, best_ask: float):
        """교차/유령 레벨 제거 — 엔진 BBO가 진실이면 호가 위쪽 매수·아래쪽 매도 레벨은 존재할 수 없음."""
        if best_bid <= 0 or best_ask <= 0 or best_bid >= best_ask:
            return
        bb = self._px_key(best_bid)
        aa = self._px_key(best_ask)
        book = self._local_books.get(symbol)
        if not book:
            return
        for px in list(book["bids"].keys()):
            if px >= aa:
                book["bids"].pop(px, None)
        for px in list(book["asks"].keys()):
            if px <= bb:
                book["asks"].pop(px, None)

    def _px_key(self, px: float) -> float:
        """로컬북 가격 키 — float 이진 오차로 동일 호가가 중복 레벨로 쌓이는 것 방지."""
        return round(float(px), 8)

    def _from_x18(self, val) -> float:
        try:
            v = float(val)
            # NADO x18: Prices/Qty are huge. 
            # Use abs() to handle negative v_quote_balance or short positions
            if abs(v) > 1_000_000_000_000: # 10^12
                 return v / 1e18
            return v
        except: return 0.0

    @staticmethod
    def _base_symbol(symbol_key: str) -> Optional[str]:
        if not symbol_key:
            return None
        clean = str(symbol_key).strip().upper()
        for sep in ("-", "_", "/"):
            if sep in clean:
                clean = clean.split(sep, 1)[0]
                break
        return clean or None

    def _rebuild_symbol_to_pid(self):
        self._symbol_to_pid = {}
        for pid, symbol in self.product_ids.items():
            if not symbol:
                continue
            base = str(symbol).strip().upper()
            for key in {base, f"{base}-PERP", f"{base}_PERP"}:
                self._symbol_to_pid[key] = pid

    async def connect(self):
        self.client = create_nado_client(self.mode, self.private_key)
        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
        
        # 시작 시 PID 맵 로드
        async with aiohttp.ClientSession() as session:
            await self._resolve_product_ids_async(session)
        
        if not self.market_product_ids:
            self.market_product_ids = dict(self._fallback_market_product_ids)

        for sym in self.market_product_ids.values():
            self._local_books[sym] = {"bids": {}, "asks": {}}
            self._last_ts[sym] = 0
            self._last_bbo[sym] = {"bid": 0.0, "ask": 0.0}

        self._rebuild_symbol_to_pid()
        logger.info(
            "NADO Worker Init | Mode: %s | products=%s market_products=%s | SubID: %s",
            self.mode.upper(),
            self.product_ids,
            self.market_product_ids,
            self.subaccount_id,
        )

    async def _resolve_product_ids_async(self, session):
        base_url = "https://gateway.test.nado.xyz/v1" if self.mode == "testnet" else "https://gateway.prod.nado.xyz/v1"
        try:
            async with session.post(f"{base_url}/query", json={"type": "symbols"}, timeout=5) as resp:
                if resp.status == 200:
                    res_data = await resp.json()
                    symbols = res_data.get("data", {}).get("symbols", {})
                    new_map = {}
                    for sym_key, item in symbols.items():
                        if item.get("type") == "perp":
                            try:
                                pid = int(item.get("product_id"))
                            except (TypeError, ValueError):
                                continue
                            base = self._base_symbol(sym_key)
                            if base:
                                new_map[pid] = base
                    if new_map:
                        self.product_ids = new_map
                        new_market_product_ids = {
                            pid: symbol
                            for pid, symbol in self.product_ids.items()
                            if symbol in self.market_symbols
                        }
                        if new_market_product_ids:
                            self.market_product_ids = new_market_product_ids
                        else:
                            logger.warning(
                                "NADO product map resolved but no watched market symbols matched; keeping fallback market map"
                            )
        except Exception as e:
            logger.warning(f"PID Resolution Error: {e}")

    async def _load_snapshot(self, session, symbol: str, product_id: int):
        """0415 스타일 REST 스냅샷 로드"""
        base_url = "https://gateway.test.nado.xyz/v1" if self.mode == "testnet" else "https://gateway.prod.nado.xyz/v1"
        try:
            async with session.post(f"{base_url}/query", 
                                    json={"type": "market_liquidity", "product_id": product_id, "depth": 50}, 
                                    timeout=5) as resp:
                if resp.status == 200:
                    res_data = await resp.json()
                    inner = res_data.get("data") or res_data.get("result") or res_data
                    
                    self._local_books[symbol] = {"bids": {}, "asks": {}} # 초기화
                    
                    for side in ["bids", "asks"]:
                        for lv in inner.get(side, []):
                            px = self._px_key(self._from_x18(lv[0]))
                            qty = self._from_x18(lv[1])
                            if px > 0 and qty > 0:
                                self._local_books[symbol][side][px] = qty
                    
                    ts_ns = self._parse_ns_int(inner.get("timestamp"))
                    if ts_ns is None:
                        ts_ns = int(time.time() * 1e9)
                    self._reset_depth_sync(symbol, ts_ns)
                    # 구 BBO/기타 경로 호환용 (float, ns→스케일 맞춤)
                    self._last_ts[symbol] = ts_ns / 1e6
                    logger.info("NADO Snapshot loaded for %s snapshot_ts_ns=%s", symbol, ts_ns)
                    await self._publish_current_book(symbol, session, _resync_try=1)

        except Exception as e:
            logger.error(f"Snapshot load failed for {symbol}: {e}")

    def _apply_diff(self, symbol: str, side: str, updates: list):
        """0415 스타일 apply_diff (price:size 맵 유지) — incremental diff 적용"""
        side_dict = self._local_books[symbol][side]
        for lv in updates:
            try:
                px = self._px_key(self._from_x18(lv[0]))
                qty = self._from_x18(lv[1])
                if px <= 0: continue
                if qty <= 1e-12: # NADO 공식 가이드: size 0이면 삭제
                    side_dict.pop(px, None)
                else:
                    side_dict[px] = qty
            except: continue

    async def _publish_current_book(
        self,
        symbol: str,
        session: Optional[aiohttp.ClientSession] = None,
        _resync_try: int = 0,
    ):
        """로컬북에서 BBO 도출 및 Redis 발행 (0415 방식)"""
        logger.debug("NADO publish tick for %s", symbol)
        book = self._local_books[symbol]
        
        # 메모리 누수 및 정렬 지연 방지 (상위 100개만 남기고 자름)
        t0_sort = time.monotonic()
        if len(book["bids"]) > 100:
            book["bids"] = dict(sorted(book["bids"].items(), key=lambda x: x[0], reverse=True)[:100])
        if len(book["asks"]) > 100:
            book["asks"] = dict(sorted(book["asks"].items(), key=lambda x: x[0])[:100])
            
        # 정렬 (0415 버전과 동일)
        bids = sorted(book["bids"].items(), key=lambda x: x[0], reverse=True)[:5]
        asks = sorted(book["asks"].items(), key=lambda x: x[0])[:5]
        
        elapsed_sort_ms = (time.monotonic() - t0_sort) * 1000
        if elapsed_sort_ms > 10:
            _perf_logger.warning(
                f"sort_wait={elapsed_sort_ms:.1f}ms symbol={symbol} bids={len(book['bids'])} asks={len(book['asks'])} source=nado_sort"
            )

        if not bids and not asks:
            return

        # 교차 호가: diff/부동소수점 키 꼬임 시 — REST 스냅샷으로만 복구 (잘못된 상태 Redis 전파 방지)
        if bids and asks and bids[0][0] >= asks[0][0]:
            logger.warning(
                "NADO crossed book %s best_bid=%s best_ask=%s — forcing REST resync",
                symbol, bids[0][0], asks[0][0],
            )
            if session is not None and _resync_try == 0:
                pid = self._symbol_to_pid.get(symbol)
                if pid is not None:
                    await self._load_snapshot(session, symbol, pid)
            elif _resync_try >= 1:
                logger.error(
                    "NADO crossed book persists after REST for %s (bid=%s ask=%s) — skip Redis publish",
                    symbol, bids[0][0], asks[0][0],
                )
            return

        ts = time.time()

        # BBO only when both sides exist (otherwise UI/strategy still get depth one-sided)
        if bids and asks:
            best_bid, best_ask = bids[0][0], asks[0][0]
            last_bbo = self._last_bbo.get(symbol, {})
            if last_bbo.get("bid") != best_bid or last_bbo.get("ask") != best_ask:
                await self.redis.publish(self.QUOTES_CHANNEL, json.dumps({
                    "type": "bbo", "symbol": symbol, "bid": best_bid, "ask": best_ask, "ts": ts
                }))
                self._last_bbo[symbol] = {"bid": best_bid, "ask": best_ask, "ts": ts}

        # Depth: always publish top levels present so IPC/connector can merge partials
        logger.debug("NADO depth publish %s bids=%s asks=%s", symbol, bids, asks)
        
        # [최적화] 실제 상위 5개 호가의 가격/수량 구성이 바뀌었을 때만 Redis 전송
        current_depth = (
            tuple((p, s) for p, s in bids),
            tuple((p, s) for p, s in asks)
        )
        last_depth = getattr(self, '_last_pub_depth', {}).get(symbol)
        
        if current_depth != last_depth:
            await self.redis.publish(self.QUOTES_CHANNEL, json.dumps({
                "type": "depth", "symbol": symbol,
                "bids": [[p, s] for p, s in bids],
                "asks": [[p, s] for p, s in asks],
                "ts": ts
            }))
            if not hasattr(self, '_last_pub_depth'): self._last_pub_depth = {}
            self._last_pub_depth[symbol] = current_depth

    async def stream_market_data(self):
        ws_url = "wss://gateway.test.nado.xyz/v1/subscribe" if self.mode == "testnet" else "wss://gateway.prod.nado.xyz/v1/subscribe"
        logger.info(f"Starting NADO Market Engine (0415 Logic + Async IPC)")

        async with aiohttp.ClientSession() as session:
            while self.is_running:
                try:
                    # WS마다 REST 스냅샷 1회 (문서: 재동기화 시 큐 비우기 + 스냅샷; 갭/끊김 시 북 일치)
                    async with websockets.connect(
                        ws_url, ping_interval=20,
                        extra_headers={"Sec-WebSocket-Extensions": "permessage-deflate"}
                    ) as ws:
                        # 1. 시세 데이터 구독 (공개 채널)
                        for pid in self.market_product_ids.keys():
                            await ws.send(json.dumps({"method": "subscribe", "stream": {"type": "best_bid_offer", "product_id": int(pid)}, "id": int(pid)}))
                            await ws.send(json.dumps({"method": "subscribe", "stream": {"type": "book_depth", "product_id": int(pid)}, "id": int(pid)+100}))
                        
                        # 2. 계정 체결/상태 구독 (Private 채널 인증 & 구독)
                        # NADO(Vertex)는 밀리초(ms) 단위를 사용합니다. (예: 현재 시간 + 1분)
                        expiration = int(time.time() * 1000) + 60000
                        sender_bytes_32 = bytes.fromhex(self.subaccount_id[2:])
                        
                        auth_message = {
                            "types": {
                                "EIP712Domain": get_eip712_domain_type(),
                                "StreamAuthentication": [
                                    {"name": "sender", "type": "bytes32"},
                                    {"name": "expiration", "type": "uint64"}
                                ]
                            },
                            "domain": {
                                "name": "Nado",
                                "version": "0.0.1",
                                "chainId": int(self.client.context.engine_client.chain_id),
                                "verifyingContract": str(self.client.context.engine_client.endpoint_addr)
                            },
                            "primaryType": "StreamAuthentication",
                            "message": {
                                "sender": sender_bytes_32,
                                "expiration": expiration
                            }
                        }
                        
                        # SDK의 pydantic 모델을 우회하고 eth_account로 직접 서명
                        encoded_data = encode_structured_data(auth_message)
                        signature = self.client.context.engine_client.signer.sign_message(encoded_data).signature.hex()
                        
                        await ws.send(json.dumps({
                            "method": "authenticate",
                            "id": 888,
                            "tx": {
                                "sender": self.subaccount_id,
                                "expiration": str(expiration)
                            },
                            "signature": signature
                        }))
                        
                        await ws.send(json.dumps({
                            "method": "subscribe", 
                            "stream": {"type": "order_update", "subaccount": self.subaccount_id},
                            "id": 999
                        }))
                        await ws.send(json.dumps({
                            "method": "subscribe",
                            "stream": {"type": "fill", "subaccount": self.subaccount_id, "product_id": None},
                            "id": 1000
                        }))
                        
                        logger.info("NADO WebSocket connected and subscribed.")
                        for pid, sym in self.market_product_ids.items():
                            await self._load_snapshot(session, sym, pid)

                        async for raw in ws:
                            if not self.is_running: break
                            msg = json.loads(raw)
                            
                            # 이슈 B-1: 체결 이벤트 식별을 위한 진단 로그
                            _debug_type = msg.get("type")
                            if not _debug_type:
                                strm = msg.get("stream")
                                if isinstance(strm, dict):
                                    _debug_type = strm.get("type")
                            _debug_type = (_debug_type or "").strip().lower()
                            if _debug_type in ("fill", "trade", "position_change", "account_order_updates", "order_update"):
                                logger.info(f"[NADO_WS_DIAG] type={_debug_type} keys={list(msg.keys())} data_keys={list(msg.get('data', {}).keys()) if isinstance(msg.get('data'), dict) else None}")

                            logger.debug("NADO WS recv: %s", raw[:800] if isinstance(raw, str) else raw)
                            if "result" in msg or (
                                "id" in msg
                                and "stream" not in msg
                                and "type" not in msg
                                and "digest" not in msg
                            ):
                                logger.info(f"NADO subscribe response: {msg}")  # Debug log
                                continue

                            # Nado 공개 이벤트는 루트에 type/product_id/bids/asks (docs.nado.xyz book_depth).
                            # 구버전/래핑 형식은 stream: { type, product_id } + data 가 있을 수 있음.
                            stream_info = msg.get("stream") if isinstance(msg.get("stream"), dict) else {}
                            pid = msg.get("product_id")
                            if pid is None and isinstance(stream_info, dict):
                                pid = stream_info.get("product_id")
                            m_type = (msg.get("type") or "").strip()
                            if not m_type and isinstance(stream_info, dict):
                                m_type = (stream_info.get("type") or "").strip()

                            inner = msg.get("data")
                            if isinstance(inner, dict) and inner:
                                data = inner
                            else:
                                data = msg

                            mt = (m_type or "").lower()
                            if pid is None:
                                # pid 없는 메시지 중 계정 이벤트(order_update/fill)만 처리
                                if mt in ("order_update", "account_order_updates", "fill"):
                                    logger.info(f"NADO Account Event Recv (no-pid): {data}")
                                    builder = _build_fill_event if mt == "fill" else _build_order_update_event
                                    await self.redis.publish(self.EVENT_CHANNEL, json.dumps(
                                        builder(data, self.product_ids)
                                    ))
                                continue
                            try:
                                pid = int(pid)
                            except (TypeError, ValueError):
                                continue

                            symbol = self.product_ids.get(pid)
                            if mt in ("account_order_updates", "order_update", "fill"):
                                if not symbol:
                                    logger.info("NADO Account Event Recv (unmapped pid=%s): %s", pid, data)
                                else:
                                    logger.info(f"NADO Account Event Recv: {data}")
                                builder = _build_fill_event if mt == "fill" else _build_order_update_event
                                await self.redis.publish(self.EVENT_CHANNEL, json.dumps(
                                    builder(data, self.product_ids)
                                ))
                                continue

                            symbol = self.market_product_ids.get(pid)
                            if not symbol:
                                continue

                            # book_depth: Nado 문서 — 스냅샷 timestamp 초과분만 적용; last_max_timestamp 갭 시 REST 재동기화
                            if mt in ("book_depth", "market_liquidity"):
                                max_ns = self._parse_ns_int(
                                    data.get("max_timestamp") or msg.get("max_timestamp")
                                )
                                last_max_ns = self._parse_ns_int(
                                    data.get("last_max_timestamp") or msg.get("last_max_timestamp")
                                )
                                if max_ns is None:
                                    if "bids" in data:
                                        self._apply_diff(symbol, "bids", data.get("bids", []))
                                    if "asks" in data:
                                        self._apply_diff(symbol, "asks", data.get("asks", []))
                                    await self._publish_current_book(symbol, session)
                                    continue
                                snap_ns = self._depth_snapshot_ns.get(symbol, 0)
                                enforce = self._depth_enforce_cutoff.get(symbol, False)
                                if enforce and snap_ns and max_ns <= snap_ns:
                                    logger.debug(
                                        "NADO skip book_depth (≤ snapshot) %s max_ns=%s snap_ns=%s",
                                        symbol, max_ns, snap_ns,
                                    )
                                    continue
                                prev = self._depth_prev_max_ns.get(symbol)
                                if prev is not None and last_max_ns is not None and last_max_ns != prev:
                                    logger.warning(
                                        "NADO book_depth gap %s last_max_ns=%s prev_max_ns=%s — REST resync",
                                        symbol, last_max_ns, prev,
                                    )
                                    rpid = self._symbol_to_pid.get(symbol)
                                    if rpid is not None:
                                        await self._load_snapshot(session, symbol, rpid)
                                    continue
                                if "bids" in data:
                                    self._apply_diff(symbol, "bids", data.get("bids", []))
                                if "asks" in data:
                                    self._apply_diff(symbol, "asks", data.get("asks", []))
                                self._depth_prev_max_ns[symbol] = max_ns
                                if enforce and max_ns > snap_ns:
                                    self._depth_enforce_cutoff[symbol] = False
                                self._last_ts[symbol] = max(self._last_ts.get(symbol, 0), max_ns / 1e6)
                                await self._publish_current_book(symbol, session)
                                continue

                            # 기타 이벤트: timestamp 단조(대략)로 오래된 패킷 드롭
                            raw_ts = msg.get("timestamp") or msg.get("ts")
                            tns = self._parse_ns_int(raw_ts)
                            if tns is not None:
                                msg_ts = tns / 1e6
                            else:
                                msg_ts = float(time.time() * 1000)
                            last = self._last_ts.get(symbol, 0)
                            if msg_ts + 0.001 < last:
                                continue
                            self._last_ts[symbol] = max(last, msg_ts)

                            # book_depth 외 — BBO 등
                            if mt in ("best_bid_offer", "bbo"):
                                b = (
                                    data.get("bid_price")
                                    or data.get("bid_price_x18")
                                    or data.get("bid_x18")
                                    or data.get("bid")
                                )
                                a = (
                                    data.get("ask_price")
                                    or data.get("ask_price_x18")
                                    or data.get("ask_x18")
                                    or data.get("ask")
                                )
                                if b is not None and a is not None:
                                    bb = self._from_x18(b)
                                    aa = self._from_x18(a)
                                    # 문서: 호가 없을 때 ask_price 는 매우 큰 값 — 로컬북 정리는 유효 스프드만
                                    if bb > 0 and aa > 0 and bb < aa and aa < 1e9:
                                        self._reconcile_book_top_with_bbo(symbol, bb, aa)
                                    ts_pub = time.time()
                                    last_bbo = self._last_bbo.get(symbol, {})
                                    if last_bbo.get("bid") != bb or last_bbo.get("ask") != aa:
                                        await self.redis.publish(self.QUOTES_CHANNEL, json.dumps({
                                            "type": "bbo", "symbol": symbol, "bid": bb, "ask": aa, "ts": ts_pub
                                        }))
                                        self._last_bbo[symbol] = {"bid": bb, "ask": aa, "ts": ts_pub}

                            await self._publish_current_book(symbol, session)

                except Exception as e:
                    if self.is_running:
                        logger.warning(f"NADO Connection Error, retrying: {e}")
                        await asyncio.sleep(2)
                    else: break

    # --- 기존 주문/잔고 처리 로직 (동일하게 유지) ---
    async def handle_place_order(self, cmd: Dict):
        symbol = cmd["symbol"]; side = cmd["side"]; amount = cmd["amount"]; price = cmd["price"]
        symbol_upper = symbol.upper()
        # "BTC" -> "BTC-PERP" (Vertex convention if needed, or use exact match)
        search_sym = symbol_upper if "-" in symbol_upper else f"{symbol_upper}-PERP"
        product_id = self._symbol_to_pid.get(search_sym)
        if product_id is None:
            # Fallback for common coins if map lookup fails
            if "BTC" in symbol_upper: product_id = 2
            elif "ETH" in symbol_upper: product_id = 4
            elif "HYPE" in symbol_upper: product_id = 16
            else:
                return {"status": "error", "reason": f"Unknown product for {symbol}"}
        
        owner = self.client.context.engine_client.signer.address
        side_sign = 1 if side.lower() == "buy" else -1
        amount_x18 = to_x18(amount) * side_sign
        
        MARKET_ORDER_SLIPPAGE = float(os.getenv("NADO_MARKET_ORDER_SLIPPAGE", "0.001"))
        
        # 가격 반올림: 소수점 자리수 유지 (기존 round() 정수 반올림 제거)
        PRICE_TICK_DECIMALS = {  # 코인별 호가 단위 소수점 자리수
            "BTC":  0,   # 1.0 단위
            "HYPE": 3,   # 0.001 단위
            "ETH":  1,   # 0.1 단위
        }

        # 시장가(IOC) 주문 시 가격 보정 (0으로 들어올 경우 슬리피지 적용)
        o_type = OrderType.IOC if cmd.get("order_type") == "market" else OrderType.DEFAULT
        market_bbo_bid = None
        market_bbo_ask = None
        market_bbo_age = None
        market_protect_price = None
        if o_type == OrderType.IOC and price <= 0:
            last_bbo = self._last_bbo.get(symbol, {})
            bbo_age = time.time() - (last_bbo.get("ts") or 0)
            market_bbo_bid = last_bbo.get("bid")
            market_bbo_ask = last_bbo.get("ask")
            market_bbo_age = bbo_age
            if bbo_age > 2.0:
                logger.warning(f"NADO BBO stale ({bbo_age:.1f}s) for {symbol}, skipping market order")
                return {"status": "error", "reason": f"stale_bbo age={bbo_age:.1f}s"}

            sym_key = symbol.upper().replace("_PERP", "").replace("-PERP", "")
            decimals = PRICE_TICK_DECIMALS.get(sym_key, 3)

            if side.lower() == "buy":
                base_px = last_bbo.get("ask") or 0
                price = base_px * (1 + MARKET_ORDER_SLIPPAGE) if base_px > 0 else 0
            else:
                base_px = last_bbo.get("bid") or 0
                price = base_px * (1 - MARKET_ORDER_SLIPPAGE) if base_px > 0 else 0
            
            if price > 0:
                price = round(price, decimals)
                market_protect_price = price
            
            if price <= 0:
                return {"status": "error", "reason": f"Market price unavailable for {symbol}"}
            logger.info(
                f"NADO Market Order Price Protection: {symbol} {side} "
                f"bbo={base_px} bbo_age={bbo_age:.2f}s protect={price} slippage={MARKET_ORDER_SLIPPAGE:.1%}"
            )

        order_params = OrderParams(
            sender=SubaccountParams(subaccount_owner=owner, subaccount_name=self.subaccount_name),
            priceX18=to_x18(price), amount=amount_x18,
            expiration=get_expiration_timestamp(10 if o_type == OrderType.IOC else 40),
            nonce=gen_order_nonce(), appendix=build_appendix(o_type),
        )
        try:
            res = self.client.market.place_order(PlaceOrderParams(product_id=product_id, order=order_params))
            logger.info(f"Order placed: {symbol} {side} {amount} @ {price}")
            
            # 응답 객체에서 order_id (digest) 추출
            order_id = None
            if hasattr(res, 'data') and hasattr(res.data, 'digest'):
                order_id = str(res.data.digest)
            elif hasattr(res, 'order_id') and res.order_id:
                order_id = str(res.order_id)
            elif isinstance(res, dict):
                order_id = str(res.get("order_id") or res.get("digest") or "")
            
            if not order_id and "digest='" in str(res):
                # 마지막 보루: 문자열 파싱 (regex 오타 수정: 0-0 → 0-9)
                import re
                match = re.search(r"digest='(0x[a-fA-F0-9]+)'", str(res))
                if match:
                    order_id = match.group(1)

            if not order_id:
                order_id = None

            # raw_submission: 깔끔한 JSON으로 저장 (SDK 문자열 대신 구조화된 정보)
            raw_submission_data = {
                "product_id": product_id,
                "symbol": symbol,
                "side": side,
                "amount": amount,
                "price": price,
                "protect_price": market_protect_price,
                "bbo_bid": market_bbo_bid,
                "bbo_ask": market_bbo_ask,
                "bbo_age": market_bbo_age,
                "slippage_limit": MARKET_ORDER_SLIPPAGE if o_type == OrderType.IOC else None,
                "order_type": cmd.get("order_type"),
                "client_order_id": cmd.get("client_order_id"),
                "digest": order_id,
            }

            logger.info(f"Order placed: {symbol} {side} {amount} @ {price} | Digest: {order_id}")
            return {
                "status": "success",
                "order_id": order_id,
                "client_order_id": cmd.get("client_order_id"),
                "correlation_id": cmd.get("correlation_id"),
                "raw_submission": raw_submission_data,
            }
        except Exception as e:
            logger.error(f"Order failed: {e}")
            return {"status": "error", "reason": str(e)}

    async def handle_get_balance(self, cmd: Dict):
        try:
            summary = self.client.subaccount.get_engine_subaccount_summary(self.subaccount_id)
            available = self._from_x18(summary.healths[0].health) if summary.healths else 0.0
            total = self._from_x18(summary.healths[2].assets) if len(summary.healths) >= 3 else 0.0
            return {"status": "success", "total": total, "available": available}
        except Exception as e: return {"status": "error", "reason": str(e)}

    async def handle_get_positions(self, cmd: Dict):
        try:
            summary = self.client.subaccount.get_engine_subaccount_summary(self.subaccount_id)
            positions = []
            price_map = {p.product_id: self._from_x18(p.oracle_price_x18) for p in summary.perp_products}
            for b in summary.perp_balances:
                qty = self._from_x18(b.balance.amount)
                if abs(qty) < 1e-8: continue
                mark_px = price_map.get(b.product_id, 0.0)
                v_quote = self._from_x18(b.balance.v_quote_balance)
                # Correct UPnL for Vertex/NADO = (Size * Mark Price) + VQuoteBalance
                upnl = (qty * mark_px) + v_quote
                entry_px = abs(v_quote / qty) if abs(qty) > 1e-12 else 0.0
                
                positions.append({
                    "product_id": b.product_id, 
                    "size": abs(qty), 
                    "side": "long" if qty > 0 else "short",
                    "entry_price": entry_px, 
                    "mark_price": mark_px, 
                    "unrealized_pnl": upnl
                })
            return {"status": "success", "positions": positions}
        except Exception as e: return {"status": "error", "reason": str(e)}

    async def handle_get_bbo_status(self, cmd: Dict):
        """Read-only order-BBO freshness check for strategy preflight."""
        symbol = str(cmd.get("symbol") or "").upper()
        try:
            max_age_seconds = float(cmd.get("max_age_seconds") or 2.0)
        except (TypeError, ValueError):
            max_age_seconds = 2.0

        if not symbol:
            return {
                "status": "error",
                "reason": "symbol_required",
                "fresh": False,
            }

        now = time.time()
        last_bbo = self._last_bbo.get(symbol, {}) or {}
        bid = last_bbo.get("bid")
        ask = last_bbo.get("ask")
        updated_at = last_bbo.get("ts")
        age_seconds = (now - updated_at) if updated_at else None

        if not bid or not ask:
            reason = "bbo_missing"
            fresh = False
        elif age_seconds is None:
            reason = "bbo_timestamp_missing"
            fresh = False
        elif age_seconds > max_age_seconds:
            reason = f"stale_bbo age={age_seconds:.3f}s"
            fresh = False
        else:
            reason = None
            fresh = True

        return {
            "status": "success",
            "symbol": symbol,
            "bid": bid,
            "ask": ask,
            "updated_at": updated_at,
            "age_seconds": age_seconds,
            "age_ms": (age_seconds * 1000.0) if age_seconds is not None else None,
            "fresh": fresh,
            "reason": reason,
            "max_age_seconds": max_age_seconds,
        }

    async def handle_get_order_by_digest(self, cmd: Dict):
        digest = cmd.get("order_id")
        if not digest:
            return {"status": "error", "reason": "missing_order_id"}
        try:
            product_id_hint = cmd.get("product_id")
            product_ids = []
            try:
                if product_id_hint is not None:
                    product_ids.append(int(product_id_hint))
            except (TypeError, ValueError):
                pass
            product_ids.extend(pid for pid in self.product_ids.keys() if pid not in product_ids)

            orders = []
            for pid in product_ids:
                try:
                    order = self.client.context.engine_client.get_order(pid, digest)
                    orders = [order]
                    break
                except Exception as e:
                    logger.debug("NADO get_order fallback miss pid=%s digest=%s: %s", pid, digest, e)

            result = self.client.market.get_historical_orders_by_digest([digest]) if not orders else None
            result_data = getattr(result, "data", result)
            if isinstance(result_data, dict):
                orders = result_data.get("orders") or result_data.get("data") or []
            elif isinstance(result_data, tuple) and len(result_data) == 2 and result_data[0] == "orders":
                orders = result_data[1] or []
            elif result_data is not None:
                orders = list(result_data or [])
            if not orders:
                for pid in product_ids:
                    try:
                        open_orders = self.client.market.get_subaccount_open_orders(pid, self.subaccount_id)
                        for open_order in getattr(open_orders, "orders", []) or []:
                            if str(getattr(open_order, "digest", "")) == str(digest):
                                orders = [open_order]
                                break
                        if orders:
                            break
                    except Exception as e:
                        logger.debug("NADO open order fallback failed pid=%s digest=%s: %s", pid, digest, e)

            if not orders:
                return {"status": "error", "reason": "not_found", "order_id": digest}

            order = orders[0]
            def _get(obj, *names):
                for name in names:
                    if isinstance(obj, dict) and name in obj:
                        return obj.get(name)
                    if hasattr(obj, name):
                        return getattr(obj, name)
                return None

            nested_order = _get(order, "order") or order
            product_id = _get(order, "product_id", "productId")
            price_x18 = _get(order, "price_x18", "priceX18", "price")
            amount = _get(order, "amount")
            side = _get(order, "side", "direction")
            order_type = _get(order, "order_type", "orderType", "type")
            
            _fill_px_raw = _get(order, "fill_price", "filled_price", "fillPrice", "filledPrice")
            _fill_qty_raw = _get(order, "filled_qty", "filledQty", "amount_filled", "amountFilled")
            _base_filled_raw = _get(order, "base_filled", "baseFilled")
            _quote_filled_raw = _get(order, "quote_filled", "quoteFilled")
            _fee_raw = _get(order, "fee")
            fill_price = self._from_x18(_fill_px_raw) if _fill_px_raw else None
            filled_qty = self._from_x18(_fill_qty_raw) if _fill_qty_raw else None
            if fill_price is None:
                fill_price = _derive_fill_price_from_base_quote_fee(
                    _base_filled_raw, _quote_filled_raw, _fee_raw
                )
            if filled_qty is None:
                filled_qty = self._from_x18(_base_filled_raw) if _base_filled_raw else None
            if filled_qty is not None:
                filled_qty = abs(filled_qty)
            
            if price_x18 is None:
                price_x18 = _get(nested_order, "price_x18", "priceX18", "price")
            if amount is None:
                amount = _get(nested_order, "amount")
            if side is None:
                side = _get(nested_order, "side", "direction")
            if order_type is None:
                order_type = _get(nested_order, "order_type", "orderType", "type")
            return {
                "status": "success",
                "order_id": digest,
                "order": {
                    "digest": _get(order, "digest", "order_id", "orderId") or digest,
                    "product_id": product_id,
                    "status": _get(order, "status", "reason", "state") or "filled", # Historical orders are mostly filled/cancelled
                    "fill_price": fill_price,
                    "filled_qty": filled_qty,
                    "base_filled": self._from_x18(_base_filled_raw) if _base_filled_raw else None,
                    "quote_filled": self._from_x18(_quote_filled_raw) if _quote_filled_raw else None,
                    "fee": self._from_x18(_fee_raw) if _fee_raw else None,
                    "price_x18": price_x18,
                    "amount": amount,
                    "side": side,
                    "order_type": order_type,
                    "timestamp": _get(order, "timestamp", "created_at", "createdAt"),
                    "submission_idx": _get(order, "submission_idx", "submissionIdx"),
                    "nonce": _get(order, "nonce") or _get(nested_order, "nonce"),
                    "raw_repr": str(order),
                },
            }
        except Exception as e:
            return {"status": "error", "reason": str(e), "order_id": digest}

    def _normalize_open_order(self, order: Any, product_id: int) -> Dict:
        def _get(obj, *names):
            for name in names:
                if isinstance(obj, dict) and name in obj:
                    return obj.get(name)
                if hasattr(obj, name):
                    return getattr(obj, name)
            return None

        nested_order = _get(order, "order") or order
        raw_amount = _get(order, "amount")
        if raw_amount is None:
            raw_amount = _get(nested_order, "amount")
        side = _get(order, "side", "direction")
        if side is None and raw_amount is not None:
            try:
                signed_amount = float(raw_amount)
                if signed_amount > 0:
                    side = "buy"
                elif signed_amount < 0:
                    side = "sell"
            except (TypeError, ValueError):
                pass

        price_x18 = _get(order, "price_x18", "priceX18", "price")
        if price_x18 is None:
            price_x18 = _get(nested_order, "price_x18", "priceX18", "price")
        order_type = _get(order, "order_type", "orderType", "type")
        if order_type is None:
            order_type = _get(nested_order, "order_type", "orderType", "type") or "limit"

        return {
            "digest": _get(order, "digest", "order_id", "orderId"),
            "product_id": product_id,
            "coin": self.product_ids.get(product_id),
            "status": _get(order, "status", "reason", "state") or "submitted",
            "price_x18": price_x18,
            "amount": raw_amount,
            "side": side,
            "order_type": order_type,
            "timestamp": _get(order, "timestamp", "created_at", "createdAt"),
            "submission_idx": _get(order, "submission_idx", "submissionIdx"),
            "nonce": _get(order, "nonce") or _get(nested_order, "nonce"),
            "raw_repr": str(order),
        }

    async def handle_recover_open_orders(self, cmd: Dict):
        try:
            loop = asyncio.get_running_loop()
            started = time.monotonic()
            try:
                per_product_timeout = float(cmd.get("per_product_timeout") or 3.0)
            except (TypeError, ValueError):
                per_product_timeout = 3.0
            per_product_timeout = max(0.5, per_product_timeout)
            try:
                batch_timeout = float(cmd.get("batch_timeout") or max(5.0, per_product_timeout * 2))
            except (TypeError, ValueError):
                batch_timeout = max(5.0, per_product_timeout * 2)
            batch_timeout = max(1.0, batch_timeout)

            product_id_filter = cmd.get("product_id")
            product_ids = []
            try:
                if product_id_filter is not None:
                    product_ids.append(int(product_id_filter))
            except (TypeError, ValueError):
                pass
            product_ids.extend(pid for pid in self.product_ids.keys() if pid not in product_ids)

            recovered_orders = []
            errors = []
            logger.info(
                "NADO recover_open_orders start products=%s batch_timeout=%.1fs timeout_per_product=%.1fs",
                len(product_ids),
                batch_timeout,
                per_product_timeout,
            )

            used_batch = False
            batch_failed = False
            try:
                multi_open_orders = await asyncio.wait_for(
                    loop.run_in_executor(
                        None,
                        lambda: self.client.market.get_subaccount_multi_products_open_orders(
                            product_ids,
                            self.subaccount_id,
                        ),
                    ),
                    timeout=batch_timeout,
                )
                for product_orders in getattr(multi_open_orders, "product_orders", []) or []:
                    pid = getattr(product_orders, "product_id", None)
                    if pid is None and isinstance(product_orders, dict):
                        pid = product_orders.get("product_id")
                    try:
                        pid = int(pid)
                    except (TypeError, ValueError):
                        errors.append({"product_id": pid, "error": "missing_product_id"})
                        continue
                    orders = (
                        product_orders.get("orders")
                        if isinstance(product_orders, dict)
                        else getattr(product_orders, "orders", [])
                    )
                    for order in orders or []:
                        normalized = self._normalize_open_order(order, pid)
                        if normalized.get("digest"):
                            recovered_orders.append(normalized)
                used_batch = True
            except asyncio.TimeoutError:
                batch_failed = True
                errors.append({"product_id": "multi", "error": "timeout"})
                logger.debug("NADO recover_open_orders multi-product query timed out")
            except Exception as e:
                batch_failed = True
                errors.append({"product_id": "multi", "error": str(e)})
                logger.debug("NADO recover_open_orders multi-product query failed: %s", e)

            if batch_failed:
                for pid in product_ids:
                    try:
                        open_orders = await asyncio.wait_for(
                            loop.run_in_executor(
                                None,
                                lambda product_id=pid: self.client.market.get_subaccount_open_orders(
                                    product_id,
                                    self.subaccount_id,
                                ),
                            ),
                            timeout=per_product_timeout,
                        )
                        for order in getattr(open_orders, "orders", []) or []:
                            normalized = self._normalize_open_order(order, pid)
                            if normalized.get("digest"):
                                recovered_orders.append(normalized)
                    except asyncio.TimeoutError:
                        errors.append({"product_id": pid, "error": "timeout"})
                        logger.debug("NADO recover_open_orders timed out pid=%s", pid)
                    except Exception as e:
                        errors.append({"product_id": pid, "error": str(e)})
                        logger.debug("NADO recover_open_orders failed pid=%s: %s", pid, e)
            elapsed_ms = (time.monotonic() - started) * 1000
            for order in recovered_orders[:5]:
                logger.info(
                    "NADO recover_open_orders order coin=%s pid=%s digest=%s price_x18=%s amount=%s",
                    order.get("coin"),
                    order.get("product_id"),
                    str(order.get("digest"))[:16],
                    order.get("price_x18"),
                    order.get("amount"),
                )
            logger.info(
                "NADO recover_open_orders mode=%s scanned=%s recovered=%s errors=%s elapsed_ms=%.0f",
                "batch" if used_batch else "fallback",
                len(product_ids),
                len(recovered_orders),
                len(errors),
                elapsed_ms,
            )
            return {
                "status": "success",
                "orders": recovered_orders,
                "count": len(recovered_orders),
                "elapsed_ms": elapsed_ms,
                "mode": "batch" if used_batch else "fallback",
                "errors": errors[:10],
            }
        except Exception as e:
            return {"status": "error", "reason": str(e)}

    @property
    def subaccount_id(self):
        owner = self.client.context.engine_client.signer.address
        return subaccount_to_hex(SubaccountParams(subaccount_owner=owner, subaccount_name=self.subaccount_name))

    async def run(self):
        await self.connect()
        pubsub = self.redis.pubsub()
        await pubsub.subscribe(self.COMMAND_CHANNEL)
        async def heartbeat():
            while self.is_running:
                try: await self.redis.publish(self.HEARTBEAT_CHANNEL, json.dumps({"worker": "nado", "status": "alive", "ts": time.time()}))
                except: pass
                await asyncio.sleep(5)
        tasks = [asyncio.create_task(heartbeat()), asyncio.create_task(self.stream_market_data())]
        logger.info("NADO Worker loop started.")
        try:
            while self.is_running:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg:
                    try:
                        cmd = json.loads(msg["data"])
                        correlation_id = cmd.get("correlation_id")
                        cmd_type = cmd.get("type")
                        if cmd_type == "place_order": result = await self.handle_place_order(cmd)
                        elif cmd_type == "get_balance": result = await self.handle_get_balance(cmd)
                        elif cmd_type == "get_positions": result = await self.handle_get_positions(cmd)
                        elif cmd_type == "get_bbo_status": result = await self.handle_get_bbo_status(cmd)
                        elif cmd_type == "get_order_by_digest": result = await self.handle_get_order_by_digest(cmd)
                        elif cmd_type == "recover_open_orders": result = await self.handle_recover_open_orders(cmd)
                        else: result = {"status": "error", "reason": "unknown_command"}
                        result["correlation_id"] = correlation_id
                        await self.redis.publish(self.EVENT_CHANNEL, json.dumps(result))
                    except Exception as e: logger.error(f"Error processing command: {e}")
        finally:
            self.is_running = False
            for t in tasks: t.cancel()
            await pubsub.unsubscribe(); await self.redis.close()

if __name__ == "__main__":
    worker = NadoWorker()
    asyncio.run(worker.run())
