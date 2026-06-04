import asyncio
import asyncpg
import logging
import os
import time
from datetime import datetime, timezone
from typing import List, Optional, Dict

logger = logging.getLogger(__name__)

class TimescaleCollector:
    """
    TimescaleDB향 틱 데이터 수집기
    - Batch Insert를 통한 성능 최적화
    - 지연 시간(Latency) 자동 계산
    """
    def __init__(self, db_config: Dict, batch_size: int = 100, flush_interval: float = 1.0, enabled: bool = True):
        self.db_config = db_config
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.enabled = enabled
        
        self.buffer: List[tuple] = []
        self.pool: Optional[asyncpg.Pool] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._flush_task: Optional[asyncio.Task] = None
        self._lock: Optional[asyncio.Lock] = None

    async def start(self):
        """DB 커넥션 풀 초기화 및 백그라운드 플러시 루프 시작"""
        # 이 스레드의 루프에 asyncio 기본형 바인딩
        self._stop_event = asyncio.Event()
        self._lock = asyncio.Lock()
        try:
            self.pool = await asyncpg.create_pool(**self.db_config)
            logger.info(
                "TimescaleDB connection pool created (tick_db_write_enabled=%s).",
                self.enabled,
            )
            self._flush_task = asyncio.create_task(self._periodic_flush())
        except Exception as e:
            logger.error(f"Failed to start TimescaleCollector: {e}")
            raise

    async def stop(self):
        """남은 데이터 플러시 및 리소스 정리"""
        self._stop_event.set()
        if self._flush_task:
            await self._flush_task
        if self.pool:
            await self.pool.close()
            logger.info("TimescaleDB connection pool closed.")

    def add_tick(self, symbol: str, exchange: str, bid: float, ask: float, 
                 received_at: float, exchange_ts: Optional[float] = None):
        """
        틱 데이터를 버퍼에 추가 (동기 함수)
        - received_at: 봇 수신 시점 (time.time())
        - exchange_ts: 거래소 발생 시점 (time.time() 단위, 초)
        """
        if not self.enabled:
            return

        now = time.time()
        
        # 지연 시간 계산 (ms)
        latency_net = int((received_at - exchange_ts) * 1000) if exchange_ts else None
        latency_proc = int((now - received_at) * 1000)
        
        # DB 저장을 위한 튜플 생성 (스키마 순서 일치)
        # time, received_at, exchange_ts, symbol, exchange, bid, ask, latency_net, latency_proc
        record = (
            datetime.fromtimestamp(now, tz=timezone.utc),
            datetime.fromtimestamp(received_at, tz=timezone.utc),
            datetime.fromtimestamp(exchange_ts, tz=timezone.utc) if exchange_ts else None,
            symbol,
            exchange,
            bid,
            ask,
            latency_net,
            latency_proc
        )
        
        # 버퍼에 추가 (스레드 안전을 위해 리스트 append는 원자적)
        self.buffer.append(record)
        
    def push(self, *args, **kwargs):
        """add_tick에 대한 하위 호환성 에일리어스"""
        return self.add_tick(*args, **kwargs)
        
        # 주기적 플러셔(_periodic_flush)가 백그라운드 루프에서 주기적으로 처리하도록 위임함
        # (멀티스레드 환경에서 여기서 직접 asyncio.create_task를 호출하면 event loop 충돌이 발생)

    async def flush(self):
        """버퍼의 데이터를 DB에 저장"""
        if not self.buffer or not self.pool or not self._lock:
            return

        async with self._lock:
            to_insert = self.buffer[:]
            self.buffer.clear()

        try:
            async with self.pool.acquire() as conn:
                # copy_records_to_table은 대량 삽입 시 훨씬 빠름
                await conn.copy_records_to_table(
                    'ticks', 
                    records=to_insert,
                    columns=['time', 'received_at', 'exchange_ts', 'symbol', 'exchange', 'bid', 'ask', 'latency_net', 'latency_proc']
                )
                if len(to_insert) > 50: # 대량 저장 시에만 로그
                    logger.debug(f"Inserted {len(to_insert)} ticks to TimescaleDB.")
        except Exception as e:
            logger.error(f"Failed to flush ticks to TimescaleDB: {e}")
            # 에러 발생 시 버퍼에 다시 복구 (선택 사항)
            async with self._lock:
                self.buffer.extend(to_insert)

    async def _periodic_flush(self):
        """주기적으로 버퍼 확인 및 플러시"""
        while self._stop_event and not self._stop_event.is_set():
            try:
                await asyncio.sleep(self.flush_interval)
                await self.flush()
            except Exception as e:
                logger.error(f"Error in periodic flush: {e}")
        
        # 종료 전 마지막 플러시
        await self.flush()

# --- 테스트용 메인 함수 ---
async def test_collector():
    logging.basicConfig(level=logging.INFO)
    db_cfg = {
        "user": os.getenv("TIMESCALE_USER", "postgres"),
        "password": os.getenv("TIMESCALE_PASSWORD", ""),
        "database": os.getenv("TIMESCALE_DATABASE", "postgres"),
        "host": os.getenv("TIMESCALE_HOST", "localhost"),
        "port": int(os.getenv("TIMESCALE_PORT", "5432")),
    }
    
    collector = TimescaleCollector(db_cfg, batch_size=10, flush_interval=2.0)
    await collector.start()
    
    logger.info("Starting test tick generation...")
    for i in range(25):
        received = time.time()
        ex_ts = received - 0.05 # 50ms network latency
        collector.add_tick("BTC", "grvt", 70000.0 + i, 70001.0 + i, received, ex_ts)
        await asyncio.sleep(0.1)
    
    await asyncio.sleep(3) # 플러시 대기
    await collector.stop()
    logger.info("Test finished.")

if __name__ == "__main__":
    asyncio.run(test_collector())
