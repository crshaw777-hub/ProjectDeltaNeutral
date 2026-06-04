import logging
import asyncio
import asyncpg
import os

# eth-account 호환성 패치 (1회만)
try:
    import eth_account.messages
    if not hasattr(eth_account.messages, "encode_structured_data"):
        eth_account.messages.encode_structured_data = eth_account.messages.encode_typed_data
except Exception:
    pass

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DB_CONFIG = {
    "user":     os.getenv("TIMESCALE_USER",     "postgres"),
    "password": os.getenv("TIMESCALE_PASSWORD", ""),
    "database": os.getenv("TIMESCALE_DATABASE", "postgres"),
    "host":     os.getenv("TIMESCALE_HOST",     "localhost"),
    "port":     int(os.getenv("TIMESCALE_PORT", "5432")),
}


async def _ensure_view(conn, view_name: str, ddl: str):
    """뷰가 없을 때만 생성, 있으면 유지."""
    exists = await conn.fetchval("""
        SELECT count(*) FROM timescaledb_information.continuous_aggregates
        WHERE view_name = $1
    """, view_name)
    if exists == 0:
        await conn.execute(ddl)
        logger.info(f"View '{view_name}' created.")
    else:
        logger.info(f"View '{view_name}' already exists, skipping.")


async def _ensure_refresh_policy(conn, view: str, start: str, end: str, schedule: str):
    """Refresh policy가 없을 때만 추가 (mat_hypertable_id 기준으로 정확하게 체크)."""
    mat_id = await conn.fetchval("""
        SELECT h.id
        FROM _timescaledb_catalog.hypertable h
        JOIN timescaledb_information.continuous_aggregates ca
          ON ca.materialization_hypertable_name = h.table_name
        WHERE ca.view_name = $1
    """, view)

    if mat_id is None:
        logger.warning(f"Cannot find mat_hypertable_id for '{view}', skipping policy.")
        return

    exists = await conn.fetchval("""
        SELECT count(*) FROM timescaledb_information.jobs
        WHERE proc_name = 'policy_refresh_continuous_aggregate'
          AND (config->>'mat_hypertable_id')::int = $1
    """, mat_id)

    if exists == 0:
        await conn.execute(
            f"SELECT add_continuous_aggregate_policy("
            f"'{view}', "
            f"start_offset      => INTERVAL '{start}', "
            f"end_offset        => INTERVAL '{end}', "
            f"schedule_interval => INTERVAL '{schedule}'"
            f");"
        )
        logger.info(f"Refresh policy added: {view}")
    else:
        logger.info(f"Refresh policy already exists: {view}, skipping.")


async def init_db():
    conn = await asyncpg.connect(**DB_CONFIG)
    logger.info("Connected to TimescaleDB.")

    try:
        # ── 1. ticks 테이블 ──────────────────────────────────────
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS ticks (
                time         TIMESTAMPTZ NOT NULL,
                received_at  TIMESTAMPTZ NOT NULL,
                exchange_ts  TIMESTAMPTZ,
                symbol       TEXT        NOT NULL,
                exchange     TEXT        NOT NULL,
                bid          NUMERIC,
                ask          NUMERIC,
                latency_net  INTEGER,
                latency_proc INTEGER
            );
        """)
        logger.info("Table 'ticks' ensured.")

        # ── 2. Hypertable ────────────────────────────────────────
        is_ht = await conn.fetchval("""
            SELECT count(*) FROM _timescaledb_catalog.hypertable
            WHERE table_name = 'ticks'
        """)
        if is_ht == 0:
            await conn.execute(
                "SELECT create_hypertable('ticks', 'time', if_not_exists => TRUE);"
            )
            logger.info("'ticks' converted to Hypertable.")
        else:
            logger.info("'ticks' is already a Hypertable.")

        # ── 3. 인덱스 ────────────────────────────────────────────
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ticks_symbol_time "
            "ON ticks (symbol, time DESC);"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ticks_exchange_time "
            "ON ticks (exchange, time DESC);"
        )
        logger.info("Indexes ensured.")

        # ── 4. orders 테이블 ─────────────────────────────────────
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                ts              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                id              SERIAL,
                exchange        TEXT    NOT NULL,
                coin            TEXT,
                side            TEXT,
                order_type      TEXT,
                qty             NUMERIC,
                order_price     NUMERIC,
                fill_price      NUMERIC,
                status          TEXT    NOT NULL,
                order_id        TEXT,
                client_order_id TEXT,
                cycle_id        INTEGER,
                source          TEXT DEFAULT 'bot',
                is_recovered    BOOLEAN DEFAULT FALSE,
                raw_data        JSONB,
                note            TEXT,
                PRIMARY KEY (ts, id)
            );
        """)
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS raw_submission JSONB")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS raw_update JSONB")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS raw_filled JSONB")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS is_recovered BOOLEAN DEFAULT FALSE")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS submitted_at TIMESTAMPTZ")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS filled_at TIMESTAMPTZ")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS ingest_source TEXT")
        await conn.execute("ALTER TABLE orders ALTER COLUMN coin DROP NOT NULL")
        await conn.execute("ALTER TABLE orders ALTER COLUMN side DROP NOT NULL")
        await conn.execute("ALTER TABLE orders ALTER COLUMN order_type DROP NOT NULL")
        await conn.execute("ALTER TABLE orders ALTER COLUMN qty DROP NOT NULL")
        try:
            await conn.execute(
                "SELECT create_hypertable('orders', 'ts', if_not_exists => TRUE);"
            )
        except Exception as e:
            logger.info(f"orders hypertable note: {e}")
        logger.info("Table 'orders' ensured.")

        # ── 5. cycles 테이블 ─────────────────────────────────────
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS cycles (
                entry_time    TIMESTAMPTZ NOT NULL,
                id            SERIAL,
                exit_time     TIMESTAMPTZ,
                coin          TEXT    NOT NULL,
                exch_a        TEXT    NOT NULL,
                exch_b        TEXT    NOT NULL,
                side_a        TEXT    NOT NULL,
                side_b        TEXT    NOT NULL,
                qty           NUMERIC NOT NULL,
                entry_px_a    NUMERIC,
                entry_px_b    NUMERIC,
                exit_px_a     NUMERIC,
                exit_px_b     NUMERIC,
                entry_spread  NUMERIC,
                exit_spread   NUMERIC,
                volume_usd    NUMERIC,
                gross_pnl     NUMERIC,
                fee_total     NUMERIC,
                net_pnl       NUMERIC,
                reason        TEXT,
                entry_bid_a   NUMERIC,
                entry_ask_a   NUMERIC,
                entry_bid_b   NUMERIC,
                entry_ask_b   NUMERIC,
                PRIMARY KEY (entry_time, id)
            );
        """)
        try:
            await conn.execute(
                "SELECT create_hypertable('cycles', 'entry_time', if_not_exists => TRUE);"
            )
        except Exception as e:
            logger.info(f"cycles hypertable note: {e}")
        logger.info("Table 'cycles' ensured.")

        # ── 6. execution_snapshots 테이블 ────────────────────────
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS execution_snapshots (
                id                SERIAL PRIMARY KEY,
                event_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                monotonic_ms      NUMERIC,
                exchange_event_at TIMESTAMPTZ,
                cycle_id          INTEGER,
                signal_id         TEXT,
                attempt_id        TEXT,
                stage             TEXT,
                scope             TEXT,
                leg               TEXT,
                coin              TEXT,
                exch_a            TEXT,
                exch_b            TEXT,
                exchange          TEXT,
                side_a            TEXT,
                side_b            TEXT,
                side              TEXT,
                qty               NUMERIC,
                order_id          TEXT,
                client_order_id   TEXT,
                bid_a             NUMERIC,
                ask_a             NUMERIC,
                bid_b             NUMERIC,
                ask_b             NUMERIC,
                age_a             NUMERIC,
                age_b             NUMERIC,
                age_diff          NUMERIC,
                bbo_source_a      TEXT,
                bbo_source_b      TEXT,
                spread            NUMERIC,
                target_spread     NUMERIC,
                spread_type       TEXT,
                spread_formula    TEXT,
                denominator_price NUMERIC,
                long_close_px     NUMERIC,
                short_close_px    NUMERIC,
                reason            TEXT,
                blocked_reason    TEXT,
                raw_context       JSONB
            );
        """)
        logger.info("Table 'execution_snapshots' ensured.")

        # ── 7. Continuous Aggregates ─────────────────────────────
        await _ensure_view(conn, 'ticks_summary_1s', """
            CREATE MATERIALIZED VIEW ticks_summary_1s
            WITH (timescaledb.continuous = true) AS
            SELECT
                time_bucket('1 second', time) AS bucket,
                symbol, exchange,
                avg(bid)        AS avg_bid,
                max(bid)        AS max_bid,
                min(bid)        AS min_bid,
                last(bid, time) AS last_bid,
                avg(ask)        AS avg_ask,
                max(ask)        AS max_ask,
                min(ask)        AS min_ask,
                last(ask, time) AS last_ask,
                count(*)        AS tick_count
            FROM ticks
            GROUP BY 1, 2, 3
            WITH NO DATA;
        """)

        await _ensure_view(conn, 'ticks_summary_10s', """
            CREATE MATERIALIZED VIEW ticks_summary_10s
            WITH (timescaledb.continuous = true) AS
            SELECT
                time_bucket('10 seconds', time) AS bucket,
                symbol, exchange,
                avg(bid)        AS avg_bid,
                max(bid)        AS max_bid,
                min(bid)        AS min_bid,
                last(bid, time) AS last_bid,
                avg(ask)        AS avg_ask,
                max(ask)        AS max_ask,
                min(ask)        AS min_ask,
                last(ask, time) AS last_ask,
                count(*)        AS tick_count
            FROM ticks
            GROUP BY 1, 2, 3
            WITH NO DATA;
        """)

        await _ensure_view(conn, 'ticks_summary_1m', """
            CREATE MATERIALIZED VIEW ticks_summary_1m
            WITH (timescaledb.continuous = true) AS
            SELECT
                time_bucket('1 minute', time) AS bucket,
                symbol, exchange,
                avg(bid)        AS avg_bid,
                max(bid)        AS max_bid,
                min(bid)        AS min_bid,
                last(bid, time) AS last_bid,
                avg(ask)        AS avg_ask,
                max(ask)        AS max_ask,
                min(ask)        AS min_ask,
                last(ask, time) AS last_ask,
                count(*)        AS tick_count
            FROM ticks
            GROUP BY 1, 2, 3
            WITH NO DATA;
        """)

        # ── 8. Refresh Policies ──────────────────────────────────
        await _ensure_refresh_policy(conn,
            view='ticks_summary_1s',
            start='10 minutes', end='1 second', schedule='2 minutes'
        )
        await _ensure_refresh_policy(conn,
            view='ticks_summary_10s',
            start='1 hour', end='10 seconds', schedule='2 minutes'
        )
        await _ensure_refresh_policy(conn,
            view='ticks_summary_1m',
            start='1 hour', end='1 minute', schedule='2 minutes'
        )

        # ── 9. Compression Policies ──────────────────────────────
        try:
            await conn.execute("""
                ALTER TABLE ticks SET (
                    timescaledb.compress,
                    timescaledb.compress_segmentby = 'symbol, exchange'
                )
            """)
            await conn.execute(
                "SELECT add_compression_policy('ticks', INTERVAL '7 days')"
            )
            logger.info("Compression policy added: ticks")
        except Exception as e:
            logger.info(f"ticks compression note: {e}")

        for view in ['ticks_summary_10s', 'ticks_summary_1m']:
            try:
                await conn.execute(
                    f"ALTER MATERIALIZED VIEW {view} "
                    f"SET (timescaledb.compress)"
                )
                await conn.execute(
                    f"SELECT add_compression_policy('{view}', INTERVAL '14 days')"
                )
                logger.info(f"Compression policy added: {view}")
            except Exception as e:
                logger.info(f"{view} compression note: {e}")

        # ── 10. Retention Policies ───────────────────────────────
        try:
            await conn.execute(
                "SELECT add_retention_policy('ticks_summary_1s', INTERVAL '14 days')"
            )
            logger.info("Retention policy added: ticks_summary_1s")
        except Exception as e:
            logger.info(f"Retention policy note: {e}")

        # ── 11. 초기 Refresh ─────────────────────────────────────
        logger.info("Refreshing aggregates (last 2 days only)...")
        for view in ['ticks_summary_1s', 'ticks_summary_10s', 'ticks_summary_1m']:
            try:
                await conn.execute(
                    f"CALL refresh_continuous_aggregate("
                    f"'{view}', NOW() - INTERVAL '2 days', NOW())"
                )
                logger.info(f"Refreshed: {view}")
            except Exception as e:
                logger.warning(f"Refresh failed ({view}): {e}")

        logger.info("✅ DB Initialization complete.")

    except Exception as e:
        logger.error(f"Initialization failed: {e}")
        raise
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(init_db())
