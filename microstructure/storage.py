"""Microstructure 专用存储层。

复用通用 Store 作为运行时断点续跑 checkpoint，另在 PostgreSQL 中落地
设计文档的类型化结果表 microstructure_state / microstructure_event。
SQLite 模式（未传 --db）下仅保留 checkpoint，不写类型化结果表。
"""
import json
import uuid
from datetime import datetime, timezone

from detection_common.storage import Store


def _ts(value):
    if value is None:
        return None
    return datetime.fromtimestamp(value, tz=timezone.utc)


class MicrostructureStore:
    def __init__(self, detector_name, state_file=None, db=None):
        self.checkpoint = Store(detector_name, state_file, db)
        self.profile = detector_name.removeprefix('microstructure_')
        self.result_conn = None
        if db is not None:
            import psycopg2
            self.result_conn = psycopg2.connect(**db)
            self._create_result_tables()

    def _create_result_tables(self):
        cur = self.result_conn.cursor()
        cur.execute('''
            CREATE TABLE IF NOT EXISTS microstructure_state (
                id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                symbol              TEXT NOT NULL,
                profile             TEXT NOT NULL,
                trade_date          DATE NOT NULL,
                first_trade_id      TEXT NOT NULL,
                last_trade_id       TEXT,
                price               NUMERIC NOT NULL,
                size                BIGINT NOT NULL,
                count               INTEGER NOT NULL,
                first_event_time    TIMESTAMPTZ NOT NULL,
                last_event_time     TIMESTAMPTZ NOT NULL,
                duration_ms         BIGINT NOT NULL DEFAULT 0,
                noise_gap_count     INTEGER NOT NULL DEFAULT 0,
                status              TEXT NOT NULL DEFAULT 'ACTIVE',
                side                TEXT,
                l1_valid            BOOLEAN NOT NULL DEFAULT FALSE,
                bid_min             NUMERIC,
                ask_max             NUMERIC,
                config_version      TEXT NOT NULL,
                raw_ticks           JSONB NOT NULL DEFAULT '[]'::jsonb,
                truncated           BOOLEAN NOT NULL DEFAULT FALSE,
                created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CONSTRAINT uq_microstructure_state_cluster
                    UNIQUE (symbol, profile, trade_date, first_trade_id),
                CONSTRAINT ck_microstructure_state_profile
                    CHECK (profile IN ('absorption', 'split')),
                CONSTRAINT ck_microstructure_state_status
                    CHECK (status IN ('ACTIVE', 'CONFIRMED', 'INVALIDATED', 'EXPIRED'))
            )
        ''')
        cur.execute('''
            CREATE TABLE IF NOT EXISTS microstructure_event (
                id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                event_id            UUID NOT NULL UNIQUE,
                symbol              TEXT NOT NULL,
                profile             TEXT NOT NULL,
                trade_date          DATE NOT NULL,
                first_trade_id      TEXT NOT NULL,
                event_type          TEXT NOT NULL,
                event_time          TIMESTAMPTZ NOT NULL,
                recorded_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                price               NUMERIC NOT NULL,
                size                BIGINT NOT NULL,
                count               INTEGER NOT NULL,
                duration_ms         BIGINT NOT NULL DEFAULT 0,
                side                TEXT,
                reason              TEXT NOT NULL,
                evidence            JSONB NOT NULL DEFAULT '{}'::jsonb,
                config_version      TEXT NOT NULL,
                idempotency_key     TEXT NOT NULL UNIQUE,
                CONSTRAINT ck_microstructure_event_profile
                    CHECK (profile IN ('absorption', 'split')),
                CONSTRAINT ck_microstructure_event_type
                    CHECK (event_type IN (
                        'CLUSTER_DETECTED',
                        'CLUSTER_EXTENDED',
                        'CLUSTER_CONFIRMED',
                        'CLUSTER_INVALIDATED',
                        'CLUSTER_EXPIRED'
                    ))
            )
        ''')
        # Raw market quotes can exceed the former numeric(18,8) limit.
        # Only migrate constrained columns; avoid taking DDL locks on every start.
        cur.execute("""SELECT table_name, column_name FROM information_schema.columns
            WHERE table_schema=current_schema()
              AND ((table_name='microstructure_state' AND column_name IN ('price','bid_min','ask_max'))
                OR (table_name='microstructure_event' AND column_name='price'))
              AND numeric_precision IS NOT NULL""")
        constrained = cur.fetchall()
        if constrained:
            from psycopg2 import sql
            cur.execute("SET LOCAL lock_timeout = '5s'")
            for table, column in constrained:
                cur.execute(sql.SQL('ALTER TABLE {} ALTER COLUMN {} TYPE NUMERIC').format(
                    sql.Identifier(table), sql.Identifier(column)))
        cur.execute('CREATE INDEX IF NOT EXISTS idx_microstructure_state_symbol_date '
                    'ON microstructure_state (symbol, trade_date DESC)')
        cur.execute('CREATE INDEX IF NOT EXISTS idx_microstructure_state_active '
                    'ON microstructure_state (profile, updated_at DESC) WHERE status = \'ACTIVE\'')
        cur.execute('CREATE INDEX IF NOT EXISTS idx_microstructure_event_symbol_time '
                    'ON microstructure_event (symbol, event_time DESC)')
        cur.execute('CREATE INDEX IF NOT EXISTS idx_microstructure_event_cluster '
                    'ON microstructure_event (symbol, profile, trade_date, first_trade_id, event_time)')
        self.result_conn.commit()
        cur.close()

    def load(self, symbol):
        return self.checkpoint.load(symbol)

    def save(self, symbol, state, events):
        emitted = self.checkpoint.save(symbol, state, events)
        if self.result_conn is not None:
            self._write_results(symbol, state, emitted)
        return emitted

    def close(self):
        self.checkpoint.close()
        if self.result_conn is not None:
            self.result_conn.close()

    def _write_results(self, symbol, state, events):
        profile = self.profile
        trade_date = state['trade_date']
        with self.result_conn:
            cur = self.result_conn.cursor()
            cluster = state.get('cluster')
            if cluster:
                self._upsert_state(cur, symbol, profile, trade_date, cluster)
            for event in events:
                self._insert_event(cur, symbol, profile, trade_date, event)
            cur.close()

    def _upsert_state(self, cur, symbol, profile, trade_date, cluster):
        config_version = cluster.get('config_version', 'v1')
        cur.execute('''
            INSERT INTO microstructure_state
                (symbol, profile, trade_date, first_trade_id, last_trade_id, price, size,
                 count, first_event_time, last_event_time, duration_ms, noise_gap_count,
                 status, side, l1_valid, bid_min, ask_max, config_version, raw_ticks, truncated)
            VALUES (%s,%s,%s,%s,%s,%s::numeric,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::numeric,%s::numeric,%s,%s::jsonb,%s)
            ON CONFLICT (symbol, profile, trade_date, first_trade_id)
            DO UPDATE SET
                last_trade_id = EXCLUDED.last_trade_id,
                price = EXCLUDED.price, size = EXCLUDED.size, count = EXCLUDED.count,
                first_event_time = EXCLUDED.first_event_time,
                last_event_time = EXCLUDED.last_event_time,
                duration_ms = EXCLUDED.duration_ms, noise_gap_count = EXCLUDED.noise_gap_count,
                status = EXCLUDED.status, side = EXCLUDED.side, l1_valid = EXCLUDED.l1_valid,
                bid_min = EXCLUDED.bid_min, ask_max = EXCLUDED.ask_max,
                config_version = EXCLUDED.config_version,
                raw_ticks = EXCLUDED.raw_ticks, truncated = EXCLUDED.truncated,
                updated_at = NOW()
        ''', (
            symbol, profile, trade_date, cluster['first_trade_id'], cluster.get('last_trade_id'),
            cluster['price'], cluster['size'], cluster['count'],
            _ts(cluster['first_time']), _ts(cluster['last_time']),
            cluster.get('duration_ms', 0), cluster.get('noise_gap_count', 0),
            cluster.get('status', 'ACTIVE'), cluster.get('side') or None,
            cluster.get('l1_valid', False), cluster.get('bid_min'), cluster.get('ask_max'),
            config_version, json.dumps(dict(retention_policy='first_50_plus_last_50',
                                            truncated=cluster.get('truncated', False),
                                            ticks=cluster.get('raw_ticks', []))),
            cluster.get('truncated', False),
        ))

    def _insert_event(self, cur, symbol, profile, trade_date, event):
        evidence = event.get('evidence') or {}
        config_version = evidence.get('config_version', 'v1')
        idempotency_key = f"{symbol}:{profile}:{trade_date}:{event['key']}"
        cur.execute('''
            INSERT INTO microstructure_event
                (event_id, symbol, profile, trade_date, first_trade_id, event_type, event_time,
                 recorded_at, price, size, count, duration_ms, side, reason, evidence,
                 config_version, idempotency_key)
            VALUES (%s,%s,%s,%s,%s,%s,%s,NOW(),%s::numeric,%s,%s,%s,%s,%s,%s::jsonb,%s,%s)
            ON CONFLICT (idempotency_key) DO NOTHING
        ''', (
            str(uuid.uuid4()), symbol, profile, trade_date, event.get('first_trade_id'),
            event.get('event_type') or event.get('kind'),
            _ts(event.get('event_time')),
            evidence.get('price'), evidence.get('size'), evidence.get('count'),
            evidence.get('duration_ms', 0), evidence.get('side') or None,
            event.get('reason', ''), json.dumps(evidence), config_version,
            idempotency_key,
        ))
