import asyncio
import json
import logging
from datetime import datetime, timezone
from decimal import Decimal

import asyncpg

from app.core.config import settings
from app.services.cache import RedisCache
from app.services.kafka_bus import KafkaBus

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def _to_json_safe(val):
    if isinstance(val, Decimal):
        return float(val)
    return val


class DBPoller:
    def __init__(self) -> None:
        self.cache = RedisCache()
        self.kafka = KafkaBus()
        self.dsn = (
            f'postgresql://{settings.crm_pg_user}:{settings.crm_pg_password}'
            f'@{settings.crm_pg_host}:{settings.crm_pg_port}/{settings.crm_pg_db}'
        )
        self.batch_size = settings.poller_batch_size

    async def _get_watermark(self, key: str, default_ts: datetime) -> datetime:
        raw = await self.cache.client.get(key)
        if not raw:
            return default_ts
        return datetime.fromisoformat(raw)

    async def _set_watermark(self, key: str, ts: datetime) -> None:
        iso = ts.astimezone(timezone.utc).isoformat()
        await self.cache.client.set(key, iso)

    async def poll_offers(self, conn: asyncpg.Connection) -> int:
        wm_ts_key = 'poller:offers:updated_at'
        wm_id_key = 'poller:offers:last_id'
        last_ts = await self._get_watermark(wm_ts_key, datetime(1970, 1, 1, tzinfo=timezone.utc))
        last_id = await self.cache.client.get(wm_id_key) or ''
        rows = await conn.fetch(
            '''
            SELECT offer_id, title, description, tags, metadata, updated_at
            FROM crm.offer_embeddings_source
            WHERE (updated_at > $1::timestamptz)
               OR (updated_at = $1::timestamptz AND offer_id > $2::text)
            ORDER BY updated_at ASC, offer_id ASC
            LIMIT $3
            ''',
            last_ts,
            last_id,
            self.batch_size,
        )
        if not rows:
            return 0

        items = []
        max_ts = None
        max_id = None
        for r in rows:
            raw_metadata = r['metadata'] or {}
            if isinstance(raw_metadata, dict):
                metadata = dict(raw_metadata)
            else:
                if not isinstance(raw_metadata, str):
                    raw_metadata = str(raw_metadata)
                metadata = json.loads(raw_metadata)
            metadata = {k: _to_json_safe(v) for k, v in metadata.items()}
            items.append(
                {
                    'item_id': r['offer_id'],
                    'title': r['title'],
                    'description': r['description'],
                    'tags': list(r['tags'] or []),
                    'metadata': metadata,
                }
            )
            max_ts = r['updated_at'] if max_ts is None or r['updated_at'] > max_ts else max_ts
            max_id = r['offer_id']

        await self.kafka.publish_ingest_items(items)
        if max_ts is not None:
            await self._set_watermark(wm_ts_key, max_ts)
        if max_id is not None:
            await self.cache.client.set(wm_id_key, max_id)
        return len(items)

    async def poll_features(self, conn: asyncpg.Connection) -> int:
        wm_ts_key = 'poller:features:updated_at'
        wm_id_key = 'poller:features:last_id'
        last_ts = await self._get_watermark(wm_ts_key, datetime(1970, 1, 1, tzinfo=timezone.utc))
        last_id = await self.cache.client.get(wm_id_key) or ''
        rows = await conn.fetch(
            '''
            SELECT customer_id, recency_days, frequency_30d, monetary_90d,
                   churn_risk, propensity_enterprise, preferred_channel, updated_at
            FROM crm.customer_features
            WHERE (updated_at > $1::timestamptz)
               OR (updated_at = $1::timestamptz AND customer_id > $2::text)
            ORDER BY updated_at ASC, customer_id ASC
            LIMIT $3
            ''',
            last_ts,
            last_id,
            self.batch_size,
        )
        if not rows:
            return 0

        max_ts = None
        max_id = None
        for r in rows:
            features = {
                'recency_days': int(r['recency_days']),
                'frequency_30d': int(r['frequency_30d']),
                'monetary_90d': float(r['monetary_90d']),
                'churn_risk': float(r['churn_risk']),
                'propensity_enterprise': float(r['propensity_enterprise']),
                'preferred_channel': r['preferred_channel'],
            }
            await self.kafka.publish_features_upsert(r['customer_id'], features)
            max_ts = r['updated_at'] if max_ts is None or r['updated_at'] > max_ts else max_ts
            max_id = r['customer_id']

        if max_ts is not None:
            await self._set_watermark(wm_ts_key, max_ts)
        if max_id is not None:
            await self.cache.client.set(wm_id_key, max_id)
        return len(rows)

    async def run(self) -> None:
        while True:
            try:
                ok = await self.kafka.safe_start()
                if not ok:
                    logger.warning('Kafka unavailable, retry in 5s')
                    await asyncio.sleep(5)
                    continue

                conn = await asyncpg.connect(self.dsn)
                try:
                    offers_n = await self.poll_offers(conn)
                    features_n = await self.poll_features(conn)
                    logger.info('Poll done offers=%s features=%s', offers_n, features_n)
                    await self.cache.client.set(
                        'poller:last_cycle',
                        json.dumps(
                            {
                                'offers_published': offers_n,
                                'features_published': features_n,
                                'interval_sec': settings.poller_interval_sec,
                                'batch_size': settings.poller_batch_size,
                                'ts_utc': datetime.now(timezone.utc).isoformat(),
                            }
                        ),
                    )
                    await self.cache.client.delete('poller:last_error')
                finally:
                    await conn.close()
            except Exception as e:
                logger.exception('Poll cycle failed: %s', e)
                await self.cache.client.set(
                    'poller:last_error',
                    json.dumps(
                        {
                            'error': str(e),
                            'ts_utc': datetime.now(timezone.utc).isoformat(),
                        }
                    ),
                )

            await asyncio.sleep(settings.poller_interval_sec)


if __name__ == '__main__':
    asyncio.run(DBPoller().run())
