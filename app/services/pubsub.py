import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import AsyncGenerator, Optional

from redis.asyncio import Redis

logger = logging.getLogger(__name__)

PUBSUB_CHANNEL = "crawler:config:updates"
STREAM_KEY = "crawler:config:stream"
STREAM_MAX_LEN = 10000
RECONNECT_RETRY_DELAY = 1.0


async def publish_event(
    redis: Redis,
    event_type: str,
    rule_id: str,
    site: str,
    version: int,
    data: Optional[dict] = None,
) -> str:
    payload = {
        "event_type": event_type,
        "rule_id": rule_id,
        "site": site,
        "version": version,
        "data": data or {},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    message = json.dumps(payload)

    await redis.publish(PUBSUB_CHANNEL, message)

    stream_id = await redis.xadd(
        STREAM_KEY, payload, maxlen=STREAM_MAX_LEN, approximate=True
    )

    logger.info("Published event %s for rule %s (stream_id=%s)", event_type, rule_id, stream_id)
    return stream_id


async def read_stream_since(redis: Redis, last_id: str) -> list[dict]:
    if last_id == "0" or last_id == "0-0":
        last_id = "0-0"
    entries = await redis.xrange(STREAM_KEY, min=last_id, max="+", count=500)
    results = []
    for stream_id, fields in entries:
        if stream_id == last_id:
            continue
        event = dict(fields)
        event["stream_id"] = stream_id
        results.append(event)
    return results


async def subscribe_live(redis: Redis) -> AsyncGenerator[dict, None]:
    pubsub = redis.pubsub()
    try:
        await pubsub.subscribe(PUBSUB_CHANNEL)
        async for message in pubsub.listen():
            if message["type"] == "message":
                try:
                    payload = json.loads(message["data"])
                    yield payload
                except (json.JSONDecodeError, TypeError):
                    logger.warning("Invalid pubsub message received")
    except asyncio.CancelledError:
        return
    except Exception as e:
        logger.error("Pub/Sub connection error: %s, will reconnect", e)
        raise
    finally:
        try:
            await pubsub.unsubscribe(PUBSUB_CHANNEL)
            await pubsub.aclose()
        except Exception:
            pass


async def event_stream(
    redis: Redis,
    node_id: str,
    last_event_id: Optional[str] = None,
) -> AsyncGenerator[dict, None]:
    if last_event_id:
        missed = await read_stream_since(redis, last_event_id)
        for event in missed:
            yield event

    retry_count = 0
    max_retries = 100
    while retry_count < max_retries:
        try:
            async for event in subscribe_live(redis):
                retry_count = 0
                yield event
        except asyncio.CancelledError:
            return
        except Exception as e:
            retry_count += 1
            delay = min(RECONNECT_RETRY_DELAY * (2 ** min(retry_count - 1, 5)), 30)
            logger.warning(
                "Node %s pubsub reconnect in %.1fs (attempt %d): %s",
                node_id, delay, retry_count, e,
            )
            await asyncio.sleep(delay)

            if last_event_id:
                latest_events = await read_stream_since(redis, last_event_id)
                for event in latest_events:
                    yield event

    logger.error("Node %s exceeded max reconnection attempts", node_id)
