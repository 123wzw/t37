import json
from datetime import datetime, timezone

from redis.asyncio import Redis

from app.config import settings

NODE_PREFIX = "crawler:node:"
NODE_SET = "crawler:nodes"


def _node_key(node_id: str) -> str:
    return f"{NODE_PREFIX}{node_id}"


async def register_node(redis: Redis, node_id: str, ip: str, tags: list[str]) -> dict:
    data = {
        "node_id": node_id,
        "ip": ip,
        "tags": tags,
        "last_heartbeat": datetime.now(timezone.utc).isoformat(),
        "status": "online",
    }
    key = _node_key(node_id)
    await redis.set(key, json.dumps(data), ex=settings.heartbeat_ttl * 3)
    await redis.sadd(NODE_SET, node_id)
    return data


async def heartbeat(redis: Redis, node_id: str, ip: str) -> bool:
    key = _node_key(node_id)
    raw = await redis.get(key)
    if raw is None:
        await register_node(redis, node_id, ip, [])
        return True
    data = json.loads(raw)
    data["last_heartbeat"] = datetime.now(timezone.utc).isoformat()
    data["status"] = "online"
    data["ip"] = ip
    await redis.set(key, json.dumps(data), ex=settings.heartbeat_ttl * 3)
    return True


async def get_node(redis: Redis, node_id: str) -> dict | None:
    raw = await redis.get(_node_key(node_id))
    if raw is None:
        return None
    return json.loads(raw)


async def list_nodes(redis: Redis) -> list[dict]:
    ids = await redis.smembers(NODE_SET)
    result = []
    for nid in ids:
        raw = await redis.get(_node_key(nid))
        if raw is not None:
            result.append(json.loads(raw))
        else:
            await redis.srem(NODE_SET, nid)
    return result


async def deregister_node(redis: Redis, node_id: str) -> bool:
    await redis.delete(_node_key(node_id))
    await redis.srem(NODE_SET, node_id)
    return True
