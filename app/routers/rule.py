import asyncio
import json
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from motor.motor_asyncio import AsyncIOMotorDatabase
from redis.asyncio import Redis

from app.db.mongodb import get_mongo_db
from app.db.redis import get_redis, get_redis_for_pubsub
from app.models.schemas import RuleCreate, RuleOut, RuleUpdate
from app.services import node as node_svc
from app.services import pubsub as pubsub_svc
from app.services import rule as rule_svc

router = APIRouter(prefix="/rules", tags=["规则管理"])


@router.post("", response_model=RuleOut, summary="创建爬虫规则")
async def create_rule(
    body: RuleCreate,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
    redis: Redis = Depends(get_redis),
):
    rule_data = body.model_dump()
    result = await rule_svc.create_rule(db, rule_data, redis=redis)
    return result


@router.get("", summary="列出所有规则")
async def list_rules(
    site: Optional[str] = None,
    enabled: Optional[bool] = None,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
):
    return await rule_svc.list_rules(db, site=site, enabled=enabled)


@router.get("/stream/{node_id}", summary="SSE 实时推送配置变更")
async def stream_config_events(
    node_id: str,
    request: Request,
    redis_main: Redis = Depends(get_redis),
    redis_pubsub: Redis = Depends(get_redis_for_pubsub),
):
    node_data = await node_svc.get_node(redis_main, node_id)
    if node_data is None:
        raise HTTPException(status_code=404, detail="节点未注册")

    last_event_id = request.headers.get("Last-Event-ID")

    async def event_generator():
        dedicated_redis = redis_pubsub
        try:
            async for event in pubsub_svc.event_stream(
                dedicated_redis, node_id, last_event_id=last_event_id
            ):
                if await request.is_disconnected():
                    break
                stream_id = event.get("stream_id", "")
                event_type = event.get("event_type", "config_update")
                event_data = json.dumps(event, ensure_ascii=False)
                yield f"id: {stream_id}\nevent: {event_type}\ndata: {event_data}\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            try:
                await dedicated_redis.close()
            except Exception:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/missed/{node_id}", summary="查询断线期间错过的配置事件")
async def get_missed_events(
    node_id: str,
    last_event_id: str,
    redis: Redis = Depends(get_redis),
):
    node_data = await node_svc.get_node(redis, node_id)
    if node_data is None:
        raise HTTPException(status_code=404, detail="节点未注册")

    missed = await pubsub_svc.read_stream_since(redis, last_event_id)
    return {"node_id": node_id, "missed_events": missed, "count": len(missed)}


@router.get("/{rule_id}", response_model=RuleOut, summary="查询规则详情")
async def get_rule(rule_id: str, db: AsyncIOMotorDatabase = Depends(get_mongo_db)):
    doc = await rule_svc.get_rule(db, rule_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="规则不存在")
    return doc


@router.patch("/{rule_id}", response_model=RuleOut, summary="更新规则")
async def update_rule(
    rule_id: str,
    body: RuleUpdate,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
    redis: Redis = Depends(get_redis),
):
    update_data = body.model_dump(exclude_unset=True)
    result = await rule_svc.update_rule(db, rule_id, update_data, redis=redis)
    if result is None:
        raise HTTPException(status_code=404, detail="规则不存在")
    return result


@router.delete("/{rule_id}", summary="删除规则")
async def delete_rule(
    rule_id: str,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
    redis: Redis = Depends(get_redis),
):
    ok = await rule_svc.delete_rule(db, rule_id, redis=redis)
    if not ok:
        raise HTTPException(status_code=404, detail="规则不存在")
    return {"status": "ok"}


@router.get("/pull/{node_id}", summary="节点拉取可用规则（支持灰度）")
async def pull_rules(
    node_id: str,
    site: Optional[str] = None,
    redis: Redis = Depends(get_redis),
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
):
    node_data = await node_svc.get_node(redis, node_id)
    if node_data is None:
        raise HTTPException(status_code=404, detail="节点未注册")
    node_ip = node_data["ip"]
    node_tags = node_data.get("tags", [])
    rules = await rule_svc.fetch_rules_for_node(db, node_ip, node_tags, site=site)
    return {"node_id": node_id, "rules": rules}
