from fastapi import APIRouter, Depends, HTTPException
from redis.asyncio import Redis

from app.db.redis import get_redis
from app.models.schemas import NodeHeartbeat, NodeOut, NodeRegister
from app.services import node as node_svc

router = APIRouter(prefix="/nodes", tags=["节点管理"])


@router.post("/register", response_model=NodeOut, summary="注册爬虫节点")
async def register(body: NodeRegister, redis: Redis = Depends(get_redis)):
    data = await node_svc.register_node(redis, body.node_id, body.ip, body.tags)
    return data


@router.post("/heartbeat", summary="节点心跳")
async def heartbeat(body: NodeHeartbeat, redis: Redis = Depends(get_redis)):
    await node_svc.heartbeat(redis, body.node_id, body.ip)
    return {"status": "ok"}


@router.get("", response_model=list[NodeOut], summary="列出所有节点")
async def list_nodes(redis: Redis = Depends(get_redis)):
    return await node_svc.list_nodes(redis)


@router.get("/{node_id}", response_model=NodeOut, summary="查询节点详情")
async def get_node(node_id: str, redis: Redis = Depends(get_redis)):
    data = await node_svc.get_node(redis, node_id)
    if data is None:
        raise HTTPException(status_code=404, detail="节点不存在")
    return data


@router.delete("/{node_id}", summary="注销节点")
async def deregister(node_id: str, redis: Redis = Depends(get_redis)):
    await node_svc.deregister_node(redis, node_id)
    return {"status": "ok"}
