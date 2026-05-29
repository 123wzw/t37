from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from motor.motor_asyncio import AsyncIOMotorDatabase
from redis.asyncio import Redis

from app.db.mongodb import get_mongo_db
from app.db.redis import get_redis
from app.models.schemas import BanAnalysisOut, BanReport, ProxyStrategy
from app.services import ban_analysis as ban_svc
from app.services import node as node_svc

router = APIRouter(prefix="/ban", tags=["封禁分析 & 代理策略"])


@router.post("/report", summary="节点上报封禁事件")
async def report_ban(
    body: BanReport,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
    redis: Redis = Depends(get_redis),
):
    node_data = await node_svc.get_node(redis, body.node_id)
    if node_data is None:
        raise HTTPException(status_code=404, detail="节点未注册")

    report_data = body.model_dump()
    result = await ban_svc.add_ban_report(db, report_data)

    try:
        analysis = await ban_svc.analyze_ban_patterns(db, body.site)
        if analysis.get("total_bans", 0) >= 3:
            strategy = await ban_svc.generate_proxy_strategy(db, body.site, analysis)
            await ban_svc.publish_proxy_strategy(redis, strategy)
    except Exception as e:
        import logging
        logger = logging.getLogger(__name__)
        logger.warning("Auto strategy generation failed: %s", e)

    return {"status": "ok", "report_id": result["_id"]}


@router.get("/reports", summary="查询封禁上报历史")
async def list_reports(
    site: Optional[str] = None,
    ip: Optional[str] = None,
    ban_type: Optional[str] = None,
    hours: int = 24,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
):
    return await ban_svc.list_ban_reports(db, site=site, ip=ip, ban_type=ban_type, hours=hours)


@router.get("/analyze/{site}", response_model=BanAnalysisOut, summary="分析指定站点的封禁规律")
async def analyze_site(
    site: str,
    hours: int = 24,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
):
    analysis = await ban_svc.analyze_ban_patterns(db, site, hours=hours)
    try:
        strategy = await ban_svc.generate_proxy_strategy(db, site, analysis)
        analysis["recommended_strategy"] = strategy
    except Exception as e:
        import logging
        logger = logging.getLogger(__name__)
        logger.warning("Strategy generation failed: %s", e)
        analysis["recommended_strategy"] = None
    return analysis


@router.get("/proxy", summary="拉取代理策略（节点使用）")
async def get_proxy(
    site: str = "*",
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
):
    strategy = await ban_svc.get_proxy_strategy(db, site)
    if strategy is None:
        raise HTTPException(status_code=404, detail="该站点无代理策略配置")
    return strategy


@router.get("/proxy/all", summary="列出所有代理策略（管理用）")
async def list_proxy_all(db: AsyncIOMotorDatabase = Depends(get_mongo_db)):
    return await ban_svc.list_proxy_strategies(db)


@router.put("/proxy", response_model=ProxyStrategy, summary="人工创建/更新代理策略")
async def create_proxy_strategy(
    body: ProxyStrategy,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
    redis: Redis = Depends(get_redis),
):
    data = body.model_dump(by_alias=True, exclude={"_id"})
    result = await ban_svc.upsert_proxy_strategy(db, data, redis=redis)
    return result


@router.post("/proxy/regenerate/{site}", summary="触发重新生成指定站点的代理策略并推送")
async def regenerate_strategy(
    site: str,
    hours: int = 24,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
    redis: Redis = Depends(get_redis),
):
    analysis = await ban_svc.analyze_ban_patterns(db, site, hours=hours)
    strategy = await ban_svc.generate_proxy_strategy(db, site, analysis)
    stream_id = await ban_svc.publish_proxy_strategy(redis, strategy)
    return {
        "status": "ok",
        "strategy": strategy,
        "published_stream_id": stream_id,
    }
