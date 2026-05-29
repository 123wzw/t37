from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.db.mongodb import close_mongo
from app.db.redis import close_redis
from app.routers import node as node_router
from app.routers import rule as rule_router
from app.routers import status as status_router
from app.routers import ban as ban_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await close_redis()
    await close_mongo()


app = FastAPI(
    title="分布式爬虫配置中心",
    description="基于 FastAPI + Redis + MongoDB 的分布式爬虫配置中心，支持节点注册/心跳、规则分发、灰度发布、封禁分析、代理策略动态调整",
    version="1.1.0",
    lifespan=lifespan,
)

app.include_router(node_router.router)
app.include_router(rule_router.router)
app.include_router(status_router.router)
app.include_router(ban_router.router)


@app.get("/health", tags=["系统"])
async def health():
    return {"status": "ok"}
