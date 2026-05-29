from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase

from app.config import settings

_client: AsyncIOMotorClient | None = None
_db: AsyncIOMotorDatabase | None = None


async def get_mongo_db() -> AsyncIOMotorDatabase:
    global _client, _db
    if _client is None:
        _client = AsyncIOMotorClient(settings.mongo_url)
        _db = _client[settings.mongo_db]
    return _db


async def close_mongo():
    global _client
    if _client is not None:
        _client.close()
        _client = None
