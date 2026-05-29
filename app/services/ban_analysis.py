import hashlib
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Optional

from bson import ObjectId
from motor.motor_asyncio import AsyncIOMotorDatabase
from redis.asyncio import Redis

from app.services import pubsub as pubsub_svc

logger = logging.getLogger(__name__)

BAN_COL = "ban_reports"
STRATEGY_COL = "proxy_strategies"
DEFAULT_PROXIES = [
    {"host": "proxy1.example.com", "port": 8080, "protocol": "http", "weight": 10, "region": "cn"},
    {"host": "proxy2.example.com", "port": 8080, "protocol": "http", "weight": 10, "region": "cn"},
    {"host": "proxy3.example.com", "port": 1080, "protocol": "socks5", "weight": 8, "region": "hk"},
    {"host": "proxy4.example.com", "port": 8080, "protocol": "http", "weight": 8, "region": "us"},
    {"host": "proxy5.example.com", "port": 3128, "protocol": "http", "weight": 12, "region": "jp"},
]


def _ua_fingerprint(ua: str) -> str:
    ua = ua.strip()
    if len(ua) <= 32:
        return ua
    return hashlib.md5(ua.encode("utf-8")).hexdigest()[:16]


def _oid(id_str: str) -> ObjectId:
    return ObjectId(id_str)


async def add_ban_report(db: AsyncIOMotorDatabase, report: dict) -> dict:
    if report.get("timestamp") is None:
        report["timestamp"] = datetime.now(timezone.utc)
    report["ua_fingerprint"] = _ua_fingerprint(report.get("user_agent", ""))

    result = await db[BAN_COL].insert_one(report)
    report["_id"] = str(result.inserted_id)
    return report


async def list_ban_reports(
    db: AsyncIOMotorDatabase,
    site: Optional[str] = None,
    ip: Optional[str] = None,
    ban_type: Optional[str] = None,
    hours: int = 24,
) -> list[dict]:
    query: dict = {"timestamp": {"$gte": datetime.now(timezone.utc) - timedelta(hours=hours)}}
    if site:
        query["site"] = site
    if ip:
        query["ip_used"] = ip
    if ban_type:
        query["ban_type"] = ban_type

    cursor = db[BAN_COL].find(query).sort("timestamp", -1).limit(500)
    results = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)
    return results


async def analyze_ban_patterns(
    db: AsyncIOMotorDatabase, site: str, hours: int = 24
) -> dict:
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    query = {"site": site, "timestamp": {"$gte": since}}

    ip_counts: dict[str, int] = defaultdict(int)
    ua_counts: dict[str, int] = defaultdict(int)
    ip_times: dict[str, list[datetime]] = defaultdict(list)
    ua_times: dict[str, list[datetime]] = defaultdict(list)

    cursor = db[BAN_COL].find(query)
    total = 0
    async for doc in cursor:
        total += 1
        ip = doc.get("ip_used", "")
        ua = doc.get("ua_fingerprint", "")
        ts = doc.get("timestamp", datetime.now(timezone.utc))
        ip_counts[ip] += 1
        ua_counts[ua] += 1
        ip_times[ip].append(ts)
        ua_times[ua].append(ts)

    ip_bans = [
        {"ip": ip, "count": count, "first_seen": min(ip_times[ip]), "last_seen": max(ip_times[ip])}
        for ip, count in sorted(ip_counts.items(), key=lambda x: x[1], reverse=True)
        if count >= 2
    ]

    ua_bans = [
        {"ua_fingerprint": ua, "count": count, "first_seen": min(ua_times[ua]), "last_seen": max(ua_times[ua])}
        for ua, count in sorted(ua_counts.items(), key=lambda x: x[1], reverse=True)
        if count >= 2
    ]

    patterns = []
    for ip_doc in ip_bans:
        count = ip_doc["count"]
        first = ip_doc["first_seen"]
        last = ip_doc["last_seen"]
        recovery = int((last - first).total_seconds() / max(count, 1))
        patterns.append({
            "pattern_type": "ip",
            "target": ip_doc["ip"],
            "ban_count": count,
            "first_seen": first,
            "last_seen": last,
            "avg_recovery_seconds": recovery,
        })

    for ua_doc in ua_bans:
        count = ua_doc["count"]
        first = ua_doc["first_seen"]
        last = ua_doc["last_seen"]
        recovery = int((last - first).total_seconds() / max(count, 1))
        patterns.append({
            "pattern_type": "ua",
            "target": ua_doc["ua_fingerprint"],
            "ban_count": count,
            "first_seen": first,
            "last_seen": last,
            "avg_recovery_seconds": recovery,
        })

    return {
        "site": site,
        "total_bans": total,
        "ip_bans": ip_bans,
        "ua_bans": ua_bans,
        "patterns": patterns,
        "generated_at": datetime.now(timezone.utc),
    }


def _select_proxies_for_site(banned_ips: list[str], region_hint: Optional[str] = None) -> list[dict]:
    proxies = []
    for p in DEFAULT_PROXIES:
        if p["host"] in banned_ips:
            continue
        if region_hint and p.get("region") != region_hint:
            continue
        proxies.append(p)
    if not proxies:
        proxies = [p for p in DEFAULT_PROXIES if p["host"] not in banned_ips]
    return proxies


async def generate_proxy_strategy(
    db: AsyncIOMotorDatabase,
    site: str,
    analysis: dict,
) -> dict:
    total_bans = analysis.get("total_bans", 0)
    ip_bans = analysis.get("ip_bans", [])
    banned_hosts = [ip["ip"] for ip in ip_bans if ip["count"] >= 3]

    existing = await db[STRATEGY_COL].find_one({"site": site})

    if total_bans == 0:
        strategy_type = "round_robin"
        rotation_interval = 300
        max_requests = 200
        cooldown = 300
    elif total_bans < 10:
        strategy_type = "weighted_random"
        rotation_interval = 120
        max_requests = 100
        cooldown = 600
    elif total_bans < 30:
        strategy_type = "per_request"
        rotation_interval = 30
        max_requests = 10
        cooldown = 1800
    else:
        strategy_type = "per_request"
        rotation_interval = 5
        max_requests = 1
        cooldown = 3600

    proxies = _select_proxies_for_site(banned_hosts)

    new_version = (existing.get("version", 0) + 1) if existing else 1

    strategy_data = {
        "site": site,
        "strategy_type": strategy_type,
        "rotation_interval_seconds": rotation_interval,
        "max_requests_per_proxy": max_requests,
        "ban_cooldown_seconds": cooldown,
        "proxies": proxies,
        "banned_proxies": banned_hosts,
        "version": new_version,
        "updated_at": datetime.now(timezone.utc),
    }

    if existing:
        result = await db[STRATEGY_COL].find_one_and_update(
            {"_id": existing["_id"]},
            {"$set": strategy_data},
            return_document=True,
        )
        result["_id"] = str(result["_id"])
    else:
        strategy_data["created_at"] = strategy_data["updated_at"]
        result = await db[STRATEGY_COL].insert_one(strategy_data)
        strategy_data["_id"] = str(result.inserted_id)
        result = strategy_data

    return result


async def publish_proxy_strategy(redis: Redis, strategy: dict) -> str:
    data = {
        "strategy_id": strategy.get("_id", ""),
        "site": strategy["site"],
        "strategy_type": strategy["strategy_type"],
        "rotation_interval_seconds": strategy["rotation_interval_seconds"],
        "max_requests_per_proxy": strategy["max_requests_per_proxy"],
        "ban_cooldown_seconds": strategy["ban_cooldown_seconds"],
        "proxies": strategy["proxies"],
        "banned_proxies": strategy.get("banned_proxies", []),
        "version": strategy["version"],
    }
    return await pubsub_svc.publish_event(
        redis,
        event_type="proxy_strategy",
        rule_id="",
        site=strategy["site"],
        version=strategy["version"],
        data=data,
    )


async def get_proxy_strategy(db: AsyncIOMotorDatabase, site: str) -> dict | None:
    doc = await db[STRATEGY_COL].find_one({"site": site})
    if doc is None:
        doc = await db[STRATEGY_COL].find_one({"site": "*"})
    if doc is None:
        return None
    doc["_id"] = str(doc["_id"])
    return doc


async def list_proxy_strategies(db: AsyncIOMotorDatabase) -> list[dict]:
    cursor = db[STRATEGY_COL].find({})
    results = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)
    return results


async def upsert_proxy_strategy(
    db: AsyncIOMotorDatabase, strategy_data: dict, redis: Optional[Redis] = None
) -> dict:
    site = strategy_data["site"]
    existing = await db[STRATEGY_COL].find_one({"site": site})

    now = datetime.now(timezone.utc)
    strategy_data["updated_at"] = now

    if existing:
        strategy_data["version"] = existing.get("version", 0) + 1
        result = await db[STRATEGY_COL].find_one_and_update(
            {"_id": existing["_id"]},
            {"$set": strategy_data},
            return_document=True,
        )
        result["_id"] = str(result["_id"])
    else:
        strategy_data["created_at"] = now
        strategy_data["version"] = strategy_data.get("version", 1)
        result = await db[STRATEGY_COL].insert_one(strategy_data)
        strategy_data["_id"] = str(result.inserted_id)
        result = strategy_data

    if redis is not None:
        await publish_proxy_strategy(redis, result)

    return result
