import ipaddress
import logging
from datetime import datetime, timezone
from typing import Optional

from bson import ObjectId
from motor.motor_asyncio import AsyncIOMotorDatabase
from redis.asyncio import Redis

from app.services import pubsub as pubsub_svc

logger = logging.getLogger(__name__)

RULES_COL = "rules"


def _oid(id_str: str) -> ObjectId:
    return ObjectId(id_str)


def _match_grayscale(grayscale: Optional[dict], node_ip: str, node_tags: list[str]) -> bool:
    if grayscale is None:
        return True

    ip_ranges = grayscale.get("ip_ranges", [])
    if ip_ranges:
        try:
            addr = ipaddress.ip_address(node_ip)
            for cidr in ip_ranges:
                if addr in ipaddress.ip_network(cidr, strict=False):
                    return True
        except ValueError:
            pass
        if not ip_ranges:
            pass
        else:
            if not grayscale.get("node_tags"):
                return False

    tags = grayscale.get("node_tags", [])
    if tags:
        for t in tags:
            if t in node_tags:
                return True
        return False

    if not ip_ranges and not tags:
        return True

    return False


async def create_rule(db: AsyncIOMotorDatabase, rule_data: dict, redis: Optional[Redis] = None) -> dict:
    now = datetime.now(timezone.utc)
    rule_data["created_at"] = now
    rule_data["updated_at"] = now
    result = await db[RULES_COL].insert_one(rule_data)
    rule_data["_id"] = str(result.inserted_id)

    if redis is not None:
        try:
            await pubsub_svc.publish_event(
                redis, "create", rule_data["_id"],
                rule_data["site"], rule_data.get("version", 1),
                data={"name": rule_data.get("name", ""), "enabled": rule_data.get("enabled", True)},
            )
        except Exception as e:
            logger.warning("Failed to publish create event: %s", e)

    return rule_data


async def get_rule(db: AsyncIOMotorDatabase, rule_id: str) -> dict | None:
    doc = await db[RULES_COL].find_one({"_id": _oid(rule_id)})
    if doc is None:
        return None
    doc["_id"] = str(doc["_id"])
    return doc


async def list_rules(
    db: AsyncIOMotorDatabase, site: Optional[str] = None, enabled: Optional[bool] = None
) -> list[dict]:
    query: dict = {}
    if site is not None:
        query["site"] = site
    if enabled is not None:
        query["enabled"] = enabled
    cursor = db[RULES_COL].find(query).sort("updated_at", -1)
    results = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)
    return results


async def update_rule(db: AsyncIOMotorDatabase, rule_id: str, update_data: dict, redis: Optional[Redis] = None) -> dict | None:
    update_data["updated_at"] = datetime.now(timezone.utc)
    update_data = {k: v for k, v in update_data.items() if v is not None}
    result = await db[RULES_COL].find_one_and_update(
        {"_id": _oid(rule_id)},
        {"$set": update_data},
        return_document=True,
    )
    if result is None:
        return None
    result["_id"] = str(result["_id"])

    if redis is not None:
        try:
            await pubsub_svc.publish_event(
                redis, "update", result["_id"],
                result["site"], result.get("version", 1),
                data=update_data,
            )
        except Exception as e:
            logger.warning("Failed to publish update event: %s", e)

    return result


async def delete_rule(db: AsyncIOMotorDatabase, rule_id: str, redis: Optional[Redis] = None) -> bool:
    doc = await db[RULES_COL].find_one({"_id": _oid(rule_id)})
    result = await db[RULES_COL].delete_one({"_id": _oid(rule_id)})
    if result.deleted_count == 0:
        return False

    if redis is not None and doc is not None:
        try:
            await pubsub_svc.publish_event(
                redis, "delete", rule_id,
                doc.get("site", ""), doc.get("version", 0),
                data={"name": doc.get("name", "")},
            )
        except Exception as e:
            logger.warning("Failed to publish delete event: %s", e)

    return True


async def fetch_rules_for_node(
    db: AsyncIOMotorDatabase,
    node_ip: str,
    node_tags: list[str],
    site: Optional[str] = None,
) -> list[dict]:
    query: dict = {"enabled": True}
    if site is not None:
        query["site"] = site

    cursor = db[RULES_COL].find(query).sort("version", -1)
    results = []
    seen_sites: dict[str, dict] = {}

    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        site_key = doc["site"]

        if _match_grayscale(doc.get("grayscale"), node_ip, node_tags):
            if site_key not in seen_sites:
                seen_sites[site_key] = doc
                results.append(doc)
        else:
            fallback_cursor = db[RULES_COL].find(
                {"site": site_key, "enabled": True, "grayscale": None}
            ).sort("version", -1)
            if site_key not in seen_sites:
                async for fallback_doc in fallback_cursor:
                    fallback_doc["_id"] = str(fallback_doc["_id"])
                    seen_sites[site_key] = fallback_doc
                    results.append(fallback_doc)
                    break

    return results
