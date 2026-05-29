from datetime import datetime, timezone
from typing import Optional

from bson import ObjectId
from motor.motor_asyncio import AsyncIOMotorDatabase

STATUS_COL = "status_reports"


async def upsert_status(db: AsyncIOMotorDatabase, report: dict) -> dict:
    if report.get("timestamp") is None:
        report["timestamp"] = datetime.now(timezone.utc)
    else:
        report["timestamp"] = report["timestamp"]

    filter_q = {"node_id": report["node_id"], "rule_id": report["rule_id"]}
    update = {
        "$set": {
            "task_count": report.get("task_count", 0),
            "success_count": report.get("success_count", 0),
            "fail_count": report.get("fail_count", 0),
            "last_error": report.get("last_error"),
            "timestamp": report["timestamp"],
        },
        "$inc": {"total_tasks": report.get("task_count", 0), "total_success": report.get("success_count", 0), "total_fail": report.get("fail_count", 0)},
    }
    result = await db[STATUS_COL].find_one_and_update(
        filter_q, update, upsert=True, return_document=True
    )
    result["_id"] = str(result["_id"])
    return result


async def get_node_status(db: AsyncIOMotorDatabase, node_id: str) -> list[dict]:
    cursor = db[STATUS_COL].find({"node_id": node_id})
    results = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)
    return results


async def get_rule_status(db: AsyncIOMotorDatabase, rule_id: str) -> list[dict]:
    cursor = db[STATUS_COL].find({"rule_id": rule_id})
    results = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)
    return results


async def get_all_status(
    db: AsyncIOMotorDatabase,
    node_id: Optional[str] = None,
    rule_id: Optional[str] = None,
) -> list[dict]:
    query: dict = {}
    if node_id:
        query["node_id"] = node_id
    if rule_id:
        query["rule_id"] = rule_id
    cursor = db[STATUS_COL].find(query)
    results = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)
    return results
