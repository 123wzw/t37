from typing import Optional

from fastapi import APIRouter, Depends
from motor.motor_asyncio import AsyncIOMotorDatabase

from app.db.mongodb import get_mongo_db
from app.models.schemas import StatusOut, StatusReport
from app.services import status as status_svc

router = APIRouter(prefix="/status", tags=["状态上报"])


@router.post("", response_model=StatusOut, summary="上报节点状态")
async def report_status(body: StatusReport, db: AsyncIOMotorDatabase = Depends(get_mongo_db)):
    report_data = body.model_dump()
    result = await status_svc.upsert_status(db, report_data)
    return result


@router.get("", summary="查询状态（可按 node_id / rule_id 过滤）")
async def query_status(
    node_id: Optional[str] = None,
    rule_id: Optional[str] = None,
    db: AsyncIOMotorDatabase = Depends(get_mongo_db),
):
    return await status_svc.get_all_status(db, node_id=node_id, rule_id=rule_id)
