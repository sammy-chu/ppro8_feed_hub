from typing import Optional
from fastapi import APIRouter, Query
from services import chart_service

router = APIRouter()

@router.get("/api/chart/bars")
async def get_bars(
    symbol: str = Query(..., min_length=1, max_length=50),
    limit: int = Query(1000, ge=10, le=5000),
    before: Optional[int] = Query(None, description="Unix timestamp"),
    after: Optional[int] = Query(None, description="Unix timestamp")
):
    # before 和 after 参数由阶段 5 在 service 层进行进一步处理
    result = await chart_service.get_bars(symbol, limit, before=before, after=after)
    return result
