from typing import Optional
from db.postgres import get_pool

async def get_bars(symbol: str, limit: int, before: Optional[int] = None, after: Optional[int] = None):
    pool = await get_pool()
    
    # 根据 symbol 后缀确定要查询的表
    table_name = "market_data.minute_bars"  # 默认使用 minute_bars (如 .BL 市场)
    if symbol.endswith(".CM"):
        table_name = "market_data.cm_minute_bars"

    # 构建分页查询的 SQL，默认按照 bar_time 降序查询以获取最新数据
    if before is not None:
        sql = f"""
        SELECT 
            bar_time, 
            open, 
            high, 
            low, 
            close 
        FROM {table_name} 
        WHERE symbol=$1 AND bar_time < to_timestamp($2)
        ORDER BY bar_time DESC 
        LIMIT $3
        """
        params = (symbol, before, limit)
    else:
        sql = f"""
        SELECT 
            bar_time, 
            open, 
            high, 
            low, 
            close 
        FROM {table_name} 
        WHERE symbol=$1 
        ORDER BY bar_time DESC 
        LIMIT $2
        """
        params = (symbol, limit)
    
    async with pool.acquire() as conn:
        rows = await conn.fetch(sql, *params)
        
    # 为了满足 Lightweight Charts 时间升序要求，这里将从数据库中获取的最新（降序）数据进行反转
    rows = list(rows)
    rows.reverse()
    
    bars = []
    for row in rows:
        bars.append({
            "time": int(row["bar_time"].timestamp()),
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"])
        })
        
    has_more = len(bars) == limit
    
    return {
        "symbol": symbol,
        "count": len(bars),
        "has_more": has_more,
        "bars": bars
    }
