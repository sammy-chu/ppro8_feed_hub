from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from services.connection_manager import manager

router = APIRouter()

@router.websocket("/ws/chart/{symbol}")
async def chart_ws(websocket: WebSocket, symbol: str):
    await websocket.accept()
    await manager.connect(symbol, websocket)
    
    try:
        while True:
            # 保持连接，可以接收心跳或其他控制消息，目前MVP只需挂起
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(symbol, websocket)