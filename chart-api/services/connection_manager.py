from fastapi import WebSocket
import json

class ConnectionManager:
    def __init__(self):
        # 格式: {"MES.U26.CM": [websocket1, websocket2]}
        self.clients: dict[str, list[WebSocket]] = {}

    async def connect(self, symbol: str, websocket: WebSocket):
        if symbol not in self.clients:
            self.clients[symbol] = []
        self.clients[symbol].append(websocket)

    def disconnect(self, symbol: str, websocket: WebSocket):
        if symbol in self.clients and websocket in self.clients[symbol]:
            self.clients[symbol].remove(websocket)
            if not self.clients[symbol]:
                del self.clients[symbol]

    async def broadcast(self, symbol: str, bar: dict):
        if symbol in self.clients:
            for ws in self.clients[symbol]:
                try:
                    await ws.send_json(bar)
                except Exception:
                    # 如果发送失败，通常是连接已断开，这里仅忽略，由路由层的 disconnect 处理
                    pass

manager = ConnectionManager()