import asyncio
import websockets

async def test():
    uri = "ws://localhost:8000/ws/chart/MES.U26.CM"
    async with websockets.connect(uri) as websocket:
        print("Connected!")
        # 接收一条消息
        msg = await websocket.recv()
        print(f"Received: {msg}")

if __name__ == "__main__":
    asyncio.run(test())