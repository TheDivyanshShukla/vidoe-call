from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from fastapi.responses import HTMLResponse
from typing import Dict
import logging
import asyncio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")


class Room:
    def __init__(self, room_id: str):
        self.room_id = room_id
        self.clients: Dict[str, WebSocket] = {}
        self.client_info: Dict[str, dict] = {}

    async def join(self, websocket: WebSocket, client_id: str):
        await websocket.accept()
        self.clients[client_id] = websocket
        self.client_info[client_id] = {"id": client_id}

        # Broadcast user joined event
        await self.broadcast(
            {
                "type": "user-joined",
                "userId": client_id,
                "users": list(self.clients.keys()),
            }
        )

        # Send room joined event to the new user
        await websocket.send_json(
            {
                "type": "room-joined",
                "roomId": self.room_id,
                "users": list(self.clients.keys()),
            }
        )

        # Also broadcast existing user list to help with synchronization
        await asyncio.sleep(0.5)  # Small delay to ensure connection is established
        await self.broadcast(
            {
                "type": "user-sync",
                "userId": client_id,
                "users": list(self.clients.keys()),
                "timestamp": asyncio.get_event_loop().time(),
            }
        )

        logger.info(f"Client {client_id} joined room {self.room_id}")

    async def leave(self, client_id: str):
        if client_id in self.clients:
            del self.clients[client_id]
            del self.client_info[client_id]

            await self.broadcast(
                {
                    "type": "user-left",
                    "userId": client_id,
                    "users": list(self.clients.keys()),
                }
            )

            logger.info(f"Client {client_id} left room")

    async def broadcast(self, message: dict, exclude_client: str = None):
        disconnected_clients = []

        for client_id, websocket in self.clients.items():
            if exclude_client and client_id == exclude_client:
                continue

            try:
                await websocket.send_json(message)
            except:
                disconnected_clients.append(client_id)

        for client_id in disconnected_clients:
            await self.leave(client_id)

    async def send_to_client(self, client_id: str, message: dict):
        if client_id in self.clients:
            try:
                await self.clients[client_id].send_json(message)
            except:
                await self.leave(client_id)


rooms = {"default": Room("default")}


@app.get("/", response_class=HTMLResponse)
async def get_home(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/room/{room_id}")
async def get_room(request: Request, room_id: str):
    return templates.TemplateResponse(
        "index.html", {"request": request, "room_id": room_id}
    )


@app.websocket("/ws/{room_id}/{client_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str, client_id: str):
    room = rooms.get(room_id)
    if not room:
        room = Room(room_id)
        rooms[room_id] = room

    await room.join(websocket, client_id)

    try:
        while True:
            data = await websocket.receive_json()

            if data["type"] == "offer":
                await room.send_to_client(
                    data["target"],
                    {"type": "offer", "offer": data["offer"], "from": client_id},
                )
            elif data["type"] == "answer":
                await room.send_to_client(
                    data["target"],
                    {"type": "answer", "answer": data["answer"], "from": client_id},
                )
            elif data["type"] == "ice-candidate":
                await room.send_to_client(
                    data["target"],
                    {
                        "type": "ice-candidate",
                        "candidate": data["candidate"],
                        "from": client_id,
                    },
                )
            elif data["type"] == "ready-for-call":
                await room.broadcast(
                    {
                        "type": "ready-for-call",
                        "userId": data["userId"],
                        "from": client_id,
                    },
                    exclude_client=client_id,
                )
            elif data["type"] == "get-users":
                await websocket.send_json(
                    {
                        "type": "users-list",
                        "users": list(room.clients.keys()),
                        "roomId": room_id,
                    }
                )
            elif data["type"] == "connection-state":
                # Broadcast connection state to all other users for synchronization
                await room.broadcast(
                    {
                        "type": "connection-state",
                        "userId": data["userId"],
                        "hasMedia": data["hasMedia"],
                        "connectedUsers": data["connectedUsers"],
                        "allUsers": data["allUsers"],
                        "timestamp": data["timestamp"],
                    },
                    exclude_client=client_id,
                )

    except WebSocketDisconnect:
        await room.leave(client_id)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        await room.leave(client_id)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
