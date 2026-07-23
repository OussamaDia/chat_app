"""
Serveur de chat + relais audio pour appels vocaux.
Basé sur websockets (asyncio). Compatible avec le client Kivy fourni.

Protocole:
- Messages TEXTE (JSON) :
    {"type": "register", "username": "..."}
    {"type": "message", "to": "...", "text": "..."}
    {"type": "call_invite", "to": "..."}
    {"type": "call_accept", "to": "..."}
    {"type": "call_reject", "to": "..."}
    {"type": "call_end", "to": "..."}

- Messages BINAIRES (audio) :
    [1 octet: longueur du nom du destinataire]
    [nom du destinataire en UTF-8]
    [données audio PCM brutes]

    Le serveur relaie ce paquet au destinataire en remplaçant le nom
    du destinataire par celui de l'expéditeur (pour que le client
    sache de qui vient l'audio).

Lancement:
    pip install -r requirements.txt
    python server.py [--host 0.0.0.0] [--port 8765]
"""

import asyncio
import json
import argparse
import logging
import os

import websockets
from websockets.server import serve

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("chat-server")

# username -> websocket
clients: dict[str, "websockets.WebSocketServerProtocol"] = {}


async def send_json(ws, data: dict):
    try:
        await ws.send(json.dumps(data))
    except websockets.exceptions.ConnectionClosed:
        pass


async def broadcast_user_list():
    if not clients:
        return
    users = list(clients.keys())
    msg = json.dumps({"type": "user_list", "users": users})
    results = await asyncio.gather(
        *[ws.send(msg) for ws in clients.values()], return_exceptions=True
    )
    for r in results:
        if isinstance(r, Exception):
            log.warning("Erreur diffusion liste utilisateurs: %s", r)


async def handle_binary(websocket, username, message: bytes):
    """Relaie un paquet audio vers le bon destinataire."""
    if not username or len(message) < 1:
        return
    target_len = message[0]
    if len(message) < 1 + target_len:
        return
    target = message[1: 1 + target_len].decode("utf-8", errors="ignore")
    payload = message[1 + target_len:]

    target_ws = clients.get(target)
    if target_ws is None:
        return

    sender_bytes = username.encode("utf-8")
    header = bytes([len(sender_bytes)]) + sender_bytes
    try:
        await target_ws.send(header + payload)
    except websockets.exceptions.ConnectionClosed:
        pass


async def handle_text(websocket, username, raw: str):
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return username

    mtype = data.get("type")

    if mtype == "register":
        requested = (data.get("username") or "").strip()
        if not requested or requested in clients:
            await send_json(websocket, {
                "type": "error",
                "message": "Nom d'utilisateur invalide ou déjà pris"
            })
            await websocket.close()
            return username

        clients[requested] = websocket
        username = requested
        log.info("Utilisateur connecté: %s", username)
        await send_json(websocket, {"type": "registered", "username": username})
        await broadcast_user_list()
        return username

    if username is None:
        # Il faut s'enregistrer avant toute autre action
        await send_json(websocket, {"type": "error", "message": "Non enregistré"})
        return username

    if mtype == "message":
        target = data.get("to")
        text = data.get("text", "")
        target_ws = clients.get(target)
        if target_ws:
            await send_json(target_ws, {"type": "message", "from": username, "text": text})
        else:
            await send_json(websocket, {"type": "error", "message": f"{target} est hors ligne"})

    elif mtype in ("call_invite", "call_accept", "call_reject", "call_end"):
        target = data.get("to")
        target_ws = clients.get(target)
        if target_ws:
            data["from"] = username
            await send_json(target_ws, data)
        else:
            await send_json(websocket, {
                "type": "call_reject",
                "from": target,
                "reason": "utilisateur hors ligne"
            })

    else:
        log.warning("Type de message inconnu: %s", mtype)

    return username


async def handler(websocket):
    username = None
    try:
        async for message in websocket:
            if isinstance(message, bytes):
                await handle_binary(websocket, username, message)
            else:
                username = await handle_text(websocket, username, message)
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if username and clients.get(username) is websocket:
            del clients[username]
            log.info("Utilisateur déconnecté: %s", username)
            await broadcast_user_list()


async def main():
    default_port = int(os.environ.get("PORT", 8765))
    parser = argparse.ArgumentParser(description="Serveur de chat + appel vocal")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=default_port)
    args = parser.parse_args()

    async with serve(handler, args.host, args.port, max_size=None):
        log.info("Serveur en écoute sur %s:%s", args.host, args.port)
        await asyncio.Future()  # tourne indéfiniment


if __name__ == "__main__":
    asyncio.run(main())
