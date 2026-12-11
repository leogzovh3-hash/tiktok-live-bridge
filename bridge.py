# bridge.py — Puente TikTok Live -> juego (Python, TikTokLive v7).
#
# Reemplaza a bridge.js (Node + tiktok-live-connector) porque la ruta de
# firma de Euler Stream que usa la librería JS exige plan Business, mientras
# que la librería Python TikTokLive v7 firma con una llave gratis del plan
# Community de Euler Stream.
#
# Misma interfaz externa que bridge.js, para que el juego NO necesite cambios:
#   GET /health -> {"ok": true, "service": "tiktok-live-bridge",
#                   "username": ..., "bridgeState": ..., "linked": ...,
#                   "wsClients": ..., "uptimeSec": ...}
#   WS en / : el juego manda {"type": "link", "username": ...} al tocar
#   Enlazar y {"type": "unlink"} al tocar Desconectar. Solo después de
#   "link" el puente conecta a TikTok; al quitar el último cliente enlazado
#   se desconecta. El puente empuja {"type": "event", ...} en tiempo real y
#   {"type": "status", ...} con su estado.
#
# Reglas (iguales que en queue.js del puente JS):
#   - LIKE, GIFT y comentarios de bando: solo se reenvían los comentarios
#     que son exactamente "A" (rosado) o "B" (azul), para elegir equipo.
#     El resto del chat no se reenvía.
#   - Cada like = 0,1 daño + 1 vida. Likes en ráfagas: se juntan 2 s por
#     usuario y se parten en trozos de max 20.
#   - Rosa (giftId 5655 o nombre Rose/Rosa) = 25 ataque + 50 vida por unidad.
#     Otros regalos no suman daño/vida. Los regalos se envían al terminar
#     la racha (repeat_end).
#   - Cada Quiéreme lo detecta el juego por giftName.
#   - avatarUrl: foto de perfil (se prefiere 100x100 webp), null si no hay.
#
# Variables de entorno:
#   TIKTOK_USERNAME (o --username=, o config.json tiktokUsername)
#   EULER_API_KEY (o SIGN_API_KEY): llave gratis de Euler Stream (Community).
#   PORT (lo fija Render) o BRIDGE_WS_PORT.
import asyncio
import json
import os
import random
import re
import signal
import sys
import time
from datetime import datetime, timezone

from aiohttp import web

SERVICE = "tiktok-live-bridge"
FLUSH_MS = 2000
OFFLINE_RETRY_SEC = 90
MAX_CHUNK = 20
ROSE_GIFT_ID = "5655"
ROSE_DAMAGE = 25
ROSE_LIFE = 50

STARTED_AT = time.time()
DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(DIR, "config.json")
CONTROL_FILE = os.path.join(DIR, "control.json")
STATUS_FILE = os.path.join(DIR, "status.json")
EVENTS_FILE = os.path.join(DIR, "events.jsonl")


def log(msg):
    line = f"[{datetime.now(timezone.utc).isoformat()}] {msg}"
    print(line, flush=True)


def clean(u):
    return str(u or "").strip().lstrip("@")


def sanitize_username(u):
    s = re.sub(r"[^A-Za-z0-9._-]", "", str(u or "anon"))[:30]
    return s or "anon"


def get_username():
    if os.environ.get("TIKTOK_USERNAME"):
        return clean(os.environ["TIKTOK_USERNAME"])
    for a in sys.argv[1:]:
        if a.startswith("--username="):
            return clean(a.split("=", 1)[1])
    try:
        with open(CONFIG_FILE, encoding="utf-8") as f:
            cfg = json.load(f)
        if cfg.get("tiktokUsername"):
            return clean(cfg["tiktokUsername"])
    except Exception as e:
        log(f"No se pudo leer config.json: {e}")
    return ""


USERNAME = get_username()

# La llave de Euler va por SIGN_API_KEY (la librería Python la lee de ahí).
SIGN_KEY = os.environ.get("EULER_API_KEY") or os.environ.get("SIGN_API_KEY") or ""
if SIGN_KEY:
    os.environ["SIGN_API_KEY"] = SIGN_KEY

# --- Estado ---
state = {"state": "idle", "detail": "esperando Enlazar manual desde el juego"}
ws_clients = set()
linked_clients = set()
current_username = USERNAME
tiktok_task = None
tiktok_client = None
stop_requested = False


def read_control():
    try:
        with open(CONTROL_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"enabled": False, "tiktokUsername": ""}


def write_control(enabled):
    try:
        cur = read_control()
        nxt = {
            **cur,
            "enabled": bool(enabled),
            "tiktokUsername": cur.get("tiktokUsername") or current_username or "leo.ovh",
            "updatedAt": datetime.now(timezone.utc).isoformat(),
            "updatedBy": "bridge-py",
        }
        with open(CONTROL_FILE, "w", encoding="utf-8") as f:
            f.write(json.dumps(nxt, indent=2) + "\n")
        return nxt
    except Exception as e:
        log(f"No se pudo escribir control.json: {e}")
        return None


def write_status(new_state, detail):
    global state
    state = {"state": new_state, "detail": detail}
    try:
        with open(STATUS_FILE, "w", encoding="utf-8") as f:
            f.write(json.dumps(
                {"state": new_state, "detail": detail, "username": current_username,
                 "updatedAt": datetime.now(timezone.utc).isoformat()}, indent=2) + "\n")
    except Exception:
        pass
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    loop.create_task(broadcast_status())


# --- Eventos hacia el juego (mismo formato que queue.js) ---
def chunk_count(total, mx=MAX_CHUNK):
    n = max(1, int(total or 1))
    out = []
    while n > 0:
        c = min(mx, n)
        out.append(c)
        n -= c
    return out


def is_rose(gift_name, gift_id):
    name = str(gift_name or "").strip().lower()
    if name in ("rose", "rosa"):
        return True
    return str(gift_id or "").strip() == ROSE_GIFT_ID


def gift_combat_values(gift_name, gift_id, count):
    n = max(1, min(20, int(count or 1)))
    if not is_rose(gift_name, gift_id):
        return {}
    return {"damage": n * ROSE_DAMAGE, "life": n * ROSE_LIFE}


def append_event(ev):
    count = max(1, min(20, int(ev.get("count") or 1)))
    entry = {
        "id": f"{int(time.time() * 1000)}-{random.randrange(36 ** 6):x}",
        "ts": datetime.now(timezone.utc).isoformat(),
        "status": "pending",
        "username": sanitize_username(ev.get("username")),
        "eventType": ev["eventType"],
        "count": count,
        "avatarUrl": ev.get("avatarUrl") or None,
    }
    if ev.get("nickname"):
        entry["nickname"] = str(ev["nickname"])[:40]
    if ev["eventType"] == "like":
        entry["damage"] = count * 0.1
        entry["life"] = count * 1
    if ev["eventType"] == "gift":
        if ev.get("giftId") is not None and str(ev["giftId"]) != "":
            entry["giftId"] = str(ev["giftId"])[:64]
        if ev.get("giftName"):
            entry["giftName"] = str(ev["giftName"])[:80]
        diamonds = max(0, int(ev.get("diamondCount") or 0))
        entry["diamondCount"] = diamonds
        entry["giftValue"] = diamonds * count
        if ev.get("damage") is not None:
            entry["damage"] = ev["damage"]
        if ev.get("life") is not None:
            entry["life"] = ev["life"]
    if ev["eventType"] == "comment":
        entry["comment"] = str(ev.get("comment") or "")[:10]
    try:
        with open(EVENTS_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass
    return entry


async def broadcast(msg):
    if not ws_clients:
        return
    text = json.dumps(msg, ensure_ascii=False)
    for ws in list(ws_clients):
        try:
            await ws.send_str(text)
        except Exception:
            pass


async def broadcast_event(entry):
    await broadcast({"type": "event", **entry})


async def broadcast_status():
    await broadcast({
        "type": "status",
        "state": state["state"],
        "detail": state["detail"],
        "linked": len(linked_clients) > 0,
        "username": current_username or "leo.ovh",
    })


# --- Extracción del espectador (TikTokLive v7) ---
def pick_avatar_url(urls):
    if not urls:
        return None
    strings = [u for u in urls if isinstance(u, str) and u]
    if not strings:
        return None
    for pred in (
        lambda u: "100x100" in u and ".webp" in u,
        lambda u: "100x100" in u and ".jpeg" in u,
        lambda u: "shrink" not in u,
    ):
        for u in strings:
            if pred(u):
                return u
    return strings[0]


def avatar_url_of(user):
    if user is None:
        return None
    candidates = []
    for key in ("avatar_large", "avatar_medium", "avatar_thumb"):
        model = getattr(user, key, None)
        if model is None:
            continue
        urls = getattr(model, "url_list", None) or getattr(model, "urlList", None)
        if isinstance(urls, (list, tuple)):
            picked = pick_avatar_url(list(urls))
            if picked:
                candidates.append(picked)
    for url in candidates:
        if isinstance(url, str) and re.match(r"^https?://", url.strip()):
            return url.strip()[:500]
    return None


def viewer_of(user):
    if user is None:
        return {"username": "anon", "nickname": None, "avatarUrl": None}
    unique = getattr(user, "unique_id", None) or getattr(user, "display_id", None) or "anon"
    nick = getattr(user, "nickname", None) or None
    return {
        "username": sanitize_username(unique),
        "nickname": str(nick)[:40] if nick else None,
        "avatarUrl": avatar_url_of(user),
    }


# --- Acumulador de likes (2 s por usuario, trozos de max 20) ---
pending_likes = {}


async def flush_likes():
    while not stop_requested:
        await asyncio.sleep(FLUSH_MS / 1000)
        if not pending_likes:
            continue
        batch = dict(pending_likes)
        pending_likes.clear()
        for username, info in batch.items():
            for chunk in chunk_count(info["count"]):
                entry = append_event({
                    "username": username,
                    "nickname": info.get("nickname"),
                    "avatarUrl": info.get("avatarUrl"),
                    "eventType": "like",
                    "count": chunk,
                })
                await broadcast_event(entry)
                log(f"LIKE en vivo: @{username} x{chunk} (0,1 daño + 1 vida por like)")


async def on_like(event):
    try:
        n = int(getattr(event, "count", 0) or 0)
    except Exception:
        n = 0
    # Registro crudo: qué manda TikTok exactamente (count de esta ráfaga
    # y total acumulado del usuario), para diagnosticar si los likes
    # dejan de llegar desde TikTok.
    _u = getattr(event, "user", None)
    log(f"LIKE crudo de TikTok: @{getattr(_u, 'unique_id', None) or getattr(_u, 'display_id', None) or '?'} "
        f"count={getattr(event, 'count', None)} total={getattr(event, 'total', None)}")
    if n <= 0:
        n = 1
    v = viewer_of(getattr(event, "user", None))
    cur = pending_likes.get(v["username"]) or {
        "count": 0, "avatarUrl": v["avatarUrl"], "nickname": v["nickname"]}
    cur["count"] += n
    if v["avatarUrl"]:
        cur["avatarUrl"] = v["avatarUrl"]
    if v["nickname"]:
        cur["nickname"] = v["nickname"]
    pending_likes[v["username"]] = cur


async def on_gift(event):
    _gu = getattr(event, "user", None)
    log(f"GIFT crudo de TikTok: @{getattr(_gu, 'unique_id', None) or getattr(_gu, 'display_id', None) or '?'} "
        f"gift_id={getattr(event, 'gift_id', None)} "
        f"nombre={getattr(getattr(event, 'gift', None), 'name', None)} "
        f"repeat_count={getattr(event, 'repeat_count', None)} "
        f"combo_count={getattr(event, 'combo_count', None)} "
        f"repeat_end={getattr(event, 'repeat_end', None)}")
    gift = getattr(event, "gift", None)
    gift_id = getattr(event, "gift_id", None)
    if gift is not None:
        gift_id = getattr(gift, "id", gift_id)
        gift_name = getattr(gift, "name", None) or "Regalo"
        diamonds = int(getattr(gift, "diamond_count", 0) or 0)
        streakable = bool(getattr(gift, "streakable", False))
    else:
        gift_name = "Regalo"
        diamonds = 0
        streakable = False
    repeat_end = int(getattr(event, "repeat_end", 0) or 0)
    # Solo al terminar la racha (como el puente JS). Los regalos que no
    # son de racha llegan con repeat_end en 1 y se envían igual.
    if streakable and not repeat_end:
        return
    total = int(getattr(event, "repeat_count", 0) or getattr(event, "combo_count", 0) or 1)
    total = max(1, total)
    v = viewer_of(getattr(event, "user", None))
    combat = gift_combat_values(gift_name, gift_id, min(20, total))
    for chunk in chunk_count(total):
        ev = {
            "username": v["username"],
            "nickname": v["nickname"],
            "avatarUrl": v["avatarUrl"],
            "eventType": "gift",
            "count": chunk,
            "giftId": gift_id,
            "giftName": str(gift_name)[:80],
            "diamondCount": diamonds,
        }
        if combat:
            base = min(20, total)
            ev["damage"] = round(combat["damage"] / base * chunk)
            ev["life"] = round(combat["life"] / base * chunk)
        entry = append_event(ev)
        await broadcast_event(entry)
    rose_note = ""
    if combat:
        rose_note = f" (ROSA: +{combat['damage']} ataque +{combat['life']} vida en total)"
    log(f"REGALO en vivo: @{v['username']} x{total} {gift_name}{rose_note}")
    write_status("live", "escuchando el Live")


async def on_comment(event):
    text = getattr(event, "comment", None)
    if text is None:
        text = getattr(event, "text", None) or getattr(event, "content", None) or ""
    choice = str(text).strip().upper()
    # Solo la elección de bando: "A" = rosado, "B" = azul. El resto del
    # chat no se reenvía al juego.
    if choice not in ("A", "B"):
        return
    v = viewer_of(getattr(event, "user", None))
    entry = append_event({
        "username": v["username"],
        "nickname": v["nickname"],
        "avatarUrl": v["avatarUrl"],
        "eventType": "comment",
        "count": 1,
        "comment": choice,
    })
    await broadcast_event(entry)
    log(f"BANDO en vivo: @{v['username']} eligió {choice} "
        f"({"rosado" if choice == "A" else "azul"})")


# --- Conexión a TikTok (solo con enlace manual) ---
def is_offline_error(err):
    name = type(err).__name__
    msg = str(err)
    return (
        name in ("UserOfflineError", "UserNotFoundError")
        or "offline" in msg.lower()
        or "not live" in msg.lower()
        or "isn't online" in msg.lower()
        or "no está en vivo" in msg.lower()
        or "Failed to retrieve Room ID" in msg
    )


async def tiktok_loop():
    global tiktok_client
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import (CommentEvent, ConnectEvent,
                                   DisconnectEvent, GiftEvent, LikeEvent)

    # Proxy para el WebSocket de TikTok (solo si el entorno lo exige, como
    # esta máquina de pruebas: sin proxy el egress directo falla con
    # SSL WRONG_VERSION_NUMBER. En Render no hay proxy y va directo).
    ws_proxy = None
    proxy_url = (os.environ.get("WS_PROXY") or os.environ.get("HTTPS_PROXY")
                 or os.environ.get("HTTP_PROXY") or "")
    if proxy_url:
        try:
            import httpx
            ws_proxy = httpx.Proxy(proxy_url)
            log(f"Proxy WS activado ({proxy_url.split('@')[-1][:60]}).")
        except Exception as e:
            log(f"No se pudo usar el proxy WS: {e}")

    attempts = 0
    while not stop_requested and linked_clients:
        attempts += 1
        try:
            client = TikTokLiveClient(unique_id=current_username, ws_proxy=ws_proxy)
            tiktok_client = client

            connected_evt = asyncio.Event()
            room_id_holder = {}

            @client.on(ConnectEvent)
            async def _on_connect(event):
                room_id = getattr(event, "room_id", None)
                room_id_holder["id"] = room_id
                connected_evt.set()
                # connect() no vuelve mientras dura la conexión: el aviso de
                # conectado y el estado "live" van aquí, no después de connect().
                nonlocal attempts
                attempts = 0
                log(f"¡Conectado al LIVE! Room ID: {room_id}. "
                    "Escuchando likes, regalos y comentarios A/B...")
                write_status("live", f"roomId {room_id}")

            @client.on(DisconnectEvent)
            async def _on_disconnect(event):
                log("Desconectado del LIVE.")

            @client.on(LikeEvent)
            async def _on_like(event):
                await on_like(event)

            @client.on(GiftEvent)
            async def _on_gift(event):
                await on_gift(event)

            @client.on(CommentEvent)
            async def _on_comment(event):
                await on_comment(event)

            write_status("connecting", "conectando a TikTok...")
            # connect() bloquea hasta que la conexión se cae; start() solo
            # crea la tarea y vuelve al instante (eso hacía ciclar el puente
            # entre "connecting" y "error" sin llegar a conectar nunca).
            await client.connect()
            # connect() solo vuelve si se desconecta o falla.
            tiktok_client = None
            if stop_requested or not linked_clients:
                break
            # Se cayó la conexión sin Desconectar: reintentar con espera.
            write_status("error", "conexión a TikTok caída, reintentando")
            await asyncio.sleep(min(5 * max(1, attempts), 30))
        except asyncio.CancelledError:
            break
        except Exception as err:
            tiktok_client = None
            if stop_requested or not linked_clients:
                break
            if is_offline_error(err):
                log(f"@{current_username} no está en vivo ahora "
                    "(no se encontró sala activa). Sigo vivo esperando el live.")
                write_status("waiting", "esperando que leo.ovh empiece su live (reintento en 90 s)")
                await asyncio.sleep(OFFLINE_RETRY_SEC)
                attempts = 0
            else:
                msg = str(err)[:300]
                log(f"No se pudo conectar: {msg}")
                write_status("error", msg[:120])
                await asyncio.sleep(min(5 * max(1, attempts), 30))
    tiktok_client = None


async def ensure_tiktok_loop():
    global tiktok_task
    if tiktok_task is None or tiktok_task.done():
        tiktok_task = asyncio.ensure_future(tiktok_loop())


async def stop_tiktok():
    global tiktok_task, tiktok_client
    if tiktok_client is not None:
        try:
            # disconnect() es el método documentado; stop() no existe en
            # TikTokLiveClient y dejaba un RuntimeWarning sin desconectar.
            await tiktok_client.disconnect()
        except Exception:
            pass
        tiktok_client = None
    if tiktok_task is not None:
        tiktok_task.cancel()
        try:
            await tiktok_task
        except asyncio.CancelledError:
            pass
        tiktok_task = None
    write_status("idle", "enlace manual desactivado")


# --- Servidor HTTP + WS ---
async def health(request):
    return web.json_response({
        "ok": True,
        "service": SERVICE,
        "username": current_username,
        "bridgeState": state["state"],
        "linked": len(linked_clients) > 0,
        "wsClients": len(ws_clients),
        "uptimeSec": int(time.time() - STARTED_AT),
    })


async def index(request):
    return web.Response(text="tiktok-live-bridge: servidor WebSocket en tiempo real "
                             "para el juego de leo.ovh. El juego se conecta a wss://<este-host>/ "
                             "y toca Enlazar.")


async def websocket_handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    ws_clients.add(ws)
    log(f"Cliente WS conectado ({len(ws_clients)} en total). Esperando Enlazar manual.")
    try:
        await ws.send_json({
            "type": "hello",
            "service": SERVICE,
            "username": current_username,
            "linked": len(linked_clients) > 0,
            "bridgeState": state["state"],
        })
    except Exception:
        pass
    try:
        async for msg in ws:
            if msg.type != web.WSMsgType.TEXT:
                continue
            try:
                data = json.loads(msg.data)
            except Exception:
                continue
            if data.get("type") == "link":
                was_linked = len(linked_clients) > 0
                linked_clients.add(ws)
                log(f"Enlazar MANUAL recibido por WS (usuario: {data.get('username') or current_username}).")
                write_control(True)
                if not was_linked:
                    log("Enlace MANUAL activado desde el juego (ws). Conectando a TikTok...")
                    await ensure_tiktok_loop()
                await broadcast_status()
            elif data.get("type") == "unlink":
                if ws in linked_clients:
                    linked_clients.discard(ws)
                    log("Desconectar MANUAL recibido por WS.")
                    write_control(False)
                    if not linked_clients:
                        await stop_tiktok()
                await broadcast_status()
    finally:
        ws_clients.discard(ws)
        if ws in linked_clients:
            linked_clients.discard(ws)
            log("Cliente WS enlazado se desconectó.")
            if not linked_clients:
                await stop_tiktok()
        else:
            log(f"Cliente WS desconectado ({len(ws_clients)} restantes).")
    return ws


async def root(request):
    # El juego se conecta a wss://<host>/ (raíz): si es upgrade WS, WS;
    # si es HTTP normal, el texto de presentación.
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return await websocket_handler(request)
    return await index(request)


async def main():
    global current_username, stop_requested
    if not current_username:
        print("ERROR: falta el usuario de TikTok.\n"
              "Usa: TIKTOK_USERNAME=leo.ovh python bridge.py\n"
              "  o: python bridge.py --username=leo.ovh\n"
              '  o: pon {"tiktokUsername": "leo.ovh"} en config.json',
              file=sys.stderr)
        sys.exit(2)
    # El control del botón discreto manda sobre el usuario configurado.
    control0 = read_control()
    if control0.get("tiktokUsername"):
        current_username = clean(control0["tiktokUsername"])
    log(f"Puente iniciado (Python TikTokLive, tiempo real por WS). Usuario: @{current_username}. "
        f"Llave Euler: {'sí' if SIGN_KEY else 'NO (sin firma, la conexión fallará)'}. "
        "Likes + regalos + comentarios A/B. Sin Enlazar manual no conecta a TikTok. "
        "Si no hay live, quedo esperando y reintento cada 90 s.")
    write_status("idle", "esperando Enlazar manual desde el juego")

    asyncio.ensure_future(flush_likes())

    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_get("/healthz", health)
    app.router.add_get("/", root)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT") or os.environ.get("BRIDGE_WS_PORT") or 8000)
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    log(f"Servidor WS en tiempo real listo en puerto {port} (health en /health). "
        "El juego se conecta a wss://<este-host>/ .")

    stop_event = asyncio.Event()

    def _signal(*_):
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _signal)
        except NotImplementedError:
            pass
    await stop_event.wait()
    stop_requested = True
    await stop_tiktok()
    await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
