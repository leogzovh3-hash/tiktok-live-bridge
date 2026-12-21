# bridge.py — Puente TikTok Live -> juego (Python, TikTokLive v7), MULTICUENTA.
#
# Cada cliente que toca Enlazar manda {"type":"link","username":"<nick>"} y
# obtiene una sesión aislada: una conexión TikTokLive propia para ese nick y
# eventos entregados SOLO a ese cliente. Hasta MAX_SESSIONS (5 por defecto)
# cuentas distintas a la vez. Un duplicado de OTRA instalacion se rechaza;
# la misma instalacion (deviceToken persistente, guardado solo como hash)
# reclama su sesion y reemplaza su socket anterior sin reconectar TikTok.
# El nick protegido (leo.ovh) exige además
# la clave propietaria, verificada contra OWNER_KEY_SHA256 del entorno.
#
# Interfaz compatible con el juego/APK actuales:
#   GET /health -> estado agregado + lista de sesiones (nick y estado).
#   WS en / : hello/link/unlink/status/event como antes; status y event
#   incluyen además hostUsername (el nick anfitrión de esa sesión).
# Enlace 100% manual: sin "link" no se conecta a TikTok; al Desconectar o
# cerrarse el WS se cierra esa sesión sin afectar a las demás.
#
# Reglas de eventos (sin cambios): likes agrupados 2 s por usuario en trozos
# de máx. 20 (0,1 ataque + 1 vida por like en el evento), regalos al terminar
# la racha con giftName/diamondCount, comentarios solo "A"/"B".
#
# Entorno: EULER_API_KEY/SIGN_API_KEY, PORT, TIKTOK_USERNAME (nick por
# defecto si el cliente no manda ninguno), MAX_SESSIONS (def. 5),
# EVENTS_LOG=1 para auditar en events.jsonl (def. apagado: evita E/S por
# evento con varias sesiones).
import asyncio
import hashlib
import hmac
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
VERSION = "multiaccount-v5-likes-inmediatos-total"
FLUSH_MS = 2000
OFFLINE_RETRY_SEC = 90
MAX_CHUNK = 20
ROSE_GIFT_ID = "5655"
ROSE_DAMAGE = 25
ROSE_LIFE = 50
MAX_SESSIONS = max(1, int(os.environ.get("MAX_SESSIONS") or 5))
EVENTS_LOG = os.environ.get("EVENTS_LOG") == "1"
USERNAME_RE = re.compile(r"^[a-z0-9._]{2,24}$")
DEVICE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{32,128}$")

STARTED_AT = time.time()
DIR = os.path.dirname(os.path.abspath(__file__))
EVENTS_FILE = os.path.join(DIR, "events.jsonl")
DEFAULT_USERNAME = (os.environ.get("TIKTOK_USERNAME") or "leo.ovh").strip().lstrip("@").lower()
PROTECTED_USERNAME = (os.environ.get("PROTECTED_USERNAME") or "leo.ovh").strip().lstrip("@").lower()
OWNER_KEY_SHA256 = (os.environ.get("OWNER_KEY_SHA256") or "").strip().lower()

SIGN_KEY = os.environ.get("EULER_API_KEY") or os.environ.get("SIGN_API_KEY") or ""
if SIGN_KEY:
    os.environ["SIGN_API_KEY"] = SIGN_KEY

stop_requested = False
ws_clients = set()
sessions = {}          # username -> Session
ws_session = {}        # ws -> Session
sessions_lock = asyncio.Lock()


def log(msg):
    print(f"[{datetime.now(timezone.utc).isoformat()}] {msg}", flush=True)


def normalize_username(u):
    s = str(u or "").strip().lstrip("@").lower()
    return s if USERNAME_RE.match(s) else None


def device_token_hash(raw_token):
    token = str(raw_token or "").strip()
    if not DEVICE_TOKEN_RE.match(token):
        return ""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def owner_key_valid(raw_key):
    if not OWNER_KEY_SHA256:
        return False
    candidate = hashlib.sha256(str(raw_key or "").encode("utf-8")).hexdigest()
    return hmac.compare_digest(candidate, OWNER_KEY_SHA256)


def sanitize_username(u):
    s = re.sub(r"[^A-Za-z0-9._-]", "", str(u or "anon"))[:30]
    return s or "anon"


class Session:
    __slots__ = ("username", "clients", "state", "detail", "task", "client",
                 "pending_likes", "stopping", "room_id", "created_at",
                 "likes_room_total", "device_token_hash", "likes_events",
                 "likes_sent", "last_like_at", "gift_events",
                 "comment_events", "events_sent")

    def __init__(self, username, device_token_hash=""):
        self.username = username
        self.clients = set()
        self.state = "connecting"
        self.detail = "conectando a TikTok..."
        self.task = None
        self.client = None
        self.pending_likes = {}
        self.likes_room_total = 0  # total absoluto sala (event.total)
        self.likes_events = 0
        self.likes_sent = 0
        self.last_like_at = 0
        self.gift_events = 0
        self.comment_events = 0
        self.events_sent = 0
        self.stopping = False
        self.room_id = None
        self.created_at = time.time()
        self.device_token_hash = device_token_hash


async def send_json(ws, payload):
    try:
        await asyncio.wait_for(ws.send_json(payload), timeout=5)
        return True
    except Exception:
        return False


def status_payload(session):
    return {
        "type": "status",
        "state": session.state,
        "detail": session.detail,
        "linked": bool(session.clients),
        "username": session.username,
        "hostUsername": session.username,
        "multiAccount": True,
        "version": VERSION,
        "deviceBound": bool(session.device_token_hash),
        "deviceReclaim": True,
        "totalLikeCount": session.likes_room_total,
        "likesEvents": session.likes_events,
        "likesSent": session.likes_sent,
        "giftEvents": session.gift_events,
        "commentEvents": session.comment_events,
        "eventsSent": session.events_sent,
    }


async def send_status(session):
    payload = status_payload(session)
    for ws in list(session.clients):
        await send_json(ws, payload)


def set_state(session, state, detail):
    session.state = state
    session.detail = detail
    try:
        asyncio.get_running_loop().create_task(send_status(session))
    except RuntimeError:
        pass


# --- Eventos (mismo formato de siempre + hostUsername) ---
def chunk_count(total, mx=MAX_CHUNK):
    n = max(1, int(total or 1))
    out = []
    while n > 0:
        c = min(mx, n)
        out.append(c)
        n -= c
    return out


def is_rose(gift_name, gift_id):
    return str(gift_name or "").strip().lower() in ("rose", "rosa") \
        or str(gift_id or "").strip() == ROSE_GIFT_ID


def append_event(session, ev):
    count = max(1, min(20, int(ev.get("count") or 1)))
    entry = {
        "id": f"{int(time.time() * 1000)}-{random.randrange(36 ** 6):x}",
        "ts": datetime.now(timezone.utc).isoformat(),
        "status": "pending",
        "username": sanitize_username(ev.get("username")),
        "hostUsername": session.username,
        "eventType": ev["eventType"],
        "count": count,
        "avatarUrl": ev.get("avatarUrl") or None,
    }
    if ev.get("nickname"):
        entry["nickname"] = str(ev["nickname"])[:40]
    if ev["eventType"] == "like":
        entry["damage"] = count * 0.1
        entry["life"] = count * 1
        # Total absoluto de likes de la sala (TikTok event.total):
        # la APK reconcilia su acumulado a este maximo; sumar solo
        # deltas tras enlazar perdia likes previos/rafagas caidas.
        if ev.get("totalLikeCount"):
            entry["totalLikeCount"] = max(0, int(ev["totalLikeCount"]))
    if ev["eventType"] == "gift":
        if ev.get("giftId") is not None and str(ev["giftId"]) != "":
            entry["giftId"] = str(ev["giftId"])[:64]
        if ev.get("giftName"):
            entry["giftName"] = str(ev["giftName"])[:80]
        if ev.get("giftIconUrl"):
            entry["giftIconUrl"] = str(ev["giftIconUrl"])[:500]
        diamonds = max(0, int(ev.get("diamondCount") or 0))
        entry["diamondCount"] = diamonds
        entry["giftValue"] = diamonds * count
        if ev.get("damage") is not None:
            entry["damage"] = ev["damage"]
        if ev.get("life") is not None:
            entry["life"] = ev["life"]
    if ev["eventType"] == "comment":
        entry["comment"] = str(ev.get("comment") or "")[:10]
    if EVENTS_LOG:
        try:
            with open(EVENTS_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except Exception:
            pass
    return entry


async def send_event(session, entry):
    payload = {"type": "event", **entry}
    for ws in list(session.clients):
        ok = await send_json(ws, payload)
        if ok:
            session.events_sent += 1
        else:
            log(f"[{session.username}] send_event fallo tipo={entry.get('eventType')} cliente zombi, cerrando")
            try:
                await ws.close(code=1011, message=b"send failed")
            except Exception:
                pass


# --- Extracción del espectador (TikTokLive v7) ---
def pick_avatar_url(urls):
    strings = [u for u in (urls or []) if isinstance(u, str) and u]
    if not strings:
        return None
    for pred in (lambda u: "100x100" in u and ".webp" in u,
                 lambda u: "100x100" in u and ".jpeg" in u,
                 lambda u: "shrink" not in u):
        for u in strings:
            if pred(u):
                return u
    return strings[0]


def avatar_url_of(user):
    if user is None:
        return None
    for key in ("avatar_large", "avatar_medium", "avatar_thumb"):
        model = getattr(user, key, None)
        urls = getattr(model, "url_list", None) or getattr(model, "urlList", None) if model else None
        if isinstance(urls, (list, tuple)):
            picked = pick_avatar_url(list(urls))
            if picked and re.match(r"^https?://", picked.strip()):
                return picked.strip()[:500]
    return None


def gift_icon_url_of(gift):
    """URL del icono del regalo que manda TikTok (gift.icon/image).

    Sin cargar catálogos: el propio evento trae la imagen en el CDN.
    """
    if gift is None:
        return None
    for key in ("icon", "image", "preview_image", "gift_image"):
        model = getattr(gift, key, None)
        if model is None:
            continue
        if isinstance(model, str):
            urls = [model]
        else:
            urls = getattr(model, "url_list", None) or getattr(model, "urlList", None)
        if isinstance(urls, (list, tuple)):
            for u in urls:
                if isinstance(u, str) and re.match(r"^https?://", u.strip()):
                    return u.strip()[:500]
    return None


def viewer_of(user):
    if user is None:
        return {"username": "anon", "nickname": None, "avatarUrl": None}
    unique = getattr(user, "unique_id", None) or getattr(user, "display_id", None) or "anon"
    nick = getattr(user, "nickname", None) or None
    return {"username": sanitize_username(unique),
            "nickname": str(nick)[:40] if nick else None,
            "avatarUrl": avatar_url_of(user)}


def extract_like_total(obj, depth=0):
    """Busca like_count/total_like_count/totalLikeCount en room_info."""
    if depth > 4 or obj is None:
        return 0
    best = 0
    if isinstance(obj, dict):
        for k, v in obj.items():
            if str(k).lower() in ("like_count", "total_like_count",
                                  "totallikecount", "like_count_total"):
                try:
                    best = max(best, int(v or 0))
                except Exception:
                    pass
            elif isinstance(v, (dict, list)):
                best = max(best, extract_like_total(v, depth + 1))
    elif isinstance(obj, list):
        for v in obj:
            best = max(best, extract_like_total(v, depth + 1))
    return best


# --- Likes agrupados por sesión ---
async def flush_likes():
    # v5: nunca morir en silencio; un fallo de una sesion no mata
    # el flush de likes de todas (antes: tarea muerta = 0 likes
    # para siempre aunque regalos siguieran llegando).
    while not stop_requested:
        await asyncio.sleep(FLUSH_MS / 1000)
        for session in list(sessions.values()):
            try:
                if not session.pending_likes or not session.clients:
                    continue
                batch = dict(session.pending_likes)
                session.pending_likes.clear()
                for username, info in batch.items():
                    for chunk in chunk_count(info["count"]):
                        await send_event(session, append_event(session, {
                            "username": username, "nickname": info.get("nickname"),
                            "avatarUrl": info.get("avatarUrl"),
                            "eventType": "like", "count": chunk,
                            "totalLikeCount": info.get("totalLikeCount") or session.likes_room_total}))
                        session.likes_sent += chunk
            except Exception as e:
                log(f"[{session.username}] flush_likes error: {e!r}")


async def on_like(session, event):
    try:
        n = int(getattr(event, "count", 0) or 0)
    except Exception:
        n = 0
    if n <= 0:
        n = 1
    # event.total = total corrido de la sala; count = delta de esta
    # rafaga. Guardar el maximo (los shards pueden mandar totales
    # viejos que bajan): nunca retrocede dentro de la sesion.
    try:
        room_total = int(getattr(event, "total", 0)
                         or getattr(event, "total_like_count", 0)
                         or getattr(event, "totalLikeCount", 0) or 0)
    except Exception:
        room_total = 0
    if room_total > session.likes_room_total:
        session.likes_room_total = room_total
    v = viewer_of(getattr(event, "user", None))
    cur = session.pending_likes.get(v["username"]) or {
        "count": 0, "avatarUrl": v["avatarUrl"], "nickname": v["nickname"]}
    session.likes_events += 1
    session.last_like_at = time.time()
    # v5: envio INMEDIATO del evento con total absoluto. Antes solo
    # quedaba en pending_likes hasta el flush de 2 s; si ese flush
    # no corria, la APK veia session_likes=0/last_like vacio pese
    # a 100 likes en pantalla. La APK reconcilia por totalLikeCount
    # (monotono), asi que reenvios/trozos no duplican giros.
    if session.clients:
        await send_event(session, append_event(session, {
            "username": v["username"], "nickname": v["nickname"],
            "avatarUrl": v["avatarUrl"], "eventType": "like",
            "count": min(n, MAX_CHUNK),
            "totalLikeCount": session.likes_room_total}))
        session.likes_sent += min(n, MAX_CHUNK)
    else:
        cur["count"] += n
        if session.likes_room_total:
            cur["totalLikeCount"] = session.likes_room_total
        if v["avatarUrl"]:
            cur["avatarUrl"] = v["avatarUrl"]
        if v["nickname"]:
            cur["nickname"] = v["nickname"]
        session.pending_likes[v["username"]] = cur


async def on_gift(session, event):
    session.gift_events += 1
    gift = getattr(event, "gift", None)
    gift_id = getattr(event, "gift_id", None)
    if gift is not None:
        gift_id = getattr(gift, "id", gift_id)
        gift_name = getattr(gift, "name", None) or "Regalo"
        diamonds = int(getattr(gift, "diamond_count", 0) or 0)
        streakable = bool(getattr(gift, "streakable", False))
    else:
        gift_name, diamonds, streakable = "Regalo", 0, False
    if streakable and not int(getattr(event, "repeat_end", 0) or 0):
        return
    total = max(1, int(getattr(event, "repeat_count", 0)
                       or getattr(event, "combo_count", 0) or 1))
    v = viewer_of(getattr(event, "user", None))
    rose = is_rose(gift_name, gift_id)
    base = min(20, total)
    for chunk in chunk_count(total):
        ev = {"username": v["username"], "nickname": v["nickname"],
              "avatarUrl": v["avatarUrl"], "eventType": "gift", "count": chunk,
              "giftId": gift_id, "giftName": str(gift_name)[:80],
              "giftIconUrl": gift_icon_url_of(gift),
              "diamondCount": diamonds}
        if rose:
            ev["damage"] = round(base * ROSE_DAMAGE / base * chunk)
            ev["life"] = round(base * ROSE_LIFE / base * chunk)
        await send_event(session, append_event(session, ev))
    log(f"[{session.username}] REGALO @{v['username']} x{total} {gift_name}")


async def on_comment(session, event):
    session.comment_events += 1
    text = getattr(event, "comment", None)
    if text is None:
        text = getattr(event, "text", None) or getattr(event, "content", None) or ""
    choice = str(text).strip().upper()
    if choice not in ("A", "B"):
        return
    v = viewer_of(getattr(event, "user", None))
    await send_event(session, append_event(session, {
        "username": v["username"], "nickname": v["nickname"],
        "avatarUrl": v["avatarUrl"], "eventType": "comment",
        "count": 1, "comment": choice}))
    log(f"[{session.username}] BANDO @{v['username']} eligió {choice}")


# --- Conexión TikTok por sesión ---
def is_offline_error(err):
    msg = str(err).lower()
    return (type(err).__name__ in ("UserOfflineError", "UserNotFoundError")
            or "offline" in msg or "not live" in msg or "isn't online" in msg
            or "failed to retrieve room id" in msg)


def ws_proxy():
    proxy_url = (os.environ.get("WS_PROXY") or os.environ.get("HTTPS_PROXY")
                 or os.environ.get("HTTP_PROXY") or "")
    if not proxy_url:
        return None
    try:
        import httpx
        return httpx.Proxy(proxy_url)
    except Exception as e:
        log(f"No se pudo usar el proxy WS: {e}")
        return None


async def tiktok_loop(session, start_delay=0):
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import (CommentEvent, ConnectEvent,
                                   DisconnectEvent, GiftEvent, LikeEvent)
    if start_delay:
        await asyncio.sleep(start_delay)
    attempts = 0
    while not stop_requested and not session.stopping and session.clients:
        attempts += 1
        try:
            client = TikTokLiveClient(unique_id=session.username, ws_proxy=ws_proxy())
            session.client = client

            @client.on(ConnectEvent)
            async def _on_connect(event):
                nonlocal attempts
                attempts = 0
                session.room_id = getattr(event, "room_id", None)
                # Semilla: likes ya acumulados antes de enlazar, desde
                # room_info si TikTok lo trae (like_count/total_like_count).
                seed = extract_like_total(getattr(client, "room_info", None))
                if seed > session.likes_room_total:
                    session.likes_room_total = seed
                log(f"[{session.username}] ¡Conectado al LIVE! Room ID: {session.room_id} likes_sala={session.likes_room_total}")
                set_state(session, "live", f"roomId {session.room_id}")
                if session.likes_room_total and session.clients:
                    await send_event(session, append_event(session, {
                        "username": "likes", "eventType": "like", "count": 1,
                        "totalLikeCount": session.likes_room_total}))
                    session.likes_sent += 1

            @client.on(DisconnectEvent)
            async def _on_disconnect(event):
                log(f"[{session.username}] Desconectado del LIVE.")

            @client.on(LikeEvent)
            async def _on_like(event):
                await on_like(session, event)

            @client.on(GiftEvent)
            async def _on_gift(event):
                await on_gift(session, event)

            @client.on(CommentEvent)
            async def _on_comment(event):
                await on_comment(session, event)

            set_state(session, "connecting", "conectando a TikTok...")
            await client.connect(fetch_room_info=True)
            session.client = None
            if stop_requested or session.stopping or not session.clients:
                break
            set_state(session, "error", "conexión a TikTok caída, reintentando")
            await asyncio.sleep(min(5 * max(1, attempts), 30) + random.uniform(0, 3))
        except asyncio.CancelledError:
            break
        except Exception as err:
            session.client = None
            if stop_requested or session.stopping or not session.clients:
                break
            if is_offline_error(err):
                log(f"[{session.username}] no está en vivo; reintento en ~{OFFLINE_RETRY_SEC} s.")
                set_state(session, "waiting",
                          f"esperando que {session.username} empiece su live")
                # Jitter por sesión: 5 cuentas offline no firman todas a la vez.
                await asyncio.sleep(OFFLINE_RETRY_SEC + random.uniform(0, 20))
                attempts = 0
            else:
                msg = str(err)[:300]
                log(f"[{session.username}] No se pudo conectar: {msg}")
                set_state(session, "error", msg[:120])
                await asyncio.sleep(min(5 * max(1, attempts), 30) + random.uniform(0, 3))
    session.client = None


async def stop_session(session):
    session.stopping = True
    sessions.pop(session.username, None)
    for ws in list(session.clients):
        ws_session.pop(ws, None)
    session.clients.clear()
    session.pending_likes.clear()
    if session.client is not None:
        try:
            await asyncio.wait_for(session.client.disconnect(), timeout=5)
        except Exception:
            pass
        session.client = None
    task = session.task
    session.task = None
    if task is not None and task is not asyncio.current_task() and not task.done():
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass
    log(f"[{session.username}] sesión cerrada. Sesiones activas: {len(sessions)}.")


async def detach(ws, notify=False):
    session = ws_session.pop(ws, None)
    if session is None:
        return
    session.clients.discard(ws)
    if notify:
        await send_json(ws, {"type": "status", "state": "idle",
                             "detail": "enlace manual desactivado", "linked": False,
                             "username": session.username,
                             "hostUsername": session.username,
                             "multiAccount": True, "version": VERSION})
    if not session.clients:
        await stop_session(session)


async def link_client(ws, raw_username, owner_key=None, device_token=None):
    username = normalize_username(raw_username) or (
        DEFAULT_USERNAME if not str(raw_username or "").strip() else None)
    if username is None:
        await send_json(ws, {"type": "status", "state": "error",
                             "detail": "nick de TikTok no válido", "linked": False,
                             "username": str(raw_username or "")[:30],
                             "multiAccount": True, "version": VERSION})
        return
    if username == PROTECTED_USERNAME and not owner_key_valid(owner_key):
        await send_json(ws, {"type": "status", "state": "error",
                             "detail": "clave propietaria requerida o incorrecta",
                             "detailCode": "owner_key_required",
                             "linked": False, "username": username,
                             "hostUsername": username,
                             "multiAccount": True, "version": VERSION})
        log(f"[{username}] rechazado: clave propietaria ausente o incorrecta.")
        return
    async with sessions_lock:
        current = ws_session.get(ws)
        if current is not None and current.username == username:
            await send_status(current)
            return
        if current is not None:
            await detach(ws)
        token_hash = device_token_hash(device_token)
        session = sessions.get(username)
        if session is not None:
            same_install = bool(token_hash and session.device_token_hash
                                and hmac.compare_digest(
                                    token_hash, session.device_token_hash))
            # Transicion: una sesion vieja sin token del nick protegido
            # ya paso la clave propietaria arriba; esa misma clave prueba
            # que es Leoner y permite vincular/reclamar desde su POCO.
            legacy_owner = bool(token_hash and not session.device_token_hash
                                and username == PROTECTED_USERNAME)
            if same_install or legacy_owner:
                old_clients = [c for c in session.clients if c is not ws]
                session.device_token_hash = token_hash
                session.clients = {ws}
                for old in old_clients:
                    ws_session.pop(old, None)
                ws_session[ws] = session
                log(f"[{username}] sesion reclamada por la misma "
                    f"instalacion; socket anterior reemplazado, "
                    f"TikTok sigue conectado.")
                await send_json(ws, {**status_payload(session),
                                     "detailCode": "session_reclaimed",
                                     "reclaimed": True})
                for old in old_clients:
                    try:
                        asyncio.get_running_loop().create_task(
                            old.close(code=4001,
                                      message=b"session reclaimed"))
                    except Exception:
                        pass
                return
            # Duplicado de otra instalacion: nunca reemplaza.
            await send_json(ws, {"type": "status", "state": "error",
                                 "detail": "este nick ya está enlazado",
                                 "detailCode": "duplicate_active",
                                 "linked": False, "username": username,
                                 "hostUsername": username,
                                 "multiAccount": True, "version": VERSION,
                                 "deviceReclaim": True})
            log(f"[{username}] rechazado: duplicado de otra instalacion.")
            return
        if len(sessions) >= MAX_SESSIONS:
            await send_json(ws, {"type": "status", "state": "error",
                                 "detail": f"puente lleno ({MAX_SESSIONS} cuentas)",
                                 "linked": False, "username": username,
                                 "hostUsername": username,
                                 "multiAccount": True, "version": VERSION})
            log(f"[{username}] rechazado: capacidad {MAX_SESSIONS} alcanzada.")
            return
        session = Session(username, token_hash)
        session.clients = {ws}
        sessions[username] = session
        ws_session[ws] = session
        # Arranque escalonado: no firmar 5 salas en el mismo instante.
        delay = max(0, len(sessions) - 1) * 0.7
        session.task = asyncio.ensure_future(tiktok_loop(session, delay))
        log(f"[{username}] Enlazar MANUAL: sesión creada "
            f"({len(sessions)}/{MAX_SESSIONS}).")
        await send_status(session)


# --- Servidor HTTP + WS ---
def aggregate_state():
    if not sessions:
        return "idle"
    states = {s.state for s in sessions.values()}
    for candidate in ("live", "connecting", "waiting", "error"):
        if candidate in states:
            return candidate
    return "idle"


async def health(request):
    return web.json_response({
        "ok": True,
        "service": SERVICE,
        "version": VERSION,
        "multiAccount": True,
        "username": next(iter(sessions), DEFAULT_USERNAME),
        "defaultUsername": DEFAULT_USERNAME,
        "bridgeState": aggregate_state(),
        "linked": bool(sessions),
        "wsClients": len(ws_clients),
        "capacity": MAX_SESSIONS,
        "protectedUsername": PROTECTED_USERNAME,
        "ownerKeyConfigured": bool(OWNER_KEY_SHA256),
        "activeSessions": len(sessions),
        "sessions": [{"username": s.username, "state": s.state,
                      "detail": s.detail, "clients": len(s.clients),
                      "deviceBound": bool(s.device_token_hash),
                      "roomId": s.room_id, "totalLikeCount": s.likes_room_total,
                      "likesEvents": s.likes_events, "likesSent": s.likes_sent,
                      "pendingLikes": sum(v.get("count",0) for v in s.pending_likes.values()),
                      "giftEvents": s.gift_events, "commentEvents": s.comment_events,
                      "eventsSent": s.events_sent} for s in sessions.values()],
        "uptimeSec": int(time.time() - STARTED_AT),
    })


async def index(request):
    return web.Response(text="tiktok-live-bridge multicuenta: cada cliente enlaza "
                             "su propio nick de TikTok por wss://<este-host>/ .")


async def websocket_handler(request):
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)
    ws_clients.add(ws)
    log(f"Cliente WS conectado ({len(ws_clients)} en total). Esperando Enlazar manual.")
    await send_json(ws, {"type": "hello", "service": SERVICE, "version": VERSION,
                         "multiAccount": True, "username": DEFAULT_USERNAME,
                         "linked": False, "bridgeState": aggregate_state(),
                         "capacity": MAX_SESSIONS, "activeSessions": len(sessions)})
    try:
        async for msg in ws:
            if msg.type != web.WSMsgType.TEXT:
                continue
            try:
                data = json.loads(msg.data)
            except Exception:
                continue
            if data.get("type") == "link":
                await link_client(ws, data.get("username"), data.get("ownerKey"),
                                  data.get("deviceToken"))
            elif data.get("type") == "unlink":
                await detach(ws, notify=True)
            elif data.get("type") == "ping":
                session = ws_session.get(ws)
                if session is not None:
                    await send_status(session)
                else:
                    await send_json(ws, {"type": "pong", "version": VERSION,
                                         "multiAccount": True})
    finally:
        ws_clients.discard(ws)
        await detach(ws)
        log(f"Cliente WS desconectado ({len(ws_clients)} restantes, "
            f"{len(sessions)} sesiones).")
    return ws


async def root(request):
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return await websocket_handler(request)
    return await index(request)


async def main():
    global stop_requested
    log(f"Puente MULTICUENTA iniciado ({VERSION}, capacidad {MAX_SESSIONS}). "
        f"Nick por defecto @{DEFAULT_USERNAME}. Protegido @{PROTECTED_USERNAME} "
        f"(clave propietaria: {'sí' if OWNER_KEY_SHA256 else 'NO CONFIGURADA, fail-closed'}). Llave Euler: "
        f"{'sí' if SIGN_KEY else 'NO (sin firma, la conexión fallará)'}. "
        "Sin Enlazar manual no conecta a TikTok.")
    asyncio.ensure_future(flush_likes())
    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_get("/healthz", health)
    app.router.add_get("/", root)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT") or os.environ.get("BRIDGE_WS_PORT") or 8000)
    await web.TCPSite(runner, "0.0.0.0", port).start()
    log(f"Servidor WS listo en puerto {port} (health en /health).")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass
    await stop_event.wait()
    stop_requested = True
    for session in list(sessions.values()):
        await stop_session(session)
    await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
