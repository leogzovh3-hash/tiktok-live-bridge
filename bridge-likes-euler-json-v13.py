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
from urllib.parse import quote

from aiohttp import web

SERVICE = "tiktok-live-bridge"
VERSION = "multiaccount-v13-likes-euler-json"
FLUSH_MS = 2000
# room_info es HTTP directo a TikTok (no consume firma/cuota Euler).
# 2 s por sesion = 30/min; con el maximo de 5 sesiones, 150/min en
# agregado. El sondeo nunca se solapa y ante errores/429 retrocede.
try:
    ROOM_INFO_POLL_SEC = min(10.0, max(1.0, float(
        os.environ.get("ROOM_INFO_POLL_SEC") or 2)))
except (TypeError, ValueError):
    ROOM_INFO_POLL_SEC = 2.0
ROOM_INFO_MAX_BACKOFF_SEC = 60.0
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
                 "comment_events", "events_sent", "last_like_count",
                 "last_like_total_raw", "room_info_polls",
                 "room_info_errors", "last_room_info_at",
                 "last_room_info_error", "room_info_backoff_sec",
                 "room_info_like_source", "room_info_stats",
                 "msg_types", "room_user_total", "room_user_total_user",
                 "room_user_popularity", "room_user_events",
                 "last_ws_raw_id", "signed_polls", "signed_errors",
                 "signed_like_total", "signed_stats", "signed_error",
                 "signed_disabled", "signed_next_at", "social_events",
                 "euler_task", "euler_connected", "euler_reconnects",
                 "euler_likes_events", "euler_msg_types",
                 "euler_last_error", "euler_close_code",
                 "euler_binary_frames", "euler_disabled",
                 "euler_frames", "euler_text_frames",
                 "euler_decoded_messages", "euler_decode_errors",
                 "euler_last_frame_bytes", "euler_last_payload_type",
                 "euler_last_frame_hex", "euler_close_reason",
                 "euler_last_frame_at", "euler_worker_info",
                 "euler_room_info_seen",
                 "last_like_sig", "last_like_sig_at", "last_like_source")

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
        self.last_like_count = 0
        self.last_like_total_raw = 0
        self.room_info_polls = 0
        self.room_info_errors = 0
        self.last_room_info_at = 0
        self.last_room_info_error = ""
        self.room_info_backoff_sec = ROOM_INFO_POLL_SEC
        self.room_info_like_source = ""
        self.room_info_stats = {}
        # v8: que tipos de mensaje websocket llegan de verdad y el
        # ultimo RoomUserSeq, para distinguir "TikTok no manda
        # LikeMessage" de "llega pero con total en 0".
        self.msg_types = {}
        self.room_user_total = 0
        self.room_user_total_user = 0
        self.room_user_popularity = 0
        self.room_user_events = 0
        self.last_ws_raw_id = 0
        # v9: room/info FIRMADO via Euler. El room_info anonimo
        # devuelve stats en 0 para esta sala y el websocket no
        # manda WebcastLikeMessage (msgTypes v8: solo sistema).
        # Firmado puede poblar stats; consume cuota Euler, por
        # eso va cada 15 s, se apaga si es premium y no se usa
        # si LikeEvent ya llega por websocket.
        self.signed_polls = 0
        self.signed_errors = 0
        self.signed_like_total = 0
        self.signed_stats = {}
        self.signed_error = ""
        self.signed_disabled = False
        self.signed_next_at = 0
        self.social_events = 0
        # v10: WebSocket gestionado de Euler (Community incluye
        # websockets gratis) en paralelo SOLO para likes. La ruta
        # directa no recibe WebcastLikeMessage en salas pequenas
        # y room/info firmado falla SIGN_NOT_200 en este plan.
        self.euler_task = None
        self.euler_connected = False
        self.euler_reconnects = 0
        self.euler_likes_events = 0
        self.euler_msg_types = {}
        self.euler_last_error = ""
        self.euler_close_code = None
        self.euler_binary_frames = 0
        self.euler_disabled = False
        # v12: Euler manda frames BINARIOS protobuf (no JSON): el
        # v10/v11 intentaba json.loads sobre el binario y lo
        # descartaba en silencio, por eso eulerMsgTypes quedaba
        # vacio y ningun like entraba aunque Euler conectara.
        self.euler_frames = 0
        self.euler_text_frames = 0
        self.euler_decoded_messages = 0
        self.euler_decode_errors = 0
        self.euler_last_frame_bytes = 0
        self.euler_last_payload_type = ""
        self.euler_last_frame_hex = ""
        self.euler_close_reason = ""
        self.euler_last_frame_at = 0
        self.euler_worker_info = False
        self.euler_room_info_seen = False
        self.last_like_sig = ""
        self.last_like_sig_at = 0
        self.last_like_source = ""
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
        # v11: registro 1 a 1 desde el primer like; la ruleta
        # solo se activa al cruzar cada 100 (100/200/...).
        "likesRegistered": session.likes_room_total,
        "likesNextThreshold": (session.likes_room_total // 100 + 1) * 100,
        "likesToNext": (session.likes_room_total // 100 + 1) * 100
        - session.likes_room_total,
        "likesEvents": session.likes_events,
        "likesSent": session.likes_sent,
        "giftEvents": session.gift_events,
        "commentEvents": session.comment_events,
        "eventsSent": session.events_sent,
        "lastLikeCount": session.last_like_count,
        "lastLikeTotalRaw": session.last_like_total_raw,
        "roomInfoPolls": session.room_info_polls,
        "roomInfoErrors": session.room_info_errors,
        "roomInfoPollIntervalSec": ROOM_INFO_POLL_SEC,
        "roomInfoBackoffSec": session.room_info_backoff_sec,
        "lastRoomInfoError": session.last_room_info_error,
        "roomInfoLikeSource": session.room_info_like_source,
        "roomInfoStats": session.room_info_stats,
        "msgTypes": session.msg_types,
        "roomUserTotal": session.room_user_total,
        "roomUserTotalUser": session.room_user_total_user,
        "roomUserPopularity": session.room_user_popularity,
        "roomUserEvents": session.room_user_events,
        "signedPolls": session.signed_polls,
        "signedErrors": session.signed_errors,
        "signedLikeTotal": session.signed_like_total,
        "signedStats": session.signed_stats,
        "signedError": session.signed_error,
        "signedDisabled": session.signed_disabled,
        "socialEvents": session.social_events,
        "eulerConnected": session.euler_connected,
        "eulerReconnects": session.euler_reconnects,
        "eulerLikesEvents": session.euler_likes_events,
        "eulerMsgTypes": session.euler_msg_types,
        "eulerLastError": session.euler_last_error,
        "eulerCloseCode": session.euler_close_code,
        "eulerBinaryFrames": session.euler_binary_frames,
        "eulerDisabled": session.euler_disabled,
        "eulerFrames": session.euler_frames,
        "eulerTextFrames": session.euler_text_frames,
        "eulerDecodedMessages": session.euler_decoded_messages,
        "eulerDecodeErrors": session.euler_decode_errors,
        "eulerLastFrameBytes": session.euler_last_frame_bytes,
        "eulerLastPayloadType": session.euler_last_payload_type,
        "eulerLastFrameHex": session.euler_last_frame_hex,
        "eulerCloseReason": session.euler_close_reason,
        "eulerLastFrameAgeSec": int(time.time() - session.euler_last_frame_at)
        if session.euler_last_frame_at else None,
        "eulerWorkerInfo": session.euler_worker_info,
        "eulerRoomInfoSeen": session.euler_room_info_seen,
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


def _like_int(value):
    try:
        return max(0, int(str(value).replace(",", "").strip() or 0))
    except Exception:
        return 0


def extract_like_total(obj, session=None):
    """Total de likes de la sala desde room_info.

    TikTok llama "digg" a los likes en varias rutas: el contador
    vivo puede venir en stats.digg_count mientras stats.like_count
    queda en 0 (observado: 46 sondeos OK, +100 likes, total 0).
    Tambien se acepta data.like_count y envolturas room/live_room.
    Nunca se entra en owner/user/anchor: esos like_count son del
    perfil, no del live. Se toma el maximo de contadores DE SALA.
    """
    if isinstance(obj, str):
        try:
            obj = json.loads(obj)
        except Exception:
            return 0
    if not isinstance(obj, dict):
        return 0
    data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
    roots = [("data", data)]
    for key in ("room", "live_room", "liveRoom", "room_info", "roomInfo"):
        if isinstance(data.get(key), dict):
            roots.append((f"data.{key}", data[key]))
    keys = ("digg_count", "like_count", "total_like_count",
            "totalLikeCount", "diggCount", "likeCount")
    best, best_path, shape = 0, "", {}
    for path, root in roots:
        stats = root.get("stats") if isinstance(root.get("stats"), dict) else {}
        for holder_path, holder in ((f"{path}.stats", stats), (path, root)):
            for key in keys:
                if key in holder:
                    value = _like_int(holder.get(key))
                    shape[f"{holder_path}.{key}"] = value
                    if value > best:
                        best, best_path = value, f"{holder_path}.{key}"
        for key in ("user_count", "status"):
            if key in root:
                shape[f"{path}.{key}"] = _like_int(root.get(key))
        for key in ("total_user", "enter_count", "comment_count",
                    "share_count", "follow_count"):
            if key in stats:
                shape[f"{path}.stats.{key}"] = _like_int(stats.get(key))
    if session is not None:
        session.room_info_stats = shape
        session.room_info_like_source = best_path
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


async def emit_like_total(session, total, source):
    """Emite el total absoluto si avanzo; monotono, sin duplicar."""
    total = max(0, int(total or 0))
    if total <= session.likes_room_total:
        return False
    delta = total - session.likes_room_total
    session.likes_room_total = total
    session.last_like_at = time.time()
    if session.clients:
        await send_event(session, append_event(session, {
            "username": "likes", "eventType": "like",
            "count": min(delta, MAX_CHUNK),
            "totalLikeCount": total}))
        session.likes_sent += min(delta, MAX_CHUNK)
    log(f"[{session.username}] LIKES {source}: total={total} (+{delta})")
    return True


async def poll_signed_room_likes(session, client):
    """room/info firmado con Euler: tercera via de likes.

    v8 probo que TikTok no manda WebcastLikeMessage a esta
    conexion (msgTypes: RoomMessage/LiveIntro/GameServerFeature/
    RoomUserSeq, likesEvents=0 con 100 likes de espectador) y que
    el room_info anonimo trae stats en 0. La peticion firmada es
    la misma que usa el cliente web de TikTok; si TikTok puebla
    stats ahi, el total avanza y la APK gira. Cada firma consume
    cuota Euler (Community ~1500/dia): se firma como mucho cada
    15 s, solo si LikeEvent no llega, se desactiva ante
    premium/403 y se espacian los intentos si sigue en 0.
    """
    now = time.time()
    if (session.signed_disabled or session.likes_events > 0
            or now < session.signed_next_at):
        return
    try:
        from TikTokLive.client.web.web_settings import WebDefaults
        resp = await asyncio.wait_for(
            client.web.get(
                url=WebDefaults.tiktok_webcast_url + "/room/info/",
                extra_params={"room_id": str(session.room_id)},
                sign_url=True),
            timeout=10)
        if getattr(resp, "status_code", 0) != 200:
            raise RuntimeError(f"room/info firmado HTTP {resp.status_code}")
        data = resp.json().get("data", {})
        total = extract_like_total(data, session)
        session.signed_stats = dict(session.room_info_stats)
        session.signed_like_total = total
        session.signed_polls += 1
        session.signed_error = ""
        log(f"[{session.username}] room/info firmado: "
            f"likes={total} stats={session.signed_stats}")
        await emit_like_total(session, total, "room_info_firmado")
        # Si puebla, seguir cada 15 s; si sigue en 0 tras 3
        # intentos, espaciar a 60 s para no quemar cuota.
        delay = 15 if total > 0 or session.signed_polls <= 3 else 60
        session.signed_next_at = time.time() + delay
    except asyncio.CancelledError:
        raise
    except Exception as e:
        session.signed_errors += 1
        session.signed_error = f"{type(e).__name__}: {e}"[:200]
        text = session.signed_error.lower()
        if ("premium" in text or "403" in text
                or "permission" in text or "sign_not_200" in text
                or "unexpectedsignatureerror" in text):
            session.signed_disabled = True
            log(f"[{session.username}] room/info firmado no "
                f"permitido en este plan, desactivado: {e!r}")
        else:
            session.signed_next_at = time.time() + 60
            log(f"[{session.username}] room/info firmado error: {e!r}")


async def poll_room_likes(session, client):
    """Segunda via de likes, independiente de LikeEvent.

    TikTok agrupa/descarta actualizaciones de likes y en salas
    pequenas puede no emitirlas. room_info.stats.like_count es el
    contador oficial de la sala; sondearlo cada 2 s reconcilia el
    total aunque no llegue ningun LikeEvent. Es HTTP directo a
    TikTok: no consume firma/cuota Euler. Aun asi, no hay un limite
    publico garantizado de TikTok para esta ruta interna, por lo
    que el sondeo es secuencial (nunca se solapa), arranca con
    jitter para escalonar sesiones y retrocede exponencialmente
    ante errores/429 hasta 60 s; al primer exito vuelve a 2 s.
    La APK reconcilia por totalLikeCount monotono, sin duplicar.
    """
    loop = asyncio.get_running_loop()
    interval = ROOM_INFO_POLL_SEC
    consecutive_errors = 0
    # Escalona hasta 5 sesiones para no disparar todas a la vez.
    deadline = loop.time() + random.uniform(0, min(1.5, interval * 0.75))
    while (not stop_requested and not session.stopping
           and session.clients and session.client is client):
        await asyncio.sleep(max(0.0, deadline - loop.time()))
        if (stop_requested or session.stopping or not session.clients
                or session.client is not client):
            break
        if session.state != "live" or not session.room_id:
            deadline = loop.time() + interval
            continue
        started = loop.time()
        try:
            route = getattr(getattr(client, "web", None),
                            "fetch_room_info", None)
            if route is not None:
                info = await asyncio.wait_for(
                    route(room_id=session.room_id), timeout=6)
            elif hasattr(client, "retrieve_room_info"):
                info = await asyncio.wait_for(
                    client.retrieve_room_info(), timeout=6)
            else:
                raise RuntimeError("TikTokLive sin ruta fetch_room_info")
            session.room_info_polls += 1
            session.last_room_info_at = time.time()
            session.last_room_info_error = ""
            consecutive_errors = 0
            interval = ROOM_INFO_POLL_SEC
            session.room_info_backoff_sec = interval
            await emit_like_total(session, extract_like_total(info, session),
                                  "room_info")
            await poll_signed_room_likes(session, client)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            consecutive_errors += 1
            session.room_info_errors += 1
            session.last_room_info_error = f"{type(e).__name__}: {e}"[:160]
            text = f"{type(e).__name__} {e}".lower()
            rate_limited = ("429" in text or "rate limit" in text
                            or "rate_limit" in text or "too many" in text)
            floor = 10.0 if rate_limited else ROOM_INFO_POLL_SEC
            interval = min(ROOM_INFO_MAX_BACKOFF_SEC,
                           max(floor, ROOM_INFO_POLL_SEC
                               * (2 ** min(consecutive_errors, 5))))
            session.room_info_backoff_sec = interval
            if session.room_info_errors == 1 or session.room_info_errors % 20 == 0:
                log(f"[{session.username}] room_info likes error "
                    f"#{session.room_info_errors}: {e!r} "
                    f"(siguiente sondeo en {interval:g} s)")
        # Periodo inicio-a-inicio de 2 s en exito; si la peticion
        # tarda mas, espera 0,25 s tras terminar: jamas se solapa
        # ni recupera sondeos perdidos en rafaga.
        deadline = max(started + interval, loop.time() + 0.25)

async def on_like(session, event, source="directo"):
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
    v = viewer_of(getattr(event, "user", None))
    # v11: dedupe ANTES de acumular. Directo y Euler pueden traer
    # el mismo lote; si se sumaba primero y se deduplicaba despues,
    # el duplicado ya habia inflado el registro 1 a 1.
    if _like_duplicate(session, v["username"], n, room_total, source):
        return
    # Registro desde el primer like: cada lote suma su count al
    # acumulado (1, 2, 3...); el giro recien ocurre al cruzar 100.
    if room_total > session.likes_room_total:
        session.likes_room_total = room_total
    else:
        # v8: TikTok puede mandar LikeMessage con total=0 o un total
        # viejo de otro shard; antes el total quedaba clavado y la
        # APK, que reconcilia por totalLikeCount monotono, nunca
        # giraba aunque llegaran likes. Se acumula el delta count.
        session.likes_room_total += n
    cur = session.pending_likes.get(v["username"]) or {
        "count": 0, "avatarUrl": v["avatarUrl"], "nickname": v["nickname"]}
    session.likes_events += 1
    session.last_like_count = n
    session.last_like_total_raw = room_total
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


def _like_duplicate(session, username, count, total, source="directo"):
    """Directo y Euler pueden entregar el mismo lote: dedupe 3 s.

    v11: solo es duplicado si la firma identica vino de la OTRA
    ruta. Dos lotes iguales seguidos de la misma ruta son likes
    nuevos del espectador tocando rapido (p.ej. count=15 y otro
    count=15): descartarlos rompia el registro 1 a 1.
    """
    if total <= 0 and count <= 1:
        return False
    sig = f"{username}|{count}|{total}"
    now = time.time()
    if (sig == session.last_like_sig
            and source != session.last_like_source
            and now - session.last_like_sig_at < 3):
        return True
    session.last_like_sig = sig
    session.last_like_sig_at = now
    session.last_like_source = source
    return False


def _euler_like_payloads(obj, out, depth=0):
    if depth > 8:
        return
    if isinstance(obj, list):
        for item in obj:
            _euler_like_payloads(item, out, depth + 1)
        return
    if not isinstance(obj, dict):
        return
    kind = str(obj.get("type") or obj.get("method")
               or obj.get("event") or obj.get("name") or "")
    if kind in ("WebcastLikeMessage", "like", "Like", "LIKE"):
        payload = obj.get("data") or obj.get("payload") \
            or obj.get("message") or obj
        if isinstance(payload, dict):
            out.append(payload)
        return
    for value in obj.values():
        if isinstance(value, (dict, list)):
            _euler_like_payloads(value, out, depth + 1)


def _euler_msg_kinds(obj, session, depth=0):
    if depth > 4:
        return
    if isinstance(obj, list):
        for item in obj:
            _euler_msg_kinds(item, session, depth + 1)
        return
    if not isinstance(obj, dict):
        return
    kind = str(obj.get("type") or obj.get("method")
               or obj.get("event") or "")
    if kind:
        session.euler_msg_types[kind] = \
            session.euler_msg_types.get(kind, 0) + 1
        return
    for value in obj.values():
        if isinstance(value, (dict, list)):
            _euler_msg_kinds(value, session, depth + 1)


async def handle_euler_payload(session, obj):
    _euler_msg_kinds(obj, session)
    if isinstance(obj, dict):
        kind0 = str(obj.get("type") or obj.get("method")
                    or obj.get("event") or "")
        if kind0 == "workerInfo" or "workerInfo" in obj:
            session.euler_worker_info = True
        if kind0 == "roomInfo" or "roomInfo" in obj:
            session.euler_room_info_seen = True
    payloads = []
    _euler_like_payloads(obj, payloads)
    # roomInfo inicial puede traer el total de sala. Solo si no
    # hay payloads de like: si no, el totalLikeCount del propio
    # like se emitia como roominfo y luego el like lo sumaba
    # otra vez (doble conteo 100 -> 160 en harness v13).
    if not payloads:
        total_room = extract_like_total(obj)
        if total_room:
            await emit_like_total(session, total_room,
                                  "euler_roominfo")
    for payload in payloads:
        count = _like_int(payload.get("count")
                          or payload.get("likeCount")
                          or payload.get("like_count") or 1) or 1
        total = _like_int(payload.get("total")
                          or payload.get("totalLikeCount")
                          or payload.get("total_like_count") or 0)
        user = payload.get("user") if isinstance(
            payload.get("user"), dict) else {}
        username = sanitize_username(
            user.get("uniqueId") or user.get("displayId")
            or user.get("unique_id") or "likes")
        if _like_duplicate(session, username, count, total, "euler"):
            continue
        session.euler_likes_events += 1
        session.likes_events += 1
        session.last_like_count = count
        session.last_like_total_raw = total
        session.last_like_at = time.time()
        if total > session.likes_room_total:
            session.likes_room_total = total
        else:
            session.likes_room_total += count
        if session.clients:
            await send_event(session, append_event(session, {
                "username": username,
                "nickname": str(user.get("nickname") or "")[:40] or None,
                "eventType": "like", "count": min(count, MAX_CHUNK),
                "totalLikeCount": session.likes_room_total}))
            session.likes_sent += min(count, MAX_CHUNK)
        log(f"[{session.username}] LIKE euler @{username} "
            f"count={count} total={session.likes_room_total}")


def _decode_euler_binary(session, data):
    """Decodifica un frame binario Euler -> [(method, payload)].

    Euler manda protobuf binario (docs: "Messages are sent as
    binary protobuf-encoded data"), no JSON. Con
    features.rawMessages=true el frame es el mismo
    WebcastPushFrame de TikTok: payload_type=msg y payload =
    ProtoMessageFetchResult (a veces gzip). Se decodifica con
    las clases proto de TikTokLive, ya dependencia en Render.
    Tambien se acepta un ProtoMessageFetchResult suelto.
    """
    from TikTokLive.client.ws.ws_utils import (
        extract_webcast_push_frame, extract_webcast_response_message)
    from TikTokLive.proto import ProtoMessageFetchResult
    try:
        frame = extract_webcast_push_frame(data)
    except Exception:
        frame = None
    if frame is not None and getattr(frame, "payload", None):
        ptype = str(getattr(frame, "payload_type", "") or "")
        session.euler_last_payload_type = ptype[:40]
        if ptype in ("msg", ""):
            result = extract_webcast_response_message(frame)
            msgs = [(str(m.method or ""), bytes(m.payload or b""))
                    for m in (result.messages or []) if m.method]
            if msgs:
                return msgs
        elif ptype in ("hb", "ack", "im_enter_room_resp"):
            return []
    result = ProtoMessageFetchResult().parse(data)
    msgs = [(str(m.method or ""), bytes(m.payload or b""))
            for m in (result.messages or [])
            if m.method and "Message" in str(m.method)]
    if msgs:
        session.euler_last_payload_type = "fetch_result"
        return msgs
    raise ValueError("frame binario Euler no reconocido")


async def handle_euler_binary(session, data):
    """Frame binario Euler: JSON disfrazado o protobuf crudo."""
    session.euler_binary_frames += 1
    session.euler_last_frame_bytes = len(data or b"")
    session.euler_last_frame_hex = (data or b"")[:24].hex()
    try:
        obj = json.loads(data.decode("utf-8"))
    except Exception:
        obj = None
    if obj is not None:
        await handle_euler_payload(session, obj)
        return
    try:
        messages = _decode_euler_binary(session, data)
    except Exception as e:
        session.euler_decode_errors += 1
        session.euler_last_error = \
            f"decode: {type(e).__name__}"[:160]
        return
    from TikTokLive.proto import (WebcastLikeMessage,
                                  WebcastSocialMessage)
    for method, payload in messages:
        session.euler_decoded_messages += 1
        session.euler_msg_types[method] = \
            session.euler_msg_types.get(method, 0) + 1
        try:
            if method == "WebcastLikeMessage":
                like = WebcastLikeMessage().parse(payload)
                session.euler_likes_events += 1
                await on_like(session, like, source="euler")
            elif method == "WebcastSocialMessage":
                social = WebcastSocialMessage().parse(payload)
                await on_social(session, social)
        except Exception as e:
            session.euler_decode_errors += 1
            session.euler_last_error = \
                f"{method}: {type(e).__name__}"[:160]


async def euler_ws_loop(session):
    """WebSocket gestionado Euler en paralelo, solo likes.

    Community incluye websockets gratis; su worker entra con
    presencia sintetica y otra IP/region, justo lo que la
    conexion directa anonima no logra en salas pequenas
    (msgTypes sin WebcastLikeMessage, stats en 0). Regalos y
    comentarios siguen por la ruta directa: de Euler solo se
    cuentan likes, sin duplicar regalos. La llave va solo en
    la URL saliente a Euler, nunca a clientes ni logs.
    """
    if not SIGN_KEY:
        session.euler_disabled = True
        session.euler_last_error = "sin llave Euler"
        return
    from aiohttp import ClientSession, ClientTimeout, WSMsgType
    backoff = 5
    while (not stop_requested and not session.stopping
           and session.clients and not session.euler_disabled):
        if session.state != "live":
            await asyncio.sleep(2)
            continue
        # v13: rawMessages=false (default Euler = JSON parseado)
        # + bundleEvents=true. v12 raw protobuf no trajo likes:
        # o el frame no era PushFrame o TikTok no difundio a esa
        # conexion. JSON elimina la decodificacion de la ecuacion;
        # el fallback binario sigue activo por si Euler manda
        # protobuf igual.
        url = ("wss://ws.eulerstream.com?uniqueId="
               + quote(session.username)
               + "&apiKey=" + quote(SIGN_KEY)
               + "&features.rawMessages=false"
               + "&features.bundleEvents=true"
               + "&features.syntheticPresence=true")
        try:
            timeout = ClientTimeout(total=None, connect=15,
                                    sock_read=None)
            async with ClientSession(timeout=timeout) as http:
                async with http.ws_connect(url, heartbeat=30) as ws:
                    session.euler_connected = True
                    session.euler_reconnects += 1
                    session.euler_last_error = ""
                    backoff = 5
                    log(f"[{session.username}] Euler WS conectado "
                        f"(likes en paralelo).")
                    async for msg in ws:
                        if session.stopping or not session.clients:
                            break
                        session.euler_frames += 1
                        session.euler_last_frame_at = time.time()
                        if msg.type == WSMsgType.TEXT:
                            session.euler_text_frames += 1
                            session.euler_last_frame_bytes = \
                                len(msg.data or "")
                            session.euler_last_frame_hex = \
                                (msg.data or "")[:48].encode(
                                    "utf-8", "replace").hex()
                            try:
                                await handle_euler_payload(
                                    session, json.loads(msg.data))
                            except Exception as e:
                                session.euler_last_error = \
                                    f"parse: {type(e).__name__}"[:160]
                        elif msg.type == WSMsgType.BINARY:
                            await handle_euler_binary(
                                session, msg.data)
                    session.euler_close_code = ws.close_code
                    session.euler_close_reason = str(
                        getattr(ws, "close_reason", "") or "")[:160]
        except asyncio.CancelledError:
            raise
        except Exception as e:
            session.euler_last_error = \
                f"{type(e).__name__}: {e}"[:200]
            log(f"[{session.username}] Euler WS error: {e!r}")
        finally:
            session.euler_connected = False
        code = session.euler_close_code
        if code in (4401, 4403):
            session.euler_disabled = True
            log(f"[{session.username}] Euler WS sin permiso "
                f"(cierre {code}), desactivado.")
            break
        wait = 30 if code == 4404 else 60 if code == 4429 else backoff
        backoff = min(60, backoff * 2)
        await asyncio.sleep(wait)


async def on_social(session, event):
    """WebcastSocialMessage: en algunas salas el like llega aqui.

    TikTokLiveJava trata el SocialMessage con display
    pm_mt_msg_viewer como like (1 por mensaje). Se cuenta igual
    que un LikeEvent con count=1 para no perder esa ruta.
    """
    session.social_events += 1
    try:
        from TikTokLive.proto.proto_utils import common_display_type
        display = common_display_type(getattr(event, "common", None)) or ""
    except Exception:
        display = ""
    if "pm_mt_msg_viewer" not in display:
        return
    session.likes_events += 1
    session.last_like_count = 1
    session.last_like_at = time.time()
    session.likes_room_total += 1
    v = viewer_of(getattr(event, "user", None))
    if session.clients:
        await send_event(session, append_event(session, {
            "username": v["username"], "nickname": v["nickname"],
            "avatarUrl": v["avatarUrl"], "eventType": "like",
            "count": 1, "totalLikeCount": session.likes_room_total}))
        session.likes_sent += 1
    log(f"[{session.username}] LIKE social @{v['username']} "
        f"total={session.likes_room_total}")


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
    try:
        from TikTokLive.events import (RoomUserSeqEvent, SocialEvent,
                                       WebsocketResponseEvent)
    except Exception:
        RoomUserSeqEvent = SocialEvent = WebsocketResponseEvent = None
    if start_delay:
        await asyncio.sleep(start_delay)
    attempts = 0
    while not stop_requested and not session.stopping and session.clients:
        attempts += 1
        try:
            client = TikTokLiveClient(unique_id=session.username, ws_proxy=ws_proxy())
            session.client = client
            poll_task = None

            @client.on(ConnectEvent)
            async def _on_connect(event):
                nonlocal attempts, poll_task
                attempts = 0
                session.room_id = getattr(event, "room_id", None)
                # Semilla: likes ya acumulados antes de enlazar, desde
                # room_info si TikTok lo trae (like_count/total_like_count).
                seed = extract_like_total(getattr(client, "room_info", None), session)
                if seed > session.likes_room_total:
                    session.likes_room_total = seed
                log(f"[{session.username}] ¡Conectado al LIVE! Room ID: {session.room_id} likes_sala={session.likes_room_total}")
                set_state(session, "live", f"roomId {session.room_id}")
                if session.likes_room_total and session.clients:
                    await send_event(session, append_event(session, {
                        "username": "likes", "eventType": "like", "count": 1,
                        "totalLikeCount": session.likes_room_total}))
                    session.likes_sent += 1
                if poll_task is None or poll_task.done():
                    poll_task = asyncio.ensure_future(
                        poll_room_likes(session, client))

            @client.on(DisconnectEvent)
            async def _on_disconnect(event):
                log(f"[{session.username}] Desconectado del LIVE.")

            @client.on(LikeEvent)
            async def _on_like(event):
                await on_like(session, event)

            if WebsocketResponseEvent is not None:
                @client.on(WebsocketResponseEvent)
                async def _on_ws_response(event):
                    # Solo conteo por metodo (sin payload): el health
                    # dice si TikTok manda WebcastLikeMessage o no.
                    # El evento se emite por mensaje pero raw trae el
                    # lote entero: se cuenta una vez por lote.
                    raw = getattr(event, "raw", None)
                    if raw is None or id(raw) == session.last_ws_raw_id:
                        return
                    session.last_ws_raw_id = id(raw)
                    for msg in getattr(raw, "messages", None) or []:
                        name = str(getattr(msg, "method", "")
                                   or type(msg).__name__)
                        session.msg_types[name] = \
                            session.msg_types.get(name, 0) + 1

            if RoomUserSeqEvent is not None:
                @client.on(RoomUserSeqEvent)
                async def _on_room_user(event):
                    session.room_user_events += 1
                    session.room_user_total = int(
                        getattr(event, "total", 0) or 0)
                    session.room_user_total_user = int(
                        getattr(event, "total_user", 0) or 0)
                    session.room_user_popularity = int(
                        getattr(event, "popularity", 0) or 0)

            if SocialEvent is not None:
                @client.on(SocialEvent)
                async def _on_social(event):
                    await on_social(session, event)

            @client.on(GiftEvent)
            async def _on_gift(event):
                await on_gift(session, event)

            @client.on(CommentEvent)
            async def _on_comment(event):
                await on_comment(session, event)

            set_state(session, "connecting", "conectando a TikTok...")
            await client.connect(fetch_room_info=True)
            if poll_task is not None and not poll_task.done():
                poll_task.cancel()
            session.client = None
            if stop_requested or session.stopping or not session.clients:
                break
            set_state(session, "error", "conexión a TikTok caída, reintentando")
            await asyncio.sleep(min(5 * max(1, attempts), 30) + random.uniform(0, 3))
        except asyncio.CancelledError:
            if 'poll_task' in locals() and poll_task is not None \
                    and not poll_task.done():
                poll_task.cancel()
            break
        except Exception as err:
            if 'poll_task' in locals() and poll_task is not None \
                    and not poll_task.done():
                poll_task.cancel()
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
    euler_task = session.euler_task
    session.euler_task = None
    if euler_task is not None and not euler_task.done():
        euler_task.cancel()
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
        session.euler_task = asyncio.ensure_future(euler_ws_loop(session))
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
                      "eventsSent": s.events_sent,
                      "lastLikeCount": s.last_like_count,
                      "lastLikeTotalRaw": s.last_like_total_raw,
                      "lastLikeAgeSec": int(time.time() - s.last_like_at)
                      if s.last_like_at else None,
                      "roomInfoPolls": s.room_info_polls,
                      "roomInfoErrors": s.room_info_errors,
                      "lastRoomInfoAgeSec": int(time.time() - s.last_room_info_at)
                      if s.last_room_info_at else None,
                      "lastRoomInfoError": s.last_room_info_error,
                      "roomInfoLikeSource": s.room_info_like_source,
                      "roomInfoStats": s.room_info_stats,
                      "msgTypes": s.msg_types,
                      "roomUserTotal": s.room_user_total,
                      "roomUserTotalUser": s.room_user_total_user,
                      "roomUserPopularity": s.room_user_popularity,
                      "roomUserEvents": s.room_user_events,
                      "signedPolls": s.signed_polls,
                      "signedErrors": s.signed_errors,
                      "signedLikeTotal": s.signed_like_total,
                      "signedStats": s.signed_stats,
                      "signedError": s.signed_error,
                      "signedDisabled": s.signed_disabled,
                      "socialEvents": s.social_events,
                      "eulerConnected": s.euler_connected,
                      "eulerReconnects": s.euler_reconnects,
                      "eulerLikesEvents": s.euler_likes_events,
                      "eulerMsgTypes": s.euler_msg_types,
                      "eulerLastError": s.euler_last_error,
                      "eulerCloseCode": s.euler_close_code,
                      "eulerBinaryFrames": s.euler_binary_frames,
                      "eulerDisabled": s.euler_disabled,
                      "eulerFrames": s.euler_frames,
                      "eulerTextFrames": s.euler_text_frames,
                      "eulerDecodedMessages": s.euler_decoded_messages,
                      "eulerDecodeErrors": s.euler_decode_errors,
                      "eulerLastFrameBytes": s.euler_last_frame_bytes,
                      "eulerLastPayloadType": s.euler_last_payload_type}
                     for s in sessions.values()],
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
