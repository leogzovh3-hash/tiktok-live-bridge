// bridge.js — Puente GRATUITO TikTok Live -> juego de avatares.
// Escucha el LIVE de Leo.ovh con la librería no oficial y gratuita
// tiktok-live-connector (MIT) y guarda cada like y cada regalo en
// events.jsonl para que el juego los procese con su acción.
//
// REGLAS NUEVAS (3 dic 2026, Leo.ovh):
// - Ya NO hay criaturas Pokémon: en la arena lucha el icono de perfil
//   (avatar) de cada espectador que da like o regala.
// - Solo LIKES y REGALOS. Los comentarios del chat (CHAT) se IGNORAN por
//   completo: no hay listener de chat y nada de comentarios va a la cola.
// - Cada like = 1 de daño y 2 de vida para el avatar de quien dio el like.
// - Cada ROSA regalada = 25 de ataque y 50 de vida (giftId 5655, "Rose").
// - Solo se usan daño y vida. No se muestran números: la vida se refleja
//   en el TAMAÑO del avatar (más vida = avatar más grande). Eso lo dibuja
//   el juego; aquí solo se guardan damage y life en cada evento.
// - Cada evento lleva avatarUrl (foto de perfil del espectador). Si no hay
//   foto, avatarUrl es null y el juego muestra la inicial del usuario.
//
// TIEMPO REAL POR WEBSOCKET (3 dic 2026, Leo.ovh): el puente es un
// servidor WebSocket + HTTP. Cuando PORT (o BRIDGE_WS_PORT) está definido,
// levanta el servidor en ese puerto:
//   GET /health -> estado JSON (health check del hosting y keep-alive)
//   WS wss://<host>/ -> el juego se conecta SOLO cuando Leoner toca Enlazar
//   (después de iniciar su live) y manda {"type":"link"}; el puente conecta
//   entonces a TikTok y empuja cada like/regalo al instante como
//   {"type":"event", ...evento}. Al tocar Desconectar el juego manda
//   {"type":"unlink"} (o cierra el WS) y el puente se desconecta de TikTok.
//   El puente NUNCA se conecta solo: sin "link" no escucha nada.
//   La cola events.jsonl queda SOLO como registro local de auditoría; la
//   entrega en vivo ya NO depende de ella ni del cron de 1 minuto
//   (tiktok-live-drain quedó DESACTIVADO como respaldo).
// Cuando Leo.ovh NO está en vivo, el puente (ya enlazado) NO sale: queda
// esperando en estado "waiting" y reintenta conectar cada 90 segundos.
// Apagado = no se conecta ni escucha nada. El estado queda en status.json.
//
// Uso:
//   TIKTOK_USERNAME=Leo.ovh node bridge.js
//   node bridge.js --username=Leo.ovh
//   node bridge.js            (usa config.json -> tiktokUsername)
//
// Sin contraseña ni API key de pago. La librería usa por defecto el servicio
// gratuito de firma de Euler Stream; si TikTok cambia algo, la librería puede
// dejar de funcionar hasta que se actualice (ver README.md).
//
// NOTA DE COMPATIBILIDAD (importante): tiktok-live-connector 2.5.0 con
// TikTokLiveConnection emite los mensajes del Live en crudo (proto), SIN
// aplanar el usuario. Por eso aquí se extrae todo del proto:
//   - usuario: data.user.displayId (el @uniqueId), no data.user.uniqueId
//   - apodo: data.user.nickname
//   - foto: data.user.avatarLarge/avatarMedium/avatarThumb (ImageModel con
//     urlList: string[]); se prefiere 100x100 .webp, luego .jpeg, luego la
//     primera sin "shrink". La forma plana legacy (profilePictureUrl) se
//     acepta como respaldo por si la librería cambia el formato.
//   - likes: data.count (no data.likeCount)
//   - regalos: data.giftId, data.repeatCount, data.repeatEnd,
//     data.gift.name / data.gift.diamondCount (o extendedGiftInfo con
//     enableExtendedGiftInfo: true).
const fs = require('fs');
const path = require('path');
const http = require('http');
const { TikTokLiveConnection, WebcastEvent, ControlEvent } = require('tiktok-live-connector');
const { appendEvent, giftCombatValues } = require('./queue');

// --- Servidor WebSocket en tiempo real (3 dic 2026) ---
// Puerto: PORT (lo fijan Render/Fly) o BRIDGE_WS_PORT. Si es 0, no se
// levanta servidor WS (modo solo-cola, respaldo local).
const WS_PORT = Number(process.env.PORT || process.env.BRIDGE_WS_PORT || 0);
const wsClients = new Set();
let linkedWsClients = 0;
let lastBridgeState = { state: 'idle', detail: '' };

// Empuja un evento al instante a todos los clientes WS conectados
// (el juego, cuando Leoner tocó Enlazar). Sin cola ni espera.
function broadcastEvent(entry) {
  if (!wsClients.size) return;
  const msg = JSON.stringify({ type: 'event', ...entry });
  for (const ws of [...wsClients]) {
    try {
      if (ws.readyState === 1) ws.send(msg);
    } catch (e) {
      log(`No se pudo enviar evento por WS: ${e.message}`);
    }
  }
}

function broadcastStatus() {
  if (!wsClients.size) return;
  const msg = JSON.stringify({
    type: 'status',
    state: lastBridgeState.state,
    detail: lastBridgeState.detail,
    linked: linkedWsClients > 0,
    username: currentUsername || 'leo.ovh',
  });
  for (const ws of [...wsClients]) {
    try {
      if (ws.readyState === 1) ws.send(msg);
    } catch {}
  }
}

const DIR = __dirname;
const LOG_FILE = path.join(DIR, 'bridge.log');
const CONFIG_FILE = path.join(DIR, 'config.json');
const CONTROL_FILE = path.join(DIR, 'control.json');
const STATUS_FILE = path.join(DIR, 'status.json');

function log(msg) {
  const line = `[${new Date().toISOString()}] ${msg}`;
  console.log(line);
  try {
    fs.appendFileSync(LOG_FILE, line + '\n');
  } catch {}
}

function writeStatus(state, detail) {
  lastBridgeState = { state, detail };
  try {
    fs.writeFileSync(
      STATUS_FILE,
      JSON.stringify({ state, detail, username: currentUsername, updatedAt: new Date().toISOString() }, null, 2) + '\n'
    );
  } catch {}
  broadcastStatus();
}

function getUsername() {
  if (process.env.TIKTOK_USERNAME) return clean(process.env.TIKTOK_USERNAME);
  const arg = process.argv.find((a) => a.startsWith('--username='));
  if (arg) return clean(arg.split('=')[1]);
  if (fs.existsSync(CONFIG_FILE)) {
    try {
      const cfg = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
      if (cfg.tiktokUsername) return clean(cfg.tiktokUsername);
    } catch (e) {
      log(`No se pudo leer config.json: ${e.message}`);
    }
  }
  return '';
}

function clean(u) {
  return String(u || '').trim().replace(/^@/, '');
}

function sanitizeUsername(u) {
  return String(u || 'anon').replace(/[^A-Za-z0-9._-]/g, '').slice(0, 30) || 'anon';
}

// --- Extracción del espectador (proto crudo + respaldo legacy) ---
function extractUsername(user, data) {
  const raw =
    data?.uniqueId || // forma plana legacy
    user?.displayId || // proto crudo: displayId es el @uniqueId
    user?.uniqueId ||
    data?.user?.uniqueId ||
    'anon';
  return sanitizeUsername(raw);
}

function extractNickname(user, data) {
  const raw = data?.nickname || user?.nickname || '';
  return String(raw).slice(0, 40) || null;
}

function pickAvatarUrl(list) {
  if (!Array.isArray(list) || !list.length) return null;
  const strings = list.filter((u) => typeof u === 'string' && u.length > 0);
  return (
    strings.find((u) => u.includes('100x100') && u.includes('.webp')) ||
    strings.find((u) => u.includes('100x100') && u.includes('.jpeg')) ||
    strings.find((u) => !u.includes('shrink')) ||
    strings[0] ||
    null
  );
}

// Foto de perfil del espectador. Orden: forma plana legacy, luego proto
// crudo avatarLarge > avatarMedium > avatarThumb. null = sin foto (el
// juego muestra la inicial del usuario).
function extractAvatarUrl(user, data) {
  const candidates = [];
  if (typeof data?.profilePictureUrl === 'string') candidates.push(data.profilePictureUrl);
  if (typeof user?.profilePictureUrl === 'string') candidates.push(user.profilePictureUrl);
  if (typeof user?.userDetails?.profilePictureUrls === 'string')
    candidates.push(user.userDetails.profilePictureUrls);
  for (const key of ['avatarLarge', 'avatarMedium', 'avatarThumb', 'avatar']) {
    const model = user?.[key];
    const url = model && Array.isArray(model.urlList) ? pickAvatarUrl(model.urlList) : null;
    if (url) candidates.push(url);
  }
  if (typeof user?.avatar === 'string') candidates.push(user.avatar);
  for (const url of candidates) {
    if (typeof url === 'string' && /^https?:\/\//.test(url.trim())) return url.trim().slice(0, 500);
  }
  return null;
}

function extractViewer(data) {
  const user = data?.user || null;
  return {
    username: extractUsername(user, data),
    nickname: extractNickname(user, data),
    avatarUrl: extractAvatarUrl(user, data),
  };
}

// Parte un total en trozos de máximo 20 (lo máximo que acepta el juego
// por llamada). Ej: 25 -> [20, 5]; 40 -> [20, 20].
function chunkCount(total, max = 20) {
  const chunks = [];
  let remaining = Math.max(1, Math.floor(Number(total) || 1));
  while (remaining > 0) {
    const chunk = Math.min(max, remaining);
    chunks.push(chunk);
    remaining -= chunk;
  }
  return chunks;
}

function readControl() {
  try {
    return JSON.parse(fs.readFileSync(CONTROL_FILE, 'utf8'));
  } catch {
    return { enabled: false, tiktokUsername: '' };
  }
}

// Escribe control.json (lo usa el enlace manual por WS; bridge-control.js
// hace lo mismo desde la terminal). El puente lo revisa cada 3 segundos.
function writeControlFile(enabled) {
  try {
    const current = readControl();
    const next = {
      ...current,
      enabled: !!enabled,
      tiktokUsername: current.tiktokUsername || 'leo.ovh',
      updatedAt: new Date().toISOString(),
      updatedBy: 'bridge-ws',
    };
    fs.writeFileSync(CONTROL_FILE, JSON.stringify(next, null, 2) + '\n');
    return next;
  } catch (e) {
    log(`No se pudo escribir control.json: ${e.message}`);
    return null;
  }
}

let currentUsername = '';

// --- Acumulador de likes: TikTok manda los likes en ráfagas. ---
// Se juntan 2 segundos por usuario y se parten en trozos de max 20.
// Cada like = 1 daño + 2 vida (lo calcula queue.js al guardar el evento).
const pendingLikes = new Map(); // username -> { count, avatarUrl, nickname }
const FLUSH_MS = 2000;

function flushLikes() {
  for (const [user, info] of pendingLikes) {
    for (const chunk of chunkCount(info.count)) {
      const entry = appendEvent({
        username: sanitizeUsername(user),
        nickname: info.nickname || undefined,
        avatarUrl: info.avatarUrl || null,
        eventType: 'like',
        count: chunk,
      });
      broadcastEvent(entry); // tiempo real: al juego en cuanto llega
      log(`LIKE en vivo: @${user} x${chunk} (1 daño + 2 vida por like)`);
    }
  }
  pendingLikes.clear();
}

async function main() {
  currentUsername = getUsername();
  if (!currentUsername) {
    console.error(
      'ERROR: falta el usuario de TikTok.\n' +
        'Usa: TIKTOK_USERNAME=leo.ovh node bridge.js\n' +
        '  o: node bridge.js --username=leo.ovh\n' +
        '  o: pon {"tiktokUsername": "leo.ovh"} en config.json'
    );
    process.exit(2);
  }

  // El control del botón discreto manda sobre el usuario configurado.
  const control0 = readControl();
  if (control0.tiktokUsername) currentUsername = clean(control0.tiktokUsername);

  log(`Puente iniciado (tiempo real por WS). Usuario: @${currentUsername}. Likes + regalos, sin comentarios. Sin Enlazar manual no conecta a TikTok. Si no hay live, quedo esperando y reintento cada 90 s.`);
  writeStatus('idle', 'esperando Enlazar manual desde el juego');

  let connection = null;
  let connected = false;
  let connecting = false;
  let reconnectAttempts = 0;
  let reconnectTimer = null;
  let offlineRetryTimer = null;
  let stopped = false;
  let lastEnabled = null;

  // Reintento cuando Leo.ovh no está en vivo: queda vivo esperando el live
  // y vuelve a intentar cada 90 s mientras control siga enabled. Nunca sale
  // del proceso por "offline": el live puede empezar en cualquier momento.
  function scheduleOfflineRetry() {
    if (stopped || offlineRetryTimer) return;
    if (!readControl().enabled) return;
    log('leo.ovh no está en vivo ahora. Quedo esperando y reintento en 90 s.');
    writeStatus('waiting', 'esperando que leo.ovh empiece su live (reintento en 90 s)');
    offlineRetryTimer = setTimeout(() => {
      offlineRetryTimer = null;
      reconnectAttempts = 0;
      connection = null;
      connect();
    }, 90000);
    // Sin unref: este temporizador mantiene vivo el proceso mientras espera.
  }

  setInterval(flushLikes, FLUSH_MS).unref();

  function buildConnection() {
    // tiktok-live-connector 2.5.0 exige el 2º argumento `options`: sin él,
    // el constructor lee `options.processInitialData` de `undefined` y
    // lanza TypeError (eso tumbó el puente el 2026-12-03T18:20:17Z).
    // enableExtendedGiftInfo: true para que los regalos traigan nombre y
    // diamantes (extendedGiftInfo) y se pueda detectar la Rosa.
    const conn = new TikTokLiveConnection(currentUsername, {
      // Llave gratis de Euler Stream (plan Community): sin ella el
      // servicio de firma rechaza la conexión ("requires a Business plan"
      // / 401 anónimo). Se lee de la variable de entorno EULER_API_KEY.
      signApiKey: process.env.EULER_API_KEY || undefined,
      processInitialData: true,
      fetchRoomInfoOnConnect: true,
      enableExtendedGiftInfo: true,
    });

    // SIN listener de CHAT: los comentarios se ignoran por completo
    // (regla nueva del 3 dic 2026). No hay WebcastEvent.CHAT aquí a propósito.

    conn.on(WebcastEvent.LIKE, (data) => {
      const viewer = extractViewer(data);
      // Proto crudo: data.count. Respaldo legacy: data.likeCount.
      const n = Number(data?.count) || Number(data?.likeCount) || 1;
      const prev = pendingLikes.get(viewer.username) || { count: 0, avatarUrl: null, nickname: null };
      prev.count += n;
      if (viewer.avatarUrl) prev.avatarUrl = viewer.avatarUrl;
      if (viewer.nickname) prev.nickname = viewer.nickname;
      pendingLikes.set(viewer.username, prev);
      writeStatus('live', 'escuchando el Live');
    });

    conn.on(WebcastEvent.GIFT, (data) => {
      const viewer = extractViewer(data);
      // TikTok manda un mensaje por cada envío de la racha y uno final con
      // repeatEnd=true. Solo se guarda el final, con el total de la racha,
      // para no contar la misma rosa varias veces.
      const repeatEnd = data?.repeatEnd === true || data?.repeatEnd === 1;
      if (!repeatEnd) return;
      const giftId = data?.giftId ?? data?.gift?.id ?? data?.extendedGiftInfo?.id ?? null;
      const giftName =
        data?.giftName ||
        data?.gift?.name ||
        data?.extendedGiftInfo?.name ||
        (data?.giftDetails?.name ?? null) ||
        'Regalo';
      // repeatCount = cuántas se enviaron en la racha. Respaldo: comboCount, 1.
      const total = Number(data?.repeatCount) || Number(data?.comboCount) || 1;
      const diamondCount =
        Number(data?.gift?.diamondCount) ||
        Number(data?.extendedGiftInfo?.diamondCount) ||
        Number(data?.diamondCount) ||
        0;
      const combat = giftCombatValues(giftName, giftId, Math.min(20, total));
      for (const chunk of chunkCount(total)) {
        const entry = appendEvent({
          username: viewer.username,
          nickname: viewer.nickname || undefined,
          avatarUrl: viewer.avatarUrl,
          eventType: 'gift',
          count: chunk,
          giftId: giftId !== null && giftId !== undefined ? String(giftId) : undefined,
          giftName: String(giftName).slice(0, 80),
          diamondCount,
          damage: combat.damage !== undefined ? Math.round((combat.damage / Math.min(20, total)) * chunk) : undefined,
          life: combat.life !== undefined ? Math.round((combat.life / Math.min(20, total)) * chunk) : undefined,
        });
        broadcastEvent(entry); // tiempo real: al juego en cuanto llega
      }
      const roseNote =
        combat.damage !== undefined
          ? ` (ROSA: +${combat.damage} ataque +${combat.life} vida en total)`
          : '';
      log(`REGALO en cola: @${viewer.username} x${total} ${giftName}${roseNote}`);
      writeStatus('live', 'escuchando el Live');
    });

    conn.on(ControlEvent.DISCONNECTED, ({ code, reason } = {}) => {
      connected = false;
      log(`Desconectado del LIVE (code=${code}, reason=${reason || 'sin motivo'}).`);
      writeStatus('disconnected', `code=${code} ${reason || ''}`.trim());
      scheduleReconnect();
    });

    conn.on(ControlEvent.ERROR, ({ info, exception } = {}) => {
      log(`Error de conexión: ${exception?.message || info || 'desconocido'}`);
    });

    return conn;
  }

  function scheduleReconnect() {
    if (stopped || reconnectTimer) return;
    if (!readControl().enabled) return; // apagado desde el botón: no reintentar
    reconnectAttempts += 1;
    // Ya no hay límite de 10 reintentos que cierre el proceso: si se agotan,
    // se reinicia el contador y se espera 60 s antes de volver a intentar.
    // El puente debe seguir vivo esperando el live.
    if (reconnectAttempts > 10) {
      reconnectAttempts = 0;
      log('Reintentos agotados (10). Sigo vivo: reintento en 60 s.');
      reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        connection = null;
        connect();
      }, 60000);
      return;
    }
    const delay = Math.min(30000, 5000 * reconnectAttempts);
    log(`Reintentando en ${delay / 1000}s (intento ${reconnectAttempts}/10)...`);
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connect();
    }, delay);
    // Sin unref: este temporizador debe mantener vivo el proceso mientras espera.
  }

  async function connect() {
    if (stopped || connected || connecting) return;
    if (!readControl().enabled) return;
    connecting = true;
    try {
      if (!connection) connection = buildConnection();
      const state = await connection.connect();
      // Si Leoner tocó Desconectar mientras se buscaba la sala, no quedarse
      // conectado: el enlace manual manda, aunque la sala sí exista.
      if (!readControl().enabled) {
        try {
          connection.disconnect();
        } catch {}
        connected = false;
        connecting = false;
        connection = null;
        log('Conexión a TikTok descartada: el enlace manual ya estaba desactivado.');
        writeStatus('idle', 'enlace manual desactivado');
        return;
      }
      connected = true;
      connecting = false;
      reconnectAttempts = 0;
      log(`¡Conectado al LIVE! Room ID: ${state.roomId}. Escuchando likes y regalos (sin comentarios)...`);
      writeStatus('live', `roomId ${state.roomId}`);
    } catch (err) {
      connecting = false;
      const name = err?.constructor?.name || '';
      const msg = String(err?.message || err);
      // Sin sala activa no hay Live: la librería no encuentra el Room ID en
      // ninguna fuente. Casi siempre significa "no está en vivo".
      // CAMBIO 3 dic 2026: NO salir del proceso. Quedar vivo esperando y
      // reintentar en 90 s, para conectar solo cuando empiece el live.
      if (
        name === 'UserOfflineError' ||
        /offline|not live|no está en vivo/i.test(msg) ||
        /Failed to retrieve Room ID/i.test(msg)
      ) {
        log(`@${currentUsername} no está en vivo ahora (no se encontró sala activa). Sigo vivo esperando el live.`);
        flushLikes();
        connection = null;
        scheduleOfflineRetry();
        return;
      }
      log(`No se pudo conectar: ${msg}`);
      writeStatus('error', msg.slice(0, 120));
      connection = null;
      scheduleReconnect();
    }
  }

  // Enlace MANUAL por WebSocket (el juego manda link/unlink).
  // Solo después de "link" el puente conecta a TikTok; sin "link" no
  // escucha nada, aunque Leo.ovh esté en vivo. Al quitar el último
  // cliente enlazado, se desconecta de TikTok.
  let httpServer = null;
  let testInjected = false;

  function setLinked(linked, via) {
    if (linked) {
      if (readControl().enabled && connected) return;
      writeControlFile(true);
      lastEnabled = true;
      log(`Enlace MANUAL activado desde el juego (${via}). Conectando a TikTok...`);
      writeStatus('connecting', 'enlace manual activado desde el juego');
      connection = null;
      connect();
    } else {
      if (!readControl().enabled && !connected) return;
      writeControlFile(false);
      lastEnabled = false;
      log(`Enlace MANUAL desactivado (${via}). Desconectando de TikTok.`);
      writeStatus('idle', 'enlace manual desactivado');
      if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
      if (offlineRetryTimer) {
        clearTimeout(offlineRetryTimer);
        offlineRetryTimer = null;
      }
      if (connection && connected) {
        try {
          connection.disconnect();
        } catch {}
        connected = false;
        connection = null;
      }
      flushLikes();
    }
  }

  // SOLO PARA PRUEBAS (BRIDGE_TEST_WS_INJECT=1). Inyecta 1 like y 1 rosa
  // por el MISMO camino que un evento real: appendEvent + broadcastEvent.
  // Nunca se activa en producción (la variable no se define en el hosting).
  function injectTestEvents() {
    const like = appendEvent({
      username: 'prueba_ws_like',
      nickname: 'Prueba WS Like',
      avatarUrl: null,
      eventType: 'like',
      count: 5,
    });
    broadcastEvent(like);
    log('TEST WS: like inyectado x5 (+5 daño, +10 vida)');
    const combat = giftCombatValues('Rose', '5655', 2);
    const rose = appendEvent({
      username: 'prueba_ws_rosa',
      nickname: 'Prueba WS Rosa',
      avatarUrl: null,
      eventType: 'gift',
      count: 2,
      giftId: '5655',
      giftName: 'Rose',
      diamondCount: 1,
      damage: combat.damage,
      life: combat.life,
    });
    broadcastEvent(rose);
    log('TEST WS: rosa inyectada x2 (+50 daño, +100 vida)');
  }

  // Servidor HTTP + WebSocket en tiempo real. Render/Fly fijan PORT.
  function startWsServer() {
    let WebSocketServer;
    try {
      ({ WebSocketServer } = require('ws'));
    } catch (e) {
      log(`No se pudo cargar el módulo 'ws' (${e.message}). El tiempo real no está disponible; instala con npm install ws.`);
      return;
    }
    httpServer = http.createServer((req, res) => {
      if (req.url === '/health' || req.url === '/healthz') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            service: 'tiktok-live-bridge',
            username: currentUsername,
            bridgeState: lastBridgeState.state,
            linked: linkedWsClients > 0,
            wsClients: wsClients.size,
            uptimeSec: Math.floor(process.uptime()),
          })
        );
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end(
        'tiktok-live-bridge: servidor WebSocket en tiempo real para el juego de Leo.ovh. El juego se conecta a wss://<este-host>/ y toca Enlazar.'
      );
    });
    const wss = new WebSocketServer({ server: httpServer });
    wss.on('connection', (ws) => {
      wsClients.add(ws);
      log(`Cliente WS conectado (${wsClients.size} en total). Esperando Enlazar manual.`);
      try {
        ws.send(
          JSON.stringify({
            type: 'hello',
            service: 'tiktok-live-bridge',
            username: currentUsername,
            linked: linkedWsClients > 0,
            bridgeState: lastBridgeState.state,
          })
        );
      } catch {}
      ws.on('message', (raw) => {
        let data;
        try {
          data = JSON.parse(String(raw));
        } catch {
          return;
        }
        if (data.type === 'link') {
          if (!ws.linked) {
            ws.linked = true;
            linkedWsClients += 1;
          }
          log(`Enlazar MANUAL recibido por WS (usuario: ${data.username || currentUsername}).`);
          setLinked(true, 'ws');
          if (process.env.BRIDGE_TEST_WS_INJECT === '1' && !testInjected) {
            testInjected = true;
            setTimeout(injectTestEvents, 1000);
          }
        } else if (data.type === 'unlink') {
          if (ws.linked) {
            ws.linked = false;
            linkedWsClients = Math.max(0, linkedWsClients - 1);
          }
          setLinked(false, 'ws');
        }
      });
      ws.on('close', () => {
        wsClients.delete(ws);
        if (ws.linked) {
          ws.linked = false;
          linkedWsClients = Math.max(0, linkedWsClients - 1);
          log('Cliente WS enlazado se desconectó.');
          if (linkedWsClients === 0) setLinked(false, 'ws-close');
        } else {
          log(`Cliente WS desconectado (${wsClients.size} restantes).`);
        }
      });
      ws.on('error', (err) => log(`Error WS cliente: ${err.message}`));
    });
    httpServer.listen(WS_PORT, () => {
      log(`Servidor WS en tiempo real listo en puerto ${WS_PORT} (health en /health). El juego se conecta a wss://<host>/ .`);
    });
  }

  // Vigilancia: cada 60 s, si control está enabled (enlace manual activo)
  // y no estamos conectados ni intentándolo ni con un reintento ya
  // programado, intentar conectar. Es un respaldo del reintento de 90 s;
  // nunca enciende el puente por sí solo (exige control enabled).
  setInterval(() => {
    if (stopped) return;
    if (!readControl().enabled) return;
    if (connected || connecting || reconnectTimer || offlineRetryTimer) return;
    log('Vigilancia (60 s): control enabled y sin conexión, intentando conectar...');
    connection = null;
    connect();
  }, 60000);

  // El control manda: revisar control.json cada 3 segundos.
  setInterval(() => {
    if (stopped) return;
    const control = readControl();
    const enabled = !!control.enabled;
    if (control.tiktokUsername) currentUsername = clean(control.tiktokUsername);
    if (enabled !== lastEnabled) {
      lastEnabled = enabled;
      if (enabled) {
        log('Puente ACTIVADO (enlace manual). Conectando...');
        writeStatus('connecting', 'activado, enlace manual');
        if (connection && connected) {
          // ya conectado: nada que hacer
        } else {
          connection = null;
          connect();
        }
      } else {
        log('Puente DESACTIVADO. Dejando de escuchar.');
        writeStatus('idle', 'desactivado');
        if (reconnectTimer) {
          clearTimeout(reconnectTimer);
          reconnectTimer = null;
        }
        if (offlineRetryTimer) {
          clearTimeout(offlineRetryTimer);
          offlineRetryTimer = null;
        }
        if (connection && connected) {
          try {
            connection.disconnect();
          } catch {}
          connected = false;
          connection = null;
        }
        flushLikes();
      }
    }
  }, 3000); // Sin unref: este intervalo mantiene vivo el puente mientras espera activación.

  const shutdown = () => {
    if (stopped) return;
    stopped = true;
    log('Cerrando puente...');
    flushLikes();
    try {
      if (connection) connection.disconnect();
    } catch {}
    try {
      if (httpServer) httpServer.close();
    } catch {}
    writeStatus('idle', 'puente cerrado');
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  // Servidor WS en tiempo real (si PORT/BRIDGE_WS_PORT está definido).
  if (WS_PORT > 0) {
    startWsServer();
  } else {
    log('Servidor WS APAGADO (define PORT o BRIDGE_WS_PORT para el tiempo real).');
  }

  // Arranque: solo conecta a TikTok si el control ya está activado
  // (enlace manual previo). Por defecto OFF: espera el Enlazar del juego.
  lastEnabled = !!readControl().enabled;
  if (lastEnabled) {
    log('Control activado (enlace manual previo). Conectando...');
    await connect();
  } else {
    log('Control desactivado (OFF). Esperando Enlazar manual desde el juego, sin conectar a TikTok.');
    writeStatus('idle', 'desactivado, esperando Enlazar manual');
  }
}

if (require.main === module) {
  main().catch((err) => {
    console.error(`ERROR fatal: ${err?.message || err}`);
    process.exit(1);
  });
}

module.exports = { extractAvatarUrl, extractUsername, extractNickname, extractViewer, chunkCount };
