// queue.js — Cola duradera de eventos del Live (JSON Lines).
// El puente escribe aquí cada like y cada regalo. Los comentarios del chat
// YA NO se guardan: desde el 3 dic 2026 el juego solo usa likes y regalos.
// El juego NO se puede llamar directamente desde un script:
// artifact.invoke_action solo existe dentro de Muse. Por eso el flujo es:
// bridge.js -> events.jsonl -> un agente de Muse (o un cron de Muse) lee
// la cola con drain-queue.js y llama a la acción del juego por cada evento
// pendiente, y luego lo marca como enviado.
//
// Reglas nuevas (3 dic 2026, Leo.ovh):
// - Solo eventType 'like' | 'gift'. Cada like = 1 de daño y 2 de vida.
// - Cada evento lleva avatarUrl (foto de perfil del espectador) para que
//   el juego muestre su avatar en la arena en lugar de una criatura.
//   Si no hay foto, avatarUrl es null y el juego muestra la inicial.
// - Los regalos llevan además giftId, giftName, diamondCount y giftValue.
// - La vida y el daño NO se muestran como números: la vida se refleja en
//   el tamaño del avatar. Eso lo decide el juego; aquí solo se guardan
//   los valores (damage, life) para que el juego los use.
const fs = require('fs');
const path = require('path');

const QUEUE_FILE = path.join(__dirname, 'events.jsonl');

function cleanUrl(u) {
  if (typeof u !== 'string') return null;
  const url = u.trim().slice(0, 500);
  return /^https?:\/\//.test(url) ? url : null;
}

// Regla de la Rosa (3 dic 2026, Leo.ovh): cada rosa regalada = 25 de ataque
// y 50 de vida para el avatar que la envía. La Rosa en TikTok es giftId 5655
// y giftName "Rose" (1 diamante). Se detecta por nombre ("Rose"/"Rosa") o
// por id 5655, porque según la fuente el nombre puede llegar localizado.
const ROSE_GIFT_ID = '5655';
const ROSE_DAMAGE_PER_UNIT = 25;
const ROSE_LIFE_PER_UNIT = 50;

function isRoseGift(giftName, giftId) {
  const name = String(giftName || '').trim().toLowerCase();
  if (name === 'rose' || name === 'rosa') return true;
  return String(giftId || '').trim() === ROSE_GIFT_ID;
}

// Valores de combate de un regalo: solo la Rosa tiene regla fija.
// Otros regalos no suman daño/vida por sí mismos (el juego puede definir
// otra regla después); se devuelve {} para no inventar valores.
function giftCombatValues(giftName, giftId, count) {
  const n = Math.max(1, Math.min(20, Number(count) || 1));
  if (!isRoseGift(giftName, giftId)) return {};
  return { damage: n * ROSE_DAMAGE_PER_UNIT, life: n * ROSE_LIFE_PER_UNIT };
}

function appendEvent(ev) {
  const count = Math.max(1, Math.min(20, Number(ev.count) || 1));
  const entry = {
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    ts: new Date().toISOString(),
    status: 'pending',
    username: String(ev.username || 'anon').slice(0, 30),
    eventType: ev.eventType, // 'like' | 'gift' (los comentarios ya no se usan)
    count,
  };
  // Foto de perfil del espectador (o null -> el juego muestra su inicial).
  const avatarUrl = cleanUrl(ev.avatarUrl);
  if (avatarUrl) entry.avatarUrl = avatarUrl;
  else entry.avatarUrl = null;
  if (ev.nickname) entry.nickname = String(ev.nickname).slice(0, 40);
  // Reglas de combate: cada like = 1 daño + 2 vida. Los regalos no tienen
  // regla fija de daño/vida todavía: el juego debe definirla (ver README).
  if (ev.eventType === 'like') {
    entry.damage = count * 1;
    entry.life = count * 2;
  }
  if (ev.eventType === 'gift') {
    if (ev.giftId !== undefined && ev.giftId !== null && String(ev.giftId) !== '')
      entry.giftId = String(ev.giftId).slice(0, 64);
    if (ev.giftName) entry.giftName = String(ev.giftName).slice(0, 80);
    const diamonds = Math.max(0, Math.floor(Number(ev.diamondCount) || 0));
    entry.diamondCount = diamonds;
    entry.giftValue = diamonds * count;
    // Daño/vida del regalo: si quien escribe el evento ya los calculó, se
    // respetan; si no, se aplica la regla de la Rosa (25 ataque + 50 vida
    // por rosa). Otros regalos quedan sin daño/vida hasta que el juego
    // defina su regla.
    const combat = giftCombatValues(entry.giftName, entry.giftId, count);
    if (Number.isFinite(Number(ev.damage))) entry.damage = Math.max(0, Math.floor(Number(ev.damage)));
    else if (combat.damage !== undefined) entry.damage = combat.damage;
    if (Number.isFinite(Number(ev.life))) entry.life = Math.max(0, Math.floor(Number(ev.life)));
    else if (combat.life !== undefined) entry.life = combat.life;
  }
  fs.appendFileSync(QUEUE_FILE, JSON.stringify(entry) + '\n');
  return entry;
}

function loadQueue() {
  if (!fs.existsSync(QUEUE_FILE)) return [];
  return fs
    .readFileSync(QUEUE_FILE, 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((line) => {
      try {
        return JSON.parse(line);
      } catch {
        return null;
      }
    })
    .filter(Boolean);
}

function saveQueue(entries) {
  fs.writeFileSync(
    QUEUE_FILE,
    entries.map((e) => JSON.stringify(e)).join('\n') + (entries.length ? '\n' : '')
  );
}

function pendingEvents() {
  return loadQueue().filter((e) => e.status === 'pending');
}

function markSent(ids) {
  const entries = loadQueue();
  const wanted = new Set(ids);
  let changed = 0;
  for (const e of entries) {
    if (wanted.has(e.id) && e.status === 'pending') {
      e.status = 'sent';
      e.sentAt = new Date().toISOString();
      changed++;
    }
  }
  saveQueue(entries);
  return changed;
}

module.exports = {
  appendEvent,
  loadQueue,
  saveQueue,
  pendingEvents,
  markSent,
  QUEUE_FILE,
  isRoseGift,
  giftCombatValues,
  ROSE_GIFT_ID,
  ROSE_DAMAGE_PER_UNIT,
  ROSE_LIFE_PER_UNIT,
};
