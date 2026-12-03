// simulate.js — Genera eventos FALSOS (de prueba) en la cola.
// Sirve para probar el camino completo sin un Live real. Solo LIKES y
// REGALOS (los comentarios ya no se usan desde el 3 dic 2026).
//
//   node simulate.js            -> escribe 6 eventos de prueba
//   node simulate.js --n=10     -> escribe hasta 10 eventos mezclados
//
// Los eventos incluyen avatarUrl (foto de perfil de prueba). Un usuario
// viene SIN avatar para probar el respaldo del juego (mostrar su inicial).
// Las rosas usan la regla real: 25 de ataque + 50 de vida por rosa.
// Después, un agente de Muse lee la cola con drain-queue.js y los envía
// al juego con su acción. NO conecta a TikTok.
const { appendEvent, pendingEvents, giftCombatValues } = require('./queue');

const argN = process.argv.find((a) => a.startsWith('--n='));
const n = Math.max(1, Math.min(50, Number(argN ? argN.split('=')[1] : 6) || 6));

// Avatares de prueba: URLs de ejemplo, NO son fotos reales de TikTok.
const fakeUsers = [
  { username: 'fan_prueba1', nickname: 'Fan Prueba 1', avatarUrl: 'https://example.com/avatars/fan_prueba1-100x100.webp' },
  { username: 'fan_prueba2', nickname: 'Fan Prueba 2', avatarUrl: 'https://example.com/avatars/fan_prueba2-100x100.webp' },
  { username: 'leo_fan', nickname: 'Leo Fan', avatarUrl: 'https://example.com/avatars/leo_fan-100x100.webp' },
  { username: 'sin_foto', nickname: 'Sin Foto', avatarUrl: null }, // sin avatar -> inicial
];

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

let likes = 0;
let roses = 0;
let otherGifts = 0;
let written = 0;
for (let i = 0; i < n; i++) {
  const user = fakeUsers[i % fakeUsers.length];
  const kind = i % 3;
  if (kind === 0) {
    // Like en ráfaga (como los manda TikTok): 1-20. 1 daño + 2 vida por like.
    const count = 1 + ((i * 7) % 20);
    appendEvent({ username: user.username, nickname: user.nickname, avatarUrl: user.avatarUrl, eventType: 'like', count });
    likes += count;
    written += 1;
    console.log(`SIM like: @${user.username} x${count} (+${count} daño, +${count * 2} vida) avatar=${user.avatarUrl || 'SIN FOTO -> inicial'}`);
  } else if (kind === 1) {
    // Rosa: giftId 5655, "Rose". 25 ataque + 50 vida por rosa.
    const count = 1 + ((i * 3) % 5); // 1-5 rosas
    const combat = giftCombatValues('Rose', '5655', count);
    appendEvent({
      username: user.username,
      nickname: user.nickname,
      avatarUrl: user.avatarUrl,
      eventType: 'gift',
      count,
      giftId: '5655',
      giftName: 'Rose',
      diamondCount: 1,
      damage: combat.damage,
      life: combat.life,
    });
    roses += count;
    written += 1;
    console.log(`SIM rosa: @${user.username} x${count} Rosas (+${combat.damage} ataque, +${combat.life} vida) avatar=${user.avatarUrl || 'SIN FOTO -> inicial'}`);
  } else {
    // Otro regalo (no rosa): lleva nombre/id/diamantes, sin regla de daño/vida.
    const count = 2;
    for (const chunk of chunkCount(count)) {
      appendEvent({
        username: user.username,
        nickname: user.nickname,
        avatarUrl: user.avatarUrl,
        eventType: 'gift',
        count: chunk,
        giftId: '5269',
        giftName: 'Ice Cream Cone',
        diamondCount: 1,
      });
    }
    otherGifts += count;
    written += 1;
    console.log(`SIM regalo (no rosa): @${user.username} x${count} Ice Cream Cone (sin regla de daño/vida) avatar=${user.avatarUrl || 'SIN FOTO -> inicial'}`);
  }
}
console.log(`\nEventos simulados escritos en la cola: ${written} (likes totales: ${likes}, rosas: ${roses}, otros regalos: ${otherGifts}).`);
console.log(`Pendientes en cola ahora: ${pendingEvents().length}`);
console.log('Siguiente paso: node drain-queue.js  (para ver los pendientes) y que Muse los envíe al juego.');
