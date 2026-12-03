// drain-queue.js — Lee la cola de eventos para enviársela al juego.
//
// El juego solo acepta sus acciones desde dentro de Muse
// (artifact.invoke_action). Un script NO puede llamarlas directamente.
// Por eso este script hace dos cosas:
//
//   node drain-queue.js
//     -> imprime en STDOUT (JSON) los eventos pendientes, listos para que
//        Muse los envíe uno por uno con la acción del juego.
//
//   node drain-queue.js --mark-sent <id1,id2,...>
//     -> marca esos eventos como enviados (status "sent") para no repetirlos.
//
// Desde el 3 dic 2026 la cola solo tiene LIKES y REGALOS (sin comentarios).
// Cada evento lleva: username, nickname, avatarUrl (o null -> el juego
// muestra la inicial), count (1-20), damage y life.
// - Like: damage = count x 1, life = count x 2.
// - Rosa (giftId 5655, "Rose"): damage = count x 25, life = count x 50.
// - Otro regalo: giftId, giftName, diamondCount, giftValue; sin daño/vida
//   fijos hasta que el juego defina su regla.
//
// ¡OJO! La acción actual del juego, processliveevent, SOLO acepta
// eventType 'like' | 'comment' y NO acepta avatarUrl ni regalos
// (verificado el 3 dic 2026). Los likes se pueden enviar con ella, pero
// los regalos y el avatar necesitan una acción nueva del juego, por
// ejemplo processAvatarEvent con:
//   { username, eventType: 'like'|'gift', count, avatarUrl,
//     giftId, giftName, diamondCount, damage, life }
// Flujo en vivo recomendado: un cron de Muse cada 1 minuto mientras haya
// Live: 1) ejecuta drain-queue.js, 2) por cada pendiente llama a la acción
// del juego con esos campos, 3) marca los enviados con --mark-sent.
// Ver README.md.
const { pendingEvents, markSent } = require('./queue');

const markArg = process.argv.find((a) => a.startsWith('--mark-sent='));
if (markArg) {
  const ids = markArg.split('=')[1].split(',').map((s) => s.trim()).filter(Boolean);
  const changed = markSent(ids);
  console.log(`Marcados como enviados: ${changed} de ${ids.length} pedidos.`);
  process.exit(0);
}

const pending = pendingEvents();
console.log(JSON.stringify(pending, null, 2));
console.error(`\nPendientes: ${pending.length}`);
if (pending.length > 0) {
  console.error('Para enviarlos al juego, Muse debe llamar a la acción del juego por cada uno y luego:');
  console.error(`  node drain-queue.js --mark-sent ${pending.map((e) => e.id).join(',')}`);
  console.error('Nota: processliveevent (actual) no acepta regalos ni avatarUrl; hace falta la acción nueva del juego (ver README.md).');
}
