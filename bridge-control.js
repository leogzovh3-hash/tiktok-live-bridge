// bridge-control.js — Enciende / apaga el puente sin tocar el código.
// Lo usa el botón discreto del juego (a través de Muse o de un cron):
//
//   node bridge-control.js on      -> activa el puente para Leo.ovh
//   node bridge-control.js off     -> lo desactiva (el puente deja de escuchar)
//   node bridge-control.js status  -> muestra estado actual (JSON)
//
// El puente (bridge.js) revisa control.json cada 3 segundos, así que el
// cambio aplica en vivo sin reiniciar nada. El estado es sutil por diseño:
// solo un archivo pequeño y una línea en el log; nada de carteles.
const fs = require('fs');
const path = require('path');

const CONTROL_FILE = path.join(__dirname, 'control.json');
const STATUS_FILE = path.join(__dirname, 'status.json');

function readControl() {
  try {
    return JSON.parse(fs.readFileSync(CONTROL_FILE, 'utf8'));
  } catch {
    return { enabled: false, tiktokUsername: 'Leo.ovh' };
  }
}

function writeControl(patch) {
  const current = readControl();
  const next = {
    ...current,
    ...patch,
    updatedAt: new Date().toISOString(),
    updatedBy: 'bridge-control',
  };
  fs.writeFileSync(CONTROL_FILE, JSON.stringify(next, null, 2) + '\n');
  return next;
}

function readStatus() {
  try {
    return JSON.parse(fs.readFileSync(STATUS_FILE, 'utf8'));
  } catch {
    return { state: 'unknown', detail: 'sin datos todavía' };
  }
}

const cmd = (process.argv[2] || 'status').toLowerCase();

if (cmd === 'on') {
  const next = writeControl({ enabled: true });
  console.log(JSON.stringify({ ok: true, ...next }, null, 2));
} else if (cmd === 'off') {
  const next = writeControl({ enabled: false });
  console.log(JSON.stringify({ ok: true, ...next }, null, 2));
} else if (cmd === 'status') {
  const control = readControl();
  const status = readStatus();
  console.log(JSON.stringify({ control, bridge: status }, null, 2));
} else {
  console.error('Uso: node bridge-control.js on | off | status');
  process.exit(2);
}
