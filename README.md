# Puente TikTok Live → Juego de avatares

Puente **gratuito** que conecta el Live de TikTok de **Leo.ovh** con el juego
(`puntos-por-likes-y-comentarios`). Cuando estás en vivo, los likes y los
regalos reales del Live mueven la batalla, sin pagar ningún servicio.

> **TIEMPO REAL (3 dic 2026):** el puente es un servidor WebSocket que
> empuja cada like y cada rosa al juego en **~1-2 segundos**. El cron
> `tiktok-live-drain` (1 minuto) quedó **DESACTIVADO** y la cola
> `events.jsonl` es solo un registro local. Para que funcione, el puente
> tiene que estar desplegado en un hosting con URL pública `wss://`
> (ver `DEPLOY_RENDER.md`): en Render plan Free ($0, sin tarjeta).
> Sin desplegar, NO hay URL pública todavía y el juego no tiene a qué
> conectarse. Latencias medidas en prueba local: empuje por WS en
> milisegundos; el juego aplicó un like x5 y una rosa x2 al instante.

## Las reglas nuevas (3 dic 2026)

- **Ya no hay criaturas Pokémon.** En la arena lucha el **icono de perfil
  (avatar)** de cada espectador que da like o regala.
- **Solo LIKES y REGALOS.** Los comentarios del chat se **ignoran por
  completo**: el puente no escucha el chat y ningún comentario llega a la
  cola ni al juego.
- **Cada like = 1 de daño y 2 de vida** para el avatar de quien dio el like.
- **Cada ROSA regalada = 25 de ataque y 50 de vida** para el avatar que la
  envía. La Rosa en TikTok es `giftId` 5655, `giftName` "Rose" (1 diamante).
- **Solo se usan daño y vida.** La vida y el ataque **NO se muestran como
  números** en el juego: la cantidad de vida se refleja en el **tamaño del
  avatar** (más vida = avatar más grande).
- **Otros regalos** (que no son rosa) llegan al juego con su nombre, id y
  diamantes, pero **no tienen regla fija de daño/vida** todavía: el juego
  debe definirla si Leo.ovh quiere que sumen algo.

## Cómo funciona (tiempo real por WebSocket)

```
TikTok Live de @Leo.ovh
   │  (librería gratuita tiktok-live-connector, MIT)
   ▼
bridge.js (en Render, plan Free) ── servidor WS + HTTP
   │  el juego manda {"type":"link"} al tocar Enlazar (MANUAL)
   │  el puente conecta a TikTok y escucha likes y regalos (sin chat)
   │  por cada evento: usuario, apodo, avatarUrl, tipo (like/gift),
   │  cantidad, daño y vida; en regalos además giftId, giftName,
   │  diamondCount y giftValue
   │  lo empuja AL INSTANTE por WS como {"type":"event", ...}
   ▼
Juego: el WebSocket aplica el evento con processAvatarEvent en
cuanto llega (~1-2 s desde el like/rosa). El avatar crece con su
vida y ataca con su daño; sin números visibles, solo tamaño.
```

**Por qué ya no hay cola ni cron:** el diseño anterior guardaba los
eventos en `events.jsonl` y un trabajo de Muse los vaciaba cada minuto
(latencia de hasta 60 s, y en la práctica 2-3 min porque cada ejecución
del cron tardaba ~100 s y las ocurrencias se acumulaban; además el
proceso del puente moría al terminar cada ejecución del cron). Ahora
el puente empuja directo por WebSocket: latencia ~1-2 s. La cola
`events.jsonl` queda solo como registro local de auditoría y el cron
`tiktok-live-drain` quedó **desactivado** (respaldo, no reactivar
salvo que el hosting falle).

## El avatar: de dónde sale y qué pasa si no hay foto

TikTok manda la foto de perfil dentro de cada evento de like y de regalo.
La librería nueva (`TikTokLiveConnection`, 2.5.0) entrega el usuario en
crudo (proto), así que el puente la busca así, en este orden:

1. `profilePictureUrl` plano (forma legacy, por si la librería cambia).
2. `user.avatarLarge.urlList` (se prefiere la versión 100x100 `.webp`,
   luego `.jpeg`, luego la primera sin "shrink").
3. `user.avatarMedium.urlList`, luego `user.avatarThumb.urlList`.

Si no hay foto en ningún lado, el evento lleva `avatarUrl: null` y el
juego debe mostrar **la inicial del usuario** (por ejemplo, la primera
letra de su nombre en un círculo de color). Las URLs son de TikTok y
pueden caducar: el juego no debe guardar la foto para siempre, solo
usarla mientras dura el Live.

## Regalos: cómo se cuentan

- TikTok manda un mensaje por cada envío de la racha y uno final con
  `repeatEnd: true`. El puente **solo guarda el final**, con el total de
  la racha, para no contar la misma rosa varias veces.
- Si una racha pasa de 20, se parte en trozos de máximo 20 (lo máximo
  que acepta el juego por llamada), repartiendo el daño y la vida.
- Rosa: se detecta por nombre (`Rose` / `Rosa`, sin importar mayúsculas)
  o por `giftId` 5655. Cada rosa = 25 ataque + 50 vida.
- Otros regalos: llegan con `giftId`, `giftName`, `diamondCount` y
  `giftValue` (diamantes x cantidad), sin daño/vida fijos.

## Botón discreto del juego (MANUAL + TIEMPO REAL — 3 dic 2026)

El enlace es **MANUAL**: Leoner primero inicia su live en TikTok y después
entra al juego y toca el botón discreto para activar el enlace. El puente
NO se conecta solo cuando empieza el live: queda en OFF por defecto.

Funciona así (por WebSocket directo, sin cola ni cron):

- El botón (32px, esquina inferior derecha, poco visible) abre el panel
  pequeño con **Enlazar / Desconectar**, el estado (enlazado / no enlazado)
  y un campo editable con la dirección `wss://` del puente, guardada en
  la configuración del juego (`bridgeWsUrl`, p. ej.
  `wss://tiktok-live-bridge-xxxx.onrender.com`).
- Al tocar Enlazar, el juego abre el WebSocket a esa dirección y manda
  `{"type":"link","username":"Leo.ovh"}`. El puente conecta entonces a
  TikTok y empuja cada evento al instante. También guarda el flag
  `bridgeLinkRequested: true` (`setBridgeLink`, lo devuelve `getGameState`).
- Cada mensaje `{"type":"event", ...}` se aplica en la arena con
  `processAvatarEvent` en cuanto llega (~1-2 s): like +1 daño/+2 vida,
  rosa +25 ataque/+50 vida.
- Al tocar Desconectar, el juego manda `{"type":"unlink"}` y cierra el
  WebSocket; el puente se desconecta de TikTok. Si el WebSocket se corta
  solo, el puente también se desconecta. El juego nunca se conecta solo
  al abrir la página.
- Si Leo.ovh no está en vivo cuando se enlaza, el puente NO sale: queda
  vivo en estado `waiting` y reintenta conectar cada 90 s mientras siga
  enlazado.
- El estado queda en `status.json` (`idle`, `waiting`, `connecting`,
  `live`, `offline`, `error`) y se empuja al juego como
  `{"type":"status", ...}`. Nada de carteles.
- Para cambiarlo a mano en el servidor:
  - `node bridge-control.js on` / `node bridge-control.js off`
  - `node bridge-control.js status`

## Archivos

| Archivo | Para qué |
|---|---|
| `bridge.js` | Servidor WS+HTTP en tiempo real; escucha el Live (likes + regalos, sin chat) y empuja cada evento por WS. |
| `queue.js` | Reglas (like 1/2, rosa 25/50, detección de Rosa) + `events.jsonl` como registro local de auditoría. |
| `drain-queue.js` | Solo respaldo: lista pendientes (`node drain-queue.js`) y marca enviados (`--mark-sent=id1,id2`). |
| `bridge-control.js` | Enciende/apaga/consulta el puente (`on` / `off` / `status`). |
| `simulate.js` | Genera eventos falsos en la cola para probar sin Live (`node simulate.js`). |
| `config.json` | Usuario de TikTok: `{"tiktokUsername": "Leo.ovh"}`. |
| `.env.example` | Variables: `TIKTOK_USERNAME`, `PORT`/`BRIDGE_WS_PORT`, `BRIDGE_TEST_WS_INJECT`. |
| `control.json` | Encendido/apagado del puente (lo maneja el enlace manual por WS). |
| `status.json` | Estado actual del puente, sutil. |
| `events.jsonl` | Registro local de eventos (ya NO es la vía de entrega). |
| `bridge.log` | Registro de lo que hace el puente. |
| `package.json` | Dependencias (`tiktok-live-connector` 2.5.0, `ws` 8.x). |
| `Dockerfile` | Imagen para Render/Fly.io (`node bridge.js`). |
| `render.yaml` | Servicio web Render Free + `/health`. |
| `fly.toml` | Alternativa Fly.io (pide tarjeta). |
| `DEPLOY_RENDER.md` | Pasos exactos para desplegar gratis en Render. |

Sin contraseñas ni claves: solo se necesita el nombre de usuario de TikTok.

## Cómo usarlo durante un Live (tiempo real)

Requisito previo (una sola vez): desplegar el puente en Render según
`DEPLOY_RENDER.md` y pegar la `wss://` en el panel del botón Enlazar.

1. **Empieza tu Live en TikTok** como Leo.ovh.
2. **En el juego, toca el botón discreto** (Enlazar). El juego abre el
   WebSocket a la `wss://` guardada y manda `{"type":"link"}`. El puente
   conecta a TikTok en ese momento. Si no tocas Enlazar, el puente NO se
   enciende aunque haya live.
3. **Cada like y cada rosa llega en ~1-2 segundos:** cada like suma
   1 de daño y 2 de vida a ese avatar; cada rosa suma 25 de ataque y
   50 de vida. El avatar crece con su vida, sin números. Los comentarios
   se ignoran.
4. **Al terminar el Live**, toca Desconectar en el botón del juego.
   El juego manda `{"type":"unlink"}` y cierra el WebSocket; el puente
   se desconecta de TikTok y queda esperando el próximo live (el
   servicio de Render sigue encendido).

### El cron de 1 minuto (DESACTIVADO — respaldo, no usar)

El trabajo `tiktok-live-drain` (cada 1 minuto, America/Sao_Paulo) quedó
**desactivado** el 3 dic 2026 al pasar a tiempo real. No vacía la cola
ni enciende el puente. Queda como respaldo por si el hosting falla:
para volver al modo lento habría que reactivarlo y el juego tendría que
volver al flag `bridgeLinkRequested` (el botón actual usa WebSocket
directo). No lo reactives sin avisar: con el botón actual en modo WS,
el cron no tiene nada que sincronizar.

### Acción del juego (ya existe)

La acción `processAvatarEvent` ya existe en el juego (verificado el
3 dic 2026) y es la que usa el WebSocket en tiempo real, con este esquema:

```json
{
  "username": "fan_prueba1",
  "nickname": "Fan Prueba 1",
  "avatarUrl": "https://p16-sign-va.tiktokcdn.com/...100x100.webp",
  "eventType": "like",
  "count": 5,
  "damage": 5,
  "life": 10
}
```

```json
{
  "username": "fan_prueba1",
  "nickname": "Fan Prueba 1",
  "avatarUrl": "https://p16-sign-va.tiktokcdn.com/...100x100.webp",
  "eventType": "gift",
  "count": 3,
  "giftId": "5655",
  "giftName": "Rose",
  "diamondCount": 1,
  "damage": 75,
  "life": 150
}
```

La arena ya muestra un avatar circular por espectador (máximo 10 a la
vez), con el tamaño según su vida, sin mostrar números de vida ni de
ataque, y con la inicial si no hay foto. La acción vieja
`processliveevent` (solo like/comment, sin avatar ni regalos) ya no se
usa en el camino en vivo.

## Reglas del puente

- **Likes:** TikTok los manda en ráfagas. El puente los junta 2 segundos
  por usuario y los parte en trozos de **máximo 20** (lo máximo que acepta
  el juego por llamada). Cada like = 1 daño + 2 vida.
- **Regalos:** solo se guarda el mensaje final de la racha
  (`repeatEnd: true`), con el total. Rosa = 25 ataque + 50 vida por rosa.
  Rachas de más de 20 se parten en trozos de 20.
- **Comentarios:** ignorados. No hay listener de chat y no van a la cola.
- **Reconexión:** si se cae la conexión, reintenta 10 veces (5s, 10s, 15s…
  hasta 30s) y luego sigue reintentando cada 60 s mientras siga enlazado.
  Si el usuario no está en vivo, NO sale: queda en `waiting` y reintenta
  cada 90 s hasta que empiece el live.
- **Si se desconecta durante el Live:** el puente reintenta solo. En el
  hosting, Render rearranca el servicio solo si el proceso se cae; los
  eventos que lleguen mientras no hay conexión a TikTok se pierden
  (TikTok no los repite), por eso el enlace debe estar activo durante
  todo el live. Los eventos ya empujados por WS quedan aplicados en el
  juego; `events.jsonl` solo guarda el registro local.

## Limitaciones (importante)

- **No es oficial de TikTok.** TikTok no ofrece una API pública para el
  Live. La librería `tiktok-live-connector` lee el Live como lo ve un
  espectador. Si TikTok cambia su sistema, puede dejar de funcionar hasta
  que la librería se actualice (`npm update tiktok-live-connector`).
- **La librería usa por defecto el servicio gratuito de firma de Euler
  Stream** para conectarse. Es gratis y no pide clave para este uso, pero
  es un tercero.
- **Tiene que correr mientras estás en vivo.** Si el puente no está
  corriendo, o el botón está apagado, los likes y regalos no llegan.
- **No es instantáneo:** hay hasta ~1 minuto de retraso por el vaciado
  de la cola (el cron de Muse).
- **Solo escucha un Live a la vez** (el de Leo.ovh).
- **Las fotos de perfil son URLs de TikTok** que pueden caducar; el juego
  debe tratar `avatarUrl: null` (o una imagen que no carga) mostrando la
  inicial del usuario.

## Pruebas realizadas (3 de diciembre de 2026)

Probado sin Live real (Leo.ovh no estaba en vivo en ese momento):

- ✅ Instalación: `npm install` — `tiktok-live-connector` 2.5.0, 59 paquetes, 8 s.
- ✅ Sin usuario: `node bridge.js` sin `TIKTOK_USERNAME` ni `config.json`
  → error claro y salida con código 2, sin intentar conectar.
- ✅ Encendido/apagado: `bridge-control.js on/off/status` cambia
  `control.json` y el puente obedece.
- ✅ Puente apagado: arranca, espera sin conectar a TikTok (8 s de prueba,
  sin intentos de conexión) y cierra limpio con `Ctrl+C` / señal.
- ✅ Encendido en vivo: al activar el control, el puente detectó el cambio
  en ~3 s y empezó la conexión real a TikTok.
- ✅ Sin Live: con Leo.ovh sin transmitir, la búsqueda de sala falló con
  `Failed to retrieve Room ID from all sources` y el puente salió limpio
  (código 0) con estado `offline`. Sin Live no hay sala que encontrar.
- ✅ Cola simulada (versión anterior, con comentarios): `node simulate.js`
  escribió 5 eventos (25 likes y 2 comentarios). Se enviaron los 5 al juego
  con `processliveevent`: **300 puntos totales, desbloqueos de Acuatín (50),
  Verdito (185) y Voltrón (300)**, ronda 3, ranking con 4 entrenadores.
  Después se marcaron como enviados (5/5, 0 pendientes) y el juego se
  reinició a cero (Flamito, 0 puntos), con `tiktokUsername: Leo.ovh` guardado.

### Pruebas nuevas (3 dic 2026, reglas de avatares + Rosa)

- ✅ Sintaxis: `node --check` en los 5 scripts (bridge, queue,
  drain-queue, simulate, bridge-control).
- ✅ Extracción de avatar: probada con payloads falsos en crudo (proto) y
  legacy — prefiere `avatarLarge` 100x100 `.webp`, acepta
  `profilePictureUrl` plano y devuelve `null` si no hay foto.
- ✅ Rosa: `isRoseGift` detecta "Rose"/"Rosa" y `giftId` 5655; una rosa =
  25 ataque + 50 vida; otros regalos no suman daño/vida.
- ✅ Simulación: `node simulate.js` escribe likes con `avatarUrl`, rosas
  con `damage`/`life` (25/50 por rosa) y un regalo no rosa, y un usuario
  sin foto (`avatarUrl: null`). Cero comentarios en la cola.
- ✅ Acción del juego: `processliveevent` sigue aceptando likes: 4 llamadas
  de prueba (x1, x2 con `avatarUrl`, x1 y x2 de la cola) sumaron 60 puntos
  y desbloquearon a Acuatín con las reglas VIEJAS del juego (aún Pokémon).
  El campo `avatarUrl` en un like se acepta pero se ignora (no se guarda).
  Un evento `gift` (Rosa x4) es rechazado por su esquema:
  `Invalid option: expected one of "like"|"comment"`. Hace falta la acción
  nueva `processAvatarEvent` (ver arriba).
- ✅ Cola: 6 de 6 eventos simulados marcados como enviados, 0 pendientes.
  Juego reiniciado a cero con `resetall` (`tiktokUsername: Leo.ovh` intacto).
  Control en OFF, sin puente corriendo.

**Falta por probar:** un Live real de Leo.ovh con espectadores dando
likes y rosas, para confirmar que los avatares llegan solos del Live al
juego. Eso solo se puede probar cuando Leo.ovh esté transmitiendo, y
después de que el juego tenga la acción nueva.
