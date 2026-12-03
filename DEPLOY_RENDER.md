# Despliegue del puente en tiempo real (Render, gratis)

El puente ya es un servidor WebSocket en tiempo real. Para que el juego
pueda conectarse desde cualquier lugar, tiene que vivir en un hosting con
una dirección pública `wss://`. La opción recomendada es **Render, plan
Free: $0, sin tarjeta**. Esto NO lo puede hacer Muse solo: hacen falta
dos cuentas gratuitas de Leoner (GitHub + Render), unos 15 minutos.

> Estado actual (3 dic 2026): el código está listo para desplegar
> (Dockerfile, render.yaml y este archivo). NO hay ninguna URL pública
> todavía: nadie ha creado las cuentas ni desplegado. Sin ese paso, el
> botón del juego no tiene a qué conectarse: el campo `bridgeWsUrl`
> del juego está vacío y hay que pegar ahí la URL al terminar.

## Lo que hace falta (cuentas de Leoner)

1. **Cuenta de GitHub** (gratis, sin tarjeta): https://github.com/signup
2. **Cuenta de Render** (gratis, sin tarjeta): https://dashboard.render.com/register

## Pasos exactos (Render, plan Free)

1. En GitHub, crea un repositorio **público** llamado `tiktok-live-bridge`
   (sin README, sin .gitignore, sin licencia; solo el repo vacío).
2. Sube a ese repo TODOS los archivos de `~/workspace/tiktok-live-bridge/`
   (bridge.js, queue.js, drain-queue.js, bridge-control.js, config.json,
   package.json, package-lock.json, Dockerfile, render.yaml, .env.example).
   Lo más fácil: en la página del repo, botón **Add file → Upload files**,
   arrastra los archivos y pulsa **Commit changes**. (Pídele a Poly el
   archivo ZIP de la carpeta si lo prefieres.)
3. En Render, pulsa **New + → Web Service**.
4. Elige **Build and deploy from a Git repository → GitHub → Connect**,
   autoriza a Render y selecciona el repo `tiktok-live-bridge`.
5. Configura el servicio así:
   - **Name:** `tiktok-live-bridge`
   - **Region:** la más cercana (Oregon o Ohio dan igual).
   - **Branch:** `main` (o `master`, según la que creara GitHub).
   - **Runtime:** Node
   - **Build Command:** `npm install`
   - **Start Command:** `node bridge.js`
   - **Instance Type:** **Free** (¡ojo! no elijas Starter $7).
   - **Environment Variables:** añade `TIKTOK_USERNAME` = `Leo.ovh`.
   - **Health Check Path:** `/health`
6. Pulsa **Create Web Service** y espera a que el Deploy diga **Live**
   (tarda 2-5 minutos la primera vez).
7. Arriba de la página del servicio, Render muestra la URL, algo así:
   `https://tiktok-live-bridge-xxxx.onrender.com`
   Esa es la dirección pública. **No lleva `https://` en el juego:**
   en el panel del botón Enlazar del juego, pega la misma dirección
   pero con `wss://`, por ejemplo:
   `wss://tiktok-live-bridge-xxxx.onrender.com`
   El juego la guarda en su configuración (`bridgeWsUrl`).
8. Comprueba que el puente está vivo abriendo en el navegador:
   `https://tiktok-live-bridge-xxxx.onrender.com/health`
   Debe responder `{"ok":true,"service":"tiktok-live-bridge",...}`.

## El "dormido" de Render y cómo evitarlo

El plan Free de Render **apaga el servicio tras 15 minutos sin tráfico
de entrada** y tarda ~1 minuto en despertar con la siguiente petición.
Eso es lo único gratis que no es perfecto:

- **Durante el live no se duerme:** mientras el juego esté conectado por
  WebSocket, hay tráfico constante y Render no lo apaga.
- **Antes del live sí puede estar dormido:** la primera vez que Leoner
  toque Enlazar, la conexión puede tardar ~1 minuto en despertar el
  puente. Solución simple: tocar Enlazar 1 minuto antes de empezar a
  jugar, o abrir la URL `/health` en el navegador 1 minuto antes.
- **Solución sin espera (opcional):** crear una cuenta gratuita en
  **UptimeRobot** (https://uptimerobot.com, plan Free, 50 monitores) y
  un monitor HTTP cada 5 minutos a
  `https://tiktok-live-bridge-xxxx.onrender.com/health`. Cada ping
  cuenta como tráfico y evita los 15 minutos sin actividad. El plan
  Free de Render da 750 horas de instancia al mes: un solo servicio
  encendido 24/7 consume 720 horas, así que cabe justo dentro.

## Cómo se usa en el live (cuando ya está desplegado)

1. Leoner inicia su live en TikTok como Leo.ovh.
2. Entra al juego y toca el botón discreto → **Enlazar**.
   El juego abre el WebSocket a la `wss://` guardada y manda
   `{"type":"link"}`. El puente conecta a TikTok en ese momento.
3. Cada like llega al juego en ~1-2 segundos: +1 daño, +2 vida.
   Cada rosa: +25 ataque, +50 vida. El avatar crece al instante.
4. Al terminar, toca **Desconectar**: el juego manda `{"type":"unlink"}`
   y cierra el WebSocket; el puente se desconecta de TikTok y queda
   esperando el próximo live (el servicio de Render sigue encendido).

## Si algo falla

- El juego dice "No enlazado" al tocar Enlazar: abre `/health` en el
  navegador. Si no responde, en Render pulsa **Manual Deploy →
  Deploy latest commit** (o espera 1 minuto a que despierte).
- El puente no ve el live: comprueba en Render → Logs que diga
  "Servidor WS en tiempo real listo" y que el usuario sea Leo.ovh.
- El cron `tiktok-live-drain` de Muse quedó **DESACTIVADO** y NO se usa
  en este diseño: la cola `events.jsonl` es solo un registro local del
  puente, no la vía de entrega. No lo reactives salvo que el hosting
  falle y quieras volver al modo lento de 1 minuto.

## Alternativa: Fly.io (sin dormido, pero pide tarjeta)

Si Leoner prefiere que el puente nunca duerma y tiene tarjeta (no se
cobra nada si no se pasa de $5):

1. Crear cuenta en https://fly.io (plan Free: $5 de crédito al mes
   con tarjeta; un Machine shared-cpu-1x de 256 MB cuesta ~$2.19/mes
   y cabe en el crédito; si se pasa de $5, Fly pasa a pago por uso y
   factura el mes completo desde $0 — vigilar el consumo).
2. Instalar `flyctl` en su PC y ejecutar en la carpeta del puente:
   `fly launch --ha=false` (usa el `fly.toml` ya incluido) y
   `fly deploy`.
3. La URL será `https://tiktok-live-bridge-leo.fly.dev` → en el
   juego se pega `wss://tiktok-live-bridge-leo.fly.dev`.

## Coste real

- Render Free: $0, sin tarjeta. 512 MB RAM, 0.1 CPU, 750 horas/mes.
- Fly.io Free: $5 de crédito/mes con tarjeta; ~$2.19/mes el Machine
  mínimo. Sin tarjeta solo hay una prueba de $1 por 7 días.
- La librería `tiktok-live-connector` y el servicio de firma de Euler
  Stream son gratuitos y no piden clave para este uso.
