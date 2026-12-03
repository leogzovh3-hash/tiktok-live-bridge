# Puente TikTok Live -> juego (tiempo real por WebSocket).
# Render y Fly.io usan este Dockerfile. No lleva claves ni contraseñas:
# solo el usuario de TikTok (Leo.ovh) por variable de entorno.
FROM node:20-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY bridge.js queue.js drain-queue.js bridge-control.js config.json ./
# Render/Fly fijan PORT; el puente levanta HTTP+WS en ese puerto.
ENV TIKTOK_USERNAME=Leo.ovh
EXPOSE 8080
CMD ["node", "bridge.js"]
