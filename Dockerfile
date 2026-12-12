FROM node:22-alpine AS deps
WORKDIR /app

RUN apk add --no-cache python3 make g++

COPY package.json package-lock.json ./
RUN npm install

FROM node:22-alpine AS builder

WORKDIR /app

COPY --from=deps /app/node_modules ./node_modules

COPY . .

RUN apk --no-cache add curl python3 \
  && python3 -m venv /opt/cron-venv \
  && /opt/cron-venv/bin/pip install --no-cache-dir -r cron/requirements.txt \
  && chmod +x /app/entrypoint.sh

EXPOSE 3333

ENV PORT 3333

ENV NODE_ENV production

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD curl -fsS "http://127.0.0.1:${PORT:-3333}/api/health" || exit 1

ENTRYPOINT ["/app/entrypoint.sh"]
