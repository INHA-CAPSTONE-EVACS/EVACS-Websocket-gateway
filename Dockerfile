# syntax=docker/dockerfile:1

# ---------- build ----------
FROM node:22-alpine AS build
WORKDIR /app

# 의존성 레이어 캐시: 소스가 바뀌어도 lock이 그대로면 npm ci를 건너뛴다
COPY package.json package-lock.json ./
RUN npm ci

COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN npm run build

# ---------- deps (prod only) ----------
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

# ---------- runtime ----------
FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production \
    PORT=8080

COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json ./

# node 이미지에 이미 있는 비루트 사용자
USER node

EXPOSE 8080

# HTTP 엔드포인트가 없으므로 Socket.IO 수신 포트 TCP 연결로 확인한다
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD node -e "require('net').connect(process.env.PORT||8080,'127.0.0.1').on('connect',()=>process.exit(0)).on('error',()=>process.exit(1))"

# SIGTERM을 PID 1이 직접 받아 enableShutdownHooks()가 동작하도록 exec 형식 사용
CMD ["node", "dist/main.js"]
