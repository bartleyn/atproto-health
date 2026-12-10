# One image for the web app and every collector; pick the process with `command`.
FROM node:25-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts --legacy-peer-deps
COPY . .
# pg.ts fails fast without a URL; nothing connects at build time.
RUN DATABASE_URL=postgres://build@localhost/none npm run build
ENV NODE_ENV=production
CMD ["npx", "next", "start", "-H", "0.0.0.0"]
