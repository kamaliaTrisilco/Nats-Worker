FROM node:20-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY src ./src
# All config comes from SAE APP_ROLE env var — no .env baked in

ENV NODE_ENV=production

CMD ["node", "src/index.js"]