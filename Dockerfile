FROM node:22-alpine

WORKDIR /app

COPY package.json ./
COPY sql ./sql
COPY src ./src
COPY scripts ./scripts

# Install optional PostgreSQL driver (`pg`) for STORAGE_DRIVER=postgres
RUN npm install pg --no-audit --no-fund

ENV NODE_ENV=production
ENV API_HOST=0.0.0.0
ENV API_PORT=3000

CMD ["node", "src/api/main.js"]
