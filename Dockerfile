# DEVELOPMENT
FROM oven/bun:alpine AS development

WORKDIR /app/

COPY --chown=bun:bun package*.json src/* ./

RUN bun install --frozen-lockfile

COPY --chown=bun:bun . .

USER bun

# BUILD
FROM oven/bun:alpine AS build

WORKDIR /app/

COPY --chown=bun:bun package*.json ./
COPY --chown=bun:bun --from=development /app/node_modules ./node_modules
COPY --chown=bun:bun . .

RUN bun run build

ARG NODE_ENV=production
ENV NODE_ENV=${NODE_ENV}

RUN bun install --production --frozen-lockfile

USER bun

# PRODUCTION
FROM oven/bun:alpine AS production

WORKDIR /app/

COPY --chown=bun:bun --from=build /app/dist ./
COPY --chown=bun:bun --from=build /app/node_modules ./node_modules
COPY --chown=bun:bun --from=build /app/src/views ./views

EXPOSE 4000

ARG color=auto

ENTRYPOINT ["bun", "index.js"]
