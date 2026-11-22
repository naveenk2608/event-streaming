# Tributary broker image. Build from the repository root:
#   docker build -f docker/Dockerfile -t tributary-broker .
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json tsconfig.build.json ./
COPY packages ./packages
RUN npm ci --no-audit --no-fund
RUN npx tsc -b tsconfig.build.json
RUN npm prune --omit=dev --no-audit --no-fund

FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production \
    TRIB_HOST=0.0.0.0 \
    TRIB_DATA_DIR=/data
COPY --from=build /app/package.json ./package.json
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages ./packages
VOLUME ["/data"]
EXPOSE 9091
CMD ["node", "packages/broker/dist/bin/broker.js"]
