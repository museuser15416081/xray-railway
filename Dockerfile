FROM node:22-alpine AS build
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund
COPY server.js ./

FROM alpine:latest
RUN apk add --no-cache nodejs
WORKDIR /app
COPY --from=build /app /app
CMD ["node", "server.js"]
