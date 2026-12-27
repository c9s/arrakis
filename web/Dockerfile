# syntax=docker/dockerfile:1

# arrakis web dashboards image: Next.js standalone server.
#
#   docker build -t arrakis-web web
#   docker run --rm -p 3000:3000 \
#     -e MARKETDATA_URL=wss://md.example.com/ws \
#     -e PRICING_URL=wss://pricing.example.com/ws \
#     -e FEATURE_URL=wss://feature.example.com/ws arrakis-web
#
# The URLs are the services' WebSockets as browsers reach them; they are read
# per request, so one image serves any host.

ARG NODE_VERSION=22

FROM node:${NODE_VERSION}-bookworm-slim AS build
WORKDIR /src
ENV NEXT_TELEMETRY_DISABLED=1
COPY package.json package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY . .
RUN npm run build \
    && mkdir -p /out/.next \
    && cp -r .next/standalone/. /out/ \
    && cp -r .next/static /out/.next/static \
    && if [ -d public ]; then cp -r public /out/public; fi

# Node.js, no shell, runs as uid 65532.
FROM gcr.io/distroless/nodejs${NODE_VERSION}-debian12:nonroot
LABEL org.opencontainers.image.title="arrakis-web" \
      org.opencontainers.image.description="arrakis web dashboards (Next.js)" \
      org.opencontainers.image.source="https://github.com/c9s/arrakis" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
WORKDIR /app
COPY --from=build /out ./
ENV NODE_ENV=production PORT=3000 HOSTNAME=0.0.0.0 NEXT_TELEMETRY_DISABLED=1
EXPOSE 3000
CMD ["server.js"]
