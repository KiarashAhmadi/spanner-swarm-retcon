# syntax=docker/dockerfile:1

FROM node:24-slim AS web-builder

WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci

COPY web/ ./
RUN npm run build

FROM golang:1.27 AS go-builder

WORKDIR /src
ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64 \
    GOTOOLCHAIN=auto

COPY go.mod go.sum ./
RUN go mod download

COPY *.go ./
RUN go build -trimpath -ldflags="-s -w" -o /out/dashboard .

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=go-builder /out/dashboard /usr/local/bin/dashboard
COPY --from=web-builder /web/dist /srv/web

ENV RETCON_STATIC_DIR=/srv/web

USER nonroot:nonroot
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/dashboard"]
