# syntax=docker/dockerfile:1

FROM golang:1.27 AS builder

WORKDIR /src
ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64 \
    GOTOOLCHAIN=auto

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/coordinator ./cmd/coordinator && \
    go build -trimpath -ldflags="-s -w" -o /out/dispatcher ./cmd/dispatcher && \
    go build -trimpath -ldflags="-s -w" -o /out/detector ./cmd/detector && \
    go build -trimpath -ldflags="-s -w" -o /out/guard ./cmd/guard && \
    go build -trimpath -ldflags="-s -w" -o /out/retcon ./cmd/retcon

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/coordinator /usr/local/bin/coordinator
COPY --from=builder /out/dispatcher /usr/local/bin/dispatcher
COPY --from=builder /out/detector /usr/local/bin/detector
COPY --from=builder /out/guard /usr/local/bin/guard
COPY --from=builder /out/retcon /usr/local/bin/retcon

USER nonroot:nonroot
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/coordinator"]
