# syntax=docker/dockerfile:1

FROM golang:1.26.1-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulsefeed-api ./cmd/feed
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulsefeed-worker ./cmd/worker
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulsefeed-migrate ./cmd/migrate
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulsefeed-replay-embedding-dlq ./cmd/replay-embedding-dlq
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulsefeed-backfill-embedding ./cmd/backfill-embedding
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulsefeed-backfill-hash-embedding ./cmd/backfill-hash-embedding

FROM alpine:3.22

WORKDIR /app

RUN apk add --no-cache ca-certificates ffmpeg tzdata

COPY --from=builder /out/pulsefeed-api ./pulsefeed-api
COPY --from=builder /out/pulsefeed-worker ./pulsefeed-worker
COPY --from=builder /out/pulsefeed-migrate ./pulsefeed-migrate
COPY --from=builder /out/pulsefeed-replay-embedding-dlq ./pulsefeed-replay-embedding-dlq
COPY --from=builder /out/pulsefeed-backfill-embedding ./pulsefeed-backfill-embedding
COPY --from=builder /out/pulsefeed-backfill-hash-embedding ./pulsefeed-backfill-hash-embedding
COPY configs ./configs

RUN mkdir -p uploads

EXPOSE 8080

CMD ["./pulsefeed-api"]
