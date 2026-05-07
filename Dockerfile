# syntax=docker/dockerfile:1

# ── builder ──────────────────────────────────────────────────────────────────
FROM golang:1.24-alpine AS builder
ENV GOTOOLCHAIN=auto

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go build -o /out/api .
RUN go build -o /out/worker ./cmd/worker/

# ── api ───────────────────────────────────────────────────────────────────────
FROM alpine:3.21 AS api

RUN addgroup -S kdoc && adduser -S kdoc -G kdoc
WORKDIR /app

COPY --from=builder /out/api ./api

# uploads and DB live on mounted volumes; pre-create the dirs so the process
# can write to them even before volumes are attached.
RUN mkdir -p uploads data && chown -R kdoc:kdoc /app

USER kdoc
EXPOSE 8080
ENTRYPOINT ["./api"]

# ── worker ────────────────────────────────────────────────────────────────────
FROM alpine:3.21 AS worker

RUN addgroup -S kdoc && adduser -S kdoc -G kdoc
WORKDIR /app

COPY --from=builder /out/worker ./worker
RUN mkdir -p uploads data && chown -R kdoc:kdoc /app

USER kdoc
ENTRYPOINT ["./worker"]
