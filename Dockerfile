# ==============================================================================
# TRML Binance USDⓈ-M Futures Intraday Trading Bot - Multi-stage Dockerfile
# ==============================================================================

# Stage 1: Build binary using official Go Alpine image
FROM golang:1.25-alpine AS builder

WORKDIR /app

# Install CA certificates and tzdata
RUN apk add --no-cache ca-certificates tzdata

# Cache dependencies
COPY go.mod go.sum ./
RUN go mod download

# Copy application source code only (excludes local .env backups, notes, and logs)
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Build statically linked binary (pure Go, CGO disabled for modernc sqlite)
ARG BUILD_COMMIT=dev
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w -X main.buildCommit=${BUILD_COMMIT}" -o /app/bot ./cmd/bot

# Stage 2: Minimal, secure runtime image
FROM alpine:3.20

WORKDIR /app

# Install CA certificates for HTTPS/WSS and tzdata for timezone management
RUN apk --no-cache add ca-certificates tzdata

# Copy compiled binary and canonical strategy config from builder/context
COPY --from=builder /app/bot /app/bot
COPY config/ ./config/

# Create directory for persistent SQLite database
RUN mkdir -p /app/data

# Expose web dashboard port
EXPOSE 2020

# Default environment configuration
ENV HTTP_PORT=2020
ENV SQLITE_DB_PATH=/app/data/trml.db
ENV STRATEGY_CONFIG_PATH=/app/config/strategy.env

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD wget -qO- "http://127.0.0.1:${HTTP_PORT:-2020}/health" >/dev/null || exit 1

# Run bot entrypoint
ENTRYPOINT ["/app/bot"]
