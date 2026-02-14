# Build stage
FROM golang:1.25-alpine AS builder

WORKDIR /build

# Install build dependencies
RUN apk add --no-cache git

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o mqtt_bridge .

# Runtime stage
FROM alpine:latest

# Install runtime dependencies (if needed for CA certificates, etc.)
RUN apk --no-cache add ca-certificates

WORKDIR /app

# Copy the binary from builder
COPY --from=builder /build/mqtt_bridge .

# Expose the HTTP server port
EXPOSE 8080

# Run the application
# Can be overridden with environment variables
# Note: Use host.docker.internal if MQTT broker is on the host system
# Use localhost or container name if broker is in another container
ENV MQTT_BROKER=tcp://host.docker.internal:1883
ENV HTTP_ADDR=0.0.0.0:8080

USER nobody

ENTRYPOINT ["/app/mqtt_bridge"]

CMD ["-mqtt", "${MQTT_BROKER}", "-addr", "${HTTP_ADDR}"]
