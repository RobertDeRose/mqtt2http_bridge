# Cockpit MQTT Bridge

A lightweight Go application that bridges MQTT and provides REST/SSE endpoints for integration with Cockpit's web UI. This allows Cockpit plugins to publish and subscribe to MQTT topics without exposing additional ports or requiring custom Cockpit modules on target servers.

## Features

- **Persistent MQTT connection** with automatic reconnection
- **REST API** for publishing messages and creating subscriptions
- **Server-Sent Events (SSE)** streaming for real-time message delivery
- **Session-based subscriptions** with isolated message streams
- **Multi-topic subscriptions** in a single session
- **Health checks** for monitoring connection status

## Requirements

- Go 1.25 or later
- Access to an MQTT broker on port 1883 (or custom port)

## Installation

```bash
git clone <repo>
cd cockpit-mqtt-bridge
make build
```

## Usage

### Starting the Bridge

```bash
bin/mqtt_bridge -mqtt tcp://localhost:1883 -addr :8080
```

### Flags

- `-mqtt` (default: `tcp://localhost:1883`): MQTT broker address
- `-addr` (default: `:8080`): HTTP server listen address

## API Endpoints

### 1. Health Check

```http
GET /health
```

Returns the current connection status.

**Response:**

```json
{
  "status": "connected"
}
```

### 2. Publish Message

```http
POST /publish
Content-Type: application/json

{
  "topic": "home/temperature",
  "payload": "22.5",
  "qos": 1,
  "retain": false
}
```

**Parameters:**

- `topic` (required): MQTT topic
- `payload` (required): Message payload as string
- `qos` (optional, default: 0): Quality of Service (0, 1, or 2)
- `retain` (optional, default: false): Retain message on broker

**Response (Success):**

```json
{
  "status": "published"
}
```

### 3. Create Subscription

```http
POST /subscribe
Content-Type: application/json

{
  "topics": ["home/temperature", "home/humidity", "home/+/status"]
}
```

**Parameters:**

- `topics` (required): Array of MQTT topic filters to subscribe to

**Response:**

```json
{
  "sessionId": "session-1707857230000123456"
}
```

Save the `sessionId` for use with the events endpoint.

### 4. Stream Events (SSE)

```http
GET /events?sessionId=session-1707857230000123456
```

Opens an SSE stream that delivers messages to the subscribed topics in real-time.

**Response (streaming):**

```console
data: {"topic":"home/temperature","payload":"22.5","qos":1,"retained":false,"timestamp":"2024-02-14T10:30:45Z","messageId":"1707857445000-1"}

data: {"topic":"home/humidity","payload":"65","qos":1,"retained":false,"timestamp":"2024-02-14T10:30:50Z","messageId":"1707857450000-2"}
```

Each message is a JSON object with:

- `topic`: The MQTT topic
- `payload`: The message payload as string
- `qos`: Quality of Service level
- `retained`: Whether the message was retained
- `timestamp`: Server timestamp when received
- `messageId`: Unique message identifier

### 5. Unsubscribe / Close Session

```http
DELETE /unsubscribe?sessionId=session-1707857230000123456
```

Closes the subscription session.

**Response:**

```json
{
  "status": "unsubscribed"
}
```

## Cockpit Plugin Integration

### Basic Example

```javascript
// Subscribe to MQTT topics
const response = await cockpit.http("http://localhost:8080").request({
  method: "POST",
  path: "/subscribe",
  body: JSON.stringify({
    topics: ["home/temperature", "home/humidity"]
  })
});

const data = JSON.parse(response.body);
const sessionId = data.sessionId;

// Stream events using SSE
const eventSource = new EventSource(
  `http://localhost:8080/events?sessionId=${sessionId}`
);

eventSource.onmessage = (event) => {
  const message = JSON.parse(event.data);
  console.log(`${message.topic}: ${message.payload}`);
  // Update UI with message
};

eventSource.onerror = () => {
  console.error("SSE connection error");
  eventSource.close();
};

// Publish a message
await cockpit.http("http://localhost:8080").request({
  method: "POST",
  path: "/publish",
  body: JSON.stringify({
    topic: "home/command",
    payload: "turn_on",
    qos: 1
  })
});

// Clean up when done
eventSource.close();
await cockpit.http("http://localhost:8080").request({
  method: "DELETE",
  path: `/unsubscribe?sessionId=${sessionId}`
});
```

### Using Cockpit's `cockpit.http().stream()`

For better performance with Cockpit's channel architecture:

```javascript
const sessionId = /* ... from subscribe request ... */;

cockpit.http("http://localhost:8080", {
  superuser: "try"
}).stream("/events?sessionId=" + sessionId)
  .done((content, stream) => {
    const lines = content.split('\n');
    lines.forEach(line => {
      if (line.startsWith('data: ')) {
        const message = JSON.parse(line.slice(6));
        console.log(`${message.topic}: ${message.payload}`);
      }
    });
  });
```

## Deployment

### As a systemd Service

Create `/etc/systemd/system/mqtt_bridge.service`:

```ini
[Unit]
Description=Cockpit MQTT Bridge
After=network.target

[Service]
Type=simple
User=mqtt
ExecStart=/opt/mqtt_bridge/mqtt_bridge -mqtt tcp://localhost:1883 -addr 127.0.0.1:8080
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable mqtt-bridge
sudo systemctl start mqtt-bridge
```

### With Docker

```dockerfile
FROM golang:1.25-alpine AS builder
WORKDIR /build
COPY . .
RUN go build -o mqtt_bridge

FROM alpine:latest
RUN apk --no-cache add ca-certificates
COPY --from=builder /build/mqtt-bridge /app/mqtt_bridge
EXPOSE 8080
CMD ["/app/mqtt_bridge", "-mqtt", "tcp://mosquitto:1883", "-addr", "0.0.0.0:8080"]
```

## Architecture Notes

- **Session isolation**: Each subscription creates a separate session with its own message queue
- **Message buffering**: Sessions buffer up to 100 messages; older messages are dropped if not consumed
- **Automatic reconnection**: The MQTT client automatically reconnects on connection loss
- **Go 1.25 features**: Uses `slices.Contains()` and modern error handling patterns
- **Concurrent-safe**: All operations are protected by mutexes for thread safety

## Performance Considerations

- Message buffer size: 100 per session (configurable in code)
- HTTP server: Uses Go's built-in net/http with no external dependencies
- MQTT client: Efficient paho-mqtt library with auto-reconnect
- SSE: Minimal overhead with streaming responses

## License

MIT
