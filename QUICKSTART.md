# Quick Start Guide

## Building and Running

### 1. Build the Application

```bash
make build
```

### 2. Run Locally (with local MQTT broker)

If you have Mosquitto running on localhost:1883:

```bash
bin/mqtt_bridge
```

The server will start on `http://localhost:8080`

### 3. Run with Custom Broker

```bash
bin/mqtt_bridge -mqtt tcp://192.168.1.100:1883 -addr 127.0.0.1:8080
```

## Testing with curl

### Health Check

```bash
curl http://localhost:8080/health
# Response: {"status":"connected"}
```

### Subscribe to Topics

```bash
curl -X POST http://localhost:8080/subscribe \
  -H "Content-Type: application/json" \
  -d '{
    "topics": ["home/temperature", "home/humidity", "test/+/data"]
  }'

# Response: {"sessionId":"session-1707857230000123456"}
# Save the sessionId for next steps
```

### Stream Events (in a separate terminal)

```bash
curl -N http://localhost:8080/events?sessionId=session-1707857230000123456
```

This will keep the connection open and stream messages. Leave it running.

### Publish a Message

In another terminal:

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "home/temperature",
    "payload": "23.5",
    "qos": 1,
    "retain": false
  }'

# Response: {"status":"published"}
```

You should see the message appear in the streaming events terminal:

```
data: {"topic":"home/temperature","payload":"23.5","qos":1,"retained":false,"timestamp":"2024-02-14T10:30:45.123456Z","messageId":"1707857445123-1"}
```

### Unsubscribe

```bash
curl -X DELETE "http://localhost:8080/unsubscribe?sessionId=session-1707857230000123456"

# Response: {"status":"unsubscribed"}
```

## Testing with mosquitto_pub/sub

In one terminal, subscribe to a topic using mosquitto_sub:

```bash
mosquitto_sub -h localhost -p 1883 -t "test/data" -v
```

In another terminal, publish using the bridge:

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "test/data",
    "payload": "Hello from bridge"
  }'
```

You should see the message in the mosquitto_sub terminal:

```
test/data Hello from bridge
```

And if you're also streaming events from the bridge, you'll see it there too.

## Testing Multiple Sessions

You can create multiple independent sessions. Each session:
- Has its own `sessionId`
- Maintains its own list of subscribed topics
- Receives only messages for its subscribed topics
- Buffers up to 100 messages

Example:

**Terminal 1: Session A**

```bash
SESSION_A=$(curl -s -X POST http://localhost:8080/subscribe \
  -H "Content-Type: application/json" \
  -d '{"topics":["sensors/temp"]}' | jq -r '.sessionId')

curl -N http://localhost:8080/events?sessionId=$SESSION_A
```

**Terminal 2: Session B**

```bash
SESSION_B=$(curl -s -X POST http://localhost:8080/subscribe \
  -H "Content-Type: application/json" \
  -d '{"topics":["sensors/humidity"]}' | jq -r '.sessionId')

curl -N http://localhost:8080/events?sessionId=$SESSION_B
```

**Terminal 3: Publish**

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"sensors/temp","payload":"22"}'

curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"sensors/humidity","payload":"65"}'
```

Session A will only receive temp messages, Session B will only receive humidity messages.

## Testing with MQTT Wildcards

The bridge supports MQTT wildcards:
- `+` matches a single level
- `#` matches multiple levels

```bash
curl -X POST http://localhost:8080/subscribe \
  -H "Content-Type: application/json" \
  -d '{
    "topics": ["home/+/temperature", "home/+/humidity", "sensors/#"]
  }'
```

Then publish to:

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"home/living/temperature","payload":"21"}'

curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"home/bedroom/temperature","payload":"19"}'

curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"sensors/outdoor/temp","payload":"15"}'
```

All three will be received since they match the wildcard patterns.

## Docker Testing

Build and run the bridge in Docker:

```bash
docker build -t mqtt-bridge .
docker run -it --network host mqtt-bridge
```

Or with docker-compose:

```yaml
version: '3.8'
services:
  mosquitto:
    image: eclipse-mosquitto:latest
    ports:
      - "1883:1883"
    volumes:
      - ./mosquitto.conf:/mosquitto/config/mosquitto.conf

  mqtt-bridge:
    build: .
    ports:
      - "8080:8080"
    environment:
      - MQTT_BROKER=tcp://mosquitto:1883
      - HTTP_ADDR=0.0.0.0:8080
    depends_on:
      - mosquitto
```

## Debugging

### Check Logs

If running as a service:

```bash
systemctl status mqtt-bridge
journalctl -u mqtt-bridge -f
```

### Monitor Connections

```bash
# List open connections
netstat -an | grep 8080

# Monitor MQTT broker connections
mosquitto_sub -h localhost -p 1883 -t '$SYS/#'
```

### Test with verbose output

Run the bridge with verbose logging:

```bash
bin/mqtt_bridge -mqtt tcp://localhost:1883 -addr :8080 2>&1 | tee bridge.log
```

## Common Issues

### Connection Refused

- Make sure your MQTT broker is running: `netstat -an | grep 1883`
- Check the broker address: `-mqtt tcp://localhost:1883`

### No Messages Received

- Verify the topic name matches exactly (MQTT is case-sensitive)
- Ensure you're using the correct session ID
- Check that something is actually publishing to the topic

### High Memory Usage

- Each session buffers 100 messages. Close unused sessions with the unsubscribe endpoint
- Monitor active sessions by checking the logs

### Slow Message Delivery

- Ensure your HTTP client is flushing data (important for SSE)
- Check network latency: `ping -c 1 localhost`
- Verify MQTT broker is responding: `mosquitto_pub -h localhost -t test -m "test"`
