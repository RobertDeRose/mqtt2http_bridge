#!/usr/bin/env node

/**
 * Simple Node.js script to test the MQTT bridge SSE endpoint
 * 
 * Usage:
 *   node test-sse.js                    # Default: localhost:8080, subscribe to "test/data"
 *   node test-sse.js http://example.com test/foo test/bar
 */

const http = require('http');
const https = require('https');
const url = require('url');

const serverUrl = process.argv[2] || 'http://localhost:8080';
const topics = process.argv.slice(3).length > 0 ? process.argv.slice(3) : ['test/data'];

const parsedUrl = new URL(serverUrl);
const protocol = parsedUrl.protocol === 'https:' ? https : http;

console.log(`\n🚀 MQTT Bridge SSE Test Client\n`);
console.log(`📡 Server: ${serverUrl}`);
console.log(`📋 Topics: ${topics.join(', ')}\n`);

// Step 1: Create subscription
async function subscribe() {
  return new Promise((resolve, reject) => {
    const postData = JSON.stringify({ topics });

    const options = {
      hostname: parsedUrl.hostname,
      port: parsedUrl.port || (parsedUrl.protocol === 'https:' ? 443 : 80),
      path: '/subscribe',
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(postData),
      },
    };

    const req = protocol.request(options, (res) => {
      let data = '';

      res.on('data', (chunk) => {
        data += chunk;
      });

      res.on('end', () => {
        try {
          const response = JSON.parse(data);
          if (response.sessionId) {
            console.log(`✅ Subscription created`);
            console.log(`   Session ID: ${response.sessionId}\n`);
            resolve(response.sessionId);
          } else {
            reject(new Error(`Invalid response: ${data}`));
          }
        } catch (err) {
          reject(new Error(`Failed to parse response: ${err.message}`));
        }
      });
    });

    req.on('error', reject);
    req.write(postData);
    req.end();
  });
}

// Step 2: Connect to SSE stream
async function streamEvents(sessionId) {
  return new Promise((resolve, reject) => {
    const sseUrl = new URL(`${serverUrl}/events?sessionId=${sessionId}`);

    const options = {
      hostname: sseUrl.hostname,
      port: sseUrl.port || (sseUrl.protocol === 'https:' ? 443 : 80),
      path: sseUrl.pathname + sseUrl.search,
      method: 'GET',
    };

    const req = protocol.request(options, (res) => {
      if (res.statusCode !== 200) {
        reject(new Error(`HTTP ${res.statusCode}: ${res.statusMessage}`));
        return;
      }

      console.log(`🔗 Connected to SSE stream`);
      console.log(`📨 Waiting for messages (publish some with curl)...\n`);
      console.log(`   Example: curl -X POST http://localhost:8080/publish \\`);
      console.log(`     -H "Content-Type: application/json" \\`);
      console.log(`     -d '{"topic":"test/data","payload":"Hello"}'`);
      console.log(`\n${'─'.repeat(60)}\n`);

      let buffer = '';

      res.on('data', (chunk) => {
        buffer += chunk.toString();
        const lines = buffer.split('\n');

        // Process complete lines
        for (let i = 0; i < lines.length - 1; i++) {
          const line = lines[i].trim();

          if (line.startsWith('data: ')) {
            try {
              const data = JSON.parse(line.substring(6));
              formatMessage(data);
            } catch (err) {
              console.log(`📥 ${line}`);
            }
          } else if (line.startsWith(':')) {
            // Keepalive comment, ignore
            process.stdout.write('.');
          } else if (line === '') {
            // Empty line (part of SSE format)
          } else if (line) {
            console.log(`📨 ${line}`);
          }
        }

        // Keep the last incomplete line in the buffer
        buffer = lines[lines.length - 1];
      });

      res.on('end', () => {
        console.log('\n\n❌ Connection closed by server');
        resolve();
      });

      res.on('error', (err) => {
        console.error(`\n\n❌ Response stream error: ${err.message}`);
        reject(err);
      });

      res.on('aborted', () => {
        console.log('\n\n✅ SSE Stream ended (normal closure)');
        resolve();
      });
    });

    req.on('error', (err) => {
      console.error(`\n\n❌ Request error: ${err.message}`);
      reject(err);
    });

    req.setTimeout(0); // No timeout - keep connection open indefinitely
    req.end();
  });
}

function formatMessage(msg) {
  if (msg.type === 'connected') {
    console.log(`✅ SSE Stream Connected`);
    console.log(`   Session: ${msg.sessionId}\n`);
    return;
  }

  const timestamp = new Date(msg.timestamp).toLocaleTimeString();
  console.log(`\n📬 Message Received`);
  console.log(`   Time:     ${timestamp}`);
  console.log(`   Topic:    ${msg.topic}`);
  console.log(`   Payload:  ${msg.payload}`);
  console.log(`   QoS:      ${msg.qos}`);
  console.log(`   Retained: ${msg.retained}`);
  console.log(`   ID:       ${msg.messageId}`);
}

// Main
(async () => {
  try {
    const sessionId = await subscribe();
    await streamEvents(sessionId);
  } catch (err) {
    console.error(`\n❌ Error: ${err.message}\n`);
    process.exit(1);
  }
})();
