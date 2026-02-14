# Security Audit Report - MQTT Bridge for Cockpit

## Executive Summary

The application has good foundational security with proper error handling and panic recovery, but has several DoS vectors and missing input validation that should be addressed before production use.

---

## Critical Issues

### 1. ❌ NO PAYLOAD SIZE LIMIT

**Severity:** HIGH
**Location:** handlePublish, line 362
**Issue:** Attackers can send unlimited payload sizes, causing:

- Memory exhaustion
- OOM crashes
- Broker resource exhaustion

**Risk:**

```bash
# Attacker sends 1GB payload
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","payload":"'$(head -c 1000000000 /dev/zero | base64)'"}'
```

**Fix:** Add MaxBodySize limit to HTTP server (Recommended: 1MB)

---

### 2. ❌ NO QoS VALIDATION

**Severity:** MEDIUM
**Location:** handlePublish, line 362
**Issue:** QoS is cast to byte without validation. Valid values: 0, 1, 2 only.

**Risk:**

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","payload":"x","qos":255}'  # Invalid QoS
```

**Fix:** Validate QoS in range [0-2]

---

### 3. ❌ NO RATE LIMITING

**Severity:** MEDIUM
**Location:** All endpoints
**Issue:** No protection against request floods. Attackers can:

- Send thousands of requests per second
- Exhaust MQTT broker resources
- Cause DoS

**Risk:**

```bash
# Flood attack
for i in {1..10000}; do
  curl -X POST http://localhost:8080/subscribe \
    -H "Content-Type: application/json" \
    -d '{"topics":["sensor'$i'/data"]}'
done
```

**Fix:** Implement per-IP or global rate limiting

---

### 4. ❌ UNBOUNDED SUBSCRIPTION CREATION

**Severity:** MEDIUM
**Location:** handleSubscribe, line 367
**Issue:** Single IP can create unlimited subscriptions, each with 100-message buffer

**Risk:**

```bash
# Create 10,000 sessions × 100 messages = 1GB+ memory
for i in {1..10000}; do curl -X POST http://localhost:8080/subscribe -d '{"topics":["x"]}'; done
```

**Fix:** Limit subscriptions per IP or globally

---

### 5. ❌ TOPIC LENGTH NOT VALIDATED

**Severity:** LOW
**Location:** handleSubscribe, createSession
**Issue:** MQTT broker may reject or be confused by extremely long topics

**Risk:**

```bash
curl -X POST http://localhost:8080/subscribe \
  -H "Content-Type: application/json" \
  -d '{"topics":["'$(python3 -c "print('x'*100000)")'"]}'
```

**Fix:** Validate topic length (Recommended: max 256 chars per level, 1024 total)

---

## High Severity Issues

### 6. ❌ NO AUTHENTICATION/AUTHORIZATION

**Severity:** HIGH (in hostile networks)
**Location:** All endpoints
**Issue:** Cockpit bridge is meant to be local-only, but:

- No check for localhost-only access
- If exposed to network, anyone can publish/subscribe
- Could be abused to publish to critical topics

**Note:** This is acceptable if:

- Only accessible from localhost (by firewall)
- Only trusted users can access the host
- Running in private network

**Recommendation:** Add optional authentication or document that it MUST be localhost-only

---

## Medium Severity Issues

### 7. ⚠️ NO TOPIC FILTER VALIDATION

**Severity:** MEDIUM
**Location:** createSession, handleAddTopics
**Issue:** Topic filters not validated for MQTT spec compliance

- Invalid wildcards not caught: `a/#/b` (# not last)
- Empty levels not checked: `a//b` (double slash)

**Fix:** Validate topic filters against MQTT spec

---

### 8. ⚠️ SESSION ID ENUMERATION

**Severity:** LOW
**Location:** Session ID format: `session-{unix_timestamp_nanos}`
**Issue:** Session IDs are predictable (timestamp-based)

- Could enumerate sessions
- Guessing might be possible

**Note:** Acceptable since:

- Sessions expire after TTL
- Low impact in trusted environment

**Fix:** Use random session IDs: `session-{random_base64}`

---

### 9. ⚠️ IDLE TIMEOUT SET TO 0 (UNLIMITED)

**Severity:** LOW
**Location:** HTTP Server config, line 777
**Issue:** IdleTimeout=0 means connections can stay idle forever

- SSE streams need this for functionality
- Could accumulate zombie connections

**Note:** This is necessary for SSE but monitor for zombie connections

**Fix:** Add periodic cleanup of idle SSE connections (already have TTL cleanup)

---

## Low Severity Issues

### 10. ℹ️ ERROR MESSAGES MAY LEAK INFORMATION

**Severity:** LOW
**Location:** handlePublish line 370, various places
**Issue:** Returning raw MQTT broker errors could leak internal info

**Example:**

```
"Publish failed: connection refused from broker at 192.168.1.100"
```

**Fix:** Sanitize error messages

---

### 11. ℹ️ NO LOGGING OF SUSPICIOUS ACTIVITY

**Severity:** LOW
**Location:** All endpoints
**Issue:** Not logging:

- Failed auth attempts (N/A currently)
- Unusually large payloads
- Rapid request patterns
- Malformed requests (beyond debug logs)

**Fix:** Add security event logging

---

### 12. ℹ️ JSON DECODER CONFIGURATION

**Severity:** LOW
**Location:** Multiple endpoints
**Issue:** Using default JSON decoder which:

- Has no size limit (see issue #1)
- No depth limit for nested JSON

**Fix:** Use `json.Decoder` with `DisallowUnknownFields()`

---

## Recommendations Summary

### MUST DO (Before Production)

1. ✅ Add HTTP request body size limit (1MB recommended)
2. ✅ Validate QoS in range [0-2]
3. ✅ Add rate limiting (e.g., 100 requests/sec per IP)
4. ✅ Limit max subscriptions (e.g., 1000 per IP)
5. ✅ Document localhost-only requirement or add auth

### SHOULD DO

6. ✅ Validate topic filter format
2. ✅ Use random session IDs instead of timestamp
3. ✅ Sanitize error messages
4. ✅ Add security event logging
5. ✅ Add JSON decoder validation

### NICE TO HAVE

11. Add TLS/mTLS support
2. Add optional API key authentication
3. Add metrics/monitoring
4. Add request tracing

---

## Architecture Notes

**Good Security Practices:**

- ✅ All database access protected by mutexes
- ✅ Panic recovery in message handler
- ✅ Proper session cleanup with TTL
- ✅ QoS 2 subscriptions for reliability
- ✅ Proper error handling throughout
- ✅ Timeouts on critical operations

**Security Assumptions:**

- Assumes localhost-only or private network access
- Assumes trusted administrators with host access
- Assumes MQTT broker is on trusted network

---

## Testing Recommendations

```bash
# Test 1: Payload size limit
dd if=/dev/zero bs=1M count=100 | curl -X POST http://localhost:8080/publish \
  --data-binary @- --header "Content-Type: application/octet-stream"

# Test 2: QoS validation
curl -X POST http://localhost:8080/publish \
  -d '{"topic":"test","qos":255}'

# Test 3: Rate limiting (should be throttled)
ab -n 10000 -c 100 http://localhost:8080/health

# Test 4: Memory under load
# Monitor: watch 'ps aux | grep mqtt-bridge'
```

---

**Audit Date:** 2026-02-14
**Reviewer:** Security Analysis
**Status:** ✅ Ready with recommended fixes
