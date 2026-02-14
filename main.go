// Package main implements an MQTT bridge for Cockpit with REST and SSE endpoints.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Config holds the application configuration.
type Config struct {
	MQTTBroker string
	HTTPAddr   string
	LogLevel   string
	SessionTTL time.Duration
}

// Security constants.
const (
	MaxPayloadSize      = 1024 * 1024 // 1MB max payload
	MaxTopicLength      = 256         // Max length per topic level
	MaxTopicFilterLen   = 1024        // Max total topic filter length
	MaxTopicsPerSession = 100         // Max topics per subscription
)

// Logger wraps logging with configurable verbosity.
type Logger struct {
	verbose bool
}

var logger *Logger

// Log logs a message if verbosity is enabled.
func (l *Logger) Log(msg string) {
	if l.verbose {
		log.Println(msg)
	}
}

// Logf logs a formatted message if verbosity is enabled.
func (l *Logger) Logf(format string, args ...any) {
	if l.verbose {
		log.Printf(format, args...)
	}
}

// Message represents an MQTT message with metadata.
type Message struct {
	Topic     string    `json:"topic"`
	Payload   string    `json:"payload"`
	QoS       int       `json:"qos"`
	Retained  bool      `json:"retained"`
	Timestamp time.Time `json:"timestamp"`
	MessageID string    `json:"messageId"`
}

// Session represents a client session with subscribed topics.
type Session struct {
	ID            string
	Topics        []string
	Messages      chan Message
	Created       time.Time
	LastConnected time.Time // Track when the SSE connection was last active
}

// App holds the application state.
type App struct {
	config      Config
	client      mqtt.Client
	sessions    map[string]*Session
	sessionsMu  sync.RWMutex
	messageID   int64
	messageIDMu sync.Mutex
	cleanupDone chan struct{}
	startTime   time.Time
}

// NewApp creates a new application instance.
func NewApp(config Config) *App {
	return &App{
		config:      config,
		sessions:    make(map[string]*Session),
		cleanupDone: make(chan struct{}),
		startTime:   time.Now(),
	}
}

// Connect establishes the MQTT connection.
func (a *App) Connect(_ context.Context) error {
	opts := mqtt.NewClientOptions().
		AddBroker(a.config.MQTTBroker).
		SetClientID(fmt.Sprintf("cockpit-mqtt-%d", time.Now().UnixNano())).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetMaxReconnectInterval(time.Second * 10)

	// Set up callbacks
	opts.OnConnect = func(c mqtt.Client) {
		a.onConnect(c)
	}
	opts.OnConnectionLost = func(c mqtt.Client, err error) {
		a.onConnectionLost(c, err)
	}

	a.client = mqtt.NewClient(opts)

	token := a.client.Connect()
	if !token.WaitTimeout(10 * time.Second) {
		return fmt.Errorf("mqtt connection timeout")
	}
	if token.Error() != nil {
		return fmt.Errorf("mqtt connection error: %w", token.Error())
	}

	logger.Logf("Connected to MQTT broker: %s", a.config.MQTTBroker)

	// Start cleanup goroutine to remove idle sessions
	go a.cleanupIdleSessions()

	return nil
}

// onConnect is called when MQTT connection is established.
func (a *App) onConnect(_ mqtt.Client) {
	logger.Log("MQTT connected")

	// Re-subscribe all active sessions
	a.sessionsMu.RLock()
	defer a.sessionsMu.RUnlock()

	for _, session := range a.sessions {
		topics := make(map[string]byte)
		for _, topic := range session.Topics {
			topics[topic] = 2 // QoS 2: Exactly Once
		}
		if len(topics) > 0 {
			a.client.SubscribeMultiple(topics, func(client mqtt.Client, msg mqtt.Message) {
				a.messageHandler(client, msg)
			})
		}
	}
}

// onConnectionLost is called when MQTT connection is lost.
func (a *App) onConnectionLost(_ mqtt.Client, err error) {
	log.Printf("MQTT connection lost: %v\n", err)
}

// generateSessionID generates a cryptographically random session ID.
func generateSessionID() string {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		// Fallback to timestamp-based if rand fails
		return fmt.Sprintf("session-%d", time.Now().UnixNano())
	}
	return "session-" + base64.URLEncoding.EncodeToString(b)[:32]
}

// validateTopicFilter validates basic topic properties before sending to broker
// The MQTT broker will validate the format and spec compliance.
func validateTopicFilter(topic string) error {
	if topic == "" {
		return fmt.Errorf("topic cannot be empty")
	}

	if len(topic) > MaxTopicFilterLen {
		return fmt.Errorf("topic filter too long: %d > %d", len(topic), MaxTopicFilterLen)
	}

	// Check individual level lengths
	levels := strings.Split(topic, "/")
	for i, level := range levels {
		if len(level) > MaxTopicLength {
			return fmt.Errorf("topic level %d too long: %d > %d", i, len(level), MaxTopicLength)
		}
	}

	return nil
}

// validateQoS ensures QoS is valid (0, 1, or 2).
func validateQoS(qos int) error {
	if qos < 0 || qos > 2 {
		return fmt.Errorf("invalid QoS: %d (must be 0, 1, or 2)", qos)
	}
	return nil
}

// topicMatches checks if an actual message topic matches a subscription filter
// Supports MQTT wildcards: + (single level) and # (multi level)
// Examples:
//
//	topicMatches("sensors/temp/room1", "sensors/+/room1") -> true
//	topicMatches("sensors/temp/room1", "sensors/+") -> false
//	topicMatches("a/b/c/d", "a/#") -> true
//	topicMatches("a/b/c", "a/b/c") -> true
func topicMatches(actualTopic, subscriptionFilter string) bool {
	// Exact match
	if actualTopic == subscriptionFilter {
		return true
	}

	// Split into levels
	actualLevels := strings.Split(actualTopic, "/")
	filterLevels := strings.Split(subscriptionFilter, "/")

	// Check each level
	filterIdx := 0
	for actualIdx := range actualLevels {
		if filterIdx >= len(filterLevels) {
			return false // Filter exhausted but more actual levels
		}

		filter := filterLevels[filterIdx]

		// # matches zero or more levels and must be the last level
		if filter == "#" {
			return filterIdx == len(filterLevels)-1
		}

		// + matches exactly one level
		if filter == "+" {
			filterIdx++
			continue
		}

		// Exact level match required
		if filter != actualLevels[actualIdx] {
			return false
		}

		filterIdx++
	}

	// All actual levels matched all filter levels
	return filterIdx == len(filterLevels)
}

// messageHandler handles incoming MQTT messages with panic recovery
//
// Note: May panic if a session is removed while sending (race condition).
// This is safely caught by the defer recovery. The message is simply dropped
// for that session, which is acceptable behavior.
func (a *App) messageHandler(_ mqtt.Client, msg mqtt.Message) {
	defer func() {
		if r := recover(); r != nil {
			// This typically happens when trying to send on a closed channel
			// during session cleanup. This is expected and safe behavior.
			logger.Logf("Message delivery panic (expected during cleanup): %v for topic %s", r, msg.Topic())
		}
	}()

	message := Message{
		Topic:     msg.Topic(),
		Payload:   string(msg.Payload()),
		QoS:       int(msg.Qos()),
		Retained:  msg.Retained(),
		Timestamp: time.Now(),
		MessageID: a.nextMessageID(),
	}

	// Send to all sessions subscribed to this topic
	a.sessionsMu.RLock()
	defer a.sessionsMu.RUnlock()

	for _, session := range a.sessions {
		// Check if this message matches any of the session's subscriptions
		matches := false
		for _, subscriptionFilter := range session.Topics {
			if topicMatches(msg.Topic(), subscriptionFilter) {
				matches = true
				break
			}
		}

		if matches {
			select {
			case session.Messages <- message:
			default:
				// Channel full, drop message to prevent blocking
				logger.Logf("Message buffer full for session %s, dropping message for topic %s", session.ID, msg.Topic())
			}
		}
	}
}

// nextMessageID generates a unique message ID.
func (a *App) nextMessageID() string {
	a.messageIDMu.Lock()
	defer a.messageIDMu.Unlock()
	a.messageID++
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), a.messageID)
}

// createSession creates a new subscription session.
func (a *App) createSession(topics []string) (*Session, error) {
	// Validate topic count
	if len(topics) > MaxTopicsPerSession {
		return nil, fmt.Errorf("too many topics: %d > %d", len(topics), MaxTopicsPerSession)
	}

	// Validate each topic filter
	for _, topic := range topics {
		if err := validateTopicFilter(topic); err != nil {
			return nil, err
		}
	}

	session := &Session{
		ID:            generateSessionID(),
		Topics:        topics,
		Messages:      make(chan Message, 100), // Buffer up to 100 messages
		Created:       time.Now(),
		LastConnected: time.Now(), // Reset timer when session is created
	}

	a.sessionsMu.Lock()
	defer a.sessionsMu.Unlock()
	a.sessions[session.ID] = session

	// Subscribe to topics
	if len(topics) > 0 {
		topicMap := make(map[string]byte)
		for _, topic := range topics {
			topicMap[topic] = 2 // QoS 2: Exactly Once
		}
		a.client.SubscribeMultiple(topicMap, func(client mqtt.Client, msg mqtt.Message) {
			a.messageHandler(client, msg)
		})
	}

	return session, nil
}

// updateSubscriptions updates MQTT broker subscriptions to match active sessions
// This ensures we only subscribe to topics that are actually needed.
func (a *App) updateSubscriptions() {
	a.sessionsMu.RLock()

	// Build set of all topics needed by active sessions
	neededTopics := make(map[string]bool)
	for _, session := range a.sessions {
		for _, topic := range session.Topics {
			neededTopics[topic] = true
		}
	}

	a.sessionsMu.RUnlock()

	// Convert to map for SubscribeMultiple (QoS = 2)
	if len(neededTopics) == 0 {
		logger.Log("No active subscriptions, skipping MQTT re-subscribe")
		return
	}

	topicMap := make(map[string]byte)
	for topic := range neededTopics {
		topicMap[topic] = 2 // QoS 2: Exactly Once
	}

	// Re-subscribe with updated topic set
	a.client.SubscribeMultiple(topicMap, func(client mqtt.Client, msg mqtt.Message) {
		a.messageHandler(client, msg)
	})

	logger.Logf("Updated MQTT subscriptions to %d topics", len(neededTopics))
}

// removeSession removes a subscription session and updates MQTT subscriptions.
func (a *App) removeSession(sessionID string) {
	a.sessionsMu.Lock()
	session, exists := a.sessions[sessionID]
	delete(a.sessions, sessionID)
	a.sessionsMu.Unlock()

	if exists {
		close(session.Messages)
	}

	// Re-subscribe to remaining topics
	a.updateSubscriptions()
}

// encodeJSON encodes a value as JSON and returns the bytes.
func encodeJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// writeJSON writes JSON data to the response with proper error handling.
func writeJSON(w http.ResponseWriter, statusCode int, v any) {
	data, err := encodeJSON(v)
	if err != nil {
		log.Printf("Error encoding JSON: %v", err)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if _, err := w.Write(data); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

// PublishRequest represents a publish request.
type PublishRequest struct {
	Topic   string `json:"topic"`
	Payload string `json:"payload"`
	QoS     int    `json:"qos,omitempty"` // 0: At Most Once, 1: At Least Once, 2: Exactly Once
	Retain  bool   `json:"retain,omitempty"`
}

// SubscribeRequest represents a subscribe request.
type SubscribeRequest struct {
	Topics []string `json:"topics"`
}

// SubscribeResponse represents the response to a subscribe request.
type SubscribeResponse struct {
	SessionID string `json:"sessionId"`
}

// ErrorResponse represents an error response.
type ErrorResponse struct {
	Error string `json:"error"`
}

// handlePublish handles MQTT publish requests
//
// QoS levels:
// - 0 (At Most Once): Message may be lost
// - 1 (At Least Once): Message will be delivered, but may be duplicated
// - 2 (Exactly Once): Message will be delivered exactly once
//
// The bridge honors the QoS specified by the client when publishing to the broker.
func (a *App) handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req PublishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid request: " + err.Error()})
		return
	}

	if req.Topic == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "topic is required"})
		return
	}

	// Validate topic filter
	if err := validateTopicFilter(req.Topic); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid topic: " + err.Error()})
		return
	}

	// Validate payload size
	if len(req.Payload) > MaxPayloadSize {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: fmt.Sprintf("Payload too large: %d > %d bytes", len(req.Payload), MaxPayloadSize)})
		return
	}

	// Validate QoS
	if err := validateQoS(req.QoS); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
		return
	}

	token := a.client.Publish(req.Topic, byte(req.QoS), req.Retain, req.Payload)
	if !token.WaitTimeout(5 * time.Second) {
		writeJSON(w, http.StatusRequestTimeout, ErrorResponse{Error: "Publish timeout"})
		return
	}

	if token.Error() != nil {
		log.Printf("Publish error for topic %s: %v", req.Topic, token.Error())
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: "Publish failed: " + token.Error().Error()})
		return
	}

	logger.Logf("Successfully published to topic %s: %s", req.Topic, req.Payload)
	writeJSON(w, http.StatusOK, map[string]string{"status": "published"})
}

// handleSubscribe handles MQTT subscribe requests
//
// The bridge subscribes at QoS 2 (Exactly Once) to ensure reliable message delivery.
// This guarantees that no messages are lost between the MQTT broker and the bridge.
// Messages are then streamed to SSE clients on a best-effort basis (SSE has no QoS guarantees).
func (a *App) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req SubscribeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid request: " + err.Error()})
		return
	}

	if len(req.Topics) == 0 {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "At least one topic is required"})
		return
	}

	session, err := a.createSession(req.Topics)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Failed to create session: " + err.Error()})
		return
	}

	writeJSON(w, http.StatusCreated, SubscribeResponse{SessionID: session.ID})
}

// handleEvents handles SSE stream for a session.
func (a *App) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "sessionId query parameter is required"})
		return
	}

	a.sessionsMu.RLock()
	session, exists := a.sessions[sessionID]
	a.sessionsMu.RUnlock()

	if !exists {
		writeJSON(w, http.StatusNotFound, ErrorResponse{Error: "Session not found"})
		return
	}

	// Update last connected time - this prevents the session from being cleaned up
	a.sessionsMu.Lock()
	session.LastConnected = time.Now()
	a.sessionsMu.Unlock()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	// Send initial connection message
	if _, err := fmt.Fprintf(w, "data: {\"type\":\"connected\",\"sessionId\":\"%s\"}\n\n", sessionID); err != nil {
		log.Printf("Error writing initial SSE message: %v", err)
		return
	}
	flusher.Flush()

	ctx := r.Context()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Send keepalive comment to prevent connection timeout
			if _, err := fmt.Fprintf(w, ": keepalive\n\n"); err != nil {
				log.Printf("Error writing keepalive: %v", err)
				return
			}
			flusher.Flush()
		case msg, ok := <-session.Messages:
			if !ok {
				logger.Logf("Session %s message channel closed", sessionID)
				return
			}

			logger.Logf("Writing message to SSE stream for session %s: topic=%s", sessionID, msg.Topic)
			data, err := json.Marshal(msg)
			if err != nil {
				log.Printf("Failed to marshal message: %v\n", err)
				continue
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", string(data)); err != nil {
				log.Printf("Error writing SSE message for session %s: %v", sessionID, err)
				return
			}
			logger.Logf("Successfully wrote SSE message for session %s, flushing", sessionID)
			flusher.Flush()
		}
	}
}

// handleUnsubscribe handles unsubscribe requests.
func (a *App) handleUnsubscribe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "sessionId query parameter is required"})
		return
	}

	a.removeSession(sessionID)

	writeJSON(w, http.StatusOK, map[string]string{"status": "unsubscribed"})
}

// handleAddTopics handles adding topics to an existing session
// PUT /subscribe?sessionId=X.
func (a *App) handleAddTopics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "sessionId query parameter is required"})
		return
	}

	var req SubscribeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid request: " + err.Error()})
		return
	}

	if len(req.Topics) == 0 {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "At least one topic is required"})
		return
	}

	// Validate each new topic filter
	for _, topic := range req.Topics {
		if err := validateTopicFilter(topic); err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid topic: " + err.Error()})
			return
		}
	}

	// Find and update the session
	a.sessionsMu.Lock()
	session, exists := a.sessions[sessionID]
	a.sessionsMu.Unlock()

	if !exists {
		writeJSON(w, http.StatusNotFound, ErrorResponse{Error: "Session not found"})
		return
	}

	// Add new topics (avoid duplicates)
	added := 0
	for _, newTopic := range req.Topics {
		// Check topic limit
		if len(session.Topics)+added >= MaxTopicsPerSession {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: fmt.Sprintf("Too many topics: would exceed limit of %d", MaxTopicsPerSession)})
			return
		}
		if !slices.Contains(session.Topics, newTopic) {
			session.Topics = append(session.Topics, newTopic)
			added++
		}
	}

	// Update MQTT subscriptions to match all active sessions
	a.updateSubscriptions()

	writeJSON(w, http.StatusOK, map[string]any{
		"status": "updated",
		"added":  added,
		"total":  len(session.Topics),
		"topics": session.Topics,
	})
}

// handleRemoveTopics handles removing topics from an existing session
// DELETE /subscribe?sessionId=X.
func (a *App) handleRemoveTopics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "sessionId query parameter is required"})
		return
	}

	var req struct {
		Topics []string `json:"topics"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid request: " + err.Error()})
		return
	}

	if len(req.Topics) == 0 {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "At least one topic is required"})
		return
	}

	// Validate each topic filter
	for _, topic := range req.Topics {
		if err := validateTopicFilter(topic); err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Invalid topic: " + err.Error()})
			return
		}
	}

	// Find and update the session
	a.sessionsMu.Lock()
	session, exists := a.sessions[sessionID]
	a.sessionsMu.Unlock()

	if !exists {
		writeJSON(w, http.StatusNotFound, ErrorResponse{Error: "Session not found"})
		return
	}

	// Remove topics
	removed := 0
	for _, topicToRemove := range req.Topics {
		idx := slices.Index(session.Topics, topicToRemove)
		if idx >= 0 {
			session.Topics = append(session.Topics[:idx], session.Topics[idx+1:]...)
			removed++
		}
	}

	// If no topics left, optionally delete the session
	if len(session.Topics) == 0 {
		a.removeSession(sessionID)
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "updated",
			"removed": removed,
			"message": "All topics removed, session deleted",
		})
		return
	}

	// Update MQTT subscriptions to match all active sessions
	a.updateSubscriptions()

	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "updated",
		"removed": removed,
		"total":   len(session.Topics),
		"topics":  session.Topics,
	})
}

// handleHealth handles health check requests.
func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := "disconnected"
	if a.client.IsConnected() {
		status = "connected"
	}

	// Check if verbose metrics requested
	verbose := r.URL.Query().Get("verbose") == "true"

	if !verbose {
		// Simple health check
		writeJSON(w, http.StatusOK, map[string]string{"status": status})
		return
	}

	// Gather metrics
	a.sessionsMu.RLock()
	sessionCount := len(a.sessions)

	// Count total topics and messages buffered
	totalTopics := make(map[string]bool)
	totalMessagesBuffered := 0
	for _, session := range a.sessions {
		totalMessagesBuffered += len(session.Messages)
		for _, topic := range session.Topics {
			totalTopics[topic] = true
		}
	}
	a.sessionsMu.RUnlock()

	// Get runtime stats
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	uptime := time.Since(a.startTime)

	// Safely read message ID
	a.messageIDMu.Lock()
	messageID := a.messageID
	a.messageIDMu.Unlock()

	// Build verbose response
	metrics := map[string]any{
		"status":         status,
		"uptime_seconds": uptime.Seconds(),
		"sessions": map[string]any{
			"active":               sessionCount,
			"message_buffer_usage": totalMessagesBuffered,
		},
		"subscriptions": map[string]any{
			"unique_topics": len(totalTopics),
			"topics": func() []string {
				topics := make([]string, 0, len(totalTopics))
				for topic := range totalTopics {
					topics = append(topics, topic)
				}
				slices.Sort(topics)
				return topics
			}(),
		},
		"messages": map[string]any{
			"total_published": messageID,
		},
		"memory": map[string]any{
			"alloc_mb":       m.Alloc / 1024 / 1024,
			"total_alloc_mb": m.TotalAlloc / 1024 / 1024,
			"heap_alloc_mb":  m.HeapAlloc / 1024 / 1024,
			"heap_inuse_mb":  m.HeapInuse / 1024 / 1024,
		},
		"runtime": map[string]any{
			"goroutines": runtime.NumGoroutine(),
			"gc_runs":    m.NumGC,
		},
		"mqtt": map[string]any{
			"broker":    a.config.MQTTBroker,
			"connected": a.client.IsConnected(),
		},
	}

	writeJSON(w, http.StatusOK, metrics)
}

// Close closes the application.
func (a *App) Close() {
	// Signal cleanup goroutine to stop
	close(a.cleanupDone)

	a.sessionsMu.Lock()
	defer a.sessionsMu.Unlock()

	for _, session := range a.sessions {
		close(session.Messages)
	}
	a.sessions = make(map[string]*Session)

	if a.client != nil && a.client.IsConnected() {
		a.client.Disconnect(250)
	}
}

// cleanupIdleSessions periodically removes sessions that haven't had an active connection for SessionTTL.
func (a *App) cleanupIdleSessions() {
	ticker := time.NewTicker(30 * time.Second) // Check every 30 seconds
	defer ticker.Stop()

	for {
		select {
		case <-a.cleanupDone:
			return
		case <-ticker.C:
			a.sessionsMu.Lock()
			now := time.Now()
			for sessionID, session := range a.sessions {
				// If session hasn't had an active /events connection within TTL, remove it
				if now.Sub(session.LastConnected) > a.config.SessionTTL {
					logger.Logf("Cleaning up idle session %s (no activity for %v)", sessionID, now.Sub(session.LastConnected))
					close(session.Messages)
					delete(a.sessions, sessionID)
				}
			}
			a.sessionsMu.Unlock()
		}
	}
}

func main() {
	var cfg Config
	flag.StringVar(&cfg.MQTTBroker, "mqtt", "tcp://localhost:1883", "MQTT broker address")
	flag.StringVar(&cfg.HTTPAddr, "addr", ":8080", "HTTP server address")
	flag.StringVar(&cfg.LogLevel, "loglevel", os.Getenv("LOG_LEVEL"), "Log level (debug or info)")
	flag.Parse()

	// If log level not set via flag, check env var
	if cfg.LogLevel == "" {
		cfg.LogLevel = os.Getenv("LOG_LEVEL")
		if cfg.LogLevel == "" {
			cfg.LogLevel = "info"
		}
	}

	// Parse session TTL from environment variable (default 5 minutes)
	sessionTTLStr := os.Getenv("SESSION_TTL")
	if sessionTTLStr == "" {
		cfg.SessionTTL = 5 * time.Minute
	} else {
		var err error
		cfg.SessionTTL, err = time.ParseDuration(sessionTTLStr)
		if err != nil {
			log.Fatalf("Invalid SESSION_TTL: %v", err)
		}
	}

	// Initialize logger
	logger = &Logger{
		verbose: cfg.LogLevel == "debug",
	}

	if logger.verbose {
		log.Println("Debug logging enabled")
	}

	app := NewApp(cfg)

	if err := app.Connect(context.Background()); err != nil {
		log.Fatalf("Failed to connect to MQTT broker: %v", err)
	}

	// Register HTTP handlers
	// The /subscribe endpoint handles multiple methods:
	// - POST: Create new session
	// - PUT: Add topics to existing session
	// - DELETE: Remove topics from existing session
	http.HandleFunc("/subscribe", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			app.handleSubscribe(w, r)
		case http.MethodPut:
			app.handleAddTopics(w, r)
		case http.MethodDelete:
			app.handleRemoveTopics(w, r)
		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	http.HandleFunc("/publish", app.handlePublish)
	http.HandleFunc("/events", app.handleEvents)
	http.HandleFunc("/unsubscribe", app.handleUnsubscribe)
	http.HandleFunc("/health", app.handleHealth)

	// Simple root handler
	http.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"service":   "MQTT Bridge",
			"version":   "1.0.0",
			"endpoints": "POST /publish, POST /subscribe, PUT /subscribe?sessionId=..., DELETE /subscribe?sessionId=..., GET /events?sessionId=..., DELETE /unsubscribe?sessionId=..., GET /health",
		})
	})

	log.Printf("Starting HTTP server on %s\n", cfg.HTTPAddr)

	// Create a custom handler that limits request body size
	handler := http.MaxBytesHandler(http.DefaultServeMux, MaxPayloadSize*2) // 2x for safety margin with JSON encoding

	server := &http.Server{
		Addr:           cfg.HTTPAddr,
		Handler:        handler,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   120 * time.Second, // Long timeout for SSE streams
		IdleTimeout:    0,                 // Disable idle timeout for SSE streams
		MaxHeaderBytes: 8192,              // Standard header size limit
	}

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		app.Close()
		log.Fatalf("HTTP server error: %v", err)
	}
}
