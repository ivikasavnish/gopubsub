package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"github.com/ivikasavnish/gopubsub"
)

var ps *gopubsub.PubSub

func main() {
	// Initialize pub-sub with history of 1000 messages per topic
	ps = gopubsub.NewPubSub(1000)
	defer ps.Close()

	// Register HTTP handlers
	http.HandleFunc("/publish", publishHandler)
	http.HandleFunc("/subscribe", subscribeHandler)
	http.HandleFunc("/message/", getMessageHandler)
	http.HandleFunc("/messages/by-receiver", getMessagesByReceiverHandler)
	http.HandleFunc("/history/", topicHistoryHandler)

	fmt.Println("Pub-Sub HTTP Server starting on :8080")
	fmt.Println("\nEndpoints:")
	fmt.Println("  POST   /publish                   - Publish a message")
	fmt.Println("  GET    /subscribe?topic=X&hash=Y  - Subscribe (SSE stream)")
	fmt.Println("  GET    /message/{id}              - Get message by ID")
	fmt.Println("  GET    /messages/by-receiver?hash=X[&topic=Y] - Get messages by receiver")
	fmt.Println("  GET    /history/{topic}?limit=N   - Get topic history")
	
	log.Fatal(http.ListenAndServe(":8080", nil))
}

type PublishRequest struct {
	Topic        string                 `json:"topic"`
	Payload      interface{}            `json:"payload"`
	ReceiverHash string                 `json:"receiver_hash,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
}

type PublishResponse struct {
	MessageID string `json:"message_id"`
	Topic     string `json:"topic"`
	Success   bool   `json:"success"`
}

// POST /publish
func publishHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req PublishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.Topic == "" {
		http.Error(w, "Topic is required", http.StatusBadRequest)
		return
	}

	var msgID string
	if req.ReceiverHash != "" {
		msgID = ps.PublishTo(req.Topic, req.Payload, req.ReceiverHash, req.Metadata)
	} else {
		msgID = ps.Publish(req.Topic, req.Payload, req.Metadata)
	}

	resp := PublishResponse{
		MessageID: msgID,
		Topic:     req.Topic,
		Success:   true,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// GET /subscribe?topic=X&hash=Y - Server-Sent Events
func subscribeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	topic := r.URL.Query().Get("topic")
	receiverHash := r.URL.Query().Get("hash")

	if topic == "" {
		http.Error(w, "Topic parameter is required", http.StatusBadRequest)
		return
	}

	// Set SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	sub := ps.Subscribe(topic, receiverHash, 50)
	defer ps.Unsubscribe(sub)

	fmt.Fprintf(w, "data: {\"type\":\"connected\",\"subscriber_hash\":\"%s\",\"topic\":\"%s\"}\n\n", sub.Hash, topic)
	flusher.Flush()

	ctx := r.Context()

	for {
		msg, err := sub.Receive(ctx)
		if err != nil {
			return
		}

		data, _ := json.Marshal(map[string]interface{}{
			"type":          "message",
			"message_id":    msg.ID,
			"topic":         msg.Topic,
			"payload":       msg.Payload,
			"receiver_hash": msg.ReceiverHash,
			"metadata":      msg.Metadata,
			"published_at":  msg.PublishedAt,
		})

		fmt.Fprintf(w, "data: %s\n\n", data)
		flusher.Flush()
	}
}

// GET /message/{id}
func getMessageHandler(w http.ResponseWriter, r *http.Request) {
	messageID := r.URL.Path[len("/message/"):]
	if messageID == "" {
		http.Error(w, "Message ID is required", http.StatusBadRequest)
		return
	}

	msg, err := ps.GetMessage(messageID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(msg)
}

// GET /messages/by-receiver?hash=X&topic=Y
func getMessagesByReceiverHandler(w http.ResponseWriter, r *http.Request) {
	receiverHash := r.URL.Query().Get("hash")
	topic := r.URL.Query().Get("topic")

	if receiverHash == "" {
		http.Error(w, "Receiver hash is required", http.StatusBadRequest)
		return
	}

	messages := ps.GetMessagesByReceiverHash(receiverHash, topic)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"receiver_hash": receiverHash,
		"topic":         topic,
		"count":         len(messages),
		"messages":      messages,
	})
}

// GET /history/{topic}?limit=N
func topicHistoryHandler(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Path[len("/history/"):]
	if topic == "" {
		http.Error(w, "Topic is required", http.StatusBadRequest)
		return
	}

	limit := 10
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		fmt.Sscanf(limitStr, "%d", &limit)
	}

	history := ps.GetTopicHistory(topic, limit)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"topic":    topic,
		"limit":    limit,
		"count":    len(history),
		"messages": history,
	})
}
