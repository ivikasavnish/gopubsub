package gopubsub

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
)

var (
	ErrTopicNotFound      = errors.New("topic not found")
	ErrSubscriberNotFound = errors.New("subscriber not found")
	ErrMessageNotFound    = errors.New("message not found")
)

// Message represents a pub-sub message with targeting capability
type Message struct {
	ID            string                 // Unique message ID
	Topic         string                 // Topic name
	Payload       interface{}            // Message payload
	ReceiverHash  string                 // Optional: specific receiver hash for targeted delivery
	Metadata      map[string]interface{} // Additional metadata
	PublishedAt   time.Time              // Timestamp
	ConsumedBy    map[string]time.Time   // Track who consumed it and when
	consumedMutex sync.RWMutex           // Protect consumed tracking
}

// MarkConsumed marks message as consumed by a specific subscriber
func (m *Message) MarkConsumed(subscriberHash string) {
	m.consumedMutex.Lock()
	defer m.consumedMutex.Unlock()
	if m.ConsumedBy == nil {
		m.ConsumedBy = make(map[string]time.Time)
	}
	m.ConsumedBy[subscriberHash] = time.Now()
}

// IsConsumedBy checks if message was consumed by a specific subscriber
func (m *Message) IsConsumedBy(subscriberHash string) bool {
	m.consumedMutex.RLock()
	defer m.consumedMutex.RUnlock()
	_, exists := m.ConsumedBy[subscriberHash]
	return exists
}

// Subscriber represents a subscription to a topic
type Subscriber struct {
	ID           string
	Hash         string        // Unique hash for this subscriber (for targeted messages)
	Topic        string        // Topic subscribed to
	Channel      chan *Message // Channel to receive messages
	FilterFunc   func(*Message) bool
	ctx          context.Context
	cancel       context.CancelFunc
	consumedMsgs map[string]bool // Track consumed message IDs
	msgMutex     sync.RWMutex
}

// PubSub is the main pub-sub broker
type PubSub struct {
	topics      map[string][]*Subscriber
	messages    map[string]*Message // Store messages by ID for retrieval
	msgHistory  map[string][]*Message // Store message history by topic
	mutex       sync.RWMutex
	msgMutex    sync.RWMutex
	maxHistory  int // Maximum messages to keep in history per topic
}

// NewPubSub creates a new pub-sub broker
func NewPubSub(maxHistoryPerTopic int) *PubSub {
	if maxHistoryPerTopic <= 0 {
		maxHistoryPerTopic = 100
	}
	return &PubSub{
		topics:     make(map[string][]*Subscriber),
		messages:   make(map[string]*Message),
		msgHistory: make(map[string][]*Message),
		maxHistory: maxHistoryPerTopic,
	}
}

// Subscribe creates a new subscription to a topic
// receiverHash: optional unique identifier for this subscriber (for targeted messages)
func (ps *PubSub) Subscribe(topic string, receiverHash string, bufferSize int) *Subscriber {
	if bufferSize <= 0 {
		bufferSize = 100
	}

	ctx, cancel := context.WithCancel(context.Background())
	
	if receiverHash == "" {
		receiverHash = uuid.New().String()
	}

	sub := &Subscriber{
		ID:           uuid.New().String(),
		Hash:         receiverHash,
		Topic:        topic,
		Channel:      make(chan *Message, bufferSize),
		ctx:          ctx,
		cancel:       cancel,
		consumedMsgs: make(map[string]bool),
	}

	ps.mutex.Lock()
	ps.topics[topic] = append(ps.topics[topic], sub)
	ps.mutex.Unlock()

	return sub
}

// SubscribeWithFilter creates a subscription with a custom filter function
func (ps *PubSub) SubscribeWithFilter(topic string, receiverHash string, bufferSize int, filter func(*Message) bool) *Subscriber {
	sub := ps.Subscribe(topic, receiverHash, bufferSize)
	sub.FilterFunc = filter
	return sub
}

// Publish publishes a message to all subscribers on a topic (broadcast).
func (ps *PubSub) Publish(topic string, payload interface{}, metadata map[string]interface{}) string {
	return ps.publish(topic, payload, "", metadata)
}

// PublishTo publishes a message targeted to a specific receiver hash.
// Use this for testing or directing a message to a particular subscriber on demand.
func (ps *PubSub) PublishTo(topic string, payload interface{}, receiverHash string, metadata map[string]interface{}) string {
	return ps.publish(topic, payload, receiverHash, metadata)
}

func (ps *PubSub) publish(topic string, payload interface{}, receiverHash string, metadata map[string]interface{}) string {
	msg := &Message{
		ID:           uuid.New().String(),
		Topic:        topic,
		Payload:      payload,
		ReceiverHash: receiverHash,
		Metadata:     metadata,
		PublishedAt:  time.Now(),
		ConsumedBy:   make(map[string]time.Time),
	}

	// Store message
	ps.msgMutex.Lock()
	ps.messages[msg.ID] = msg

	// Add to history
	if ps.msgHistory[topic] == nil {
		ps.msgHistory[topic] = make([]*Message, 0, ps.maxHistory)
	}
	ps.msgHistory[topic] = append(ps.msgHistory[topic], msg)

	// Trim history if needed
	if len(ps.msgHistory[topic]) > ps.maxHistory {
		ps.msgHistory[topic] = ps.msgHistory[topic][1:]
	}
	ps.msgMutex.Unlock()

	// Deliver to subscribers
	ps.mutex.RLock()
	subscribers := ps.topics[topic]
	ps.mutex.RUnlock()

	for _, sub := range subscribers {
		// If targeted, skip subscribers that don't match
		if msg.ReceiverHash != "" && msg.ReceiverHash != sub.Hash {
			continue
		}

		// Apply custom filter if exists
		if sub.FilterFunc != nil && !sub.FilterFunc(msg) {
			continue
		}

		select {
		case sub.Channel <- msg:
		case <-sub.ctx.Done():
		default:
			// Channel full, skip
		}
	}

	return msg.ID
}

// GetMessage retrieves a message by ID (for testing/debugging)
func (ps *PubSub) GetMessage(messageID string) (*Message, error) {
	ps.msgMutex.RLock()
	defer ps.msgMutex.RUnlock()
	
	msg, exists := ps.messages[messageID]
	if !exists {
		return nil, ErrMessageNotFound
	}
	return msg, nil
}

// ConsumeMessageByID allows a subscriber to consume a specific message by ID
// This is useful for testing and debugging
func (ps *PubSub) ConsumeMessageByID(messageID string, subscriberHash string) (*Message, error) {
	ps.msgMutex.RLock()
	msg, exists := ps.messages[messageID]
	ps.msgMutex.RUnlock()

	if !exists {
		return nil, ErrMessageNotFound
	}

	// Check if message is targeted to a different receiver
	if msg.ReceiverHash != "" && msg.ReceiverHash != subscriberHash {
		return nil, errors.New("message not targeted to this receiver")
	}

	// Mark as consumed
	msg.MarkConsumed(subscriberHash)
	
	return msg, nil
}

// GetTopicHistory retrieves message history for a topic
func (ps *PubSub) GetTopicHistory(topic string, limit int) []*Message {
	ps.msgMutex.RLock()
	defer ps.msgMutex.RUnlock()

	history := ps.msgHistory[topic]
	if history == nil {
		return []*Message{}
	}

	if limit <= 0 || limit > len(history) {
		limit = len(history)
	}

	// Return most recent messages
	start := len(history) - limit
	result := make([]*Message, limit)
	copy(result, history[start:])
	
	return result
}

// GetMessagesByReceiverHash retrieves all messages targeted to a specific receiver
func (ps *PubSub) GetMessagesByReceiverHash(receiverHash string, topic string) []*Message {
	ps.msgMutex.RLock()
	defer ps.msgMutex.RUnlock()

	var messages []*Message
	
	if topic != "" {
		// Filter by specific topic
		for _, msg := range ps.msgHistory[topic] {
			if msg.ReceiverHash == receiverHash {
				messages = append(messages, msg)
			}
		}
	} else {
		// Search all topics
		for _, msg := range ps.messages {
			if msg.ReceiverHash == receiverHash {
				messages = append(messages, msg)
			}
		}
	}
	
	return messages
}

// Unsubscribe removes a subscriber
func (ps *PubSub) Unsubscribe(sub *Subscriber) error {
	ps.mutex.Lock()
	defer ps.mutex.Unlock()

	subscribers, exists := ps.topics[sub.Topic]
	if !exists {
		return ErrTopicNotFound
	}

	for i, s := range subscribers {
		if s.ID == sub.ID {
			// Cancel context
			s.cancel()
			// Close channel
			close(s.Channel)
			// Remove from slice
			ps.topics[sub.Topic] = append(subscribers[:i], subscribers[i+1:]...)
			return nil
		}
	}

	return ErrSubscriberNotFound
}

// Close closes the pub-sub system and all subscriptions
func (ps *PubSub) Close() {
	ps.mutex.Lock()
	defer ps.mutex.Unlock()

	for _, subscribers := range ps.topics {
		for _, sub := range subscribers {
			sub.cancel()
			close(sub.Channel)
		}
	}
	
	ps.topics = make(map[string][]*Subscriber)
}

// GetSubscriberCount returns the number of subscribers for a topic
func (ps *PubSub) GetSubscriberCount(topic string) int {
	ps.mutex.RLock()
	defer ps.mutex.RUnlock()
	return len(ps.topics[topic])
}

// ListTopics returns all active topics
func (ps *PubSub) ListTopics() []string {
	ps.mutex.RLock()
	defer ps.mutex.RUnlock()
	
	topics := make([]string, 0, len(ps.topics))
	for topic := range ps.topics {
		topics = append(topics, topic)
	}
	return topics
}

// Receive is a helper method for subscribers to receive messages
func (s *Subscriber) Receive(ctx context.Context) (*Message, error) {
	select {
	case msg, ok := <-s.Channel:
		if !ok {
			return nil, errors.New("channel closed")
		}
		// Mark as consumed
		msg.MarkConsumed(s.Hash)
		
		s.msgMutex.Lock()
		s.consumedMsgs[msg.ID] = true
		s.msgMutex.Unlock()
		
		return msg, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, errors.New("subscriber closed")
	}
}

// HasConsumed checks if this subscriber has already consumed a message
func (s *Subscriber) HasConsumed(messageID string) bool {
	s.msgMutex.RLock()
	defer s.msgMutex.RUnlock()
	return s.consumedMsgs[messageID]
}
