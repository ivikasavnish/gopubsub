package gopubsub

import (
	"context"
	"testing"
	"time"
)

func TestBasicPubSub(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	// Subscribe to topic
	sub := ps.Subscribe("test-topic", "", 10)
	defer ps.Unsubscribe(sub)

	// Publish message
	msgID := ps.Publish("test-topic", "Hello World", nil)

	// Receive message
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	msg, err := sub.Receive(ctx)
	if err != nil {
		t.Fatalf("Failed to receive message: %v", err)
	}

	if msg.ID != msgID {
		t.Errorf("Expected message ID %s, got %s", msgID, msg.ID)
	}

	if msg.Payload != "Hello World" {
		t.Errorf("Expected payload 'Hello World', got %v", msg.Payload)
	}
}

func TestTargetedDelivery(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	// Create two subscribers with specific hashes
	sub1 := ps.Subscribe("orders", "receiver-qa-team", 10)
	sub2 := ps.Subscribe("orders", "receiver-prod", 10)
	defer ps.Unsubscribe(sub1)
	defer ps.Unsubscribe(sub2)

	// Publish message targeted to QA team
	msgID1 := ps.PublishTo("orders", map[string]interface{}{
		"order_id": "12345",
		"amount":   100.50,
	}, "receiver-qa-team", map[string]interface{}{
		"env": "testing",
	})

	// Publish message targeted to production
	msgID2 := ps.PublishTo("orders", map[string]interface{}{
		"order_id": "67890",
		"amount":   200.00,
	}, "receiver-prod", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Sub1 (QA) should receive only message 1
	msg1, err := sub1.Receive(ctx)
	if err != nil {
		t.Fatalf("Sub1 failed to receive: %v", err)
	}
	if msg1.ID != msgID1 {
		t.Errorf("Sub1 expected message %s, got %s", msgID1, msg1.ID)
	}

	// Sub2 (prod) should receive only message 2
	msg2, err := sub2.Receive(ctx)
	if err != nil {
		t.Fatalf("Sub2 failed to receive: %v", err)
	}
	if msg2.ID != msgID2 {
		t.Errorf("Sub2 expected message %s, got %s", msgID2, msg2.ID)
	}

	// Verify sub1 doesn't receive sub2's message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()
	_, err = sub1.Receive(ctx2)
	if err == nil {
		t.Error("Sub1 should not receive prod message")
	}
}

func TestConsumeMessageByID(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	subscriberHash := "test-subscriber-123"

	// Publish a message without anyone subscribed
	msgID := ps.Publish("events", "test payload", map[string]interface{}{
		"test": true,
	})

	// Later, retrieve and consume the message by ID
	msg, err := ps.ConsumeMessageByID(msgID, subscriberHash)
	if err != nil {
		t.Fatalf("Failed to consume message by ID: %v", err)
	}

	if msg.Payload != "test payload" {
		t.Errorf("Expected payload 'test payload', got %v", msg.Payload)
	}

	// Verify it was marked as consumed
	if !msg.IsConsumedBy(subscriberHash) {
		t.Error("Message should be marked as consumed")
	}
}

func TestGetTopicHistory(t *testing.T) {
	ps := NewPubSub(10)
	defer ps.Close()

	topic := "analytics"

	// Publish multiple messages
	for i := 0; i < 15; i++ {
		ps.Publish(topic, i, nil)
	}

	// Get last 5 messages
	history := ps.GetTopicHistory(topic, 5)
	if len(history) != 5 {
		t.Errorf("Expected 5 messages, got %d", len(history))
	}

	// Verify we got the most recent ones (10-14)
	if history[0].Payload.(int) != 10 {
		t.Errorf("Expected first message to be 10, got %v", history[0].Payload)
	}

	// Get all messages (should be limited to maxHistory=10)
	allHistory := ps.GetTopicHistory(topic, 0)
	if len(allHistory) != 10 {
		t.Errorf("Expected 10 messages (max history), got %d", len(allHistory))
	}
}

func TestGetMessagesByReceiverHash(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	receiverHash := "dev-team-alice"

	// Publish targeted messages
	ps.PublishTo("notifications", "Message 1", receiverHash, nil)
	ps.PublishTo("notifications", "Message 2", "someone-else", nil)
	ps.PublishTo("alerts", "Message 3", receiverHash, nil)
	ps.PublishTo("notifications", "Message 4", receiverHash, nil)

	// Get all messages for this receiver across all topics
	messages := ps.GetMessagesByReceiverHash(receiverHash, "")
	if len(messages) != 3 {
		t.Errorf("Expected 3 messages for receiver, got %d", len(messages))
	}

	// Get messages for specific topic
	topicMessages := ps.GetMessagesByReceiverHash(receiverHash, "notifications")
	if len(topicMessages) != 2 {
		t.Errorf("Expected 2 messages for receiver in notifications topic, got %d", len(topicMessages))
	}
}

func TestBroadcastAndTargeted(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	sub1 := ps.Subscribe("events", "subscriber-1", 10)
	sub2 := ps.Subscribe("events", "subscriber-2", 10)
	defer ps.Unsubscribe(sub1)
	defer ps.Unsubscribe(sub2)

	// Broadcast message (no receiver hash)
	ps.Publish("events", "broadcast message", nil)

	// Targeted message
	ps.PublishTo("events", "targeted message", "subscriber-1", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Both should receive broadcast
	msg1, _ := sub1.Receive(ctx)
	msg2, _ := sub2.Receive(ctx)

	if msg1.Payload != "broadcast message" {
		t.Error("Sub1 should receive broadcast")
	}
	if msg2.Payload != "broadcast message" {
		t.Error("Sub2 should receive broadcast")
	}

	// Only sub1 should receive targeted message
	msg3, _ := sub1.Receive(ctx)
	if msg3.Payload != "targeted message" {
		t.Error("Sub1 should receive targeted message")
	}

	// Sub2 should not receive targeted message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()
	_, err := sub2.Receive(ctx2)
	if err == nil {
		t.Error("Sub2 should not receive targeted message")
	}
}

func TestMultipleTopics(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	sub1 := ps.Subscribe("topic1", "sub1", 10)
	sub2 := ps.Subscribe("topic2", "sub2", 10)
	defer ps.Unsubscribe(sub1)
	defer ps.Unsubscribe(sub2)

	ps.Publish("topic1", "message for topic1", nil)
	ps.Publish("topic2", "message for topic2", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	msg1, _ := sub1.Receive(ctx)
	msg2, _ := sub2.Receive(ctx)

	if msg1.Topic != "topic1" {
		t.Errorf("Expected topic1, got %s", msg1.Topic)
	}
	if msg2.Topic != "topic2" {
		t.Errorf("Expected topic2, got %s", msg2.Topic)
	}
}

func TestCustomFilter(t *testing.T) {
	ps := NewPubSub(100)
	defer ps.Close()

	// Subscribe with filter: only messages with priority > 5
	sub := ps.SubscribeWithFilter("filtered", "sub1", 10, func(m *Message) bool {
		if priority, ok := m.Metadata["priority"].(int); ok {
			return priority > 5
		}
		return false
	})
	defer ps.Unsubscribe(sub)

	// Publish messages with different priorities
	ps.Publish("filtered", "low priority", map[string]interface{}{"priority": 3})
	ps.Publish("filtered", "high priority", map[string]interface{}{"priority": 8})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	msg, err := sub.Receive(ctx)
	if err != nil {
		t.Fatalf("Failed to receive: %v", err)
	}

	if msg.Payload != "high priority" {
		t.Errorf("Expected high priority message, got %v", msg.Payload)
	}

	// Should not receive low priority message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()
	_, err = sub.Receive(ctx2)
	if err == nil {
		t.Error("Should not receive low priority message")
	}
}
