package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ivikasavnish/gopubsub"
)

func main() {
	// Create pub-sub instance with max 100 messages per topic in history
	ps := gopubsub.NewPubSub(100)
	defer ps.Close()

	fmt.Println("=== Example 1: Basic Pub-Sub ===")
	basicPubSubExample(ps)

	fmt.Println("\n=== Example 2: Targeted Delivery (Testing Feature) ===")
	targetedDeliveryExample(ps)

	fmt.Println("\n=== Example 3: Consume Message by ID (Debugging) ===")
	consumeByIDExample(ps)

	fmt.Println("\n=== Example 4: Get Messages by Receiver Hash ===")
	getMessagesByHashExample(ps)

	fmt.Println("\n=== Example 5: Topic History ===")
	topicHistoryExample(ps)
}

func basicPubSubExample(ps *gopubsub.PubSub) {
	// Subscribe to a topic
	sub := ps.Subscribe("orders", "", 10)
	defer ps.Unsubscribe(sub)

	fmt.Printf("Subscriber created with hash: %s\n", sub.Hash)

	// Publish a message
	msgID := ps.Publish("orders", map[string]interface{}{
		"order_id": "ORD-001",
		"amount":   99.99,
		"status":   "pending",
	}, nil)

	fmt.Printf("Published message: %s\n", msgID)

	// Receive message
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	msg, err := sub.Receive(ctx)
	if err != nil {
		log.Printf("Error receiving: %v", err)
		return
	}

	fmt.Printf("Received message: %s, Payload: %v\n", msg.ID, msg.Payload)
}

func targetedDeliveryExample(ps *gopubsub.PubSub) {
	// Scenario: Testing a new feature in QA environment
	// Create QA and Production subscribers
	qaSubscriber := ps.Subscribe("user-events", "qa-testing-alice", 10)
	prodSubscriber := ps.Subscribe("user-events", "prod-consumer", 10)
	defer ps.Unsubscribe(qaSubscriber)
	defer ps.Unsubscribe(prodSubscriber)

	fmt.Printf("QA Subscriber: %s\n", qaSubscriber.Hash)
	fmt.Printf("Prod Subscriber: %s\n", prodSubscriber.Hash)

	// Publish message targeted to QA for testing
	qaMsg := ps.PublishTo("user-events", map[string]interface{}{
		"user_id": "user-123",
		"action":  "new_feature_test",
		"data":    "testing new feature",
	}, "qa-testing-alice", map[string]interface{}{
		"env":  "qa",
		"test": true,
	})

	// Publish normal production message (broadcast)
	prodMsg := ps.Publish("user-events", map[string]interface{}{
		"user_id": "user-456",
		"action":  "purchase",
		"amount":  50.00,
	}, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// QA receives targeted message
	msg1, _ := qaSubscriber.Receive(ctx)
	fmt.Printf("QA received targeted message: %s - %v\n", msg1.ID, msg1.Payload)

	// QA also receives broadcast message
	msg2, _ := qaSubscriber.Receive(ctx)
	fmt.Printf("QA received broadcast message: %s\n", msg2.ID)

	// Prod only receives broadcast message
	msg3, _ := prodSubscriber.Receive(ctx)
	fmt.Printf("Prod received broadcast message: %s\n", msg3.ID)

	// Verify prod didn't get QA message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()
	_, err := prodSubscriber.Receive(ctx2)
	if err != nil {
		fmt.Printf("Prod correctly did not receive QA-targeted message (timeout)\n")
	}

	fmt.Printf("\nPublished messages: QA=%s, Broadcast=%s\n", qaMsg, prodMsg)
}

func consumeByIDExample(ps *gopubsub.PubSub) {
	// Scenario: A message was published but you want to debug/test it later
	
	// Publish message
	msgID := ps.Publish("payment-events", map[string]interface{}{
		"transaction_id": "TXN-999",
		"status":         "completed",
		"amount":         250.00,
	}, map[string]interface{}{
		"timestamp": time.Now().Unix(),
	})

	fmt.Printf("Published message ID: %s\n", msgID)

	// Later, in testing or debugging, consume it by ID
	debuggerHash := "debugger-bob"
	msg, err := ps.ConsumeMessageByID(msgID, debuggerHash)
	if err != nil {
		log.Printf("Error consuming message: %v", err)
		return
	}

	fmt.Printf("Consumed message by ID: %s\n", msg.ID)
	fmt.Printf("Payload: %v\n", msg.Payload)
	fmt.Printf("Published at: %v\n", msg.PublishedAt)
	fmt.Printf("Consumed by: %v\n", msg.ConsumedBy)
}

func getMessagesByHashExample(ps *gopubsub.PubSub) {
	receiverHash := "feature-tester-charlie"

	// Publish multiple targeted messages
	ps.PublishTo("feature-a", "Feature A test 1", receiverHash, nil)
	time.Sleep(10 * time.Millisecond)
	ps.PublishTo("feature-a", "Feature A test 2", receiverHash, nil)
	time.Sleep(10 * time.Millisecond)
	ps.PublishTo("feature-b", "Feature B test", receiverHash, nil)
	time.Sleep(10 * time.Millisecond)
	ps.PublishTo("feature-a", "Not for charlie", "someone-else", nil)

	// Get all messages for this receiver
	allMessages := ps.GetMessagesByReceiverHash(receiverHash, "")
	fmt.Printf("Total messages for %s: %d\n", receiverHash, len(allMessages))

	// Get messages for specific topic
	featureAMessages := ps.GetMessagesByReceiverHash(receiverHash, "feature-a")
	fmt.Printf("Messages in feature-a for %s: %d\n", receiverHash, len(featureAMessages))

	for _, msg := range featureAMessages {
		fmt.Printf("  - %s: %v (published: %v)\n", msg.ID, msg.Payload, msg.PublishedAt.Format(time.RFC3339))
	}
}

func topicHistoryExample(ps *gopubsub.PubSub) {
	topic := "logs"

	// Publish some messages
	for i := 1; i <= 5; i++ {
		ps.Publish(topic, fmt.Sprintf("Log entry %d", i), map[string]interface{}{
			"level": "info",
			"seq":   i,
		})
		time.Sleep(10 * time.Millisecond)
	}

	// Get history
	history := ps.GetTopicHistory(topic, 3)
	fmt.Printf("Last 3 messages in %s topic:\n", topic)
	for _, msg := range history {
		fmt.Printf("  - %s: %v\n", msg.ID, msg.Payload)
	}

	// Check message details
	if len(history) > 0 {
		msg := history[0]
		fmt.Printf("\nMessage details:\n")
		fmt.Printf("  ID: %s\n", msg.ID)
		fmt.Printf("  Topic: %s\n", msg.Topic)
		fmt.Printf("  Published: %v\n", msg.PublishedAt.Format(time.RFC3339))
		fmt.Printf("  Metadata: %v\n", msg.Metadata)
	}
}
