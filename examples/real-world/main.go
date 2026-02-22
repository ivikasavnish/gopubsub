package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ivikasavnish/gopubsub"
)

// Real-world scenario: E-commerce order processing system
// Testing a new shipping calculator without affecting production

func main() {
	ps := gopubsub.NewPubSub(500)
	defer ps.Close()

	// Simulate production and QA environments running simultaneously
	fmt.Println("Starting E-commerce Order Processing Demo")
	fmt.Println("==========================================")
	fmt.Println()

	// Start production consumer
	go productionConsumer(ps)

	// Start QA consumer testing new feature
	go qaConsumerTestingNewFeature(ps)

	// Start publisher simulating orders
	go orderPublisher(ps)

	// Let it run for a bit
	time.Sleep(5 * time.Second)

	// Demonstrate debugging capabilities
	fmt.Println("\n=== Debugging Features ===")
	demonstrateDebugging(ps)

	time.Sleep(2 * time.Second)
}

func productionConsumer(ps *gopubsub.PubSub) {
	sub := ps.Subscribe("orders", "prod-shipping-calculator-v1", 100)
	defer ps.Unsubscribe(sub)

	ctx := context.Background()
	
	for {
		msg, err := sub.Receive(ctx)
		if err != nil {
			return
		}

		order := msg.Payload.(map[string]interface{})
		
		// Old shipping calculation logic
		shippingCost := 10.0
		if amount, ok := order["amount"].(float64); ok && amount > 100 {
			shippingCost = 0.0 // Free shipping over $100
		}

		fmt.Printf("[PROD] Processing order %s - Shipping: $%.2f (OLD LOGIC)\n", 
			order["order_id"], shippingCost)
	}
}

func qaConsumerTestingNewFeature(ps *gopubsub.PubSub) {
	// QA subscribes with specific hash to receive test messages
	sub := ps.Subscribe("orders", "qa-shipping-calculator-v2", 100)
	defer ps.Unsubscribe(sub)

	ctx := context.Background()
	
	for {
		msg, err := sub.Receive(ctx)
		if err != nil {
			return
		}

		order := msg.Payload.(map[string]interface{})
		
		// New shipping calculation logic (being tested)
		shippingCost := 15.0
		if amount, ok := order["amount"].(float64); ok {
			if amount > 150 {
				shippingCost = 0.0 // Free shipping over $150
			} else if amount > 75 {
				shippingCost = 5.0 // Reduced shipping $75-$150
			}
		}

		fmt.Printf("[QA] Testing order %s - Shipping: $%.2f (NEW LOGIC) ✨\n", 
			order["order_id"], shippingCost)
		
		// Simulate processing time
		time.Sleep(100 * time.Millisecond)
	}
}

func orderPublisher(ps *gopubsub.PubSub) {
	orders := []struct {
		id           string
		amount       float64
		targetedToQA bool
	}{
		{"ORD-1001", 50.0, false},  // Production
		{"ORD-TEST-1", 80.0, true}, // QA Test
		{"ORD-1002", 120.0, false}, // Production
		{"ORD-TEST-2", 160.0, true}, // QA Test
		{"ORD-1003", 200.0, false}, // Production
	}

	for _, order := range orders {
		receiverHash := ""
		metadata := map[string]interface{}{}

		if order.targetedToQA {
			receiverHash = "qa-shipping-calculator-v2"
			metadata["test"] = true
			metadata["feature"] = "new-shipping-logic"
		}

		var msgID string
		if order.targetedToQA {
			msgID = ps.PublishTo("orders", map[string]interface{}{
				"order_id": order.id,
				"amount":   order.amount,
				"customer": "customer@example.com",
			}, receiverHash, metadata)
		} else {
			msgID = ps.Publish("orders", map[string]interface{}{
				"order_id": order.id,
				"amount":   order.amount,
				"customer": "customer@example.com",
			}, metadata)
		}

		if order.targetedToQA {
			fmt.Printf("[Publisher] Published TEST order %s (msg: %s) -> QA only\n", 
				order.id, msgID[:8]+"...")
		} else {
			fmt.Printf("[Publisher] Published PROD order %s (msg: %s) -> Broadcast\n", 
				order.id, msgID[:8]+"...")
		}

		time.Sleep(800 * time.Millisecond)
	}
}

func demonstrateDebugging(ps *gopubsub.PubSub) {
	// 1. Get all messages sent to QA
	fmt.Println("\n1. All messages targeted to QA:")
	qaMessages := ps.GetMessagesByReceiverHash("qa-shipping-calculator-v2", "orders")
	fmt.Printf("   Found %d QA test messages\n", len(qaMessages))
	for _, msg := range qaMessages {
		order := msg.Payload.(map[string]interface{})
		fmt.Printf("   - %s: Order %s ($%.2f)\n", 
			msg.ID[:13]+"...", order["order_id"], order["amount"])
	}

	// 2. Get recent order history
	fmt.Println("\n2. Recent order history (all messages):")
	history := ps.GetTopicHistory("orders", 10)
	fmt.Printf("   Found %d total messages in history\n", len(history))
	
	// 3. Demonstrate message retrieval by ID
	if len(history) > 0 {
		fmt.Println("\n3. Retrieve specific message by ID:")
		firstMsg := history[0]
		retrieved, _ := ps.GetMessage(firstMsg.ID)
		fmt.Printf("   Message ID: %s\n", retrieved.ID)
		fmt.Printf("   Payload: %v\n", retrieved.Payload)
		fmt.Printf("   Published: %v\n", retrieved.PublishedAt.Format(time.RFC3339))
		fmt.Printf("   Consumed by: %d consumers\n", len(retrieved.ConsumedBy))
		for consumer, consumedAt := range retrieved.ConsumedBy {
			fmt.Printf("     - %s at %v\n", consumer, consumedAt.Format(time.RFC3339))
		}
	}

	// 4. Check consumption tracking
	fmt.Println("\n4. Consumption tracking:")
	for _, msg := range history {
		if msg.IsConsumedBy("prod-shipping-calculator-v1") {
			fmt.Printf("   ✓ Message %s consumed by production\n", msg.ID[:13]+"...")
		}
		if msg.IsConsumedBy("qa-shipping-calculator-v2") {
			fmt.Printf("   ✓ Message %s consumed by QA\n", msg.ID[:13]+"...")
		}
	}
}
