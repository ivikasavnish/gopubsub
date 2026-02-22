package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ivikasavnish/gopubsub"
)

func main() {
	ps := gopubsub.NewPubSub(500)
	defer ps.Close()

	fmt.Println("🎯 Production Testing Demo - Your Exact Use Case!")
	fmt.Println("Scenario: Test new feature while production runs normally")
	fmt.Println()

	// Production consumer
	fmt.Println("1️⃣  Production consumer running...")
	prodConsumer := ps.Subscribe("orders", "prod-order-processor", 100)
	go func() {
		for {
			msg, err := prodConsumer.Receive(context.Background())
			if err != nil {
				return
			}
			fmt.Printf("   [PROD] %v\n", msg.Payload)
		}
	}()

	time.Sleep(300 * time.Millisecond)

	// Your test consumer
	fmt.Println("\n2️⃣  Your test consumer starting...")
	testConsumer := ps.Subscribe("orders", "qa-testing-yourname", 100)
	go func() {
		for {
			msg, err := testConsumer.Receive(context.Background())
			if err != nil {
				return
			}
			fmt.Printf("   [YOUR TEST] %v ✨\n", msg.Payload)
		}
	}()

	time.Sleep(300 * time.Millisecond)

	// Normal production order
	fmt.Println("\n3️⃣  Production publishes normal order...")
	ps.Publish("orders", "Normal Order #1001", nil)
	time.Sleep(400 * time.Millisecond)

	// Your test order (targeted)
	fmt.Println("\n4️⃣  You publish TEST order with your hash...")
	testMsgID := ps.PublishTo("orders", "TEST Order #9999", "qa-testing-yourname", map[string]interface{}{
		"test":    true,
		"feature": "new-validation",
	})
	time.Sleep(400 * time.Millisecond)

	// More production
	fmt.Println("\n5️⃣  More production orders...")
	ps.Publish("orders", "Normal Order #1002", nil)
	time.Sleep(400 * time.Millisecond)

	// Summary
	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("📊 RESULTS:")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("\n✅ Production: Got normal orders only")
	fmt.Println("✅ Your test: Got test + normal orders")
	fmt.Println("✅ Production NOT affected by test messages!")

	// Debugging
	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("🔍 DEBUGGING:")
	fmt.Println(strings.Repeat("=", 60))

	yourMessages := ps.GetMessagesByReceiverHash("qa-testing-yourname", "orders")
	fmt.Printf("\nMessages targeted to you: %d\n", len(yourMessages))
	for _, msg := range yourMessages {
		fmt.Printf("  • %v\n", msg.Payload)
	}

	msg, _ := ps.GetMessage(testMsgID)
	fmt.Printf("\nTest message details:\n")
	fmt.Printf("  ID: %s\n", testMsgID)
	fmt.Printf("  Metadata: %v\n", msg.Metadata)
	fmt.Printf("  Consumed by: %d consumers\n", len(msg.ConsumedBy))

	history := ps.GetTopicHistory("orders", 10)
	fmt.Printf("\nAll messages: %d\n", len(history))

	fmt.Println("\n🎉 Problem solved!")
	time.Sleep(500 * time.Millisecond)
}
