# Quick Reference Guide

## Installation

```bash
cd gopubsub
go get github.com/google/uuid
go test -v  # Run tests
```

## Core Concepts

### 1. Message ID
Every message gets a unique UUID that you can use to retrieve it later.

### 2. Receiver Hash
Optional identifier that determines who can receive a message:
- **Empty string `""`**: Broadcast to ALL subscribers (default)
- **Specific hash**: Only subscribers with matching hash receive it

### 3. Message History
All messages are kept in memory (up to configured limit) for debugging and replay.

---

## Quick API Reference

### Create Pub-Sub
```go
ps := gopubsub.NewPubSub(100) // Keep 100 messages per topic
defer ps.Close()
```

### Subscribe
```go
// Basic subscription (broadcast messages only)
sub := ps.Subscribe("orders", "", 10)

// Subscription with receiver hash (receives broadcast + targeted)
sub := ps.Subscribe("orders", "qa-testing-alice", 10)

// With custom filter
sub := ps.SubscribeWithFilter("orders", "receiver1", 10, func(m *gopubsub.Message) bool {
    return m.Metadata["priority"] == "high"
})
```

### Publish
```go
// Broadcast to all subscribers
msgID := ps.Publish("orders", payload, "", nil)

// Target specific receiver (only they receive it)
msgID := ps.Publish("orders", payload, "qa-testing-alice", metadata)

// With metadata
msgID := ps.Publish("orders", payload, "", map[string]interface{}{
    "priority": "high",
    "source": "api",
})
```

### Receive Messages
```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

msg, err := sub.Receive(ctx)
if err != nil {
    log.Printf("Error: %v", err)
}
```

### Debugging Features

```go
// Get message by ID
msg, err := ps.GetMessage(messageID)

// Consume specific message by ID (for testing)
msg, err := ps.ConsumeMessageByID(messageID, "my-subscriber-hash")

// Get all messages for a receiver
messages := ps.GetMessagesByReceiverHash("qa-testing-alice", "")

// Get messages for receiver on specific topic
messages := ps.GetMessagesByReceiverHash("qa-testing-alice", "orders")

// Get topic history
history := ps.GetTopicHistory("orders", 50) // Last 50 messages
```

---

## Common Patterns

### Pattern 1: Test in Production
```go
// Publisher
if isTestOrder(order) {
    ps.Publish("orders", order, "qa-testing", map[string]interface{}{"test": true})
} else {
    ps.Publish("orders", order, "", nil)
}

// Consumers
qaConsumer := ps.Subscribe("orders", "qa-testing", 100)  // Gets test + broadcast
prodConsumer := ps.Subscribe("orders", "prod", 100)      // Gets broadcast only
```

### Pattern 2: Environment-based Routing
```go
env := os.Getenv("ENV") // "dev", "staging", "prod"
receiverHash := fmt.Sprintf("%s-consumer", env)

// Publisher
ps.Publish("events", event, receiverHash, nil)

// Consumer
sub := ps.Subscribe("events", receiverHash, 100)
```

### Pattern 3: Debugging Failed Message
```go
// In error handler, log message ID
log.Printf("Failed to process message: %s", msg.ID)

// Later, retrieve and inspect
failedMsg, _ := ps.GetMessage(messageID)
fmt.Printf("Failed payload: %v\n", failedMsg.Payload)
fmt.Printf("Consumed by: %v\n", failedMsg.ConsumedBy)
```

### Pattern 4: Message Replay
```go
// Get historical messages
history := ps.GetTopicHistory("orders", 100)

// Replay them
for _, msg := range history {
    if !msg.IsConsumedBy("my-consumer-id") {
        processMessage(msg)
    }
}
```

---

## Testing Scenarios

### Test New Feature Safely
```bash
# 1. Start your app with production consumer
# 2. Start test consumer with unique hash
# 3. Publish test messages with receiver hash
# 4. Only test consumer processes them
# 5. Production unaffected
```

### Debug Production Issue
```bash
# 1. Customer reports issue with order ORD-123
# 2. Search logs for message ID
# 3. Retrieve message: ps.GetMessage(messageID)
# 4. Inspect payload, metadata, consumption tracking
# 5. Replay if needed
```

### Verify Message Delivery
```bash
# 1. Publish message, get message ID
# 2. Check consumption: msg.ConsumedBy
# 3. See which consumers processed it and when
```

---

## Examples

Run the examples:
```bash
# Basic examples
go run examples/main.go

# Real-world e-commerce scenario
go run examples/real-world/main.go

# HTTP API server
go run examples/http-server/main.go
# Then test with: ./examples/http-server/test-api.sh
```

---

## Key Advantages

✅ **Zero Message Loss**: Messages stored in history  
✅ **Targeted Testing**: Test features without affecting production  
✅ **Easy Debugging**: Retrieve any message by ID  
✅ **Consumption Tracking**: See who processed what and when  
✅ **Thread-Safe**: Concurrent access protected  
✅ **No Dependencies**: Pure Go, just needs google/uuid  
✅ **Simple API**: Easy to integrate into existing systems  

---

## Limitations

⚠️ **In-Memory Only**: Messages not persisted to disk  
⚠️ **History Limit**: Old messages discarded when limit reached  
⚠️ **Single Process**: Not distributed (use Redis/Kafka for multi-node)  

For persistent, distributed pub-sub, consider this as a local/testing layer with external system for production.
