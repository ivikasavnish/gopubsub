# Testing and Production Use Cases

## Problem Statement

Traditional pub-sub systems make testing difficult because:
1. **Message Consumption**: Once consumed, messages disappear - hard to replay/debug
2. **Environment Isolation**: Testing new features in production is risky
3. **Debugging**: Can't easily retrieve specific messages that caused issues
4. **Tracing**: Hard to track which consumers processed which messages

## Solution: Receiver Hash + Message ID

This pub-sub system solves these problems with two key features:

### 1. Receiver Hash - Targeted Delivery
Send messages to specific consumers while others on the same topic don't receive them.

### 2. Message ID - Retrieve & Replay
Every message has a unique ID and is stored in history for retrieval and debugging.

---

## Use Case 1: Testing New Features in Production

**Problem**: You want to test a new feature without affecting production consumers.

**Solution**: Use receiver hash to route test messages only to your test consumer.

```go
// Production setup - both QA and Prod listen to same topic
qaConsumer := ps.Subscribe("orders", "qa-test-environment", 100)
prodConsumer := ps.Subscribe("orders", "production-consumer", 100)

// Test your new feature - ONLY QA receives this
ps.Publish("orders", newFeatureData, "qa-test-environment", map[string]interface{}{
    "test": true,
    "feature": "new-payment-flow",
})

// Normal production messages - EVERYONE receives
ps.Publish("orders", normalOrder, "", nil) // Empty hash = broadcast
```

**Benefits**:
- Test in production environment safely
- No separate infrastructure needed
- Production unaffected by test traffic
- Easy A/B testing

---

## Use Case 2: Debugging Production Issues

**Problem**: A message caused an error, but it's already been consumed and disappeared.

**Solution**: Retrieve message by ID from history.

```go
// In your error logs, you capture the message ID
log.Printf("Error processing message: %s", messageID)

// Later, retrieve the exact message for debugging
msg, err := ps.GetMessage(messageID)
if err == nil {
    fmt.Printf("Failed message payload: %v\n", msg.Payload)
    fmt.Printf("Published at: %v\n", msg.PublishedAt)
    fmt.Printf("Consumed by: %v\n", msg.ConsumedBy)
}
```

**Benefits**:
- Debug issues after they occur
- Replay problematic messages
- Audit message consumption

---

## Use Case 3: Finding All Messages for a Receiver

**Problem**: You want to see all messages a specific consumer received.

**Solution**: Query by receiver hash.

```go
// Get all messages targeted to this receiver
messages := ps.GetMessagesByReceiverHash("qa-test-environment", "")

// Or filter by specific topic
orderMessages := ps.GetMessagesByReceiverHash("qa-test-environment", "orders")

for _, msg := range messages {
    fmt.Printf("Message: %s at %v\n", msg.ID, msg.PublishedAt)
}
```

**Benefits**:
- Audit trail for specific consumers
- Debug consumer-specific issues
- Verify targeted delivery

---

## Use Case 4: Message Replay

**Problem**: Need to replay messages for testing or recovery.

**Solution**: Use topic history.

```go
// Get last 100 messages from a topic
history := ps.GetTopicHistory("orders", 100)

// Replay them
for _, msg := range history {
    // Process or re-publish
    processOrder(msg.Payload)
}
```

**Benefits**:
- Disaster recovery
- Testing with real data
- Analysis and auditing

---

## Use Case 5: Gradual Feature Rollout

**Problem**: Roll out features to a subset of users first.

**Solution**: Use receiver hash for canary deployments.

```go
// Route 10% of traffic to new feature consumer
if userID % 10 == 0 {
    ps.Publish("user-events", event, "canary-consumer", map[string]interface{}{
        "canary": true,
    })
} else {
    ps.Publish("user-events", event, "stable-consumer", nil)
}
```

---

## Use Case 6: Environment-Specific Processing

**Problem**: Different environments (dev/staging/prod) need different processing.

**Solution**: Use receiver hash per environment.

```go
// Publisher side
env := os.Getenv("ENV") // "dev", "staging", "prod"
receiverHash := fmt.Sprintf("%s-consumer", env)

ps.Publish("payments", paymentData, receiverHash, map[string]interface{}{
    "env": env,
})

// Consumer side - each environment subscribes with its hash
envHash := fmt.Sprintf("%s-consumer", os.Getenv("ENV"))
sub := ps.Subscribe("payments", envHash, 100)
```

---

## HTTP API Examples

### Publish Message (Broadcast)
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "orders",
    "payload": {"order_id": "123", "amount": 99.99}
  }'
```

### Publish Targeted Message
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "orders",
    "payload": {"order_id": "TEST-456", "amount": 49.99},
    "receiver_hash": "qa-testing",
    "metadata": {"test": true}
  }'
```

### Subscribe (Server-Sent Events)
```bash
# QA consumer
curl -N 'http://localhost:8080/subscribe?topic=orders&hash=qa-testing'

# Production consumer
curl -N 'http://localhost:8080/subscribe?topic=orders&hash=prod-consumer'
```

### Get Message by ID
```bash
curl http://localhost:8080/message/{MESSAGE_ID}
```

### Get All Messages for Receiver
```bash
curl 'http://localhost:8080/messages/by-receiver?hash=qa-testing'
```

### Get Topic History
```bash
curl 'http://localhost:8080/history/orders?limit=50'
```

---

## Best Practices

### 1. Naming Receiver Hashes
Use descriptive names:
- `qa-team-{name}` - For QA testing
- `dev-{feature}-{developer}` - For feature development
- `prod-{service}-{instance}` - For production services
- `staging-{component}` - For staging environment

### 2. Metadata Usage
Add useful debugging info:
```go
ps.Publish(topic, payload, receiverHash, map[string]interface{}{
    "env": "qa",
    "test": true,
    "feature": "new-checkout",
    "version": "v2.1.0",
    "request_id": requestID,
})
```

### 3. Message ID Logging
Always log message IDs for debugging:
```go
msgID := ps.Publish(topic, payload, "", nil)
log.Printf("Published order: msg_id=%s, order_id=%s", msgID, orderID)
```

### 4. History Size
Configure based on your needs:
```go
// High-throughput topics - keep less history
ps := gopubsub.NewPubSub(100)

// Debug/audit topics - keep more history
ps := gopubsub.NewPubSub(10000)
```

---

## Performance Considerations

- **Memory**: Messages are stored in memory (not persistent)
- **History Limit**: Configure `maxHistoryPerTopic` to prevent memory growth
- **Buffer Size**: Set subscriber buffer size based on throughput
- **Thread Safety**: All operations are thread-safe

---

## Migration from Existing Pub-Sub

If you have an existing pub-sub system:

1. **Drop-in replacement**: Same Subscribe/Publish pattern
2. **Add receiver hash**: Pass empty string `""` for broadcast (backward compatible)
3. **Use message IDs**: Start logging returned message IDs
4. **Gradually adopt**: Use targeted delivery for new features only

Example migration:
```go
// Old code
pubsub.Publish(topic, payload)

// New code - backward compatible
ps.Publish(topic, payload, "", nil) // Still broadcasts to all

// New code - with targeting
ps.Publish(topic, payload, "test-consumer", nil) // Only to test consumer
```
