# gopubsub — Go Pub-Sub with Optional Targeted Delivery

A lightweight, in-memory pub-sub library for Go. Publishing to a topic is the default, simple operation. Targeted delivery to a specific receiver is an optional, on-demand feature — useful for testing or directing messages to a particular consumer without touching the rest.

## The Problem

In many pub-sub systems, you eventually need to test a new feature alongside a live production consumer. The challenge: how do you send test messages to your QA subscriber **without** production receiving them, and without running a separate broker or environment?

Common workarounds — topic suffixes (`orders-qa`), environment flags in payload, duplicate infrastructure — are fragile and pollute your production code.

## The Solution

`gopubsub` separates two distinct publish modes:

| Method | When to use |
|--------|-------------|
| `Publish(topic, payload, metadata)` | Normal use — broadcasts to **all** subscribers on the topic |
| `PublishTo(topic, payload, receiverHash, metadata)` | Targeted — delivers **only** to the subscriber with that hash |

Subscribers register with an optional hash. A message published with `PublishTo("orders", ..., "qa-team")` reaches only the subscriber whose hash is `"qa-team"`. All other subscribers are skipped. Broadcast messages reach everyone.

This means QA and production can subscribe to the same topic simultaneously. Production publishes broadcast messages. A tester publishes targeted messages — production never sees them.

## Installation

```bash
go get github.com/vikasavn/gopubsub
```

## Quick Start — General Use

```go
ps := gopubsub.NewPubSub(100)
defer ps.Close()

sub := ps.Subscribe("orders", "", 10) // "" = auto-assigned hash
defer ps.Unsubscribe(sub)

ps.Publish("orders", map[string]interface{}{
    "order_id": "12345",
    "amount":   99.99,
}, nil)

msg, _ := sub.Receive(context.Background())
fmt.Printf("Received: %v\n", msg.Payload)
```

## Targeted Delivery — Testing / On Demand

```go
ps := gopubsub.NewPubSub(100)

// Production subscriber
prod := ps.Subscribe("orders", "prod-processor", 10)

// QA subscriber testing a new feature
qa := ps.Subscribe("orders", "qa-processor", 10)

// Normal production message — both receive it
ps.Publish("orders", "Normal Order #1001", nil)

// Test message — ONLY qa receives it, prod is unaffected
ps.PublishTo("orders", "Test Order #9999", "qa-processor", map[string]interface{}{
    "test":    true,
    "feature": "new-checkout-flow",
})
```

Production is never interrupted. QA gets both the broadcast and the targeted test message.

## API Reference

### Core — publishing

```go
// Broadcast to all subscribers on the topic
ps.Publish(topic string, payload interface{}, metadata map[string]interface{}) string

// Deliver only to the subscriber matching receiverHash
ps.PublishTo(topic string, payload interface{}, receiverHash string, metadata map[string]interface{}) string
```

### Subscribing

```go
// Subscribe to a topic. Pass "" for receiverHash to get an auto-generated one.
ps.Subscribe(topic, receiverHash string, bufferSize int) *Subscriber

// Subscribe with a filter function — only matching messages are delivered
ps.SubscribeWithFilter(topic, receiverHash string, bufferSize int, filter func(*Message) bool) *Subscriber
```

### Debugging / Inspection

```go
// Retrieve a stored message by ID
ps.GetMessage(messageID string) (*Message, error)

// Retrieve and mark as consumed (useful for testing without an active subscriber)
ps.ConsumeMessageByID(messageID, subscriberHash string) (*Message, error)

// Get recent messages for a topic
ps.GetTopicHistory(topic string, limit int) []*Message

// Find all targeted messages for a specific receiver
ps.GetMessagesByReceiverHash(receiverHash, topic string) []*Message
```

### Subscriber

```go
sub.Receive(ctx context.Context) (*Message, error)
sub.HasConsumed(messageID string) bool
```

### Message fields

| Field | Description |
|-------|-------------|
| `ID` | Unique identifier |
| `Topic` | Topic name |
| `Payload` | Any value |
| `ReceiverHash` | Set when published via `PublishTo`, empty for broadcasts |
| `Metadata` | Arbitrary key-value map |
| `PublishedAt` | Timestamp |
| `ConsumedBy` | Map of subscriber hash → consumed-at time |

## More Examples

### Custom filter

```go
sub := ps.SubscribeWithFilter("alerts", "receiver1", 10, func(m *gopubsub.Message) bool {
    priority, ok := m.Metadata["priority"].(string)
    return ok && priority == "high"
})

ps.Publish("alerts", "Low alert", map[string]interface{}{"priority": "low"})
ps.Publish("alerts", "High alert", map[string]interface{}{"priority": "high"})
// sub only receives "High alert"
```

### Consume by ID (no active subscriber needed)

```go
msgID := ps.Publish("events", "some payload", nil)

// Later, in a test or debug session
msg, err := ps.ConsumeMessageByID(msgID, "debug-session-1")
fmt.Printf("Payload: %v\n", msg.Payload)
fmt.Printf("Consumed by: %v\n", msg.ConsumedBy)
```

### Topic history replay

```go
for i := 0; i < 10; i++ {
    ps.Publish("logs", fmt.Sprintf("entry %d", i), nil)
}

history := ps.GetTopicHistory("logs", 5) // last 5
```

## Running Examples

```bash
go run ./examples/
go run ./examples/production-testing/
go run ./examples/real-world/
go run ./cmd/cli/        # interactive CLI
```

## Running Tests

```bash
go test -v ./...
```

## Architecture

- **In-memory** — no external dependencies, no broker process
- **Thread-safe** — mutexes on all shared state
- **Buffered channels** — publishers never block (up to buffer size)
- **Context-aware** — receivers support cancellation and timeouts
- **Configurable history** — `maxHistoryPerTopic` caps memory per topic

## License

MIT
