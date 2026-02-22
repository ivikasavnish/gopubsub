# gopubsub

A lightweight, in-memory pub-sub library for Go. Simple to use in the general case — with optional targeted delivery built in for testing and on-demand routing.

```bash
go get github.com/ivikasavnish/gopubsub
```

---

## The Problem

You have a running system. Producers publish events. Consumers process them. Now you need to test a new consumer — a new version of a service, a QA environment, a debug listener — **alongside** the production consumer, on the **same topic**, without production ever seeing your test messages.

The usual workarounds:

- **Separate topics** (`orders-qa`, `orders-prod`) — forces producers to know about environments. Couples publisher logic to deployment topology.
- **Payload flags** (`"test": true`) — every consumer now has to check and filter. One missed check and test data lands in production.
- **Separate brokers / environments** — heavy. Hard to reproduce real traffic. Slow feedback loop.

None of these are clean. The problem is that the pub-sub system has no first-class concept of *"this message is for one specific receiver, not the whole topic."*

## The Solution

`gopubsub` makes targeted delivery a first-class, optional feature.

**Publishing to a topic** (the default, what you do 99% of the time):

```go
ps.Publish("orders", payload, metadata)
```

All subscribers on `"orders"` receive it. No receiver hash required.

**Publishing to a specific receiver** (for testing, debugging, or on-demand routing):

```go
ps.PublishTo("orders", payload, "qa-consumer", metadata)
```

Only the subscriber registered with hash `"qa-consumer"` receives it. Production consumers are untouched.

Both coexist on the same topic. The publisher decides — no filter code needed in consumers.

---

## Install

```bash
go get github.com/ivikasavnish/gopubsub
```

Requires Go 1.23+.

---

## Usage

### Basic — broadcast to all subscribers

```go
package main

import (
    "context"
    "fmt"

    "github.com/ivikasavnish/gopubsub"
)

func main() {
    ps := gopubsub.NewPubSub(100) // keep last 100 messages per topic
    defer ps.Close()

    sub := ps.Subscribe("orders", "", 10)
    defer ps.Unsubscribe(sub)

    ps.Publish("orders", map[string]interface{}{
        "order_id": "ORD-001",
        "amount":   99.99,
    }, nil)

    msg, err := sub.Receive(context.Background())
    if err != nil {
        panic(err)
    }
    fmt.Printf("Received: %v\n", msg.Payload)
}
```

### Multiple subscribers

```go
sub1 := ps.Subscribe("events", "", 10)
sub2 := ps.Subscribe("events", "", 10)

ps.Publish("events", "hello", nil)

// Both sub1 and sub2 receive "hello"
```

### Targeted delivery — testing a new consumer in production

```go
// Production consumer — live
prod := ps.Subscribe("orders", "prod-v1", 100)

// QA consumer — testing new logic on the same topic
qa := ps.Subscribe("orders", "qa-v2", 100)

// Normal production message — both receive it
ps.Publish("orders", map[string]interface{}{
    "order_id": "ORD-1001",
    "amount":   50.00,
}, nil)

// Test message — ONLY qa receives it; prod is completely unaffected
ps.PublishTo("orders", map[string]interface{}{
    "order_id": "TEST-001",
    "amount":   0.01,
}, "qa-v2", map[string]interface{}{
    "test":    true,
    "feature": "new-discount-engine",
})
```

### Filter messages on subscribe

```go
sub := ps.SubscribeWithFilter("alerts", "", 10, func(m *gopubsub.Message) bool {
    priority, ok := m.Metadata["priority"].(string)
    return ok && priority == "high"
})

ps.Publish("alerts", "routine check", map[string]interface{}{"priority": "low"})
ps.Publish("alerts", "disk full",     map[string]interface{}{"priority": "high"})

// sub only receives "disk full"
```

### Retrieve a message by ID

Useful for debugging without an active subscriber:

```go
msgID := ps.Publish("payments", "txn-payload", nil)

// later, in a test or debug session
msg, err := ps.ConsumeMessageByID(msgID, "debug-session")
fmt.Printf("Payload: %v\n", msg.Payload)
fmt.Printf("Published at: %v\n", msg.PublishedAt)
```

### Topic history replay

```go
// inspect recent messages without subscribing
history := ps.GetTopicHistory("orders", 20)
for _, msg := range history {
    fmt.Printf("[%s] %v\n", msg.PublishedAt.Format(time.RFC3339), msg.Payload)
}
```

### Find all messages for a specific receiver

```go
messages := ps.GetMessagesByReceiverHash("qa-v2", "orders")
fmt.Printf("%d targeted messages found\n", len(messages))
```

---

## API

### `PubSub`

```go
gopubsub.NewPubSub(maxHistoryPerTopic int) *PubSub
```

| Method | Description |
|--------|-------------|
| `Publish(topic, payload, metadata)` | Broadcast to all subscribers on the topic |
| `PublishTo(topic, payload, receiverHash, metadata)` | Deliver only to the matching subscriber |
| `Subscribe(topic, receiverHash, bufferSize)` | Subscribe; pass `""` for an auto-generated hash |
| `SubscribeWithFilter(topic, receiverHash, bufferSize, filterFn)` | Subscribe with a filter predicate |
| `Unsubscribe(sub)` | Remove a subscriber |
| `Close()` | Shut down all subscriptions |
| `GetMessage(id)` | Retrieve any stored message by ID |
| `ConsumeMessageByID(id, hash)` | Retrieve and mark consumed |
| `GetTopicHistory(topic, limit)` | Last N messages on a topic |
| `GetMessagesByReceiverHash(hash, topic)` | All targeted messages for a receiver |
| `GetSubscriberCount(topic)` | Number of active subscribers |
| `ListTopics()` | All topics with active subscribers |

### `Subscriber`

```go
sub.Receive(ctx context.Context) (*Message, error)
sub.HasConsumed(messageID string) bool
```

### `Message`

| Field | Type | Description |
|-------|------|-------------|
| `ID` | `string` | Unique identifier (UUID) |
| `Topic` | `string` | Topic name |
| `Payload` | `interface{}` | Any value |
| `ReceiverHash` | `string` | Set by `PublishTo`; empty for broadcasts |
| `Metadata` | `map[string]interface{}` | Arbitrary key-value pairs |
| `PublishedAt` | `time.Time` | When published |
| `ConsumedBy` | `map[string]time.Time` | Who consumed it and when |

---

## Running the examples

```bash
go run ./examples/                       # basic demo
go run ./examples/production-testing/    # QA + prod on same topic
go run ./examples/real-world/            # e-commerce scenario
go run ./cmd/cli/                        # interactive CLI
```

HTTP server example:

```bash
go run ./examples/http-server/
# POST /publish        — publish a message
# GET  /subscribe      — SSE stream
# GET  /history/{topic}
# GET  /message/{id}
```

## Running tests

```bash
go test ./...
```

---

## Design notes

- **In-memory only** — no persistence, no external broker. Restart loses messages (use history before shutdown if needed).
- **Thread-safe** — all operations protected by `sync.RWMutex`.
- **Buffered channels** — publishers never block as long as the buffer isn't full. Size is set per subscriber.
- **History cap** — `maxHistoryPerTopic` prevents unbounded memory growth.
- **No reflection, no generics** — works on Go 1.23+; `interface{}` payloads keep it simple.

---

## License

MIT
