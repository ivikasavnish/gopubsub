# How It Works - Visual Guide

## Traditional Pub-Sub Problem

```
Publisher → Topic "orders" → [All Subscribers consume]
                              ├─ Production ❌ (gets test messages)
                              ├─ QA ❌ (competes for production messages)
                              └─ Staging ❌ (same problem)

Result: Can't test safely in production!
```

## Our Solution: Receiver Hash

```
Publisher → Topic "orders" → [Smart Routing]
                              │
    ┌─────────────────────────┼─────────────────────────┐
    │                         │                         │
    ▼                         ▼                         ▼
Broadcast Msgs          Targeted Msgs           Targeted Msgs
receiver=""             receiver="qa"           receiver="staging"
    │                         │                         │
    ├─→ Production ✅         │                         │
    ├─→ QA ✅                └─→ QA ✅                  │
    └─→ Staging ✅                                      └─→ Staging ✅

Result: Test safely without affecting production!
```

## Message Flow Examples

### Example 1: Testing New Feature

```
Step 1: Setup
┌─────────────────────────────────────────────────────┐
│ Topic: "orders"                                     │
│                                                     │
│ Subscribers:                                        │
│   • prod-service (hash: "prod-v1")                 │
│   • qa-service   (hash: "qa-testing-alice")        │
└─────────────────────────────────────────────────────┘

Step 2: Publish Test Message
┌─────────────────────────────────────────────────────┐
│ ps.Publish("orders", testOrder,                     │
│            "qa-testing-alice",  ← Target QA only    │
│            {"test": true})                          │
└─────────────────────────────────────────────────────┘
                        │
                        ▼
                Only QA receives ✅
                Production unaffected ✅

Step 3: Publish Production Message  
┌─────────────────────────────────────────────────────┐
│ ps.Publish("orders", realOrder,                     │
│            "",  ← Empty = broadcast                 │
│            nil)                                     │
└─────────────────────────────────────────────────────┘
                        │
                        ▼
            Both Prod & QA receive ✅
```

### Example 2: Debugging with Message ID

```
Problem: Customer reports issue with Order #12345

┌─────────────────────────────────────────────────────┐
│ Step 1: Find message ID in logs                     │
│   Log: "Error processing order: msg_id=abc-123"    │
└─────────────────────────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────┐
│ Step 2: Retrieve message                            │
│   msg, _ := ps.GetMessage("abc-123")                │
└─────────────────────────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────┐
│ Step 3: Inspect message                             │
│   Payload: {...}                                    │
│   Published: 2024-01-15 10:30:00                    │
│   Consumed by:                                      │
│     - prod-service-1: 10:30:01                      │
│     - analytics: 10:30:02                           │
└─────────────────────────────────────────────────────┘
```

## Receiver Hash Behavior

```
┌────────────────────────────────────────────────────────────┐
│ Message with receiver_hash = "qa-testing"                  │
└────────────────────────────────────────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                ▼                           ▼
    Subscriber with hash         Subscriber with hash
    "qa-testing"                 "production"
                                 
    ✅ RECEIVES                  ❌ DOES NOT RECEIVE


┌────────────────────────────────────────────────────────────┐
│ Message with receiver_hash = "" (empty)                    │
└────────────────────────────────────────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                ▼                           ▼
    Subscriber with hash         Subscriber with hash
    "qa-testing"                 "production"
                                 
    ✅ RECEIVES                  ✅ RECEIVES
```

## Real-World Flow: E-Commerce Testing

```
                        Publisher
                            │
                ┌───────────┼───────────┐
                ▼           ▼           ▼
            Order 1     Order 2     Order 3
           (Normal)    (Test→QA)   (Normal)
          receiver=""  receiver=   receiver=""
                      "qa-test"
                │           │           │
    ┌───────────┘           │           └───────────┐
    │                       │                       │
    ▼                       ▼                       ▼
┌─────────┐           ┌─────────┐           ┌─────────┐
│  PROD   │           │   QA    │           │  PROD   │
│Consumer │           │Consumer │           │Consumer │
│         │           │         │           │         │
│ Gets: 1 │           │ Gets:   │           │ Gets: 3 │
│ Gets: 3 │           │   1,2,3 │           │         │
└─────────┘           └─────────┘           └─────────┘
     ▲                      ▲                     ▲
     │                      │                     │
     └──────────────────────┴─────────────────────┘
              All stored with IDs in history
              Can retrieve anytime for debugging!
```

## API Cheat Sheet

```go
// 🔧 Setup
ps := gopubsub.NewPubSub(100)

// 📨 Publish
msgID := ps.Publish(topic, payload, receiverHash, metadata)
//                                   ^^^^^^^^^^^^
//                                   "" = broadcast
//                                   "hash" = targeted

// 👂 Subscribe  
sub := ps.Subscribe(topic, receiverHash, bufferSize)
//                         ^^^^^^^^^^^^
//                         "" = auto-generated
//                         "hash" = for receiving targeted messages

// 📬 Receive
msg, err := sub.Receive(ctx)

// 🔍 Debug by Message ID
msg, _ := ps.GetMessage(messageID)

// 🔍 Get messages for receiver
messages := ps.GetMessagesByReceiverHash("qa-testing", "orders")

// 📜 Get topic history
history := ps.GetTopicHistory("orders", 50)
```

## When to Use What

| Scenario | Use | Example |
|----------|-----|---------|
| Test new feature safely | Receiver hash | `ps.Publish(topic, data, "qa-test", nil)` |
| Normal production | Empty hash | `ps.Publish(topic, data, "", nil)` |
| Debug failed message | Message ID | `ps.GetMessage(msgID)` |
| Check who consumed | Message tracking | `msg.ConsumedBy` |
| Replay messages | Topic history | `ps.GetTopicHistory(topic, 100)` |
| Find all test messages | By receiver | `ps.GetMessagesByReceiverHash("qa")` |

## Performance Notes

- ⚡ **In-Memory**: Very fast, no I/O
- 💾 **History Limit**: Configure based on memory available
- 🔒 **Thread-Safe**: Can use from multiple goroutines
- 📊 **Buffer Size**: Set per subscriber based on throughput

## Next Steps

1. **Read**: Check README.md for full API docs
2. **Run**: Try `go run examples/real-world/main.go`
3. **Test**: Run `go test -v` to see all tests
4. **Integrate**: Drop into your existing codebase
5. **Customize**: Modify for your specific needs

---

Created specifically to solve YOUR testing and debugging problems! 🎉
