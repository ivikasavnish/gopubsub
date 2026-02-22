# Get Started in 5 Minutes

## 🚀 Your Problem → Our Solution

### Problem 1: Can't test in production
**You said**: "Testing is hard because someone consumes the messages"

**Solution**: Use receiver hash to send test messages ONLY to your test consumer!

```go
// Prod and QA both subscribe to same topic
prodSub := ps.Subscribe("orders", "production", 100)
testSub := ps.Subscribe("orders", "qa-yourname", 100)

// Send test message ONLY to QA
ps.Publish("orders", testData, "qa-yourname", nil)  // ← Only QA gets this!

// Normal message to everyone
ps.Publish("orders", realData, "", nil)  // ← Everyone gets this
```

### Problem 2: Can't retrieve consumed messages
**You said**: "Need to retrieve messages by ID for debugging"

**Solution**: Every message gets UUID, stored in history!

```go
// When publishing, save the message ID
msgID := ps.Publish("orders", data, "", nil)
log.Printf("Published: %s", msgID)

// Later, retrieve for debugging
msg, _ := ps.GetMessage(msgID)
fmt.Printf("Payload: %v", msg.Payload)
fmt.Printf("Consumed by: %v", msg.ConsumedBy)  // Track who processed it!
```

## 📦 Installation

```bash
cd /home/vikasavn/gopubsub
export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:$PATH

# Run tests
go test -v

# Try examples
go run examples/main.go
go run examples/production-testing/main.go
go run examples/real-world/main.go
```

## 🎯 The 3-Minute Tutorial

### Step 1: Create Pub-Sub
```go
import "github.com/ivikasavnish/gopubsub"

ps := gopubsub.NewPubSub(100)  // Keep 100 msgs per topic
defer ps.Close()
```

### Step 2: Subscribe
```go
// Production subscriber
prodSub := ps.Subscribe("orders", "prod", 100)

// Test subscriber (your QA/testing)
testSub := ps.Subscribe("orders", "qa-testing", 100)
```

### Step 3: Publish
```go
// Broadcast (everyone gets it)
msgID := ps.Publish("orders", orderData, "", nil)

// Targeted (only specific receiver gets it)
msgID := ps.Publish("orders", testData, "qa-testing", nil)
```

### Step 4: Receive
```go
msg, err := testSub.Receive(context.Background())
fmt.Printf("Got: %v", msg.Payload)
```

### Step 5: Debug
```go
// Get message by ID
msg, _ := ps.GetMessage(msgID)

// Get all your test messages
myMsgs := ps.GetMessagesByReceiverHash("qa-testing", "orders")

// Get topic history
history := ps.GetTopicHistory("orders", 50)
```

## 🎬 Live Demo

Run the production testing demo to see it in action:

```bash
cd /home/vikasavn/gopubsub/examples/production-testing
go run main.go
```

Output shows:
- Production consumer gets normal orders only ✅
- Test consumer gets normal + test orders ✅
- Test messages don't interfere with production ✅
- All messages retrievable by ID ✅

## 🌟 Key Benefits for YOU

1. **Test Safely**: Send test messages without affecting production
2. **Easy Debugging**: Retrieve any message by ID anytime
3. **Track Consumption**: See who processed what and when
4. **No Setup**: In-memory, no database needed
5. **Drop-in**: Minimal changes to existing code

## 📚 Full Documentation

- `README.md` - Complete API reference
- `USAGE.md` - Real-world use cases
- `QUICKSTART.md` - Quick reference
- `HOW_IT_WORKS.md` - Visual diagrams
- `examples/` - Working code examples

## 💡 Common Patterns

### Test New Feature
```go
ps.Publish(topic, testPayload, "my-test-hash", map[string]interface{}{
    "test": true,
    "feature": "new-feature-name",
})
```

### Debug Production Issue
```go
// From logs: msg_id=abc-123
msg, _ := ps.GetMessage("abc-123")
fmt.Printf("Failed message: %v", msg.Payload)
```

### Find All Test Messages
```go
testMessages := ps.GetMessagesByReceiverHash("my-test-hash", "")
fmt.Printf("Sent %d test messages", len(testMessages))
```

## �� Next Steps

1. Run the examples to see it work
2. Integrate into your existing system
3. Start using receiver hashes for testing
4. Log message IDs for debugging

**Location**: `/home/vikasavn/gopubsub`

Happy testing! 🚀
