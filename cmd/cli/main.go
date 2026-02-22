package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ivikasavnish/gopubsub"
)

var ps *gopubsub.PubSub

func main() {
	ps = gopubsub.NewPubSub(1000)
	defer ps.Close()

	fmt.Println("Go Pub-Sub Interactive CLI")
	fmt.Println("==========================")
	fmt.Println("Commands:")
	fmt.Println("  pub <topic> <message> [receiver_hash]  - Publish message")
	fmt.Println("  sub <topic> [receiver_hash]            - Subscribe to topic")
	fmt.Println("  get <message_id>                       - Get message by ID")
	fmt.Println("  history <topic> [limit]                - Get topic history")
	fmt.Println("  by-receiver <receiver_hash> [topic]    - Get messages by receiver")
	fmt.Println("  help                                    - Show commands")
	fmt.Println("  quit                                    - Exit")
	fmt.Println()

	scanner := bufio.NewScanner(os.Stdin)
	
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		cmd := parts[0]

		switch cmd {
		case "pub", "publish":
			handlePublish(parts[1:])
		case "sub", "subscribe":
			handleSubscribe(parts[1:])
		case "get":
			handleGet(parts[1:])
		case "history":
			handleHistory(parts[1:])
		case "by-receiver":
			handleByReceiver(parts[1:])
		case "help":
			showHelp()
		case "quit", "exit":
			fmt.Println("Goodbye!")
			return
		default:
			fmt.Printf("Unknown command: %s (type 'help' for commands)\n", cmd)
		}
	}
}

func handlePublish(args []string) {
	if len(args) < 2 {
		fmt.Println("Usage: pub <topic> <message> [receiver_hash]")
		return
	}

	topic := args[0]
	message := args[1]
	receiverHash := ""
	if len(args) > 2 {
		receiverHash = args[2]
	}

	var msgID string
	if receiverHash != "" {
		msgID = ps.PublishTo(topic, message, receiverHash, map[string]interface{}{
			"cli":       true,
			"timestamp": time.Now().Unix(),
		})
	} else {
		msgID = ps.Publish(topic, message, map[string]interface{}{
			"cli":       true,
			"timestamp": time.Now().Unix(),
		})
	}

	if receiverHash != "" {
		fmt.Printf("Published to %s (targeted to %s): %s\n", topic, receiverHash, msgID)
	} else {
		fmt.Printf("Published to %s (broadcast): %s\n", topic, msgID)
	}
}

func handleSubscribe(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: sub <topic> [receiver_hash]")
		return
	}

	topic := args[0]
	receiverHash := ""
	if len(args) > 1 {
		receiverHash = args[1]
	}

	sub := ps.Subscribe(topic, receiverHash, 10)
	fmt.Printf("Subscribed to '%s' with hash: %s\n", topic, sub.Hash)
	fmt.Println("Waiting for messages (Ctrl+C to stop)...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	count := 0
	for {
		msg, err := sub.Receive(ctx)
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				fmt.Printf("\nReceived %d messages. Timeout reached.\n", count)
			}
			ps.Unsubscribe(sub)
			return
		}

		count++
		fmt.Printf("\n[Message %d]\n", count)
		fmt.Printf("  ID: %s\n", msg.ID)
		fmt.Printf("  Topic: %s\n", msg.Topic)
		fmt.Printf("  Payload: %v\n", msg.Payload)
		if msg.ReceiverHash != "" {
			fmt.Printf("  Targeted to: %s\n", msg.ReceiverHash)
		}
		if len(msg.Metadata) > 0 {
			fmt.Printf("  Metadata: %v\n", msg.Metadata)
		}
		fmt.Printf("  Published: %v\n", msg.PublishedAt.Format(time.RFC3339))
	}
}

func handleGet(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: get <message_id>")
		return
	}

	messageID := args[0]
	msg, err := ps.GetMessage(messageID)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	data, _ := json.MarshalIndent(map[string]interface{}{
		"id":            msg.ID,
		"topic":         msg.Topic,
		"payload":       msg.Payload,
		"receiver_hash": msg.ReceiverHash,
		"metadata":      msg.Metadata,
		"published_at":  msg.PublishedAt,
		"consumed_by":   msg.ConsumedBy,
	}, "", "  ")
	
	fmt.Println(string(data))
}

func handleHistory(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: history <topic> [limit]")
		return
	}

	topic := args[0]
	limit := 10
	if len(args) > 1 {
		fmt.Sscanf(args[1], "%d", &limit)
	}

	history := ps.GetTopicHistory(topic, limit)
	fmt.Printf("Last %d messages in '%s':\n", len(history), topic)
	
	for i, msg := range history {
		fmt.Printf("%d. [%s] %s", i+1, msg.ID[:13]+"...", msg.PublishedAt.Format("15:04:05"))
		if msg.ReceiverHash != "" {
			fmt.Printf(" -> %s", msg.ReceiverHash)
		}
		fmt.Printf(": %v\n", msg.Payload)
	}
}

func handleByReceiver(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: by-receiver <receiver_hash> [topic]")
		return
	}

	receiverHash := args[0]
	topic := ""
	if len(args) > 1 {
		topic = args[1]
	}

	messages := ps.GetMessagesByReceiverHash(receiverHash, topic)
	
	if topic != "" {
		fmt.Printf("Messages for receiver '%s' in topic '%s': %d\n", receiverHash, topic, len(messages))
	} else {
		fmt.Printf("Messages for receiver '%s' (all topics): %d\n", receiverHash, len(messages))
	}

	for i, msg := range messages {
		fmt.Printf("%d. [%s] %s: %v\n", i+1, msg.Topic, msg.ID[:13]+"...", msg.Payload)
	}
}

func showHelp() {
	fmt.Println("\nCommands:")
	fmt.Println("  pub <topic> <message> [receiver_hash]")
	fmt.Println("      Publish a message to a topic")
	fmt.Println("      Examples:")
	fmt.Println("        pub orders 'New order received'")
	fmt.Println("        pub orders 'Test order' qa-testing")
	fmt.Println()
	fmt.Println("  sub <topic> [receiver_hash]")
	fmt.Println("      Subscribe to a topic and listen for messages (30s timeout)")
	fmt.Println("      Examples:")
	fmt.Println("        sub orders")
	fmt.Println("        sub orders qa-testing")
	fmt.Println()
	fmt.Println("  get <message_id>")
	fmt.Println("      Retrieve a message by its ID")
	fmt.Println("      Example: get abc-123-def-456")
	fmt.Println()
	fmt.Println("  history <topic> [limit]")
	fmt.Println("      Get message history for a topic")
	fmt.Println("      Examples:")
	fmt.Println("        history orders")
	fmt.Println("        history orders 50")
	fmt.Println()
	fmt.Println("  by-receiver <receiver_hash> [topic]")
	fmt.Println("      Get all messages for a specific receiver")
	fmt.Println("      Examples:")
	fmt.Println("        by-receiver qa-testing")
	fmt.Println("        by-receiver qa-testing orders")
	fmt.Println()
}
