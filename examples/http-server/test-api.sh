#!/bin/bash

# Example usage of the HTTP Pub-Sub API

BASE_URL="http://localhost:8080"

echo "=== 1. Publishing a broadcast message ==="
curl -X POST $BASE_URL/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "orders",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.99,
      "customer": "john@example.com"
    },
    "metadata": {
      "source": "api",
      "timestamp": 1234567890
    }
  }'
echo -e "\n"

echo "=== 2. Publishing a targeted message (QA only) ==="
curl -X POST $BASE_URL/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "orders",
    "payload": {
      "order_id": "ORD-TEST-456",
      "amount": 49.99,
      "customer": "test@example.com"
    },
    "receiver_hash": "qa-team-alice",
    "metadata": {
      "env": "qa",
      "test": true
    }
  }'
echo -e "\n"

echo "=== 3. Get message by ID (copy ID from above and replace) ==="
echo "curl $BASE_URL/message/{MESSAGE_ID}"
echo ""

echo "=== 4. Get messages by receiver hash ==="
curl "$BASE_URL/messages/by-receiver?hash=qa-team-alice"
echo -e "\n"

echo "=== 5. Get topic history ==="
curl "$BASE_URL/history/orders?limit=5"
echo -e "\n"

echo "=== 6. Subscribe to messages (Server-Sent Events) ==="
echo "# In a separate terminal, run:"
echo "curl -N '$BASE_URL/subscribe?topic=orders&hash=qa-team-alice'"
echo ""
echo "# Or for production consumer:"
echo "curl -N '$BASE_URL/subscribe?topic=orders&hash=prod-consumer'"
