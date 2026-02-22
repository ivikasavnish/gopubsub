.PHONY: help demo demo-split demo-http test clean build install

# Go binary path - prefer mise-managed go if available
MISE_GO := /home/vikasavn/.local/share/mise/installs/go/1.25.4/bin/go
ifneq ($(wildcard $(MISE_GO)),)
    GO := $(MISE_GO)
else
    GO := $(shell which go)
endif

help:
	@echo "Go Pub-Sub Makefile"
	@echo "==================="
	@echo ""
	@echo "Available targets:"
	@echo "  make demo          - Run production testing demo in tmux (split view)"
	@echo "  make demo-split    - Run publisher/consumer in separate tmux panes"
	@echo "  make demo-http     - Start HTTP server + run API tests in tmux"
	@echo "  make test          - Run all tests"
	@echo "  make build         - Build all binaries"
	@echo "  make clean         - Clean build artifacts"
	@echo "  make install       - Install dependencies"
	@echo ""

# Run the production testing demo
demo:
	@echo "Starting production testing demo in tmux..."
	@tmux new-session -d -s gopubsub-demo
	@tmux send-keys -t gopubsub-demo "cd /home/vikasavn/gopubsub" C-m
	@tmux send-keys -t gopubsub-demo "export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:\$$PATH" C-m
	@tmux send-keys -t gopubsub-demo "echo '=== Production Testing Demo ==='" C-m
	@tmux send-keys -t gopubsub-demo "$(GO) run examples/production-testing/main.go" C-m
	@tmux attach-session -t gopubsub-demo

# Run publisher in one pane, consumer in another
demo-split:
	@echo "Starting split demo in tmux..."
	@tmux new-session -d -s gopubsub-split
	@tmux send-keys -t gopubsub-split "cd /home/vikasavn/gopubsub/examples/split-demo" C-m
	@tmux send-keys -t gopubsub-split "export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:\$$PATH" C-m
	@tmux send-keys -t gopubsub-split "clear" C-m
	@tmux send-keys -t gopubsub-split "$(GO) run main.go" C-m
	@tmux attach-session -t gopubsub-split

# Start HTTP server in one pane, run tests in another
demo-http:
	@echo "Starting HTTP server demo..."
	@tmux new-session -d -s gopubsub-http
	@tmux send-keys -t gopubsub-http "cd /home/vikasavn/gopubsub/examples/http-server" C-m
	@tmux send-keys -t gopubsub-http "export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:\$$PATH" C-m
	@tmux send-keys -t gopubsub-http "clear" C-m
	@tmux send-keys -t gopubsub-http "echo '=== HTTP SERVER ==='" C-m
	@tmux send-keys -t gopubsub-http "echo 'Starting pub-sub HTTP server on :8080...'" C-m
	@tmux send-keys -t gopubsub-http "echo ''" C-m
	@tmux send-keys -t gopubsub-http "$(GO) run main.go" C-m
	@tmux split-window -h -t gopubsub-http
	@tmux send-keys -t gopubsub-http "cd /home/vikasavn/gopubsub/examples/http-server" C-m
	@tmux send-keys -t gopubsub-http "clear" C-m
	@tmux send-keys -t gopubsub-http "echo '=== API CLIENT ==='" C-m
	@tmux send-keys -t gopubsub-http "echo 'Waiting for server to start...'" C-m
	@tmux send-keys -t gopubsub-http "sleep 3" C-m
	@tmux send-keys -t gopubsub-http "echo ''" C-m
	@tmux send-keys -t gopubsub-http "echo 'Running API tests...'" C-m
	@tmux send-keys -t gopubsub-http "echo ''" C-m
	@tmux send-keys -t gopubsub-http "./test-api.sh" C-m
	@tmux send-keys -t gopubsub-http "echo ''" C-m
	@tmux send-keys -t gopubsub-http "echo '=== Try subscribing (press Enter) ==='" C-m
	@tmux send-keys -t gopubsub-http "echo \"curl -N 'http://localhost:8080/subscribe?topic=orders&hash=qa-team-alice'\"" C-m
	@tmux select-pane -t gopubsub-http:0.0
	@tmux attach-session -t gopubsub-http

# Run CLI in interactive mode
demo-cli:
	@echo "Starting interactive CLI..."
	@tmux new-session -d -s gopubsub-cli
	@tmux send-keys -t gopubsub-cli "cd /home/vikasavn/gopubsub" C-m
	@tmux send-keys -t gopubsub-cli "export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:\$$PATH" C-m
	@tmux send-keys -t gopubsub-cli "clear" C-m
	@tmux send-keys -t gopubsub-cli "$(GO) run cmd/cli/main.go" C-m
	@tmux attach-session -t gopubsub-cli

# Run all examples in split view
demo-all:
	@echo "Starting all examples in tmux..."
	@tmux new-session -d -s gopubsub-all
	@tmux send-keys -t gopubsub-all "cd /home/vikasavn/gopubsub" C-m
	@tmux send-keys -t gopubsub-all "export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:\$$PATH" C-m
	@tmux send-keys -t gopubsub-all "clear && echo '=== Basic Examples ===' && $(GO) run examples/main.go" C-m
	@tmux split-window -v -t gopubsub-all
	@tmux send-keys -t gopubsub-all "cd /home/vikasavn/gopubsub" C-m
	@tmux send-keys -t gopubsub-all "export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:\$$PATH" C-m
	@tmux send-keys -t gopubsub-all "sleep 3 && clear && echo '=== Real-World Example ===' && $(GO) run examples/real-world/main.go" C-m
	@tmux select-pane -t gopubsub-all:0.0
	@tmux attach-session -t gopubsub-all

# Run tests
test:
	@echo "Running tests..."
	@export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:$$PATH && \
	cd /home/vikasavn/gopubsub && \
	$(GO) test -v

# Build binaries
build:
	@echo "Building binaries..."
	@export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:$$PATH && \
	cd /home/vikasavn/gopubsub && \
	mkdir -p bin && \
	$(GO) build -o bin/pubsub-cli cmd/cli/main.go && \
	$(GO) build -o bin/http-server examples/http-server/main.go && \
	echo "Built: bin/pubsub-cli, bin/http-server"

# Install dependencies
install:
	@echo "Installing dependencies..."
	@export PATH=/home/vikasavn/.local/share/mise/installs/go/1.25.4/bin:$$PATH && \
	cd /home/vikasavn/gopubsub && \
	$(GO) get github.com/google/uuid && \
	$(GO) mod tidy

# Clean build artifacts
clean:
	@echo "Cleaning..."
	@rm -rf /home/vikasavn/gopubsub/bin
	@rm -f /home/vikasavn/gopubsub/*.test
	@echo "Clean complete"

# Kill all tmux sessions
kill-sessions:
	@echo "Killing all gopubsub tmux sessions..."
	@-tmux kill-session -t gopubsub-demo 2>/dev/null || true
	@-tmux kill-session -t gopubsub-split 2>/dev/null || true
	@-tmux kill-session -t gopubsub-http 2>/dev/null || true
	@-tmux kill-session -t gopubsub-cli 2>/dev/null || true
	@-tmux kill-session -t gopubsub-all 2>/dev/null || true
	@echo "Done"

# Show running sessions
sessions:
	@echo "Active gopubsub tmux sessions:"
	@tmux list-sessions 2>/dev/null | grep gopubsub || echo "  (none)"
