# Quark-Queue User Guide

## 1. Build the Project

```bash
cargo build --release

cargo build -p qq-cli --release
```

Binaries:
- `target/release/qqd` – broker daemon
- `target/release/qqctl` – management CLI

## 2. Configuration

Create a `broker.toml` (example):

```toml
[server]
bind_addr = "127.0.0.1"
amqp_port = 5672

[storage]
backend = "Memory"   # or "RocksDB"

[management]
enabled = true
bind_addr = "127.0.0.1"
port = 8080
```

## 3. Run the Broker

```bash
./target/release/qqd --config ./broker.toml
```

Press `Ctrl+C` to stop.

---

## 4. CLI Command Overview

All management commands are performed via `qqctl`. Set the API URL if different from default:

```bash
export QQ_API_URL=http://localhost:8080
```

### Health & Stats

```bash
./qqctl health
./qqctl stats
```

---

## 5. Working with Exchanges and Queues

For each exchange type, the workflow is:

1. **Create a queue**  
2. **Create an exchange** of the desired type  
3. **Bind** the queue to the exchange (with a routing key or headers)  
4. **Publish** messages (CLI or AMQP client)  
5. **Consume** messages (using an AMQP client)

---

### 🔹 Direct Exchange

Routes messages where the routing key **exactly matches** the binding key.

```bash
# 1. Create queue
./qqctl queue create my-queue --durable

# 2. Create direct exchange
./qqctl exchange create my-exchange --exchange-type direct --durable

# 3. Bind queue with routing key "test-key"
./qqctl exchange bind my-exchange my-queue --routing-key test-key

# 4. Publish a message
./qqctl queue publish my-exchange --message "Hello Direct" --routing-key test-key

# 5. Check queue message count
./qqctl queue get my-queue
```

> **Note:** Publishing currently requires an AMQP client because `qqctl queue publish` sends messages via the management API, which does not support message headers (needed for headers exchange). For production, use an AMQP 1.0 client.

---

### 🔹 Topic Exchange

Routes messages where the routing key matches a **pattern** (`*` matches one word, `#` matches zero or more words).

```bash
./qqctl queue create logs-queue --durable
./qqctl exchange create my-topic --exchange-type topic --durable

# Bind with pattern "*.error"
./qqctl exchange bind my-topic logs-queue --routing-key "*.error"

# Publish with routing key "app.error" → matches
# Publish with "web.error" → also matches
# Publish with "app.info" → does NOT match
```

---

### 🔹 Fanout Exchange

Ignores the routing key – delivers to **all** bound queues.

```bash
./qqctl queue create broadcast-queue --durable
./qqctl exchange create my-fanout --exchange-type fanout --durable

# Bind (routing key is ignored, but must be provided)
./qqctl exchange bind my-fanout broadcast-queue --routing-key ""

# Any message published to my-fanout goes to broadcast-queue
```

---

### 🔹 Headers Exchange

Routes messages based on **header key‑value pairs** (AND semantics – all headers must match).

```bash
# 1. Create queue
./qqctl queue create image-queue --durable

# 2. Create headers exchange
./qqctl exchange create image-exchange --exchange-type headers --durable

# 3. Bind with header matching rules (JSON)
./qqctl exchange bind image-exchange image-queue \
    --routing-key ignored \
    --arguments '{"format":"jpeg","size":1024}'

# 4. Publish a message with matching headers
# (Requires an AMQP client, see example below)
```

**Publishing a headers message with Python**:

```python
from proton import Message
from proton.handlers import MessagingHandler
from proton.reactor import Container

class HeadersPublisher(MessagingHandler):
    def __init__(self, url, address, headers, body):
        super().__init__()
        self.url = url
        self.address = address
        self.headers = headers
        self.body = body

    def on_start(self, event):
        conn = event.container.connect(self.url)
        event.container.create_sender(conn, self.address)

    def on_sendable(self, event):
        msg = Message(body=self.body)
        msg.application_properties = self.headers
        event.sender.send(msg)
        event.sender.close()
        event.connection.close()

Container(HeadersPublisher("localhost:5672", "image-exchange",
                           {"format": "jpeg", "size": 1024},
                           "Hello Headers")).run()
```

---

## 6. Managing Queues

```bash
# List all queues
./qqctl queue list

# Get queue details (including message count)
./qqctl queue get my-queue

# Purge all messages
./qqctl queue purge my-queue --force

# Delete queue
./qqctl queue delete my-queue --force
```

## 7. Managing Exchanges

```bash
# List exchanges
./qqctl exchange list

# Get exchange details
./qqctl exchange get my-exchange

# Delete exchange
./qqctl exchange delete my-exchange --force
```

## 8. Bindings

List all bindings:

```bash
./qqctl exchange list   # shows bindings per exchange
```

Unbind a queue:

```bash
./qqctl exchange unbind my-exchange my-queue --routing-key test-key
```

---

## 9. Monitoring

Prometheus metrics (if enabled) are available at `http://localhost:8080/metrics`.

---

## 10. Troubleshooting

- Enable debug logging: `RUST_LOG=debug ./qqd --config broker.toml`
- See raw API responses: `./qqctl --raw queue list`
- Check that the broker is running and the management port is reachable.

---

## Summary of CLI Commands

| Action | Command |
|--------|---------|
| Create queue | `qqctl queue create <name> --durable` |
| List queues | `qqctl queue list` |
| Create direct exchange | `qqctl exchange create <name> --exchange-type direct --durable` |
| Create topic exchange | `qqctl exchange create <name> --exchange-type topic --durable` |
| Create fanout exchange | `qqctl exchange create <name> --exchange-type fanout --durable` |
| Create headers exchange | `qqctl exchange create <name> --exchange-type headers --durable` |
| Bind (direct/topic) | `qqctl exchange bind <exchange> <queue> --routing-key <key>` |
| Bind (headers) | `qqctl exchange bind <exchange> <queue> --routing-key <any> --arguments '<json>'` |
| Unbind | `qqctl exchange unbind <exchange> <queue> --routing-key <key>` |
| Delete queue | `qqctl queue delete <name> --force` |
| Delete exchange | `qqctl exchange delete <name> --force` |
| Purge queue | `qqctl queue purge <name> --force` |
```

---

