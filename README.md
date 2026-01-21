# http-ts-server

High-performance UDP multicast to HTTP streaming server written in Go.

Receives UDP multicast streams and serves them via HTTP with chunked transfer encoding. Multiple streams can share a single HTTP port on different paths.

## Features

- **Multi-stream support**: Serve multiple UDP sources on different HTTP paths
- **Dynamic stream management**: Add, remove, or update streams at runtime via Unix socket
- **Hot-swap source**: Change the multicast source without disconnecting HTTP clients
- **Per-client buffering**: Slow clients don't block others
- **Real-time statistics**: JSON stats via HTTP endpoint and file
- **Graceful shutdown**: Clean connection handling on SIGINT/SIGTERM

## Installation

```bash
go build -o http-ts-server
```

## Usage

### Basic usage

```bash
./http-ts-server --bind 0.0.0.0:8080 --stream /live=udp://239.0.0.1:5000
```

### Multiple streams

```bash
./http-ts-server --bind 0.0.0.0:8080 \
    --stream /channel1=udp://239.0.0.1:5000 \
    --stream /channel2=udp://239.0.0.2:5000 \
    --stream /channel3=udp://239.0.0.3:5000
```

### With control socket and stats

```bash
./http-ts-server \
    --bind 0.0.0.0:8080 \
    --stream /live=udp://239.0.0.1:5000 \
    --control /tmp/http-ts.sock \
    --stats /tmp/http-ts-stats.json \
    --interface eth0
```

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `--bind` | `0.0.0.0:8080` | HTTP server bind address |
| `--stream` | - | Stream mapping: `/path=udp://addr:port` (repeatable) |
| `--control` | - | Unix socket path for runtime control |
| `--stats` | - | JSON stats output file path |
| `--interface` | `lo` | Network interface for multicast |
| `--max-clients` | `100` | Max HTTP clients per stream (0=unlimited) |
| `--buffer-packets` | `2000` | Packet buffer size per client |

## HTTP Endpoints

| Endpoint | Description |
|----------|-------------|
| `/<stream-path>` | MPEG-TS stream (chunked transfer) |
| `/<stream-path>.ts` | Same as above (optional .ts suffix) |
| `/stats` | JSON statistics |
| `/health` | Health check (returns "OK") |

## Control Socket Commands

Connect to the control socket with netcat or similar:

```bash
echo "list" | nc -U /tmp/http-ts.sock
```

### Commands

| Command | Description |
|---------|-------------|
| `add /path udp://addr:port` | Add a new stream |
| `remove /path` | Remove a stream |
| `update /path udp://addr:port` | Change multicast source (clients stay connected) |
| `list` | List all streams with stats |
| `stats` | Full JSON statistics |
| `quit` | Close control connection |

### Examples

```bash
# Add a new stream
echo "add /channel4 udp://239.0.0.4:5000" | nc -U /tmp/http-ts.sock

# Remove a stream
echo "remove /channel4" | nc -U /tmp/http-ts.sock

# Hot-swap multicast source (clients see brief pause, then new content)
echo "update /live udp://239.0.0.99:6000" | nc -U /tmp/http-ts.sock

# List all streams
echo "list" | nc -U /tmp/http-ts.sock
```

## Statistics

The `/stats` endpoint and stats file provide JSON statistics:

```json
{
  "streams": {
    "/live": {
      "bytesReceived": 123456789,
      "bytesSent": 987654321,
      "packetsReceived": 654321,
      "droppedPackets": 0,
      "clientCount": 5,
      "connected": true,
      "startTime": "2024-01-15T10:30:00Z",
      "bitrateMbps": 8.5
    }
  },
  "totalBytesSent": 987654321,
  "uptimeSeconds": 3600.5,
  "startTime": "2024-01-15T10:30:00Z"
}
```

## Architecture

```
                    +-------------------+
UDP Multicast  ---->|                   |----> HTTP Client 1
239.0.0.1:5000      |   http-ts-server  |----> HTTP Client 2
                    |                   |----> HTTP Client N
UDP Multicast  ---->|   (single port)   |
239.0.0.2:5000      +-------------------+
```

- Each stream has its own receiver goroutine
- Clients receive data via buffered channels (non-blocking)
- Slow clients get packets dropped (don't block others)
- Strict multicast binding prevents cross-group interference

## Performance

- Uses sync.Pool for buffer reuse (reduced GC pressure)
- Atomic counters for hot stats (no lock contention)
- 2MB UDP receive buffer per stream
- Configurable per-client packet buffer

## Multicast Configuration

On Linux, ensure multicast routing to the correct interface:

```bash
# Route multicast to loopback (for local testing)
ip route add 239.0.0.0/8 dev lo

# Or to a specific interface
ip route add 239.0.0.0/8 dev eth0
```

## License

MIT License
