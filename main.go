package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// packetPool reduces GC pressure by reusing buffers
var packetPool = sync.Pool{
	New: func() any {
		return make([]byte, 65536)
	},
}

// Stream represents a UDP multicast to HTTP stream mapping
type Stream struct {
	Path          string
	MulticastAddr string
	MulticastPort int
	Interface     string
	MaxClients    int
	BufferPackets int

	// Runtime
	conn      *net.UDPConn
	clients   map[chan []byte]struct{}
	clientsMu sync.RWMutex
	running   atomic.Bool

	// Synchronization
	wg       sync.WaitGroup // waits for receiver goroutine to finish
	updateMu sync.Mutex     // protects updateMulticast from concurrent calls

	// Hot stats (atomic - no lock needed)
	bytesReceived   atomic.Uint64
	bytesSent       atomic.Uint64
	packetsReceived atomic.Uint64
	droppedPackets  atomic.Uint64

	// Cold stats (protected by mutex)
	statsMu     sync.RWMutex
	clientCount int
	connected   bool
	startTime   time.Time
	bitrate     float64
}

// StreamStats holds statistics for a stream (snapshot for JSON)
type StreamStats struct {
	BytesReceived   uint64    `json:"bytesReceived"`
	BytesSent       uint64    `json:"bytesSent"`
	PacketsReceived uint64    `json:"packetsReceived"`
	DroppedPackets  uint64    `json:"droppedPackets"`
	ClientCount     int       `json:"clientCount"`
	Connected       bool      `json:"connected"`
	StartTime       time.Time `json:"startTime"`
	Bitrate         float64   `json:"bitrateMbps"`
}

// ServerStats holds overall server statistics
type ServerStats struct {
	Streams    map[string]StreamStats `json:"streams"`
	TotalBytes uint64                 `json:"totalBytesSent"`
	Uptime     float64                `json:"uptimeSeconds"`
	StartTime  time.Time              `json:"startTime"`
}

// Server is the main HTTP-TS server
type Server struct {
	bindAddr      string
	streams       map[string]*Stream
	streamsMu     sync.RWMutex
	statsFile     string
	controlSock   string
	httpServer    *http.Server
	startTime     time.Time
	iface         string
	maxClients    int
	bufferPackets int
}

// NewServer creates a new HTTP-TS server
func NewServer(bindAddr, statsFile, controlSock, iface string, maxClients, bufferPackets int) *Server {
	return &Server{
		bindAddr:      bindAddr,
		streams:       make(map[string]*Stream),
		statsFile:     statsFile,
		controlSock:   controlSock,
		startTime:     time.Now(),
		iface:         iface,
		maxClients:    maxClients,
		bufferPackets: bufferPackets,
	}
}

// AddStream adds a new stream mapping
func (s *Server) AddStream(path, multicastAddr string, multicastPort int) error {
	s.streamsMu.Lock()
	defer s.streamsMu.Unlock()

	if _, exists := s.streams[path]; exists {
		return fmt.Errorf("stream already exists: %s", path)
	}

	stream := &Stream{
		Path:          path,
		MulticastAddr: multicastAddr,
		MulticastPort: multicastPort,
		Interface:     s.iface,
		MaxClients:    s.maxClients,
		BufferPackets: s.bufferPackets,
		clients:       make(map[chan []byte]struct{}),
		startTime:     time.Now(),
	}

	s.streams[path] = stream
	log.Printf("[STREAM] Added: %s <- udp://%s:%d (max %d clients, %d pkt buffer)", path, multicastAddr, multicastPort, s.maxClients, s.bufferPackets)

	// Start receiving if server is running
	if s.httpServer != nil {
		stream.startReceivingAsync()
	}

	return nil
}

// RemoveStream removes a stream mapping
func (s *Server) RemoveStream(path string) error {
	s.streamsMu.Lock()
	defer s.streamsMu.Unlock()

	stream, exists := s.streams[path]
	if !exists {
		return fmt.Errorf("stream not found: %s", path)
	}

	stream.stop()
	delete(s.streams, path)
	log.Printf("[STREAM] Removed: %s", path)

	return nil
}

// UpdateStream changes the multicast source of an existing stream
// Clients remain connected - they see a brief pause then the new content
func (s *Server) UpdateStream(path, multicastAddr string, multicastPort int) error {
	s.streamsMu.RLock()
	stream, exists := s.streams[path]
	s.streamsMu.RUnlock()

	if !exists {
		return fmt.Errorf("stream not found: %s", path)
	}

	return stream.updateMulticast(multicastAddr, multicastPort)
}

// updateMulticast atomically switches the multicast source
// The old receiver is stopped, new socket is created, new receiver starts
// Clients remain connected throughout - they experience a brief pause (~50-100ms)
func (stream *Stream) updateMulticast(newAddr string, newPort int) error {
	stream.updateMu.Lock()
	defer stream.updateMu.Unlock()

	// 1. Create new socket BEFORE stopping the old one
	//    If this fails, the old stream continues unchanged
	newConn, err := listenMulticastUDPStrict(newAddr, newPort, stream.Interface)
	if err != nil {
		return fmt.Errorf("failed to join new multicast %s:%d: %w", newAddr, newPort, err)
	}
	newConn.SetReadBuffer(2 * 1024 * 1024)

	// 2. Stop the old receiver goroutine
	stream.running.Store(false)
	if stream.conn != nil {
		stream.conn.Close() // Unblocks the Read() in the goroutine
	}
	stream.wg.Wait() // Wait for goroutine to finish

	// 3. Update stream parameters
	oldAddr := stream.MulticastAddr
	oldPort := stream.MulticastPort
	stream.MulticastAddr = newAddr
	stream.MulticastPort = newPort

	// 4. Start new receiver with the pre-created socket
	stream.startReceivingWithConnAsync(newConn)

	log.Printf("[STREAM] %s: Updated multicast %s:%d -> %s:%d",
		stream.Path, oldAddr, oldPort, newAddr, newPort)

	return nil
}

// listenMulticastUDPStrict creates a multicast UDP socket bound to the specific
// multicast address (not 0.0.0.0). This prevents receiving packets from other
// multicast groups on the same port.
func listenMulticastUDPStrict(multicastIP string, port int, ifaceName string) (*net.UDPConn, error) {
	// Resolve interface
	var iface *net.Interface
	var err error
	if ifaceName != "" {
		iface, err = net.InterfaceByName(ifaceName)
		if err != nil {
			log.Printf("[WARN] Interface %s not found, using default", ifaceName)
		}
	}

	// Create socket with syscall for full control
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM, syscall.IPPROTO_UDP)
	if err != nil {
		return nil, fmt.Errorf("failed to create socket: %w", err)
	}

	// Set SO_REUSEADDR to allow multiple processes to bind
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		syscall.Close(fd)
		return nil, fmt.Errorf("failed to set SO_REUSEADDR: %w", err)
	}

	// Parse multicast IP
	mcastIP := net.ParseIP(multicastIP).To4()
	if mcastIP == nil {
		syscall.Close(fd)
		return nil, fmt.Errorf("invalid multicast IP: %s", multicastIP)
	}

	// Bind to the MULTICAST ADDRESS specifically (not 0.0.0.0)
	// This prevents receiving packets from other multicast groups
	sa := &syscall.SockaddrInet4{Port: port}
	copy(sa.Addr[:], mcastIP)

	if err := syscall.Bind(fd, sa); err != nil {
		syscall.Close(fd)
		return nil, fmt.Errorf("failed to bind to %s:%d: %w", multicastIP, port, err)
	}

	// Join multicast group
	ifIndex := 0
	if iface != nil {
		ifIndex = iface.Index
	}

	mreq := &syscall.IPMreqn{
		Multiaddr: [4]byte{mcastIP[0], mcastIP[1], mcastIP[2], mcastIP[3]},
		Ifindex:   int32(ifIndex),
	}

	if err := syscall.SetsockoptIPMreqn(fd, syscall.IPPROTO_IP, syscall.IP_ADD_MEMBERSHIP, mreq); err != nil {
		syscall.Close(fd)
		return nil, fmt.Errorf("failed to join multicast group: %w", err)
	}

	// Disable multicast loopback
	syscall.SetsockoptInt(fd, syscall.IPPROTO_IP, syscall.IP_MULTICAST_LOOP, 0)

	// Convert to *net.UDPConn
	file := os.NewFile(uintptr(fd), "multicast")
	defer file.Close()

	fc, err := net.FilePacketConn(file)
	if err != nil {
		return nil, fmt.Errorf("failed to create net.Conn from fd: %w", err)
	}

	conn, ok := fc.(*net.UDPConn)
	if !ok {
		fc.Close()
		return nil, fmt.Errorf("not a UDPConn")
	}

	return conn, nil
}

// startReceivingAsync starts the receiver goroutine with proper WaitGroup tracking
func (stream *Stream) startReceivingAsync() {
	stream.wg.Add(1)
	go func() {
		defer stream.wg.Done()
		stream.startReceiving()
	}()
}

// startReceiving creates the socket and starts the receiving loop
func (stream *Stream) startReceiving() {
	conn, err := listenMulticastUDPStrict(stream.MulticastAddr, stream.MulticastPort, stream.Interface)
	if err != nil {
		log.Printf("[ERROR] Failed to join multicast group: %v", err)
		return
	}
	conn.SetReadBuffer(2 * 1024 * 1024)
	stream.startReceivingWithConn(conn)
}

// startReceivingWithConnAsync starts the receiver with an existing connection
func (stream *Stream) startReceivingWithConnAsync(conn *net.UDPConn) {
	stream.wg.Add(1)
	go func() {
		defer stream.wg.Done()
		stream.startReceivingWithConn(conn)
	}()
}

// startReceivingWithConn runs the receiving loop with an existing connection
func (stream *Stream) startReceivingWithConn(conn *net.UDPConn) {
	stream.conn = conn
	stream.running.Store(true)
	stream.statsMu.Lock()
	stream.connected = true
	stream.statsMu.Unlock()

	log.Printf("[STREAM] %s: Receiving from multicast %s:%d", stream.Path, stream.MulticastAddr, stream.MulticastPort)

	buf := packetPool.Get().([]byte)
	defer packetPool.Put(buf)

	lastBitrateCalc := time.Now()
	var bytesForBitrate uint64

	for stream.running.Load() {
		conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		n, err := conn.Read(buf)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			if stream.running.Load() {
				log.Printf("[ERROR] %s: Read error: %v", stream.Path, err)
			}
			break
		}

		// Update hot stats (atomic)
		stream.bytesReceived.Add(uint64(n))
		stream.packetsReceived.Add(1)
		bytesForBitrate += uint64(n)

		// Calculate bitrate every second
		if time.Since(lastBitrateCalc) >= time.Second {
			elapsed := time.Since(lastBitrateCalc).Seconds()
			stream.statsMu.Lock()
			stream.bitrate = float64(bytesForBitrate*8) / elapsed / 1_000_000 // Mbps
			stream.statsMu.Unlock()
			bytesForBitrate = 0
			lastBitrateCalc = time.Now()
		}

		// Fan-out to all clients (each gets its own copy)
		stream.clientsMu.RLock()
		for ch := range stream.clients {
			select {
			case ch <- append([]byte(nil), buf[:n]...):
			default:
				stream.droppedPackets.Add(1)
			}
		}
		stream.clientsMu.RUnlock()
	}

	stream.statsMu.Lock()
	stream.connected = false
	stream.statsMu.Unlock()
}

// stop stops the stream receiver
func (stream *Stream) stop() {
	stream.running.Store(false)
	if stream.conn != nil {
		stream.conn.Close()
	}

	stream.clientsMu.Lock()
	for ch := range stream.clients {
		close(ch)
		delete(stream.clients, ch)
	}
	stream.clientsMu.Unlock()
}

// addClient adds a new HTTP client to the stream
func (stream *Stream) addClient() chan []byte {
	stream.clientsMu.Lock()
	defer stream.clientsMu.Unlock()

	if stream.MaxClients > 0 && len(stream.clients) >= stream.MaxClients {
		log.Printf("[CLIENT] %s: Rejected (max %d clients reached)", stream.Path, stream.MaxClients)
		return nil
	}

	ch := make(chan []byte, stream.BufferPackets)
	stream.clients[ch] = struct{}{}

	stream.statsMu.Lock()
	stream.clientCount = len(stream.clients)
	stream.statsMu.Unlock()

	log.Printf("[CLIENT] %s: Connected (total: %d/%d)", stream.Path, len(stream.clients), stream.MaxClients)
	return ch
}

// removeClient removes an HTTP client from the stream
func (stream *Stream) removeClient(ch chan []byte) {
	stream.clientsMu.Lock()
	delete(stream.clients, ch)
	stream.statsMu.Lock()
	stream.clientCount = len(stream.clients)
	stream.statsMu.Unlock()
	clientCount := len(stream.clients)
	stream.clientsMu.Unlock()

	log.Printf("[CLIENT] %s: Disconnected (total: %d/%d)", stream.Path, clientCount, stream.MaxClients)
}

// getStats returns a snapshot of stream statistics
func (stream *Stream) getStats() StreamStats {
	stream.statsMu.RLock()
	defer stream.statsMu.RUnlock()

	return StreamStats{
		BytesReceived:   stream.bytesReceived.Load(),
		BytesSent:       stream.bytesSent.Load(),
		PacketsReceived: stream.packetsReceived.Load(),
		DroppedPackets:  stream.droppedPackets.Load(),
		ClientCount:     stream.clientCount,
		Connected:       stream.connected,
		StartTime:       stream.startTime,
		Bitrate:         stream.bitrate,
	}
}

// ServeHTTP handles HTTP requests
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	if path == "/stats" {
		s.handleStats(w, r)
		return
	}

	if path == "/health" {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
		return
	}

	// Find stream
	s.streamsMu.RLock()
	stream, exists := s.streams[path]
	if !exists {
		pathWithoutTS := strings.TrimSuffix(path, ".ts")
		stream, exists = s.streams[pathWithoutTS]
	}
	s.streamsMu.RUnlock()

	if !exists {
		http.NotFound(w, r)
		return
	}

	// Set headers for MPEG-TS streaming
	w.Header().Set("Content-Type", "video/mp2t")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Transfer-Encoding", "chunked")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	ch := stream.addClient()
	if ch == nil {
		http.Error(w, "Too many clients", http.StatusServiceUnavailable)
		return
	}
	defer stream.removeClient(ch)

	for data := range ch {
		n := len(data)
		_, err := w.Write(data)
		if err != nil {
			return
		}
		flusher.Flush()
		stream.bytesSent.Add(uint64(n))
	}
}

// handleStats returns JSON stats
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := s.getStats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

// getStats returns current server statistics
func (s *Server) getStats() ServerStats {
	s.streamsMu.RLock()
	defer s.streamsMu.RUnlock()

	stats := ServerStats{
		Streams:   make(map[string]StreamStats),
		StartTime: s.startTime,
		Uptime:    time.Since(s.startTime).Seconds(),
	}

	for path, stream := range s.streams {
		streamStats := stream.getStats()
		stats.Streams[path] = streamStats
		stats.TotalBytes += streamStats.BytesSent
	}

	return stats
}

// writeStatsFile writes stats to the stats file
func (s *Server) writeStatsFile() {
	if s.statsFile == "" {
		return
	}

	stats := s.getStats()
	data, err := json.MarshalIndent(stats, "", "  ")
	if err != nil {
		log.Printf("[ERROR] Failed to marshal stats: %v", err)
		return
	}

	tmpFile := s.statsFile + ".tmp"
	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		log.Printf("[ERROR] Failed to write stats file: %v", err)
		return
	}
	os.Rename(tmpFile, s.statsFile)
}

// startStatsWriter starts periodic stats file writing
func (s *Server) startStatsWriter() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		s.writeStatsFile()
	}
}

// startControlSocket starts the Unix control socket
func (s *Server) startControlSocket() {
	if s.controlSock == "" {
		return
	}

	os.Remove(s.controlSock)

	listener, err := net.Listen("unix", s.controlSock)
	if err != nil {
		log.Printf("[ERROR] Failed to create control socket: %v", err)
		return
	}
	defer listener.Close()
	defer os.Remove(s.controlSock)

	log.Printf("[CONTROL] Listening on %s", s.controlSock)

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go s.handleControlConnection(conn)
	}
}

// handleControlConnection handles a control socket connection
func (s *Server) handleControlConnection(conn net.Conn) {
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		cmd := parts[0]
		switch cmd {
		case "add":
			if len(parts) < 3 {
				fmt.Fprintln(conn, "ERROR: usage: add /path udp://addr:port")
				continue
			}
			path := parts[1]
			udpURL := parts[2]

			addr, port, err := parseUDPURL(udpURL)
			if err != nil {
				fmt.Fprintf(conn, "ERROR: %v\n", err)
				continue
			}

			if err := s.AddStream(path, addr, port); err != nil {
				fmt.Fprintf(conn, "ERROR: %v\n", err)
			} else {
				fmt.Fprintln(conn, "OK")
			}

		case "remove":
			if len(parts) < 2 {
				fmt.Fprintln(conn, "ERROR: usage: remove /path")
				continue
			}
			path := parts[1]

			if err := s.RemoveStream(path); err != nil {
				fmt.Fprintf(conn, "ERROR: %v\n", err)
			} else {
				fmt.Fprintln(conn, "OK")
			}

		case "update":
			if len(parts) < 3 {
				fmt.Fprintln(conn, "ERROR: usage: update /path udp://addr:port")
				continue
			}
			path := parts[1]
			udpURL := parts[2]

			addr, port, err := parseUDPURL(udpURL)
			if err != nil {
				fmt.Fprintf(conn, "ERROR: %v\n", err)
				continue
			}

			if err := s.UpdateStream(path, addr, port); err != nil {
				fmt.Fprintf(conn, "ERROR: %v\n", err)
			} else {
				fmt.Fprintln(conn, "OK")
			}

		case "list":
			s.streamsMu.RLock()
			for path, stream := range s.streams {
				stats := stream.getStats()
				fmt.Fprintf(conn, "%s udp://%s:%d clients=%d bitrate=%.2fMbps dropped=%d\n",
					path, stream.MulticastAddr, stream.MulticastPort,
					stats.ClientCount, stats.Bitrate, stats.DroppedPackets)
			}
			s.streamsMu.RUnlock()
			fmt.Fprintln(conn, "OK")

		case "stats":
			stats := s.getStats()
			data, _ := json.MarshalIndent(stats, "", "  ")
			fmt.Fprintln(conn, string(data))

		case "quit", "exit":
			fmt.Fprintln(conn, "OK")
			return

		default:
			fmt.Fprintln(conn, "ERROR: unknown command. Use: add, remove, update, list, stats, quit")
		}
	}
}

// parseUDPURL parses a UDP URL like udp://239.0.0.1:5000
func parseUDPURL(url string) (string, int, error) {
	url = strings.TrimPrefix(url, "udp://")
	parts := strings.Split(url, ":")
	if len(parts) != 2 {
		return "", 0, fmt.Errorf("invalid UDP URL format")
	}

	var port int
	if _, err := fmt.Sscanf(parts[1], "%d", &port); err != nil {
		return "", 0, fmt.Errorf("invalid port: %s", parts[1])
	}

	return parts[0], port, nil
}

// Start starts the HTTP server
func (s *Server) Start() error {
	s.streamsMu.RLock()
	for _, stream := range s.streams {
		stream.startReceivingAsync()
	}
	s.streamsMu.RUnlock()

	go s.startStatsWriter()
	go s.startControlSocket()

	s.httpServer = &http.Server{
		Addr:         s.bindAddr,
		Handler:      s,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 0, // Disabled for streaming
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("[SERVER] Starting HTTP server on %s", s.bindAddr)
	return s.httpServer.ListenAndServe()
}

// Stop gracefully stops the server
func (s *Server) Stop() {
	log.Printf("[SERVER] Shutting down...")

	if s.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.httpServer.Shutdown(ctx)
	}

	s.streamsMu.Lock()
	for _, stream := range s.streams {
		stream.stop()
	}
	s.streamsMu.Unlock()

	if s.controlSock != "" {
		os.Remove(s.controlSock)
	}
}

// streamFlag is a custom flag type for multiple --stream arguments
type streamFlag []string

func (s *streamFlag) String() string {
	return strings.Join(*s, ", ")
}

func (s *streamFlag) Set(value string) error {
	*s = append(*s, value)
	return nil
}

func main() {
	var streams streamFlag
	bind := flag.String("bind", "0.0.0.0:8080", "HTTP bind address")
	statsFile := flag.String("stats", "", "Stats output file (JSON)")
	controlSock := flag.String("control", "", "Control socket path")
	iface := flag.String("interface", "lo", "Network interface for multicast")
	maxClients := flag.Int("max-clients", 100, "Max HTTP clients per stream (0=unlimited)")
	bufferPackets := flag.Int("buffer-packets", 2000, "Packet buffer size per client")
	flag.Var(&streams, "stream", "Stream mapping: /path=udp://addr:port (can be repeated)")
	flag.Parse()

	server := NewServer(*bind, *statsFile, *controlSock, *iface, *maxClients, *bufferPackets)

	for _, s := range streams {
		parts := strings.SplitN(s, "=", 2)
		if len(parts) != 2 {
			log.Fatalf("Invalid stream format: %s (expected /path=udp://addr:port)", s)
		}
		path := parts[0]
		udpURL := parts[1]

		addr, port, err := parseUDPURL(udpURL)
		if err != nil {
			log.Fatalf("Invalid UDP URL: %s: %v", udpURL, err)
		}

		if err := server.AddStream(path, addr, port); err != nil {
			log.Fatalf("Failed to add stream: %v", err)
		}
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		server.Stop()
		os.Exit(0)
	}()

	log.Printf("[SERVER] http-ts-server starting")
	log.Printf("[SERVER] Bind: %s", *bind)
	log.Printf("[SERVER] Interface: %s", *iface)
	log.Printf("[SERVER] Max clients: %d, Buffer: %d packets", *maxClients, *bufferPackets)
	if *statsFile != "" {
		log.Printf("[SERVER] Stats: %s", *statsFile)
	}
	if *controlSock != "" {
		log.Printf("[SERVER] Control: %s", *controlSock)
	}

	if err := server.Start(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("[ERROR] Server error: %v", err)
	}
}
