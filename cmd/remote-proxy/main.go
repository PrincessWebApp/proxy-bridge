package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	socketio "github.com/googollee/go-socket.io"

	"proxy-bridge/internal/protocol"
)

type tunnel struct {
	conn net.Conn
}

type tunnelStore struct {
	mu    sync.RWMutex
	items map[string]*tunnel
}

type connRateLimiter struct {
	mu       sync.Mutex
	limitRPS int
	buckets  map[string]*rateBucket
}

type rateBucket struct {
	windowSec int64
	count     int
}

func newTunnelStore() *tunnelStore {
	return &tunnelStore{items: make(map[string]*tunnel)}
}

func newConnRateLimiter(limitRPS int) *connRateLimiter {
	return &connRateLimiter{
		limitRPS: limitRPS,
		buckets:  make(map[string]*rateBucket),
	}
}

func (l *connRateLimiter) allow(connID string) bool {
	if l.limitRPS <= 0 {
		return true
	}
	nowSec := time.Now().Unix()
	l.mu.Lock()
	defer l.mu.Unlock()

	b, ok := l.buckets[connID]
	if !ok || b.windowSec != nowSec {
		l.buckets[connID] = &rateBucket{windowSec: nowSec, count: 1}
		return true
	}
	if b.count >= l.limitRPS {
		return false
	}
	b.count++
	return true
}

func (l *connRateLimiter) delete(connID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.buckets, connID)
}

func (s *tunnelStore) set(id string, t *tunnel) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[id] = t
}

func (s *tunnelStore) get(id string) (*tunnel, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.items[id]
	return t, ok
}

func (s *tunnelStore) del(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, id)
}

func main() {
	sharedToken := strings.TrimSpace(os.Getenv("PROXY_SHARED_TOKEN"))
	if sharedToken == "" {
		log.Fatal("PROXY_SHARED_TOKEN is required")
	}
	listenAddr := env("REMOTE_LISTEN_ADDR", ":8080")
	maxHTTPBodyBytes := envInt("REMOTE_MAX_HTTP_BODY_BYTES", 2*1024*1024)
	maxTunnelChunkSize := envInt("REMOTE_MAX_TUNNEL_CHUNK_BYTES", 32*1024)
	maxHTTPRPS := envInt("REMOTE_MAX_HTTP_RPS", 50)
	allowedHosts := parseAllowlist(os.Getenv("REMOTE_ALLOWED_HOSTS"))
	tlsCertFile := strings.TrimSpace(os.Getenv("REMOTE_TLS_CERT_FILE"))
	tlsKeyFile := strings.TrimSpace(os.Getenv("REMOTE_TLS_KEY_FILE"))
	if maxHTTPBodyBytes <= 0 || maxTunnelChunkSize <= 0 || maxHTTPRPS <= 0 {
		log.Fatal("REMOTE_MAX_HTTP_BODY_BYTES, REMOTE_MAX_TUNNEL_CHUNK_BYTES and REMOTE_MAX_HTTP_RPS must be positive")
	}

	server := socketio.NewServer(nil)
	tunnels := newTunnelStore()
	httpLimiter := newConnRateLimiter(maxHTTPRPS)

	server.OnConnect("/", func(s socketio.Conn) error {
		connURL := s.URL()
		if (&connURL).Query().Get("token") != sharedToken {
			return errors.New("unauthorized")
		}
		log.Printf("client connected: %s", s.ID())
		return nil
	})

	server.OnEvent("/", "http_request", func(s socketio.Conn, req protocol.HTTPRequestPayload) {
		if !httpLimiter.allow(s.ID()) {
			s.Emit("http_response", protocol.HTTPResponsePayload{
				RequestID: req.RequestID,
				Error:     "rate limit exceeded",
			})
			return
		}
		resp := handleHTTPRequest(req, maxHTTPBodyBytes, allowedHosts)
		s.Emit("http_response", resp)
	})

	server.OnEvent("/", "open_tunnel", func(s socketio.Conn, payload protocol.TunnelOpenPayload) {
		handleOpenTunnel(s, payload, tunnels, maxTunnelChunkSize, allowedHosts)
	})

	server.OnEvent("/", "tunnel_data", func(s socketio.Conn, data protocol.TunnelDataPayload) {
		if len(data.Data) > maxTunnelChunkSize {
			if t, ok := tunnels.get(data.TunnelID); ok {
				_ = t.conn.Close()
			}
			s.Emit("tunnel_close", protocol.TunnelClosePayload{TunnelID: data.TunnelID})
			tunnels.del(data.TunnelID)
			return
		}
		t, ok := tunnels.get(data.TunnelID)
		if !ok {
			return
		}
		if _, err := t.conn.Write(data.Data); err != nil {
			_ = t.conn.Close()
			tunnels.del(data.TunnelID)
			s.Emit("tunnel_close", protocol.TunnelClosePayload{TunnelID: data.TunnelID})
		}
	})

	server.OnEvent("/", "tunnel_close", func(s socketio.Conn, payload protocol.TunnelClosePayload) {
		t, ok := tunnels.get(payload.TunnelID)
		if !ok {
			return
		}
		_ = t.conn.Close()
		tunnels.del(payload.TunnelID)
	})

	server.OnError("/", func(s socketio.Conn, err error) {
		log.Printf("socket error: %v", err)
	})

	server.OnDisconnect("/", func(s socketio.Conn, reason string) {
		httpLimiter.delete(s.ID())
		log.Printf("client disconnected: %s, reason: %s", s.ID(), reason)
	})

	go func() {
		if err := server.Serve(); err != nil {
			log.Fatalf("socket.io server failed: %v", err)
		}
	}()
	defer server.Close()

	http.Handle("/socket.io/", server)
	http.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	log.Printf("remote proxy listening on %s", listenAddr)
	var err error
	if tlsCertFile != "" || tlsKeyFile != "" {
		if tlsCertFile == "" || tlsKeyFile == "" {
			log.Fatal("both REMOTE_TLS_CERT_FILE and REMOTE_TLS_KEY_FILE must be set")
		}
		log.Printf("tls enabled with cert %s", tlsCertFile)
		err = http.ListenAndServeTLS(listenAddr, tlsCertFile, tlsKeyFile, nil)
	} else {
		err = http.ListenAndServe(listenAddr, nil)
	}
	if err != nil {
		log.Fatalf("listen failed: %v", err)
	}
}

func env(key, fallback string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	return v
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		log.Fatalf("invalid %s value: %v", key, err)
	}
	return n
}

func handleHTTPRequest(req protocol.HTTPRequestPayload, maxBodySize int, allowedHosts map[string]struct{}) protocol.HTTPResponsePayload {
	if len(req.Body) > maxBodySize {
		return protocol.HTTPResponsePayload{RequestID: req.RequestID, Error: "request body too large"}
	}
	if err := validateAllowedTarget(req.URL, allowedHosts); err != nil {
		return protocol.HTTPResponsePayload{RequestID: req.RequestID, Error: err.Error()}
	}
	outReq, err := http.NewRequest(req.Method, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		return protocol.HTTPResponsePayload{RequestID: req.RequestID, Error: err.Error()}
	}

	outReq.Header = make(http.Header)
	for k, values := range req.Headers {
		if k == "Proxy-Connection" || k == "Proxy-Authorization" {
			continue
		}
		for _, v := range values {
			outReq.Header.Add(k, v)
		}
	}

	client := &http.Client{Timeout: 45 * time.Second}
	resp, err := client.Do(outReq)
	if err != nil {
		return protocol.HTTPResponsePayload{RequestID: req.RequestID, Error: err.Error()}
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return protocol.HTTPResponsePayload{RequestID: req.RequestID, Error: err.Error()}
	}

	headers := make(map[string][]string, len(resp.Header))
	for k, values := range resp.Header {
		dup := make([]string, len(values))
		copy(dup, values)
		headers[k] = dup
	}

	return protocol.HTTPResponsePayload{
		RequestID:  req.RequestID,
		StatusCode: resp.StatusCode,
		Headers:    headers,
		Body:       body,
	}
}

func handleOpenTunnel(
	s socketio.Conn,
	payload protocol.TunnelOpenPayload,
	tunnels *tunnelStore,
	maxTunnelChunkSize int,
	allowedHosts map[string]struct{},
) {
	if err := validateAllowedAddress(payload.Address, allowedHosts); err != nil {
		s.Emit("tunnel_opened", protocol.TunnelOpenedPayload{
			TunnelID: payload.TunnelID,
			Error:    err.Error(),
		})
		return
	}

	conn, err := net.DialTimeout("tcp", payload.Address, 15*time.Second)
	if err != nil {
		s.Emit("tunnel_opened", protocol.TunnelOpenedPayload{
			TunnelID: payload.TunnelID,
			Error:    err.Error(),
		})
		return
	}

	s.Emit("tunnel_opened", protocol.TunnelOpenedPayload{TunnelID: payload.TunnelID})
	tunnels.set(payload.TunnelID, &tunnel{conn: conn})

	go func() {
		buf := make([]byte, maxTunnelChunkSize)
		for {
			n, rErr := conn.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				s.Emit("tunnel_data", protocol.TunnelDataPayload{
					TunnelID: payload.TunnelID,
					Data:     chunk,
				})
			}
			if rErr != nil {
				_ = conn.Close()
				tunnels.del(payload.TunnelID)
				s.Emit("tunnel_close", protocol.TunnelClosePayload{TunnelID: payload.TunnelID})
				return
			}
		}
	}()
}

func parseAllowlist(raw string) map[string]struct{} {
	allowed := make(map[string]struct{})
	for _, item := range strings.Split(raw, ",") {
		host := strings.ToLower(strings.TrimSpace(item))
		if host == "" {
			continue
		}
		allowed[host] = struct{}{}
	}
	return allowed
}

func validateAllowedTarget(rawURL string, allowedHosts map[string]struct{}) error {
	if len(allowedHosts) == 0 {
		return nil
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid target url")
	}
	host := strings.ToLower(u.Hostname())
	if _, ok := allowedHosts[host]; !ok {
		return fmt.Errorf("target host is not allowed")
	}
	return nil
}

func validateAllowedAddress(address string, allowedHosts map[string]struct{}) error {
	if len(allowedHosts) == 0 {
		return nil
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	host = strings.ToLower(strings.TrimSpace(host))
	if _, ok := allowedHosts[host]; !ok {
		return fmt.Errorf("tunnel host is not allowed")
	}
	return nil
}
