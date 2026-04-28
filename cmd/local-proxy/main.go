package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	sioClient "github.com/zhouhui8915/go-socket.io-client"

	"proxy-bridge/internal/protocol"
)

type pendingHTTP struct {
	ch chan protocol.HTTPResponsePayload
}

type tunnel struct {
	conn    net.Conn
	opened  chan error
	closeCh chan struct{}
	once    sync.Once
}

type appState struct {
	socket             *sioClient.Client
	maxHTTPBodyBytes   int
	maxTunnelChunkSize int
	pendingMu          sync.RWMutex
	pendingHTTP        map[string]*pendingHTTP
	tunnelsMu          sync.RWMutex
	tunnels            map[string]*tunnel
}

func main() {
	remoteURL := env("REMOTE_SOCKET_IO_URL", "http://127.0.0.1:8080")
	localAddr := env("LOCAL_PROXY_ADDR", "127.0.0.1:6767")
	maxHTTPBodyBytes := envInt("LOCAL_MAX_HTTP_BODY_BYTES", 2*1024*1024)
	maxTunnelChunkSize := envInt("LOCAL_MAX_TUNNEL_CHUNK_BYTES", 32*1024)
	sharedToken := strings.TrimSpace(os.Getenv("PROXY_SHARED_TOKEN"))
	if sharedToken == "" {
		log.Fatal("PROXY_SHARED_TOKEN is required")
	}
	if maxHTTPBodyBytes <= 0 || maxTunnelChunkSize <= 0 {
		log.Fatal("LOCAL_MAX_HTTP_BODY_BYTES and LOCAL_MAX_TUNNEL_CHUNK_BYTES must be positive")
	}

	if err := validateRemoteURL(remoteURL); err != nil {
		log.Fatalf("invalid REMOTE_SOCKET_IO_URL: %v", err)
	}

	cleanupProxy := setSystemProxy(localAddr)
	defer cleanupProxy()

	socket, err := connectSocket(remoteURL, sharedToken)
	if err != nil {
		log.Fatalf("socket connection failed: %v", err)
	}

	state := &appState{
		socket:             socket,
		maxHTTPBodyBytes:   maxHTTPBodyBytes,
		maxTunnelChunkSize: maxTunnelChunkSize,
		pendingHTTP:        make(map[string]*pendingHTTP),
		tunnels:            make(map[string]*tunnel),
	}
	registerSocketHandlers(state)

	server := &http.Server{
		Addr:    localAddr,
		Handler: http.HandlerFunc(state.handleHTTPProxy),
	}

	go func() {
		log.Printf("local proxy listening on %s", localAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("local proxy failed: %v", err)
		}
	}()

	waitForSignal()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
}

func connectSocket(remoteURL, token string) (*sioClient.Client, error) {
	opts := &sioClient.Options{
		Transport: "websocket",
		Query: map[string]string{
			"token": token,
		},
	}
	return sioClient.NewClient(remoteURL, opts)
}

func registerSocketHandlers(state *appState) {
	state.socket.On("http_response", func(payload protocol.HTTPResponsePayload) {
		state.pendingMu.RLock()
		p, ok := state.pendingHTTP[payload.RequestID]
		state.pendingMu.RUnlock()
		if ok {
			p.ch <- payload
		}
	})

	state.socket.On("tunnel_opened", func(payload protocol.TunnelOpenedPayload) {
		state.tunnelsMu.RLock()
		t, ok := state.tunnels[payload.TunnelID]
		state.tunnelsMu.RUnlock()
		if !ok {
			return
		}
		if payload.Error != "" {
			t.opened <- io.ErrUnexpectedEOF
			return
		}
		t.opened <- nil
	})

	state.socket.On("tunnel_data", func(payload protocol.TunnelDataPayload) {
		state.tunnelsMu.RLock()
		t, ok := state.tunnels[payload.TunnelID]
		state.tunnelsMu.RUnlock()
		if !ok {
			return
		}
		if len(payload.Data) > state.maxTunnelChunkSize {
			state.socket.Emit("tunnel_close", protocol.TunnelClosePayload{TunnelID: payload.TunnelID})
			t.safeClose()
			state.deleteTunnel(payload.TunnelID)
			return
		}
		if _, err := t.conn.Write(payload.Data); err != nil {
			t.safeClose()
		}
	})

	state.socket.On("tunnel_close", func(payload protocol.TunnelClosePayload) {
		state.tunnelsMu.RLock()
		t, ok := state.tunnels[payload.TunnelID]
		state.tunnelsMu.RUnlock()
		if ok {
			t.safeClose()
			state.deleteTunnel(payload.TunnelID)
		}
	})
}

func (s *appState) handleHTTPProxy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		s.handleConnect(w, r)
		return
	}
	s.handleRegularHTTP(w, r)
}

func (s *appState) handleRegularHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(s.maxHTTPBodyBytes+1)))
	if err != nil {
		http.Error(w, "bad request body", http.StatusBadRequest)
		return
	}
	_ = r.Body.Close()
	if len(body) > s.maxHTTPBodyBytes {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}

	requestID := mustID()
	respCh := make(chan protocol.HTTPResponsePayload, 1)

	s.pendingMu.Lock()
	s.pendingHTTP[requestID] = &pendingHTTP{ch: respCh}
	s.pendingMu.Unlock()

	defer func() {
		s.pendingMu.Lock()
		delete(s.pendingHTTP, requestID)
		s.pendingMu.Unlock()
	}()

	headers := make(map[string][]string, len(r.Header))
	for k, values := range r.Header {
		dup := make([]string, len(values))
		copy(dup, values)
		headers[k] = dup
	}

	payload := protocol.HTTPRequestPayload{
		RequestID: requestID,
		Method:    r.Method,
		URL:       buildTargetURL(r),
		Headers:   headers,
		Body:      body,
	}

	s.socket.Emit("http_request", payload)

	select {
	case resp := <-respCh:
		if resp.Error != "" {
			http.Error(w, resp.Error, http.StatusBadGateway)
			return
		}
		for k, values := range resp.Headers {
			for _, v := range values {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(resp.Body)
	case <-time.After(60 * time.Second):
		http.Error(w, "remote timeout", http.StatusGatewayTimeout)
	}
}

func (s *appState) handleConnect(w http.ResponseWriter, r *http.Request) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}

	clientConn, _, err := hj.Hijack()
	if err != nil {
		http.Error(w, "hijack failed", http.StatusInternalServerError)
		return
	}

	tunnelID := mustID()
	t := &tunnel{
		conn:    clientConn,
		opened:  make(chan error, 1),
		closeCh: make(chan struct{}),
	}
	s.setTunnel(tunnelID, t)

	s.socket.Emit("open_tunnel", protocol.TunnelOpenPayload{
		TunnelID: tunnelID,
		Address:  r.Host,
	})

	select {
	case openErr := <-t.opened:
		if openErr != nil {
			_, _ = clientConn.Write([]byte("HTTP/1.1 502 Bad Gateway\r\n\r\n"))
			t.safeClose()
			s.deleteTunnel(tunnelID)
			return
		}
	case <-time.After(15 * time.Second):
		_, _ = clientConn.Write([]byte("HTTP/1.1 504 Gateway Timeout\r\n\r\n"))
		t.safeClose()
		s.deleteTunnel(tunnelID)
		return
	}

	_, _ = clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))

	go func() {
		buf := make([]byte, s.maxTunnelChunkSize)
		for {
			n, rErr := clientConn.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				s.socket.Emit("tunnel_data", protocol.TunnelDataPayload{
					TunnelID: tunnelID,
					Data:     chunk,
				})
			}
			if rErr != nil {
				s.socket.Emit("tunnel_close", protocol.TunnelClosePayload{TunnelID: tunnelID})
				t.safeClose()
				s.deleteTunnel(tunnelID)
				return
			}
		}
	}()
}

func (s *appState) setTunnel(id string, t *tunnel) {
	s.tunnelsMu.Lock()
	defer s.tunnelsMu.Unlock()
	s.tunnels[id] = t
}

func (s *appState) deleteTunnel(id string) {
	s.tunnelsMu.Lock()
	defer s.tunnelsMu.Unlock()
	delete(s.tunnels, id)
}

func (t *tunnel) safeClose() {
	t.once.Do(func() {
		_ = t.conn.Close()
		close(t.closeCh)
	})
}

func mustID() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return strings.ReplaceAll(time.Now().Format(time.RFC3339Nano), ":", "")
	}
	return hex.EncodeToString(b)
}

func waitForSignal() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh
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

func buildTargetURL(r *http.Request) string {
	if r.URL.IsAbs() {
		return r.URL.String()
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host + r.URL.RequestURI()
}

func validateRemoteURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("url must include scheme and host")
	}

	host := strings.ToLower(u.Hostname())
	isLocalHost := host == "localhost" || host == "127.0.0.1" || host == "::1"
	isSecure := u.Scheme == "https" || u.Scheme == "wss"
	if !isSecure && !isLocalHost {
		return fmt.Errorf("non-local remote must use https/wss, got %s", u.Scheme)
	}
	return nil
}

func setSystemProxy(proxyAddress string) func() {
	log.Printf("enabling proxy %s", proxyAddress)
	if err := setWindowsProxy(proxyAddress); err != nil {
		log.Printf("system proxy enable warning: %v", err)
	}
	return func() {
		log.Printf("disabling proxy")
		if err := clearWindowsProxy(); err != nil {
			log.Printf("system proxy disable warning: %v", err)
		}
	}
}

func setWindowsProxy(proxy string) error {
	commands := [][]string{
		{"reg", "add", `HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`, "/v", "ProxyEnable", "/t", "REG_DWORD", "/d", "1", "/f"},
		{"reg", "add", `HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`, "/v", "ProxyServer", "/t", "REG_SZ", "/d", proxy, "/f"},
	}
	for _, args := range commands {
		if err := exec.Command(args[0], args[1:]...).Run(); err != nil {
			return err
		}
	}
	return nil
}

func clearWindowsProxy() error {
	commands := [][]string{
		{"reg", "add", `HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`, "/v", "ProxyEnable", "/t", "REG_DWORD", "/d", "0", "/f"},
	}
	for _, args := range commands {
		if err := exec.Command(args[0], args[1:]...).Run(); err != nil {
			return err
		}
	}
	return nil
}
