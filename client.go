// Package comms provides a client SDK for the COMMS server.
//
// A COMMS client can send and receive direct messages, send and receive SMS,
// and participate in voice calls. Each client has an Ed25519 identity that
// registers with a COMMS server.
//
// Quick start:
//
//	client, err := comms.New(comms.Config{
//	    ServerURL:  "http://localhost:8080",
//	    PrivKeyHex: os.Getenv("COMMS_PRIVATE_KEY"),
//	})
//	client.OnDM(func(from, text string) { fmt.Println(from, ":", text) })
//	client.OnCall(func(call *comms.Call) {
//	    stream, _ := call.Accept(ctx)
//	    // bridge stream.Read / stream.Write to your AI model
//	})
//	client.Run(ctx)
package comms

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const defaultWSPort = 8443

// Config configures a COMMS client.
type Config struct {
	// ServerURL is the base HTTP URL of the COMMS server (e.g. "http://localhost:8080").
	ServerURL string

	// WSPort is the WebSocket signaling port. Defaults to 8443.
	WSPort int

	// PrivKeyHex is the 64-byte Ed25519 private key in hex.
	// Required if ProfileDir is not set.
	PrivKeyHex string

	// ProfileDir is the path to a saved CLI profile directory
	// (e.g. "~/.comms/cli-profiles/alice"). Used as an alternative to PrivKeyHex.
	ProfileDir string

	// DisplayName is used when registering a new identity.
	DisplayName string
}

// Client is a connected COMMS client.
type Client struct {
	cfg      Config
	id       *sdkIdentity
	http     *http.Client
	wsPort   int
	serverURL string

	mu         sync.RWMutex
	onDM       func(from, text string)
	onSMS      func(from, to, body string)
	onCall     func(call *Call)

	// shared WS connection for signaling (used by active calls too)
	wsMu   sync.Mutex
	wsConn *websocket.Conn
	router *sigRouter
}

// New creates a new COMMS client from cfg.
func New(cfg Config) (*Client, error) {
	if cfg.ServerURL == "" {
		cfg.ServerURL = "http://localhost:8080"
	}
	wsPort := cfg.WSPort
	if wsPort == 0 {
		wsPort = defaultWSPort
	}

	var id *sdkIdentity
	var err error
	if cfg.ProfileDir != "" {
		id, err = loadIdentityFromProfile(cfg.ProfileDir)
	} else if cfg.PrivKeyHex != "" {
		id, err = loadIdentityFromHex(cfg.PrivKeyHex)
	} else {
		return nil, fmt.Errorf("comms: Config requires PrivKeyHex or ProfileDir")
	}
	if err != nil {
		return nil, fmt.Errorf("comms: load identity: %w", err)
	}

	return &Client{
		cfg:       cfg,
		id:        id,
		http:      &http.Client{Timeout: 30 * time.Second},
		wsPort:    wsPort,
		serverURL: cfg.ServerURL,
	}, nil
}

// PublicKey returns this client's public key in hex.
func (c *Client) PublicKey() string {
	return c.id.pubKeyHex()
}

// OnDM registers a handler for incoming COMMS direct messages.
// Called from the Run goroutine; handler must not block.
func (c *Client) OnDM(h func(from, text string)) {
	c.mu.Lock()
	c.onDM = h
	c.mu.Unlock()
}

// OnSMS registers a handler for incoming carrier SMS messages.
// Called from the Run goroutine; handler must not block.
func (c *Client) OnSMS(h func(from, to, body string)) {
	c.mu.Lock()
	c.onSMS = h
	c.mu.Unlock()
}

// OnCall registers a handler for incoming calls.
// The handler receives a *Call; call Accept() to answer or Hangup() to reject.
// Called from the Run goroutine; handler must not block (launch a goroutine).
func (c *Client) OnCall(h func(call *Call)) {
	c.mu.Lock()
	c.onCall = h
	c.mu.Unlock()
}

// Run connects to the COMMS server and processes events until ctx is cancelled.
// Reconnects on disconnect with exponential backoff.
func (c *Client) Run(ctx context.Context) error {
	backoff := 1 * time.Second
	for {
		if err := c.runOnce(ctx); err != nil && ctx.Err() == nil {
			fmt.Printf("[comms] disconnected: %v — reconnecting in %v\n", err, backoff)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
				if backoff < 30*time.Second {
					backoff *= 2
				}
			}
			continue
		}
		return ctx.Err()
	}
}

func (c *Client) runOnce(ctx context.Context) error {
	wsAddr := c.wsURL()
	conn, _, err := websocket.Dial(ctx, wsAddr, nil)
	if err != nil {
		return fmt.Errorf("dial %s: %w", wsAddr, err)
	}

	// Auth handshake
	authMsg := sigMessage{Type: msgTypeAuth, From: c.id.pubKeyHex()}
	if err := writeMsg(ctx, conn, authMsg); err != nil {
		conn.Close(websocket.StatusProtocolError, "auth send failed")
		return fmt.Errorf("send auth: %w", err)
	}
	var authResp sigMessage
	if err := readMsg(ctx, conn, &authResp); err != nil {
		conn.Close(websocket.StatusProtocolError, "auth read failed")
		return fmt.Errorf("read auth response: %w", err)
	}
	if authResp.Type != msgTypeAuthOK {
		conn.Close(websocket.StatusProtocolError, "auth rejected")
		return fmt.Errorf("auth rejected: %s", authResp.Type)
	}

	c.wsMu.Lock()
	c.wsConn = conn
	router := newSigRouter()
	c.router = router
	c.wsMu.Unlock()

	defer func() {
		c.wsMu.Lock()
		if c.wsConn == conn {
			c.wsConn = nil
			c.router = nil
		}
		c.wsMu.Unlock()
		conn.Close(websocket.StatusNormalClosure, "done")
	}()

	// Ping loop
	go func() {
		t := time.NewTicker(15 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				writeMsg(ctx, conn, sigMessage{Type: msgTypePing}) //nolint:errcheck
			}
		}
	}()

	// Read loop
	for {
		var msg sigMessage
		if err := readMsg(ctx, conn, &msg); err != nil {
			return err
		}
		c.dispatch(ctx, conn, router, msg)
	}
}

func (c *Client) dispatch(ctx context.Context, conn *websocket.Conn, router *sigRouter, msg sigMessage) {
	switch msg.Type {
	case msgTypePong:
		// heartbeat

	case msgTypeDirectMessage:
		var payload dmPayload
		if json.Unmarshal(msg.Payload, &payload) == nil {
			c.mu.RLock()
			h := c.onDM
			c.mu.RUnlock()
			if h != nil {
				h(msg.From, payload.Text)
			}
		}

	case msgTypeIncomingSMS:
		var payload smsPayload
		if json.Unmarshal(msg.Payload, &payload) == nil {
			c.mu.RLock()
			h := c.onSMS
			c.mu.RUnlock()
			if h != nil {
				h(payload.From, payload.To, payload.Body)
			}
		}

	case msgTypeIncomingCall:
		var payload incomingCallPayload
		if json.Unmarshal(msg.Payload, &payload) == nil {
			call := &Call{
				id:           payload.CallID,
				callerNumber: payload.CallerNumber,
				calledDID:    payload.CalledDID,
				bridgeKey:    payload.BridgeKey,
				client:       c,
				conn:         conn,
				router:       router,
			}
			c.mu.RLock()
			h := c.onCall
			c.mu.RUnlock()
			if h != nil {
				h(call)
			}
		}

	case msgTypeAnswer, msgTypeCandidate, msgTypeHangup:
		router.route(msg)
	}
}

// SendDM sends a COMMS direct message to a user identified by their public key hex.
func (c *Client) SendDM(ctx context.Context, toPubKey, text string) error {
	payload, err := json.Marshal(dmPayload{Text: text})
	if err != nil {
		return err
	}
	c.wsMu.Lock()
	conn := c.wsConn
	c.wsMu.Unlock()
	if conn == nil {
		return fmt.Errorf("comms: not connected")
	}
	return writeMsg(ctx, conn, sigMessage{
		Type:    msgTypeDirectMessage,
		From:    c.id.pubKeyHex(),
		To:      toPubKey,
		Payload: json.RawMessage(payload),
	})
}

// SendSMS sends a carrier SMS via the COMMS server REST API.
func (c *Client) SendSMS(ctx context.Context, toNumber, text string) error {
	var result map[string]any
	resp, err := c.doHTTP(ctx, "POST", "/api/v1/sms/send", map[string]string{
		"to":   toNumber,
		"text": text,
	}, &result)
	if err != nil {
		return fmt.Errorf("comms: send SMS: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("comms: send SMS failed (HTTP %d): %v", resp.StatusCode, result)
	}
	return nil
}

// Dial places an outbound PSTN call and returns a Call ready for audio.
// The caller must call Accept() on the returned Call to start the audio stream.
func (c *Client) Dial(ctx context.Context, number string) (*Call, error) {
	var result map[string]any
	resp, err := c.doHTTP(ctx, "POST", "/api/v1/calls/outbound", map[string]string{"to": number}, &result)
	if err != nil {
		return nil, fmt.Errorf("comms: dial: %w", err)
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("comms: dial failed (HTTP %d): %v", resp.StatusCode, result)
	}
	callID := fmt.Sprintf("%v", result["call_id"])
	bridgeKey := fmt.Sprintf("%v", result["bridge_peer_key"])

	c.wsMu.Lock()
	conn := c.wsConn
	router := c.router
	c.wsMu.Unlock()
	if conn == nil {
		return nil, fmt.Errorf("comms: not connected — call Run() first")
	}

	return &Call{
		id:        callID,
		bridgeKey: bridgeKey,
		outbound:  true,
		client:    c,
		conn:      conn,
		router:    router,
	}, nil
}

// wsURL returns the WebSocket signaling URL.
func (c *Client) wsURL() string {
	u, err := url.Parse(c.serverURL)
	if err != nil {
		return fmt.Sprintf("ws://localhost:%d/ws", c.wsPort)
	}
	return fmt.Sprintf("ws://%s:%d/ws", u.Hostname(), c.wsPort)
}

// ─── HTTP helpers ─────────────────────────────────────────────────────────────

func (c *Client) doHTTP(ctx context.Context, method, path string, body, out any) (*http.Response, error) {
	var bodyReader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.serverURL+path, bodyReader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c.signRequest(req)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp, err
	}
	if out != nil && len(data) > 0 {
		json.Unmarshal(data, out) //nolint:errcheck
	}
	return resp, nil
}

func (c *Client) signRequest(req *http.Request) {
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	payload := fmt.Sprintf("%s:%s:%s", ts, req.Method, req.URL.Path)
	sig := c.id.sign([]byte(payload))
	req.Header.Set("X-COMMS-Key", c.id.pubKeyHex())
	req.Header.Set("X-COMMS-Sig", fmt.Sprintf("%x", sig))
	req.Header.Set("X-COMMS-Time", ts)
}
