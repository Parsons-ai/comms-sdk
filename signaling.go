package comms

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/coder/websocket"
	"github.com/pion/webrtc/v4"
)

// Signaling message type constants — must match the server.
const (
	msgTypeAuth          = "auth"
	msgTypeAuthOK        = "auth_ok"
	msgTypePing          = "ping"
	msgTypePong          = "pong"
	msgTypeOffer         = "offer"
	msgTypeAnswer        = "answer"
	msgTypeCandidate     = "candidate"
	msgTypeHangup        = "hangup"
	msgTypeIncomingCall  = "incoming_call"
	msgTypeIncomingSMS   = "incoming_sms"
	msgTypeDirectMessage = "direct_message"
)

// sigMessage is the wire format for all WebSocket messages.
type sigMessage struct {
	Type    string          `json:"type"`
	From    string          `json:"from,omitempty"`
	To      string          `json:"to,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Typed payloads.

type dmPayload struct {
	Text string `json:"text"`
}

type smsPayload struct {
	From string `json:"from"`
	To   string `json:"to"`
	Body string `json:"body"`
}

type incomingCallPayload struct {
	CallID       string `json:"call_id"`
	BridgeKey    string `json:"bridge_key"`
	CallerNumber string `json:"caller_number"`
	CalledDID    string `json:"called_did"`
}

// writeMsg serialises and writes a sigMessage to a WebSocket connection.
func writeMsg(ctx context.Context, conn *websocket.Conn, msg sigMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, data)
}

// readMsg reads and deserialises a sigMessage from a WebSocket connection.
func readMsg(ctx context.Context, conn *websocket.Conn, out *sigMessage) error {
	_, data, err := conn.Read(ctx)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

// ─── Signaling router ─────────────────────────────────────────────────────────

// sigRouter routes incoming WebSocket messages to typed channels.
// Used by active calls to receive answer/candidate/hangup.
type sigRouter struct {
	mu          sync.Mutex
	answerCh    chan string
	candidateCh chan webrtc.ICECandidateInit
	hangupCh    chan struct{}
}

func newSigRouter() *sigRouter {
	return &sigRouter{
		answerCh:    make(chan string, 1),
		candidateCh: make(chan webrtc.ICECandidateInit, 64),
		hangupCh:    make(chan struct{}, 1),
	}
}

func (r *sigRouter) route(msg sigMessage) {
	switch msg.Type {
	case msgTypeAnswer:
		var sdp string
		if json.Unmarshal(msg.Payload, &sdp) == nil {
			select {
			case r.answerCh <- sdp:
			default:
			}
		}
	case msgTypeCandidate:
		var c webrtc.ICECandidateInit
		if json.Unmarshal(msg.Payload, &c) == nil {
			select {
			case r.candidateCh <- c:
			default:
			}
		}
	case msgTypeHangup:
		select {
		case r.hangupCh <- struct{}{}:
		default:
		}
	}
}

// wsWriter serialises concurrent writes to a single WebSocket connection.
type wsWriter struct {
	mu   sync.Mutex
	conn *websocket.Conn
}

func (w *wsWriter) send(ctx context.Context, msg sigMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn.Write(ctx, websocket.MessageText, data)
}
