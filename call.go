package comms

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"
)

// Call represents an active or pending COMMS call.
type Call struct {
	id           string
	callerNumber string
	calledDID    string
	bridgeKey    string
	outbound     bool

	client *Client
	conn   *websocket.Conn
	router *sigRouter

	mu      sync.Mutex
	stream  *AudioStream
	pc      *webrtc.PeerConnection
	ended   bool
	doneCh  chan struct{}
	endOnce sync.Once
}

// CallerNumber returns the phone number of the calling party (PSTN calls only).
func (c *Call) CallerNumber() string { return c.callerNumber }

// CalledDID returns the DID that received this call.
func (c *Call) CalledDID() string { return c.calledDID }

// ID returns the server-assigned call ID.
func (c *Call) ID() string { return c.id }

// Done returns a channel that is closed when the call ends.
func (c *Call) Done() <-chan struct{} {
	c.mu.Lock()
	if c.doneCh == nil {
		c.doneCh = make(chan struct{})
	}
	ch := c.doneCh
	c.mu.Unlock()
	return ch
}

// Accept answers the call and returns a bidirectional AudioStream.
// The AudioStream provides 16 kHz 16-bit PCM audio in both directions.
// Returns an error if the call has already ended or audio negotiation fails.
func (c *Call) Accept(ctx context.Context) (*AudioStream, error) {
	c.mu.Lock()
	if c.doneCh == nil {
		c.doneCh = make(chan struct{})
	}
	c.mu.Unlock()

	pc, localTrack, err := newPeerConnection()
	if err != nil {
		return nil, fmt.Errorf("comms: create peer connection: %w", err)
	}

	c.mu.Lock()
	c.pc = pc
	c.mu.Unlock()

	stream := newAudioStream(localTrack)
	c.mu.Lock()
	c.stream = stream
	c.mu.Unlock()

	// Wire up remote track → AudioStream
	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		startRTPReceiver(ctx, track, stream)
	})

	// Handle connection state changes
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		switch state {
		case webrtc.PeerConnectionStateDisconnected,
			webrtc.PeerConnectionStateFailed,
			webrtc.PeerConnectionStateClosed:
			c.endOnce.Do(func() {
				c.mu.Lock()
				c.ended = true
				if c.doneCh != nil {
					close(c.doneCh)
				}
				c.mu.Unlock()
				stream.Close()
			})
		}
	})

	ws := &wsWriter{conn: c.conn}
	myKey := c.client.id.pubKeyHex()

	if err := doOfferAnswer(ctx, pc, localTrack, ws, myKey, c.bridgeKey, c.router); err != nil {
		pc.Close()
		return nil, fmt.Errorf("comms: WebRTC negotiation: %w", err)
	}

	// Wait for connection
	connected := make(chan struct{})
	var connOnce sync.Once
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state == webrtc.PeerConnectionStateConnected {
			connOnce.Do(func() { close(connected) })
		}
	})

	select {
	case <-ctx.Done():
		pc.Close()
		return nil, ctx.Err()
	case <-time.After(30 * time.Second):
		pc.Close()
		return nil, fmt.Errorf("comms: WebRTC connection timeout")
	case <-connected:
	}

	// Send silence while stream is open (keeps the RTP flow alive)
	go sendSilence(ctx, localTrack)

	// Watch for hangup
	go func() {
		select {
		case <-c.router.hangupCh:
		case <-ctx.Done():
		}
		c.endOnce.Do(func() {
			c.mu.Lock()
			c.ended = true
			if c.doneCh != nil {
				close(c.doneCh)
			}
			c.mu.Unlock()
			stream.Close()
			pc.Close()
		})
	}()

	return stream, nil
}

// Hangup ends the call and sends a hangup signal to the bridge.
func (c *Call) Hangup(ctx context.Context) error {
	ws := &wsWriter{conn: c.conn}
	err := ws.send(ctx, sigMessage{
		Type:  msgTypeHangup,
		From:  c.client.id.pubKeyHex(),
		To:    c.bridgeKey,
	})
	c.endOnce.Do(func() {
		c.mu.Lock()
		c.ended = true
		if c.doneCh != nil {
			close(c.doneCh)
		}
		c.mu.Unlock()
		if c.stream != nil {
			c.stream.Close()
		}
		if c.pc != nil {
			c.pc.Close()
		}
	})
	return err
}

// ─── Peer connection factory ──────────────────────────────────────────────────

func newPeerConnection() (*webrtc.PeerConnection, *webrtc.TrackLocalStaticSample, error) {
	m := &webrtc.MediaEngine{}

	// PCMU preferred (matches SIP bridge)
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypePCMU,
			ClockRate: 8000,
			Channels:  1,
		},
		PayloadType: 0,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, nil, err
	}

	// PCMA fallback
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypePCMA,
			ClockRate: 8000,
			Channels:  1,
		},
		PayloadType: 8,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, nil, err
	}

	// Opus last resort
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1",
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, nil, err
	}

	i := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptors(m, i); err != nil {
		return nil, nil, err
	}

	api := webrtc.NewAPI(
		webrtc.WithMediaEngine(m),
		webrtc.WithInterceptorRegistry(i),
	)

	pc, err := api.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{URLs: []string{"stun:stun.l.google.com:19302"}},
			{URLs: []string{"stun:stun1.l.google.com:19302"}},
		},
	})
	if err != nil {
		return nil, nil, err
	}

	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMU, ClockRate: 8000, Channels: 1},
		"audio", "comms-sdk-audio",
	)
	if err != nil {
		pc.Close()
		return nil, nil, err
	}
	if _, err := pc.AddTrack(track); err != nil {
		pc.Close()
		return nil, nil, err
	}

	return pc, track, nil
}

// ─── Offer/answer exchange ────────────────────────────────────────────────────

// doOfferAnswer creates a WebRTC offer, sends it to the bridge, waits for the
// answer, sets the remote description, then starts the ICE candidate exchange.
func doOfferAnswer(
	ctx context.Context,
	pc *webrtc.PeerConnection,
	localTrack *webrtc.TrackLocalStaticSample,
	ws *wsWriter,
	myKey, bridgeKey string,
	router *sigRouter,
) error {
	// Forward our ICE candidates to the bridge
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		candidateJSON, err := json.Marshal(c.ToJSON())
		if err != nil {
			return
		}
		ws.send(ctx, sigMessage{ //nolint:errcheck
			Type:    msgTypeCandidate,
			From:    myKey,
			To:      bridgeKey,
			Payload: json.RawMessage(candidateJSON),
		})
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("create offer: %w", err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		return fmt.Errorf("set local description: %w", err)
	}

	sdpJSON, err := json.Marshal(offer.SDP)
	if err != nil {
		return fmt.Errorf("marshal SDP: %w", err)
	}
	if err := ws.send(ctx, sigMessage{
		Type:    msgTypeOffer,
		From:    myKey,
		To:      bridgeKey,
		Payload: json.RawMessage(sdpJSON),
	}); err != nil {
		return fmt.Errorf("send offer: %w", err)
	}

	// Wait for answer
	select {
	case <-ctx.Done():
		return ctx.Err()
	case sdp := <-router.answerCh:
		if err := pc.SetRemoteDescription(webrtc.SessionDescription{
			Type: webrtc.SDPTypeAnswer,
			SDP:  sdp,
		}); err != nil {
			return fmt.Errorf("set remote description: %w", err)
		}
	}

	// Drain ICE candidates from bridge
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case c, ok := <-router.candidateCh:
				if !ok {
					return
				}
				pc.AddICECandidate(c) //nolint:errcheck
			}
		}
	}()

	return nil
}
