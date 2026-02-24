package comms

import (
	"context"
	"encoding/binary"
	"io"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// ─── μ-law codec (G.711 ITU-T G.191) ─────────────────────────────────────────

var ulawSegEnd = [8]int{0x00FF, 0x01FF, 0x03FF, 0x07FF, 0x0FFF, 0x1FFF, 0x3FFF, 0x7FFF}

func encodeMuLaw(s int16) byte {
	const (
		bias = 0x84
		clip = 32635
	)
	sign := byte(0)
	pcm := int(s)
	if pcm < 0 {
		sign = 0x80
		pcm = -pcm
	}
	if pcm > clip {
		pcm = clip
	}
	pcm += bias
	seg := 0
	for seg < 8 && pcm > ulawSegEnd[seg] {
		seg++
	}
	return ^(sign | byte(seg<<4) | byte((pcm>>(seg+3))&0x0F))
}

func decodeMuLaw(u byte) int16 {
	u = ^u
	t := (int(u&0x0F) << 3) + 0x84
	t <<= (u & 0x70) >> 4
	if u&0x80 != 0 {
		return int16(0x84 - t)
	}
	return int16(t - 0x84)
}

// ─── Resampling ───────────────────────────────────────────────────────────────

// resample converts a PCM16 sample slice from srcRate to dstRate (mono only).
func resample(samples []int16, srcRate, dstRate int) []int16 {
	if srcRate == dstRate {
		return samples
	}
	ratio := float64(srcRate) / float64(dstRate)
	targetLen := int(float64(len(samples)) / ratio)
	if targetLen == 0 {
		return samples
	}
	out := make([]int16, targetLen)
	for i := 0; i < targetLen; i++ {
		srcF := float64(i) * ratio
		lo := int(srcF)
		frac := srcF - float64(lo)
		if lo+1 >= len(samples) {
			out[i] = samples[lo]
		} else {
			out[i] = int16(float64(samples[lo])*(1-frac) + float64(samples[lo+1])*frac)
		}
	}
	return out
}

// pcm16ToBytes converts int16 samples to little-endian bytes.
func pcm16ToBytes(samples []int16) []byte {
	b := make([]byte, len(samples)*2)
	for i, s := range samples {
		binary.LittleEndian.PutUint16(b[i*2:], uint16(s))
	}
	return b
}

// bytesToPCM16 converts little-endian bytes to int16 samples.
func bytesToPCM16(b []byte) []int16 {
	n := len(b) / 2
	out := make([]int16, n)
	for i := 0; i < n; i++ {
		out[i] = int16(binary.LittleEndian.Uint16(b[i*2:]))
	}
	return out
}

// ─── AudioStream ──────────────────────────────────────────────────────────────

// AudioStream is a bidirectional PCM audio stream for a COMMS call.
//
// All audio is at 16 kHz, 16-bit, mono (the format expected by AI models).
// Internally the SDK converts to/from the COMMS PCMU (G.711 8 kHz) codec.
//
// Read receives audio from the remote party.
// Write sends audio to the remote party.
type AudioStream struct {
	// inbound PCM16 at 16kHz from the remote party
	inCh chan []byte

	// local pion track for sending audio to the bridge
	localTrack *webrtc.TrackLocalStaticSample

	mu     sync.Mutex
	closed bool
	done   chan struct{}
}

func newAudioStream(localTrack *webrtc.TrackLocalStaticSample) *AudioStream {
	return &AudioStream{
		inCh:       make(chan []byte, 128),
		localTrack: localTrack,
		done:       make(chan struct{}),
	}
}

// Read reads incoming audio as 16-bit PCM at 16 kHz (little-endian bytes).
// It blocks until data is available or the stream is closed.
// Implements io.Reader.
func (s *AudioStream) Read(p []byte) (int, error) {
	select {
	case chunk, ok := <-s.inCh:
		if !ok {
			return 0, io.EOF
		}
		n := copy(p, chunk)
		return n, nil
	case <-s.done:
		return 0, io.EOF
	}
}

// Write sends outgoing audio as 16-bit PCM at 16 kHz (little-endian bytes).
// The SDK converts to PCMU 8 kHz internally and packetises as RTP frames.
// Implements io.Writer.
func (s *AudioStream) Write(p []byte) (int, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	s.mu.Unlock()

	const (
		frameSize8k = 160             // 160 samples @ 8kHz = 20ms
		frameDur    = 20 * time.Millisecond
	)

	// Decode incoming bytes to int16 @ 16kHz
	pcm16k := bytesToPCM16(p)

	// Resample 16kHz → 8kHz
	pcm8k := resample(pcm16k, 16000, 8000)

	// Encode to PCMU and send in 20ms frames
	pcmu := make([]byte, len(pcm8k))
	for i, sample := range pcm8k {
		pcmu[i] = encodeMuLaw(sample)
	}

	silence := encodeMuLaw(0)
	for offset := 0; offset < len(pcmu); offset += frameSize8k {
		end := offset + frameSize8k
		if end > len(pcmu) {
			end = len(pcmu)
		}
		frame := pcmu[offset:end]
		// Pad short final frame
		if len(frame) < frameSize8k {
			padded := make([]byte, frameSize8k)
			copy(padded, frame)
			for i := len(frame); i < frameSize8k; i++ {
				padded[i] = silence
			}
			frame = padded
		}
		s.localTrack.WriteSample(media.Sample{ //nolint:errcheck
			Data:     frame,
			Duration: frameDur,
		})
	}

	return len(p), nil
}

// Close signals that the stream is done. Further reads return EOF.
func (s *AudioStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.done)
	}
	return nil
}

// pushInbound is called by the RTP receiver to deliver decoded PCM to the Read channel.
// Audio arrives as PCMU 8kHz RTP; we decode and resample to 16kHz before queuing.
func (s *AudioStream) pushInbound(pcmuPayload []byte) {
	// Decode PCMU → PCM16 @ 8kHz
	pcm8k := make([]int16, len(pcmuPayload))
	for i, b := range pcmuPayload {
		pcm8k[i] = decodeMuLaw(b)
	}
	// Resample 8kHz → 16kHz
	pcm16k := resample(pcm8k, 8000, 16000)
	chunk := pcm16ToBytes(pcm16k)

	select {
	case s.inCh <- chunk:
	case <-s.done:
	}
}

// ─── Background RTP receiver ─────────────────────────────────────────────────

// startRTPReceiver reads PCMU RTP from the remote WebRTC track and pushes
// decoded audio into the AudioStream's inbound channel.
func startRTPReceiver(ctx context.Context, track *webrtc.TrackRemote, stream *AudioStream) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-stream.done:
				return
			default:
			}
			pkt, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			stream.pushInbound(pkt.Payload)
		}
	}()
}

// sendSilence continuously sends PCMU silence until ctx is cancelled.
func sendSilence(ctx context.Context, track *webrtc.TrackLocalStaticSample) {
	const frameDur = 20 * time.Millisecond
	silence := encodeMuLaw(0)
	frame := make([]byte, 160)
	for i := range frame {
		frame[i] = silence
	}
	t := time.NewTicker(frameDur)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			track.WriteSample(media.Sample{Data: frame, Duration: frameDur}) //nolint:errcheck
		}
	}
}
