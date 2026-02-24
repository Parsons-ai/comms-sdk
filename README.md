# comms-sdk

Go SDK for building agents and applications on the [COMMS](https://comms.parsons.ai) open-source communications network.

## What it does

The SDK handles all COMMS protocol primitives so you can focus on your application logic:

- **Identity** — Ed25519 keypair, load from hex or CLI profile
- **WebSocket signaling** — authenticated connection with auto-reconnect
- **Calls** — answer inbound calls, dial outbound, full WebRTC audio (PCMU/PCMA/Opus)
- **Audio stream** — bidirectional PCM16 at 16kHz; μ-law ↔ PCM conversion is handled internally
- **Messages** — send/receive COMMS native direct messages (free, E2E encrypted) and Telnyx SMS

## Install

```bash
go get github.com/Parsons-ai/comms-sdk
```

## Quick start

```go
client, err := comms.New(comms.Config{
    ServerURL:  "http://your-comms-server:8080",
    WSPort:     8443,
    PrivKeyHex: os.Getenv("COMMS_PRIV_KEY"),
})

client.OnCall(func(call *comms.Call) {
    stream, _ := call.Accept(ctx)
    defer call.Hangup(ctx)

    // stream.Read  → incoming PCM16 16kHz from caller
    // stream.Write → outgoing PCM16 16kHz to caller
    io.Copy(io.Discard, stream) // replace with your AI model
})

client.Run(ctx)
```

## Config

| Field | Env var | Description |
|-------|---------|-------------|
| `ServerURL` | `COMMS_SERVER_URL` | HTTP base URL of your COMMS server |
| `WSPort` | `COMMS_WS_PORT` | WebSocket signaling port (default 8443) |
| `PrivKeyHex` | `COMMS_PRIV_KEY` | 64-byte hex Ed25519 private key |
| `ProfileDir` | `COMMS_PROFILE_DIR` | Path to comms-cli profile directory (alternative to PrivKeyHex) |
| `DisplayName` | — | Display name shown on the network |

Provide either `PrivKeyHex` or `ProfileDir` (not both).

## AudioStream

`call.Accept()` returns an `*AudioStream` with a standard `io.Reader` / `io.Writer` interface at **PCM16, 16kHz, mono**.

- `Read(p []byte)` — receive audio from the caller
- `Write(p []byte)` — send audio to the caller
- `Close()` — tear down the stream

The SDK handles G.711 μ-law ↔ PCM16 transcoding and 8kHz ↔ 16kHz resampling internally.

## Handlers

```go
client.OnDM(func(fromKey, text string) { ... })
client.OnSMS(func(from, to, body string) { ... })
client.OnCall(func(call *comms.Call) { ... })
```

Handlers are called in their own goroutines.

## Sending

```go
client.SendDM(ctx, toPubKey, "hello")          // COMMS native message (free)
client.SendSMS(ctx, "+15551234567", "hello")   // Telnyx carrier SMS
```

## Examples

See [comms-agent](https://github.com/Parsons-ai/comms-agent) — a complete voice + messaging AI agent using Google Gemini Live.

## License

MIT
