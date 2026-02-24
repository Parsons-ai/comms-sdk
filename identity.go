package comms

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// sdkIdentity holds an Ed25519 keypair.
type sdkIdentity struct {
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey
}

// loadIdentityFromHex loads an identity from a hex-encoded 64-byte private key.
func loadIdentityFromHex(privKeyHex string) (*sdkIdentity, error) {
	privBytes, err := hex.DecodeString(privKeyHex)
	if err != nil {
		return nil, fmt.Errorf("decode private key: %w", err)
	}
	if len(privBytes) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("private key must be %d bytes, got %d", ed25519.PrivateKeySize, len(privBytes))
	}
	priv := ed25519.PrivateKey(privBytes)
	pub := priv.Public().(ed25519.PublicKey)
	return &sdkIdentity{pub: pub, priv: priv}, nil
}

// loadIdentityFromProfile loads from a CLI profile directory's identity.json.
func loadIdentityFromProfile(dir string) (*sdkIdentity, error) {
	// Expand ~ if present
	if len(dir) >= 2 && dir[:2] == "~/" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		dir = filepath.Join(home, dir[2:])
	}

	data, err := os.ReadFile(filepath.Join(dir, "identity.json"))
	if err != nil {
		return nil, fmt.Errorf("read identity.json from %s: %w", dir, err)
	}

	var stored struct {
		PubHex  string `json:"pub_hex"`
		PrivHex string `json:"priv_hex"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, fmt.Errorf("parse identity.json: %w", err)
	}

	return loadIdentityFromHex(stored.PrivHex)
}

// Generate creates a fresh random Ed25519 keypair.
func Generate() (*sdkIdentity, error) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		return nil, err
	}
	return &sdkIdentity{pub: pub, priv: priv}, nil
}

func (id *sdkIdentity) pubKeyHex() string {
	return hex.EncodeToString(id.pub)
}

func (id *sdkIdentity) privKeyHex() string {
	return hex.EncodeToString(id.priv)
}

func (id *sdkIdentity) sign(payload []byte) []byte {
	return ed25519.Sign(id.priv, payload)
}
