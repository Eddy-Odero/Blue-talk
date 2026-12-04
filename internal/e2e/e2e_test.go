package e2e

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestEncryptDecryptAndAuthenticateMessageContext(t *testing.T) {
	privatePEM, publicPEM, err := GenerateKeys()
	if err != nil {
		t.Fatalf("GenerateKeys() error = %v", err)
	}
	privateKey, err := LoadPrivateKey(privatePEM)
	if err != nil {
		t.Fatalf("LoadPrivateKey() error = %v", err)
	}
	publicKey, err := LoadPublicKey(publicPEM)
	if err != nil {
		t.Fatalf("LoadPublicKey() error = %v", err)
	}
	context := Context{ID: "message-1", Source: "node-a", Destination: "node-b"}
	encrypted, err := Encrypt(publicKey, "secret text", context)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}
	if strings.Contains(encrypted, "secret text") || !IsEncrypted(encrypted) {
		t.Fatalf("encrypted payload did not hide plaintext: %q", encrypted)
	}
	got, err := Decrypt(privateKey, encrypted, context)
	if err != nil {
		t.Fatalf("Decrypt() error = %v", err)
	}
	if got != "secret text" {
		t.Fatalf("Decrypt() = %q, want secret text", got)
	}
	if _, err := Decrypt(privateKey, encrypted, Context{ID: "changed", Source: "node-a", Destination: "node-b"}); err == nil {
		t.Fatal("Decrypt() succeeded with a different message ID")
	}
}

func TestDecryptRejectsTamperingAndWrongRecipient(t *testing.T) {
	privatePEM, publicPEM, err := GenerateKeys()
	if err != nil {
		t.Fatalf("GenerateKeys() error = %v", err)
	}
	privateKey, err := LoadPrivateKey(privatePEM)
	if err != nil {
		t.Fatalf("LoadPrivateKey() error = %v", err)
	}
	publicKey, err := LoadPublicKey(publicPEM)
	if err != nil {
		t.Fatalf("LoadPublicKey() error = %v", err)
	}
	context := Context{ID: "message-1", Source: "node-a", Destination: "node-b"}
	encrypted, err := Encrypt(publicKey, "sensitive", context)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}
	var envelope envelope
	if err := json.Unmarshal([]byte(strings.TrimPrefix(encrypted, payloadPrefix)), &envelope); err != nil {
		t.Fatalf("Unmarshal(envelope) error = %v", err)
	}
	ciphertext, err := base64.RawStdEncoding.DecodeString(envelope.Ciphertext)
	if err != nil {
		t.Fatalf("DecodeString(ciphertext) error = %v", err)
	}
	ciphertext[0] ^= 1
	envelope.Ciphertext = base64.RawStdEncoding.EncodeToString(ciphertext)
	tamperedJSON, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("Marshal(tampered envelope) error = %v", err)
	}
	tampered := payloadPrefix + string(tamperedJSON)
	if _, err := Decrypt(privateKey, tampered, context); err == nil {
		t.Fatal("Decrypt() succeeded with a tampered envelope")
	}

	otherPrivatePEM, _, err := GenerateKeys()
	if err != nil {
		t.Fatalf("GenerateKeys(other) error = %v", err)
	}
	otherPrivate, err := LoadPrivateKey(otherPrivatePEM)
	if err != nil {
		t.Fatalf("LoadPrivateKey(other) error = %v", err)
	}
	if _, err := Decrypt(otherPrivate, encrypted, context); err == nil {
		t.Fatal("Decrypt() succeeded with the wrong recipient key")
	}
}

func TestKeyFingerprintIsStableAndDistinct(t *testing.T) {
	_, publicPEM, err := GenerateKeys()
	if err != nil {
		t.Fatalf("GenerateKeys() error = %v", err)
	}
	publicKey, err := LoadPublicKey(publicPEM)
	if err != nil {
		t.Fatalf("LoadPublicKey() error = %v", err)
	}
	if got := Fingerprint(publicKey); got == "" || got != Fingerprint(publicKey) {
		t.Fatalf("Fingerprint() = %q, want stable non-empty fingerprint", got)
	}
	_, otherPublicPEM, err := GenerateKeys()
	if err != nil {
		t.Fatalf("GenerateKeys(other) error = %v", err)
	}
	otherPublic, err := LoadPublicKey(otherPublicPEM)
	if err != nil {
		t.Fatalf("LoadPublicKey(other) error = %v", err)
	}
	if Fingerprint(publicKey) == Fingerprint(otherPublic) {
		t.Fatal("different public keys have the same fingerprint")
	}
}
