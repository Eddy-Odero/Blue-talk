package e2e

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	payloadPrefix = "blue-talk-e2e-v1:"
	maximumSize   = 256 * 1024
)

type Context struct {
	ID          string `json:"id"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
}

type envelope struct {
	Version            int    `json:"version"`
	EphemeralPublicKey string `json:"ephemeral_public_key"`
	Nonce              string `json:"nonce"`
	Ciphertext         string `json:"ciphertext"`
}

func IsEncrypted(payload string) bool {
	return strings.HasPrefix(payload, payloadPrefix)
}

func Encrypt(recipient *ecdh.PublicKey, plaintext string, context Context) (string, error) {
	if recipient == nil {
		return "", errors.New("recipient public key is required")
	}
	if len(plaintext) > maximumSize {
		return "", fmt.Errorf("plaintext exceeds maximum size of %d bytes", maximumSize)
	}
	if err := validateContext(context); err != nil {
		return "", err
	}
	ephemeral, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return "", fmt.Errorf("generate ephemeral encryption key: %w", err)
	}
	shared, err := ephemeral.ECDH(recipient)
	if err != nil {
		return "", fmt.Errorf("derive shared encryption key: %w", err)
	}
	key, err := deriveKey(shared, ephemeral.PublicKey().Bytes(), recipient.Bytes(), context)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("create message cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("create message authenticator: %w", err)
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("generate message nonce: %w", err)
	}
	aad, err := associatedData(context)
	if err != nil {
		return "", err
	}
	ciphertext := aead.Seal(nil, nonce, []byte(plaintext), aad)
	encoded, err := json.Marshal(envelope{
		Version:            1,
		EphemeralPublicKey: base64.RawStdEncoding.EncodeToString(ephemeral.PublicKey().Bytes()),
		Nonce:              base64.RawStdEncoding.EncodeToString(nonce),
		Ciphertext:         base64.RawStdEncoding.EncodeToString(ciphertext),
	})
	if err != nil {
		return "", fmt.Errorf("encode encrypted message: %w", err)
	}
	payload := payloadPrefix + string(encoded)
	if len(payload) > maximumSize {
		return "", fmt.Errorf("encrypted payload exceeds maximum size of %d bytes", maximumSize)
	}
	return payload, nil
}

func Decrypt(privateKey *ecdh.PrivateKey, payload string, context Context) (string, error) {
	if privateKey == nil {
		return "", errors.New("recipient private key is required")
	}
	if err := validateContext(context); err != nil {
		return "", err
	}
	if !IsEncrypted(payload) {
		return "", errors.New("payload is not an encrypted Blue-talk message")
	}
	if len(payload) > maximumSize {
		return "", fmt.Errorf("encrypted payload exceeds maximum size of %d bytes", maximumSize)
	}
	var message envelope
	if err := json.Unmarshal([]byte(strings.TrimPrefix(payload, payloadPrefix)), &message); err != nil {
		return "", fmt.Errorf("decode encrypted message: %w", err)
	}
	if message.Version != 1 {
		return "", fmt.Errorf("unsupported encrypted message version %d", message.Version)
	}
	ephemeralBytes, err := base64.RawStdEncoding.DecodeString(message.EphemeralPublicKey)
	if err != nil {
		return "", fmt.Errorf("decode ephemeral public key: %w", err)
	}
	ephemeral, err := ecdh.X25519().NewPublicKey(ephemeralBytes)
	if err != nil {
		return "", fmt.Errorf("parse ephemeral public key: %w", err)
	}
	nonce, err := base64.RawStdEncoding.DecodeString(message.Nonce)
	if err != nil {
		return "", fmt.Errorf("decode message nonce: %w", err)
	}
	ciphertext, err := base64.RawStdEncoding.DecodeString(message.Ciphertext)
	if err != nil {
		return "", fmt.Errorf("decode encrypted contents: %w", err)
	}
	shared, err := privateKey.ECDH(ephemeral)
	if err != nil {
		return "", fmt.Errorf("derive message key: %w", err)
	}
	key, err := deriveKey(shared, ephemeralBytes, privateKey.PublicKey().Bytes(), context)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("create message cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("create message authenticator: %w", err)
	}
	if len(nonce) != aead.NonceSize() || len(ciphertext) < aead.Overhead() {
		return "", errors.New("encrypted message has an invalid nonce or ciphertext")
	}
	aad, err := associatedData(context)
	if err != nil {
		return "", err
	}
	plaintext, err := aead.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return "", fmt.Errorf("authenticate and decrypt message: %w", err)
	}
	return string(plaintext), nil
}

func deriveKey(shared, ephemeralPublic, recipientPublic []byte, context Context) ([]byte, error) {
	saltInput := append(append([]byte(nil), ephemeralPublic...), recipientPublic...)
	salt := sha256.Sum256(saltInput)
	info := "Blue-talk end-to-end message encryption v1\x00" +
		context.ID + "\x00" + context.Source + "\x00" + context.Destination
	key, err := hkdf.Key(sha256.New, shared, salt[:], info, 32)
	if err != nil {
		return nil, fmt.Errorf("derive message encryption key: %w", err)
	}
	return key, nil
}

func associatedData(context Context) ([]byte, error) {
	data, err := json.Marshal(context)
	if err != nil {
		return nil, fmt.Errorf("encode message authentication context: %w", err)
	}
	return data, nil
}

func validateContext(context Context) error {
	if strings.TrimSpace(context.ID) == "" || strings.TrimSpace(context.Source) == "" || strings.TrimSpace(context.Destination) == "" {
		return errors.New("encrypted message ID, source, and destination are required")
	}
	return nil
}
