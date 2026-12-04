package filetransfer

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"Blue-talk/internal/message"
)

const (
	ChunkSize         = 32 * 1024
	MaximumFileSize   = 256 * 1024 * 1024
	MaximumActiveSize = 512 * 1024 * 1024
	maximumTransfers  = 32
	payloadPrefix     = "blue-talk-file-v1:"
)

type chunk struct {
	TransferID string `json:"transfer_id"`
	Filename   string `json:"filename"`
	FileSize   int64  `json:"file_size"`
	Index      int    `json:"index"`
	Count      int    `json:"count"`
	SHA256     string `json:"sha256"`
	Data       []byte `json:"data"`
}

type Sender struct {
	file        *os.File
	source      string
	destination string
	transferID  string
	filename    string
	fileSize    int64
	chunkCount  int
	checksum    string
	nextIndex   int
}

func NewSender(path, source, destination string) (*Sender, error) {
	if strings.TrimSpace(source) == "" || strings.TrimSpace(destination) == "" {
		return nil, errors.New("file transfer source and destination are required")
	}
	filename := filepath.Base(path)
	if !validFilename(filename) {
		return nil, fmt.Errorf("invalid file name %q", filename)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open file %s: %w", path, err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("inspect file %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, errors.New("file transfer source must be a regular file")
	}
	if info.Size() > MaximumFileSize {
		_ = file.Close()
		return nil, fmt.Errorf("file exceeds maximum transfer size of %d bytes", MaximumFileSize)
	}

	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("hash file %s: %w", path, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("rewind file %s: %w", path, err)
	}

	transferID, err := newTransferID()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	count := int((info.Size() + ChunkSize - 1) / ChunkSize)
	if count == 0 {
		count = 1
	}
	return &Sender{
		file:        file,
		source:      source,
		destination: destination,
		transferID:  transferID,
		filename:    filename,
		fileSize:    info.Size(),
		chunkCount:  count,
		checksum:    hex.EncodeToString(hash.Sum(nil)),
	}, nil
}

func (s *Sender) Next() (message.Message, bool, error) {
	if s.nextIndex >= s.chunkCount {
		return message.Message{}, false, nil
	}
	index := s.nextIndex
	length := ChunkSize
	remaining := s.fileSize - int64(index*ChunkSize)
	if remaining < int64(length) {
		length = int(remaining)
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(s.file, data); err != nil {
		return message.Message{}, false, fmt.Errorf("read file chunk %d: %w", index, err)
	}
	encoded, err := json.Marshal(chunk{
		TransferID: s.transferID,
		Filename:   s.filename,
		FileSize:   s.fileSize,
		Index:      index,
		Count:      s.chunkCount,
		SHA256:     s.checksum,
		Data:       data,
	})
	if err != nil {
		return message.Message{}, false, fmt.Errorf("encode file chunk %d: %w", index, err)
	}
	s.nextIndex++
	return message.Message{
		Type:        "message",
		ID:          fmt.Sprintf("file-%s-%08d", s.transferID, index),
		Source:      s.source,
		Destination: s.destination,
		Payload:     payloadPrefix + string(encoded),
	}, true, nil
}

func (s *Sender) Close() error {
	return s.file.Close()
}

func newTransferID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("generate file transfer ID: %w", err)
	}
	return hex.EncodeToString(id[:]), nil
}

func validFilename(name string) bool {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\<>:"|?*`) {
		return false
	}
	for _, char := range name {
		if char < 32 {
			return false
		}
	}
	if strings.TrimRight(name, ". ") != name {
		return false
	}
	base := strings.ToUpper(strings.SplitN(name, ".", 2)[0])
	switch base {
	case "CON", "PRN", "AUX", "NUL":
		return false
	}
	if len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) && base[3] >= '1' && base[3] <= '9' {
		return false
	}
	return true
}
