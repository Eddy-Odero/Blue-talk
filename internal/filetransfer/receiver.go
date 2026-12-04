package filetransfer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"Blue-talk/internal/message"
)

type transfer struct {
	file       *os.File
	tempPath   string
	filename   string
	fileSize   int64
	chunkCount int
	checksum   string
	source     string
	received   []bool
	receivedN  int
}

type Receiver struct {
	dir       string
	mu        sync.Mutex
	transfers map[string]*transfer
	reserved  int64
	closed    bool
}

func NewReceiver(dir string) (*Receiver, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("received files directory cannot be empty")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("create received files directory %s: %w", dir, err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("inspect received files directory %s: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("received files path %s is not a directory", dir)
	}
	return &Receiver{dir: dir, transfers: make(map[string]*transfer)}, nil
}

// Handle consumes file chunks and returns the saved file path when a transfer
// is complete. Messages with other payloads are left for normal message output.
func (r *Receiver) Handle(msg message.Message) (bool, string, error) {
	if !strings.HasPrefix(msg.Payload, payloadPrefix) {
		return false, "", nil
	}
	var part chunk
	if err := json.Unmarshal([]byte(strings.TrimPrefix(msg.Payload, payloadPrefix)), &part); err != nil {
		return true, "", fmt.Errorf("decode file chunk: %w", err)
	}
	if err := validateChunk(msg, part); err != nil {
		return true, "", err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return true, "", errors.New("file receiver is closed")
	}
	current := r.transfers[part.TransferID]
	if current == nil {
		if len(r.transfers) >= maximumTransfers || r.reserved+part.FileSize > MaximumActiveSize {
			return true, "", errors.New("file receiver is at its active transfer capacity")
		}
		temp, err := os.CreateTemp(r.dir, ".blue-talk-*.part")
		if err != nil {
			return true, "", fmt.Errorf("create temporary received file: %w", err)
		}
		current = &transfer{
			file:       temp,
			tempPath:   temp.Name(),
			filename:   part.Filename,
			fileSize:   part.FileSize,
			chunkCount: part.Count,
			checksum:   part.SHA256,
			source:     msg.Source,
			received:   make([]bool, part.Count),
		}
		r.transfers[part.TransferID] = current
		r.reserved += part.FileSize
	} else if current.filename != part.Filename || current.fileSize != part.FileSize ||
		current.chunkCount != part.Count || current.checksum != part.SHA256 || current.source != msg.Source {
		return true, "", errors.New("file chunk metadata does not match the active transfer")
	}

	if current.received[part.Index] {
		return true, "", nil
	}
	offset := int64(part.Index) * ChunkSize
	if _, err := current.file.WriteAt(part.Data, offset); err != nil {
		return true, "", fmt.Errorf("write file chunk %d: %w", part.Index, err)
	}
	current.received[part.Index] = true
	current.receivedN++
	if current.receivedN != current.chunkCount {
		return true, "", nil
	}

	savedPath, err := r.finish(part.TransferID, current)
	if err != nil {
		r.discard(part.TransferID, current)
		return true, "", err
	}
	delete(r.transfers, part.TransferID)
	r.reserved -= current.fileSize
	return true, savedPath, nil
}

func validateChunk(msg message.Message, part chunk) error {
	if part.TransferID == "" || part.Filename == "" || !validFilename(part.Filename) {
		return errors.New("file chunk has an invalid transfer ID or file name")
	}
	if msg.Source == "" || msg.Destination == "" {
		return errors.New("file chunk message source and destination are required")
	}
	if part.FileSize < 0 || part.FileSize > MaximumFileSize {
		return fmt.Errorf("file chunk size must be between 0 and %d bytes", MaximumFileSize)
	}
	wantCount := int((part.FileSize + ChunkSize - 1) / ChunkSize)
	if wantCount == 0 {
		wantCount = 1
	}
	if part.Count != wantCount || part.Index < 0 || part.Index >= part.Count {
		return errors.New("file chunk index or count is invalid")
	}
	if len(part.SHA256) != sha256.Size*2 {
		return errors.New("file chunk checksum has an invalid length")
	}
	if _, err := hex.DecodeString(part.SHA256); err != nil {
		return errors.New("file chunk checksum is not hexadecimal")
	}
	wantLength := ChunkSize
	remaining := part.FileSize - int64(part.Index*ChunkSize)
	if remaining < int64(wantLength) {
		wantLength = int(remaining)
	}
	if len(part.Data) != wantLength {
		return fmt.Errorf("file chunk %d has %d bytes, want %d", part.Index, len(part.Data), wantLength)
	}
	return nil
}

func (r *Receiver) finish(id string, current *transfer) (string, error) {
	if err := current.file.Sync(); err != nil {
		return "", fmt.Errorf("sync received file: %w", err)
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, io.NewSectionReader(current.file, 0, current.fileSize)); err != nil {
		return "", fmt.Errorf("verify received file: %w", err)
	}
	if hex.EncodeToString(hash.Sum(nil)) != current.checksum {
		return "", fmt.Errorf("received file %s failed SHA-256 verification", current.filename)
	}
	if err := current.file.Close(); err != nil {
		return "", fmt.Errorf("close received file: %w", err)
	}

	finalPath := filepath.Join(r.dir, current.filename)
	finalFile, err := os.OpenFile(finalPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", fmt.Errorf("create received file %s: %w", finalPath, err)
	}
	source, err := os.Open(current.tempPath)
	if err != nil {
		_ = finalFile.Close()
		_ = os.Remove(finalPath)
		return "", fmt.Errorf("open completed temporary file: %w", err)
	}
	_, copyErr := io.Copy(finalFile, source)
	sourceCloseErr := source.Close()
	syncErr := finalFile.Sync()
	closeErr := finalFile.Close()
	if err := errors.Join(copyErr, sourceCloseErr, syncErr, closeErr); err != nil {
		_ = os.Remove(finalPath)
		return "", fmt.Errorf("save received file %s: %w", finalPath, err)
	}
	if err := os.Remove(current.tempPath); err != nil {
		_ = os.Remove(finalPath)
		return "", fmt.Errorf("remove temporary file for transfer %s: %w", id, err)
	}
	return finalPath, nil
}

func (r *Receiver) discard(id string, current *transfer) {
	_ = current.file.Close()
	_ = os.Remove(current.tempPath)
	delete(r.transfers, id)
	r.reserved -= current.fileSize
}

func (r *Receiver) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var errs []error
	for id, current := range r.transfers {
		if err := current.file.Close(); err != nil {
			errs = append(errs, err)
		}
		if err := os.Remove(current.tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
		delete(r.transfers, id)
	}
	return errors.Join(errs...)
}
