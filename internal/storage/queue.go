package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"Blue-talk/internal/message"
)

const maximumQueuedMessages = 10000

var invalidFilenameChars = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

type Queue struct {
	path  string
	mu    sync.Mutex
	items []message.Message
}

func OpenQueue(path string) (*Queue, error) {
	if path == "" {
		return nil, errors.New("queue path cannot be empty")
	}
	queue := &Queue{path: path}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return queue, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read message queue %s: %w", path, err)
	}
	if err := json.Unmarshal(data, &queue.items); err != nil {
		return nil, fmt.Errorf("decode message queue %s: %w", path, err)
	}
	if len(queue.items) > maximumQueuedMessages {
		return nil, fmt.Errorf("message queue %s contains more than %d entries", path, maximumQueuedMessages)
	}
	for index, msg := range queue.items {
		if msg.ID == "" || msg.Source == "" || msg.Destination == "" || msg.Type != "message" || msg.TTL < 1 {
			return nil, fmt.Errorf("message queue %s contains an invalid entry at index %d", path, index)
		}
	}
	return queue, nil
}

func DefaultQueuePath(nodeID string) (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("find user config directory: %w", err)
	}
	safeID := strings.Trim(invalidFilenameChars.ReplaceAllString(nodeID, "_"), "_")
	if len(safeID) > 32 {
		safeID = safeID[:32]
	}
	hash := sha256.Sum256([]byte(nodeID))
	name := fmt.Sprintf("queue-%s-%s.json", safeID, hex.EncodeToString(hash[:6]))
	return filepath.Join(configDir, "blue-talk", name), nil
}

func (q *Queue) Enqueue(msg message.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, pending := range q.items {
		if pending.Source == msg.Source && pending.ID == msg.ID {
			return nil
		}
	}
	if len(q.items) >= maximumQueuedMessages {
		return fmt.Errorf("message queue is full (maximum %d)", maximumQueuedMessages)
	}
	items := append(append([]message.Message(nil), q.items...), msg)
	if err := q.save(items); err != nil {
		return err
	}
	q.items = items
	return nil
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func (q *Queue) Pending() []message.Message {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]message.Message(nil), q.items...)
}

func (q *Queue) Remove(source, id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	items := make([]message.Message, 0, len(q.items))
	for _, pending := range q.items {
		if pending.Source != source || pending.ID != id {
			items = append(items, pending)
		}
	}
	if len(items) == len(q.items) {
		return nil
	}
	if err := q.save(items); err != nil {
		return err
	}
	q.items = items
	return nil
}

func (q *Queue) save(items []message.Message) error {
	data, err := json.Marshal(items)
	if err != nil {
		return fmt.Errorf("encode message queue: %w", err)
	}
	dir := filepath.Dir(q.path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("create message queue directory %s: %w", dir, err)
	}
	file, err := os.CreateTemp(dir, ".blue-talk-queue-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary message queue: %w", err)
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)

	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return fmt.Errorf("write temporary message queue: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync temporary message queue: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close temporary message queue: %w", err)
	}
	if err := os.Rename(tempPath, q.path); err != nil {
		return fmt.Errorf("replace message queue %s: %w", q.path, err)
	}
	return nil
}
