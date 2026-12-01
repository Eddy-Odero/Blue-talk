package message

import (
	"encoding/json"
	"io"
)

type Message struct {
	Type        string `json:"type"`
	ID          string `json:"id"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	TTL         int    `json:"ttl"`
	Payload     string `json:"payload"`
}

func Encode(w io.Writer, msg Message) error {
	return json.NewEncoder(w).Encode(msg)
}

func Decode(r io.Reader) (Message, error) {
	var msg Message
	err := json.NewDecoder(r).Decode(&msg)
	return msg, err
}
