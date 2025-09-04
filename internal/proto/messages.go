package proto

import (
	"encoding/json"
	"fmt"
)

type Command string

const (
	OpAddItem     Command = "addItem"
	OpDeleteItem  Command = "deleteItem"
	OpGetItem     Command = "getItem"
	OpGetAllItems Command = "getAllItems"
)

type Message struct {
	Op           Command `json:"op"`
	Key          string  `json:"key,omitempty"`
	Value        string  `json:"value,omitempty"`
	ResponseFile string  `json:"response_file,omitempty"`
}

func (m Message) Validate() error {
	switch m.Op {
	case OpAddItem:
		if m.Key == "" {
			return fmt.Errorf("addItem requires key")
		}
		return nil
	case OpDeleteItem, OpGetItem:
		if m.Key == "" {
			return fmt.Errorf("%s requires key", m.Op)
		}
		return nil
	case OpGetAllItems:
		return nil
	default:
		return fmt.Errorf("unknown op: %s", m.Op)
	}
}

func (m Message) Marshal() ([]byte, error) {
	return json.Marshal(m)
}

func Unmarshal(b []byte) (Message, error) {
	var m Message
	err := json.Unmarshal(b, &m)
	return m, err
}
