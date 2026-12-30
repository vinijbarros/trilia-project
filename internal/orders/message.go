package orders

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

type ProcessingMessage struct {
	OrderID string `json:"order_id"`
	Status  Status `json:"status"`
}

func (m ProcessingMessage) Validate() error {
	if !ValidID(m.OrderID) || m.Status != StatusProcessing {
		return errors.New("invalid processing message")
	}
	return nil
}

func DecodeMessage(body []byte) (ProcessingMessage, error) {
	invalid := errors.New("invalid processing message")
	if len(body) > 1024 || !utf8.Valid(body) {
		return ProcessingMessage{}, invalid
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	token, err := dec.Token()
	if err != nil || token != json.Delim('{') {
		return ProcessingMessage{}, invalid
	}
	// O decodificador padrão aceitaria chaves repetidas e escolheria o último valor.
	var msg ProcessingMessage
	var hasID, hasStatus bool
	for dec.More() {
		token, err = dec.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return ProcessingMessage{}, invalid
		}
		switch key {
		case "order_id":
			if hasID || dec.Decode(&msg.OrderID) != nil {
				return ProcessingMessage{}, invalid
			}
			hasID = true
		case "status":
			if hasStatus || dec.Decode(&msg.Status) != nil {
				return ProcessingMessage{}, invalid
			}
			hasStatus = true
		default:
			if strings.EqualFold(key, "order_id") || strings.EqualFold(key, "status") || dec.Decode(new(json.RawMessage)) != nil {
				return ProcessingMessage{}, invalid
			}
		}
	}
	token, err = dec.Token()
	if err != nil || token != json.Delim('}') || len(bytes.Trim(body[dec.InputOffset():], " \t\r\n")) != 0 || msg.Validate() != nil {
		return ProcessingMessage{}, invalid
	}
	return msg, nil
}
