package orders

import (
	"encoding/json"
	"errors"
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
	var m ProcessingMessage
	if len(body) > 1024 || json.Unmarshal(body, &m) != nil || m.Validate() != nil {
		return ProcessingMessage{}, errors.New("invalid processing message")
	}
	return m, nil
}
