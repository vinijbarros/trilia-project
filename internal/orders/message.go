package orders

import (
	"encoding/json"
	"errors"

	"github.com/google/uuid"
)

type ProcessingMessage struct {
	OrderID string `json:"order_id"`
	Status  Status `json:"status"`
}

func (m ProcessingMessage) Validate() error {
	id, err := uuid.Parse(m.OrderID)
	if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 || id.String() != m.OrderID || m.Status != StatusProcessing {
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
