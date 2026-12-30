package orders

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestProcessingMessage(t *testing.T) {
	const id = "f29c6c11-3ce0-4ce5-8f20-0840f3d88999"
	m := ProcessingMessage{id, StatusProcessing}
	body, err := json.Marshal(m)
	if err != nil || string(body) != `{"order_id":"`+id+`","status":"PROCESSANDO"}` {
		t.Fatal("unexpected message contract")
	}
	if got, err := DecodeMessage(body); err != nil || got != m {
		t.Fatal("message round trip failed")
	}
	for _, invalid := range []string{
		"", "{", "null", "{}", string(body) + "{}", strings.Repeat(" ", 1024) + string(body),
		`{"order_id":"` + id + `"}`, `{"status":"PROCESSANDO"}`,
		`{"order_id":5,"status":"PROCESSANDO"}`,
		strings.Replace(string(body), id, "invalid", 1),
		strings.Replace(string(body), "4ce5", "1ce5", 1),
		strings.Replace(string(body), "PROCESSANDO", "CRIADO", 1),
		strings.Replace(string(body), "PROCESSANDO", "PROCESSADO", 1),
	} {
		if _, err := DecodeMessage([]byte(invalid)); err == nil {
			t.Errorf("accepted invalid message: %q", invalid)
		}
	}
}
