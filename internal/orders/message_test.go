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
	var fields map[string]string
	if err != nil || json.Unmarshal(body, &fields) != nil || len(fields) != 2 || fields["order_id"] != id || fields["status"] != "PROCESSANDO" {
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

func TestAmbiguousProcessingMessage(t *testing.T) {
	const validID = "f29c6c11-3ce0-4ce5-8f20-0840f3d88999"
	for _, body := range []string{
		`{"order_id":"other","order_id":"` + validID + `","status":"PROCESSANDO"}`,
		`{"order_id":"` + validID + `","status":"PROCESSADO","status":"PROCESSANDO"}`,
		`{"order_id":"` + validID + `","status":"PROCESSANDO","STATUS":"PROCESSANDO"}`,
	} {
		if _, err := DecodeMessage([]byte(body)); err == nil {
			t.Errorf("accepted ambiguous event: %s", body)
		}
	}
}

func TestProcessingMessageWithMetadata(t *testing.T) {
	body := []byte(`{"status":"PROCESSANDO","metadata":{"source":"test"},"order_id":"f29c6c11-3ce0-4ce5-8f20-0840f3d88999"}`)
	if _, err := DecodeMessage(body); err != nil {
		t.Fatal(err)
	}
}
