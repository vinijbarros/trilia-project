package orders

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNew(t *testing.T) {
	var input CreateInput
	if err := json.Unmarshal([]byte(`{"product":"  Café  ","quantity":2,"order_id":"fake","status":"PROCESSADO","created_at":"2000-01-01T00:00:00Z"}`), &input); err != nil {
		t.Fatal(err)
	}
	start := time.Now().Truncate(time.Millisecond)
	o, err := New(input)
	if err != nil {
		t.Fatal(err)
	}
	if o.Product != "Café" || o.Quantity != 2 || o.Status != StatusCreated {
		t.Fatalf("unexpected order: %+v", o)
	}
	if o.CreatedAt.Location() != time.UTC || o.CreatedAt.Before(start) || o.CreatedAt.After(time.Now()) || o.CreatedAt.Nanosecond()%1e6 != 0 {
		t.Fatal("invalid creation time")
	}
	id, err := uuid.Parse(o.OrderID)
	if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 {
		t.Fatal("expected UUID v4")
	}
	second, err := New(CreateInput{strings.Repeat("á", MaxProductLength), 1})
	if err != nil || second.OrderID == o.OrderID {
		t.Fatal("expected a distinct ID at product length limit")
	}
}

func TestInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		input CreateInput
		want  error
	}{
		{CreateInput{"", 1}, ErrProduct},
		{CreateInput{" \t\n", 1}, ErrProduct},
		{CreateInput{strings.Repeat("á", MaxProductLength+1), 1}, ErrProduct},
		{CreateInput{"\xff", 1}, ErrProduct},
		{CreateInput{"book", 0}, ErrQuantity},
		{CreateInput{"book", -1}, ErrQuantity},
	} {
		if _, err := New(tc.input); err != tc.want {
			t.Errorf("got %v, want %v", err, tc.want)
		}
	}
	var input CreateInput
	if json.Unmarshal([]byte(`{"quantity":1.5}`), &input) == nil {
		t.Error("accepted fractional quantity")
	}
}

func TestTransitions(t *testing.T) {
	statuses := []Status{StatusCreated, StatusProcessing, StatusProcessed, "UNKNOWN"}
	for _, from := range statuses {
		for _, to := range statuses {
			if from.CanTransitionTo(to) != ((from == "CRIADO" && to == "PROCESSANDO") || (from == "PROCESSANDO" && to == "PROCESSADO")) {
				t.Errorf("unexpected transition policy: %s to %s", from, to)
			}
		}
	}
}
