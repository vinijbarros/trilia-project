package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"trilia/internal/orders"
	"trilia/internal/rabbitmq"
)

const valid = `{"product":" Mechanical Keyboard ","quantity":2}`

type stub struct {
	calls                                            string
	order                                            orders.Order
	message                                          orders.ProcessingMessage
	marked                                           string
	insertErr, publishErr, markErr, findErr, pingErr error
	disconnected                                     bool
	logs                                             bytes.Buffer
}

func (s *stub) Insert(_ context.Context, o orders.Order) error {
	s.calls += "insert "
	s.order = o
	return s.insertErr
}
func (s *stub) MarkPublished(_ context.Context, id string) error {
	s.calls += "mark "
	s.marked = id
	return s.markErr
}
func (s *stub) FindByID(_ context.Context, id string) (orders.Order, error) {
	s.calls += "find "
	if s.findErr != nil {
		return orders.Order{}, s.findErr
	}
	if id != s.order.OrderID {
		return orders.Order{}, orders.ErrNotFound
	}
	return s.order, nil
}
func (s *stub) Ping(context.Context) error { return s.pingErr }
func (s *stub) Connected() bool            { return !s.disconnected }
func (s *stub) Publish(_ context.Context, msg orders.ProcessingMessage) error {
	s.calls += "publish "
	s.message = msg
	return s.publishErr
}

func (s *stub) request(t *testing.T, method, path, media, body string, want int) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if media != "" {
		r.Header.Set("Content-Type", media)
	}
	w := httptest.NewRecorder()
	New(s, s, slog.New(slog.NewJSONHandler(&s.logs, nil))).ServeHTTP(w, r)
	if w.Code != want || w.Header().Get("Content-Type") != "application/json" || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("%s %s: got %d %s, want %d", method, path, w.Code, w.Body, want)
	}
	if want >= 400 {
		var e map[string]string
		if json.Unmarshal(w.Body.Bytes(), &e) != nil || len(e) != 1 || e["error"] == "" {
			t.Fatal("invalid error contract")
		}
	}
	return w
}

func TestCreateAndFind(t *testing.T) {
	s := new(stub)
	w := s.request(t, "POST", "/orders", "application/json; charset=utf-8", valid, 201)
	o := s.order
	var got map[string]string
	if json.Unmarshal(w.Body.Bytes(), &got) != nil || len(got) != 2 || got["order_id"] != o.OrderID || got["status"] != "CRIADO" {
		t.Fatal("unexpected response")
	}
	if o.Product != "Mechanical Keyboard" || o.Quantity != 2 || o.Status != orders.StatusCreated || o.CreatedAt.IsZero() {
		t.Fatal("invalid stored order")
	}
	if s.calls != "insert publish mark " || s.message.Validate() != nil || s.message.OrderID != o.OrderID || s.marked != o.OrderID {
		t.Fatal("invalid publication sequence")
	}
	path := w.Header().Get("Location")
	if path != "/orders/"+o.OrderID {
		t.Fatal("invalid location")
	}
	w = s.request(t, "GET", path, "", "", 200)
	var found orders.Order
	if json.Unmarshal(w.Body.Bytes(), &found) != nil || found != o {
		t.Fatal("wrong order")
	}
}

func TestRejectedInput(t *testing.T) {
	for _, body := range []string{
		"", "{", "null", "[]", "{}", valid + "{}", valid + "!", valid + " null",
		`{"product":"x"}`, `{"quantity":1}`, `{"product":"","quantity":1}`,
		`{"product":"   ","quantity":1}`, `{"product":null,"quantity":1}`,
		`{"product":"x","quantity":0}`, `{"product":"x","quantity":-1}`,
		`{"product":"x","quantity":1.5}`, `{"product":"x","quantity":9223372036854775808}`,
		`{"product":"x","quantity":"2"}`, `{"product":"x","quantity":2,"status":"CRIADO"}`,
		`{"product":"x","quantity":2,"order_id":"fake"}`, `{"product":"x","quantity":2,"publication_pending":false}`,
		`{"product":"a","product":"b","quantity":1}`, `{"Product":"x","quantity":2}`,
		strings.Replace(valid, "Keyboard", "\xff", 1),
	} {
		s := new(stub)
		s.request(t, http.MethodPost, "/orders", "application/json", body, 400)
		if s.calls != "" {
			t.Fatal("invalid input reached dependencies")
		}
	}
	s := new(stub)
	for _, media := range []string{"", "text/plain", "application/jsonx"} {
		s.request(t, "POST", "/orders", media, valid, 415)
	}
	s.request(t, "POST", "/orders", "application/json", valid+strings.Repeat(" ", maxBody), 413)
	if s.calls != "" {
		t.Fatal("invalid request reached dependencies")
	}
	s.request(t, "POST", "/orders", "application/json", valid+strings.Repeat(" ", maxBody-len(valid)), 201)
}

func TestCreateFailures(t *testing.T) {
	private := errors.New("secret-password")
	for _, tc := range []struct {
		s     *stub
		code  int
		calls string
	}{
		{&stub{insertErr: private}, 503, "insert "},
		{&stub{insertErr: orders.ErrDuplicate}, 500, "insert "},
		{&stub{publishErr: private}, 503, "insert publish "},
		{&stub{publishErr: rabbitmq.ErrUnroutable}, 503, "insert publish "},
		{&stub{publishErr: context.DeadlineExceeded}, 503, "insert publish "},
		{&stub{markErr: private}, 201, "insert publish mark "},
	} {
		s := tc.s
		w := s.request(t, "POST", "/orders", "application/json", valid, tc.code)
		if s.calls != tc.calls || !strings.Contains(s.logs.String(), s.order.OrderID) || strings.Contains(s.logs.String()+w.Body.String(), "secret-password") {
			t.Fatalf("unsafe error or unexpected calls: %s", s.calls)
		}
	}
}

func TestRoutes(t *testing.T) {
	s := new(stub)
	id := "/orders/" + uuid.NewString()
	s.request(t, "GET", id, "", "", 404)
	s.request(t, "GET", "/orders/bad", "", "", 400)
	s.request(t, "GET", "/missing", "", "", 404)
	w := s.request(t, "GET", "/orders", "", "", 405)
	if w.Header().Get("Allow") != "POST" {
		t.Error("missing allowed method")
	}
	s.request(t, "POST", id, "", "", 405)
	s.request(t, "GET", "/ready", "", "", 200)
	s.disconnected = true
	s.request(t, "GET", "/ready", "", "", 503)
	s.disconnected = false
	s.pingErr = context.DeadlineExceeded
	s.findErr = context.DeadlineExceeded
	s.request(t, "GET", "/ready", "", "", 503)
	s.request(t, "GET", id, "", "", 503)
	s.request(t, "GET", "/health", "", "", 200)
}

type waitingPublisher struct{ confirmed chan struct{} }

func (waitingPublisher) Connected() bool { return true }
func (p waitingPublisher) Publish(ctx context.Context, _ orders.ProcessingMessage) error {
	select {
	case <-p.confirmed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestWaitForConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := new(stub)
		broker := waitingPublisher{confirmed: make(chan struct{})}
		handler := New(repo, broker, slog.Default())
		req := httptest.NewRequest("POST", "/orders", strings.NewReader(valid))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		w.Code = 0
		go handler.ServeHTTP(w, req)
		synctest.Wait()
		if !orders.ValidID(repo.order.OrderID) || w.Code != 0 || w.Body.Len() != 0 || repo.marked != "" {
			t.Error("request must remain pending until broker confirmation")
		}
		close(broker.confirmed)
		synctest.Wait()
		if w.Code != 201 || repo.marked != repo.order.OrderID {
			t.Error("confirmed publication did not complete creation")
		}
	})
}
