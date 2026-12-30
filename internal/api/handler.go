package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"
	"unicode/utf8"

	"trilia/internal/orders"
	"trilia/internal/rabbitmq"
)

const maxBody = 16 << 10

type repository interface {
	Insert(context.Context, orders.Order) error
	FindByID(context.Context, string) (orders.Order, error)
	MarkPublished(context.Context, string) error
	Ping(context.Context) error
}

type publisher interface {
	Publish(context.Context, orders.ProcessingMessage) error
	Connected() bool
}

type handler struct {
	repo   repository
	broker publisher
	log    *slog.Logger
}

func New(repo repository, broker publisher, logger *slog.Logger) http.Handler {
	h := handler{repo, broker, logger}
	mux := http.NewServeMux()
	mux.HandleFunc("/orders", only(http.MethodPost, h.create))
	mux.HandleFunc("/orders/{order_id}", only(http.MethodGet, h.find))
	mux.HandleFunc("/health", only(http.MethodGet, func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusOK, map[string]string{"status": "ok"})
	}))
	mux.HandleFunc("/ready", only(http.MethodGet, h.ready))
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { fail(w, http.StatusNotFound, "route not found") })
	return mux
}

func only(method string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			w.Header().Set("Allow", method)
			fail(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		next(w, r)
	}
}

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func fail(w http.ResponseWriter, status int, message string) {
	respond(w, status, map[string]string{"error": message})
}

func (h handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if !h.broker.Connected() || h.repo.Ping(ctx) != nil {
		fail(w, http.StatusServiceUnavailable, "not ready")
		return
	}
	respond(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h handler) find(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("order_id")
	if !orders.ValidID(id) {
		fail(w, http.StatusBadRequest, "invalid order_id")
		return
	}
	order, err := h.repo.FindByID(r.Context(), id)
	switch {
	case errors.Is(err, orders.ErrNotFound):
		fail(w, http.StatusNotFound, "order not found")
	case err != nil:
		h.unavailable(w, id, "lookup", err)
	default:
		respond(w, http.StatusOK, order)
	}
}

// A leitura explícita das chaves rejeita duplicatas e variações de maiúsculas.
func decode(body []byte) (orders.CreateInput, bool) {
	var input orders.CreateInput
	if !utf8.Valid(body) {
		return input, false
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	start, err := dec.Token()
	if err != nil || start != json.Delim('{') {
		return input, false
	}
	var product, quantity bool
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return input, false
		}
		switch key {
		case "product":
			if product || dec.Decode(&input.Product) != nil {
				return input, false
			}
			product = true
		case "quantity":
			if quantity || dec.Decode(&input.Quantity) != nil {
				return input, false
			}
			quantity = true
		default:
			return input, false
		}
	}
	end, err := dec.Token()
	return input, product && quantity && err == nil && end == json.Delim('}') && len(bytes.Trim(body[dec.InputOffset():], " \t\r\n")) == 0
}

func (h handler) create(w http.ResponseWriter, r *http.Request) {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(r.Header.Values("Content-Type")) != 1 {
		fail(w, http.StatusUnsupportedMediaType, "expected application/json")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		fail(w, http.StatusRequestEntityTooLarge, "request body exceeds 16 KiB")
		return
	}
	input, ok := decode(body)
	if err != nil || !ok {
		fail(w, http.StatusBadRequest, "expected one JSON object with product and quantity")
		return
	}
	o, err := orders.New(input)
	switch {
	case errors.Is(err, orders.ErrProduct), errors.Is(err, orders.ErrQuantity):
		fail(w, http.StatusBadRequest, err.Error())
		return
	case err != nil:
		fail(w, http.StatusInternalServerError, "could not create order")
		return
	}
	ctx := r.Context()
	if err := h.repo.Insert(ctx, o); err != nil {
		if errors.Is(err, orders.ErrDuplicate) || errors.Is(err, orders.ErrTransition) {
			h.log.Error("order creation conflict", "order_id", o.OrderID)
			fail(w, http.StatusInternalServerError, "could not create order")
			return
		}
		h.unavailable(w, o.OrderID, "insert", err)
		return
	}
	msg := orders.ProcessingMessage{OrderID: o.OrderID, Status: orders.StatusProcessing}
	if err := h.broker.Publish(ctx, msg); err != nil {
		h.unavailable(w, o.OrderID, "publish", err)
		return
	}
	// A publicação já foi confirmada. Uma falha aqui exige reconciliação, não outro POST.
	markerCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := h.repo.MarkPublished(markerCtx, o.OrderID); err != nil {
		h.log.Error("publication marker update failed", "order_id", o.OrderID, "error", category(err))
	}
	w.Header().Set("Location", "/orders/"+o.OrderID)
	respond(w, http.StatusCreated, map[string]string{"order_id": o.OrderID, "status": string(o.Status)})
}

func (h handler) unavailable(w http.ResponseWriter, id, stage string, err error) {
	h.log.Error("order operation failed", "order_id", id, "stage", stage, "error", category(err))
	fail(w, http.StatusServiceUnavailable, "service unavailable")
}

func category(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, rabbitmq.ErrUnroutable):
		return "unroutable"
	default:
		return "dependency failure"
	}
}
