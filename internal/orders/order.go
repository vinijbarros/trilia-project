package orders

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

type Status string

const (
	StatusCreated    Status = "CRIADO"
	StatusProcessing Status = "PROCESSANDO"
	StatusProcessed  Status = "PROCESSADO"
	MaxProductLength        = 200
)

var (
	ErrProduct    = errors.New("product must contain 1 to 200 Unicode code points")
	ErrQuantity   = errors.New("quantity must be positive")
	ErrTransition = errors.New("invalid order status transition")
	ErrNotFound   = errors.New("order not found")
	ErrDuplicate  = errors.New("duplicate order")
)

type CreateInput struct {
	Product  string `json:"product"`
	Quantity int64  `json:"quantity"`
}

type Order struct {
	OrderID   string    `json:"order_id" bson:"order_id"`
	Product   string    `json:"product" bson:"product"`
	Quantity  int64     `json:"quantity" bson:"quantity"`
	Status    Status    `json:"status" bson:"status"`
	CreatedAt time.Time `json:"created_at" bson:"created_at"`
}

type OrderRepository interface {
	Insert(context.Context, Order) error
	FindByID(context.Context, string) (Order, error)
	StartProcessing(context.Context, string, time.Duration) error
	MarkProcessed(context.Context, string) error
}

func New(input CreateInput) (Order, error) {
	product := strings.TrimSpace(input.Product)
	if product == "" || !utf8.ValidString(product) || utf8.RuneCountInString(product) > MaxProductLength {
		return Order{}, ErrProduct
	}
	if input.Quantity <= 0 {
		return Order{}, ErrQuantity
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return Order{}, errors.New("could not generate order ID")
	}
	return Order{OrderID: id.String(), Product: product, Quantity: input.Quantity, Status: StatusCreated, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}, nil
}

func (s Status) CanTransitionTo(next Status) bool {
	return (s == StatusCreated && next == StatusProcessing) || (s == StatusProcessing && next == StatusProcessed)
}

func ValidID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id.Version() == 4 && id.Variant() == uuid.RFC4122 && id.String() == value
}
