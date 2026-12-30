//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"trilia/internal/orders"
)

type api string

func (a api) request(ctx context.Context, path, body string, want int, result any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, string(a)+path, strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("invalid API address")
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s unavailable", method, path)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		return fmt.Errorf("%s %s: HTTP %d, expected %d", method, path, resp.StatusCode, want)
	}
	if result != nil {
		return json.NewDecoder(resp.Body).Decode(result)
	}
	return nil
}

func eventually(t *testing.T, limit time.Duration, check func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	for {
		err := check(ctx)
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timeout after %s: %v", limit, err)
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (a api) ready(t *testing.T) {
	t.Helper()
	eventually(t, 15*time.Second, func(ctx context.Context) error {
		if err := a.request(ctx, "/health", "", 200, nil); err != nil {
			return err
		}
		return a.request(ctx, "/ready", "", 200, nil)
	})
}

func (a api) create(ctx context.Context, product string) (string, error) {
	body, _ := json.Marshal(orders.CreateInput{Product: product, Quantity: 2})
	var created orders.Order
	if err := a.request(ctx, "/orders", string(body), 201, &created); err != nil {
		return "", err
	}
	if !orders.ValidID(created.OrderID) || created.Status != orders.StatusCreated {
		return "", fmt.Errorf("invalid creation response")
	}
	return created.OrderID, nil
}

func (a api) wait(t *testing.T, id, product string, want orders.Status) {
	t.Helper()
	eventually(t, 20*time.Second, func(ctx context.Context) error {
		var got orders.Order
		if err := a.request(ctx, "/orders/"+id, "", 200, &got); err != nil {
			return err
		}
		if got.OrderID != id || got.Product != product || got.Quantity != 2 || got.CreatedAt.IsZero() {
			return fmt.Errorf("order fields changed for %s", id)
		}
		if got.Status != want {
			return fmt.Errorf("order %s: got %s, expected %s", id, got.Status, want)
		}
		return nil
	})
}

func smoke(t *testing.T, a api) {
	t.Helper()
	a.ready(t)
	id, err := a.create(t.Context(), "Smoke test")
	if err != nil {
		t.Fatal(err)
	}
	a.wait(t, id, "Smoke test", orders.StatusProcessed)
	t.Logf("order %s reached PROCESSADO", id)
}

func TestSmoke(t *testing.T) {
	url := strings.TrimRight(os.Getenv("API_URL"), "/")
	if url == "" {
		t.Skip("use scripts/smoke-test.sh to target a running API")
	}
	smoke(t, api(url))
}
