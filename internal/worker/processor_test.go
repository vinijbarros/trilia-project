package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"trilia/internal/orders"
)

const id = "f29c6c11-3ce0-4ce5-8f20-0840f3d88999"

type fakeRepo struct {
	status                       orders.Status
	calls                        string
	readErr, startErr, finishErr error
	cancel                       context.CancelFunc
}

func (f *fakeRepo) FindByID(_ context.Context, key string) (orders.Order, error) {
	f.calls += "read "
	if key != id {
		return orders.Order{}, orders.ErrNotFound
	}
	return orders.Order{OrderID: key, Status: f.status}, f.readErr
}
func (f *fakeRepo) StartProcessing(_ context.Context, key string, _ time.Duration) error {
	f.calls += "start "
	if key != id || f.status != orders.StatusCreated {
		panic("invalid start")
	}
	if f.startErr == nil || f.startErr == orders.ErrTransition {
		f.status = orders.StatusProcessing
	}
	if f.cancel != nil {
		f.cancel()
	}
	return f.startErr
}
func (f *fakeRepo) MarkProcessed(_ context.Context, key string) error {
	f.calls += "finish "
	if key != id || f.status != orders.StatusProcessing {
		panic("invalid completion")
	}
	if f.finishErr == nil {
		f.status = orders.StatusProcessed
	}
	return f.finishErr
}

func TestProcess(t *testing.T) {
	msg := orders.ProcessingMessage{OrderID: id, Status: orders.StatusProcessing}
	unavailable := errors.New("unavailable")
	for _, tc := range []struct {
		name  string
		repo  fakeRepo
		calls string
		want  error
	}{
		{"created", fakeRepo{status: orders.StatusCreated}, "read start finish ", nil},
		{"completed", fakeRepo{status: orders.StatusProcessed}, "read ", nil},
		{"resume", fakeRepo{status: orders.StatusProcessing}, "read finish ", nil},
		{"concurrent start", fakeRepo{status: orders.StatusCreated, startErr: orders.ErrTransition}, "read start read finish ", nil},
		{"invalid status", fakeRepo{status: "UNKNOWN"}, "read ", orders.ErrTransition},
		{"missing", fakeRepo{readErr: orders.ErrNotFound}, "read ", orders.ErrNotFound},
		{"read failure", fakeRepo{readErr: unavailable}, "read ", unavailable},
		{"start failure", fakeRepo{status: orders.StatusCreated, startErr: unavailable}, "read start ", unavailable},
		{"finish failure", fakeRepo{status: orders.StatusProcessing, finishErr: unavailable}, "read finish ", unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := Processor{Repo: &tc.repo, Delay: time.Millisecond}
			if err := p.Process(t.Context(), msg); err != tc.want || tc.repo.calls != tc.calls {
				t.Fatalf("error=%v calls=%s", err, tc.repo.calls)
			}
			if tc.want == nil {
				if tc.repo.status != orders.StatusProcessed {
					t.Fatal("not completed")
				}
				tc.repo.calls = ""
				if err := p.Process(t.Context(), msg); err != nil || tc.repo.calls != "read " {
					t.Fatal("duplicate caused work")
				}
			}
		})
	}
}

func TestInterruptedProcessing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := &fakeRepo{status: orders.StatusCreated, cancel: cancel}
	p := Processor{Repo: f, Delay: time.Hour}
	for _, m := range []orders.ProcessingMessage{{OrderID: "bad", Status: orders.StatusProcessing}, {OrderID: id, Status: orders.StatusProcessed}} {
		if p.Process(ctx, m) == nil || f.calls != "" {
			t.Fatal("invalid message reached storage")
		}
	}
	msg := orders.ProcessingMessage{OrderID: id, Status: orders.StatusProcessing}
	if err := p.Process(ctx, msg); err != context.Canceled || f.status != orders.StatusProcessing {
		t.Fatal("interrupted order was completed")
	}
	p.Delay = time.Millisecond
	if err := p.Process(t.Context(), msg); err != nil || f.status != orders.StatusProcessed {
		t.Fatal("redelivery did not recover order")
	}
}

func TestProcessingDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeRepo{status: orders.StatusCreated}
		p := Processor{Repo: f, Delay: 2 * time.Second}
		done := make(chan error, 1)
		go func() {
			done <- p.Process(t.Context(), orders.ProcessingMessage{OrderID: id, Status: orders.StatusProcessing})
		}()
		synctest.Wait()
		if f.status != orders.StatusProcessing {
			t.Fatal("processing not visible before delay")
		}
		time.Sleep(2*time.Second - time.Nanosecond)
		synctest.Wait()
		if f.status != orders.StatusProcessing {
			t.Fatal("order completed too early")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if f.status != orders.StatusProcessed {
			t.Fatal("order did not complete at deadline")
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
