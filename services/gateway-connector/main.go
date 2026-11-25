// gateway-connector consumes payments.created, submits each payment to the
// third-party processor and emits payments.settled or payments.failed.
//
// In production the processor is reached over the datacenter cross-connects
// (see docs/datacenters.md). Locally, the processor is simulated unless
// PROCESSOR_URL is set.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/payments-platform/pkg/env"
	"github.com/example/payments-platform/pkg/events"
	"github.com/example/payments-platform/pkg/kafkax"
)

var httpc = &http.Client{Timeout: 10 * time.Second}

// submit returns (settled, reason, error). error means "retry"; a decline is not an error.
func submit(ctx context.Context, ev events.PaymentEvent) (bool, string, error) {
	url := env.Get("PROCESSOR_URL", "")
	if url == "" { // simulation
		time.Sleep(time.Duration(50+rand.IntN(200)) * time.Millisecond)
		switch n := rand.IntN(100); {
		case n < 8:
			return false, "declined by issuer", nil
		case n < 10:
			return false, "", fmt.Errorf("processor timeout")
		}
		return true, "", nil
	}
	body, _ := json.Marshal(ev)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", ev.PaymentID)
	resp, err := httpc.Do(req)
	if err != nil {
		return false, "", err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode < 300:
		return true, "", nil
	case resp.StatusCode < 500:
		return false, fmt.Sprintf("processor rejected: %d", resp.StatusCode), nil
	}
	return false, "", fmt.Errorf("processor error: %d", resp.StatusCode)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	brokers := kafkax.Brokers(env.Get("KAFKA_BROKERS", "localhost:29092"))
	kp := kafkax.NewProducer(brokers)
	defer kp.Close()

	handle := func(ctx context.Context, b []byte) error {
		var ev events.PaymentEvent
		if err := json.Unmarshal(b, &ev); err != nil {
			slog.Error("bad message dropped", "err", err)
			return nil
		}
		ok, reason, err := submit(ctx, ev)
		if err != nil {
			return err // retried by the consumer loop
		}
		out := events.PaymentEvent{PaymentID: ev.PaymentID, AccountID: ev.AccountID, AmountMinor: ev.AmountMinor,
			Currency: ev.Currency, Reason: reason, OccurredAt: time.Now().UTC()}
		topic := events.TopicPaymentSettled
		if !ok {
			topic = events.TopicPaymentFailed
		}
		slog.Info("processed", "payment", ev.PaymentID, "result", topic)
		return kp.Publish(ctx, topic, ev.AccountID, out)
	}
	slog.Info("gateway-connector started")
	if err := kafkax.Consume(ctx, brokers, "gateway-connector", events.TopicPaymentCreated, handle); err != nil {
		slog.Error("consume", "err", err)
		os.Exit(1)
	}
}
