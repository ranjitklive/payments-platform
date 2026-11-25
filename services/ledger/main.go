// ledger consumes payments.settled / payments.failed, updates the payment
// status and writes double-entry ledger rows to Cassandra.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/example/payments-platform/pkg/env"
	"github.com/example/payments-platform/pkg/events"
	"github.com/example/payments-platform/pkg/kafkax"
	"github.com/example/payments-platform/pkg/model"
	"github.com/example/payments-platform/pkg/store"
)

const settlementAccount = "settlement"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Connect(ctx, store.Hosts(env.Get("CASSANDRA_HOSTS", "localhost")))
	if err != nil {
		slog.Error("cassandra", "err", err)
		os.Exit(1)
	}
	defer db.Close()
	brokers := kafkax.Brokers(env.Get("KAFKA_BROKERS", "localhost:29092"))

	settled := func(ctx context.Context, b []byte) error {
		var ev events.PaymentEvent
		if err := json.Unmarshal(b, &ev); err != nil {
			return nil
		}
		// Ledger first, status second: if we crash in between, the redelivered
		// message rewrites identical (deterministic-ID) rows and finishes the job.
		err := db.AddLedgerEntries(ctx, ev.PaymentID, []model.LedgerEntry{
			{AccountID: ev.AccountID, Direction: "DEBIT", AmountMinor: ev.AmountMinor, Currency: ev.Currency},
			{AccountID: settlementAccount, Direction: "CREDIT", AmountMinor: ev.AmountMinor, Currency: ev.Currency},
		})
		if err != nil {
			return err
		}
		return db.UpdateStatus(ctx, ev.PaymentID, model.StatusSettled, "")
	}
	failed := func(ctx context.Context, b []byte) error {
		var ev events.PaymentEvent
		if err := json.Unmarshal(b, &ev); err != nil {
			return nil
		}
		return db.UpdateStatus(ctx, ev.PaymentID, model.StatusFailed, ev.Reason)
	}

	var wg sync.WaitGroup
	for topic, h := range map[string]func(context.Context, []byte) error{
		events.TopicPaymentSettled: settled,
		events.TopicPaymentFailed:  failed,
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := kafkax.Consume(ctx, brokers, "ledger", topic, h); err != nil {
				slog.Error("consume", "topic", topic, "err", err)
				stop()
			}
		}()
	}
	slog.Info("ledger started")
	wg.Wait()
}
