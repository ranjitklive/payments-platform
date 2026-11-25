// Package store is the Cassandra data layer. Tables are modelled around
// queries (no joins, no secondary indexes):
//
//	payments           by id                      -> point lookups
//	payments_by_day    by day bucket, time-ordered -> dashboard "recent"
//	ledger_entries     by account, time-ordered    -> account history
//	idempotency_keys   LWT insert-if-not-exists    -> safe client retries
package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/example/payments-platform/pkg/model"
	"github.com/gocql/gocql"
)

type Store struct{ s *gocql.Session }

const keyspace = "payments"

var schema = []string{
	`CREATE KEYSPACE IF NOT EXISTS payments WITH replication =
	 {'class':'NetworkTopologyStrategy','datacenter1':1}`,
	`CREATE TABLE IF NOT EXISTS payments.payments (
		id timeuuid PRIMARY KEY, account_id text, amount_minor bigint, currency text,
		reference text, status text, reason text, created_at timestamp, updated_at timestamp)`,
	`CREATE TABLE IF NOT EXISTS payments.payments_by_day (
		day text, id timeuuid, account_id text, amount_minor bigint, currency text,
		reference text, status text, reason text, created_at timestamp, updated_at timestamp,
		PRIMARY KEY ((day), id)) WITH CLUSTERING ORDER BY (id DESC)`,
	`CREATE TABLE IF NOT EXISTS payments.ledger_entries (
		account_id text, entry_id timeuuid, payment_id timeuuid, direction text,
		amount_minor bigint, currency text,
		PRIMARY KEY ((account_id), entry_id)) WITH CLUSTERING ORDER BY (entry_id DESC)`,
	`CREATE TABLE IF NOT EXISTS payments.idempotency_keys (
		key text PRIMARY KEY, payment_id timeuuid)`,
}

// Connect waits for Cassandra, creates the schema if needed and returns a Store.
func Connect(ctx context.Context, hosts []string) (*Store, error) {
	var boot *gocql.Session
	var err error
	for i := 0; i < 60; i++ {
		c := gocql.NewCluster(hosts...)
		c.Consistency = gocql.Quorum
		c.Timeout = 10 * time.Second
		if boot, err = c.CreateSession(); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if err != nil {
		return nil, fmt.Errorf("cassandra unreachable: %w", err)
	}
	for _, q := range schema {
		if err := boot.Query(q).WithContext(ctx).Exec(); err != nil {
			boot.Close()
			return nil, fmt.Errorf("schema: %w", err)
		}
	}
	boot.Close()

	c := gocql.NewCluster(hosts...)
	c.Keyspace = keyspace
	c.Consistency = gocql.LocalQuorum
	c.Timeout = 10 * time.Second
	sess, err := c.CreateSession()
	if err != nil {
		return nil, err
	}
	return &Store{s: sess}, nil
}

func (st *Store) Close() { st.s.Close() }

func day(t time.Time) string { return t.UTC().Format("2006-01-02") }

// CreatePayment inserts a PENDING payment. If idempotencyKey was seen before,
// the original payment is returned with created=false.
func (st *Store) CreatePayment(ctx context.Context, r *model.CreatePaymentRequest) (p *model.Payment, created bool, err error) {
	id := gocql.TimeUUID()
	if r.IdempotencyKey != "" {
		var existing gocql.UUID
		applied, err := st.s.Query(
			`INSERT INTO idempotency_keys (key, payment_id) VALUES (?, ?) IF NOT EXISTS`,
			r.IdempotencyKey, id).WithContext(ctx).MapScanCAS(map[string]any{})
		if err != nil {
			return nil, false, err
		}
		if !applied {
			if err := st.s.Query(`SELECT payment_id FROM idempotency_keys WHERE key = ?`, r.IdempotencyKey).
				WithContext(ctx).Scan(&existing); err != nil {
				return nil, false, err
			}
			p, err := st.GetPayment(ctx, existing.String())
			return p, false, err
		}
	}
	now := time.Now().UTC()
	p = &model.Payment{
		ID: id.String(), AccountID: r.AccountID, AmountMinor: r.AmountMinor, Currency: r.Currency,
		Reference: r.Reference, Status: model.StatusPending, CreatedAt: now, UpdatedAt: now,
	}
	b := st.s.NewBatch(gocql.LoggedBatch).WithContext(ctx)
	b.Query(`INSERT INTO payments (id, account_id, amount_minor, currency, reference, status, created_at, updated_at)
	         VALUES (?,?,?,?,?,?,?,?)`, id, p.AccountID, p.AmountMinor, p.Currency, p.Reference, p.Status, now, now)
	b.Query(`INSERT INTO payments_by_day (day, id, account_id, amount_minor, currency, reference, status, created_at, updated_at)
	         VALUES (?,?,?,?,?,?,?,?,?)`, day(now), id, p.AccountID, p.AmountMinor, p.Currency, p.Reference, p.Status, now, now)
	if err := st.s.ExecuteBatch(b); err != nil {
		return nil, false, err
	}
	return p, true, nil
}

func (st *Store) GetPayment(ctx context.Context, id string) (*model.Payment, error) {
	u, err := gocql.ParseUUID(id)
	if err != nil {
		return nil, fmt.Errorf("invalid payment id")
	}
	p := &model.Payment{ID: id}
	err = st.s.Query(`SELECT account_id, amount_minor, currency, reference, status, reason, created_at, updated_at
	                  FROM payments WHERE id = ?`, u).WithContext(ctx).
		Scan(&p.AccountID, &p.AmountMinor, &p.Currency, &p.Reference, &p.Status, &p.Reason, &p.CreatedAt, &p.UpdatedAt)
	return p, err
}

// UpdateStatus is idempotent: re-applying the same status is harmless.
func (st *Store) UpdateStatus(ctx context.Context, id, status, reason string) error {
	u, err := gocql.ParseUUID(id)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	b := st.s.NewBatch(gocql.LoggedBatch).WithContext(ctx)
	b.Query(`UPDATE payments SET status=?, reason=?, updated_at=? WHERE id=?`, status, reason, now, u)
	b.Query(`UPDATE payments_by_day SET status=?, reason=?, updated_at=? WHERE day=? AND id=?`,
		status, reason, now, day(u.Time()), u)
	return st.s.ExecuteBatch(b)
}

// Recent returns up to limit payments, newest first, from today and yesterday.
func (st *Store) Recent(ctx context.Context, limit int) ([]model.Payment, error) {
	out := []model.Payment{}
	for _, d := range []string{day(time.Now()), day(time.Now().Add(-24 * time.Hour))} {
		it := st.s.Query(`SELECT id, account_id, amount_minor, currency, reference, status, reason, created_at, updated_at
		                  FROM payments_by_day WHERE day = ? LIMIT ?`, d, limit-len(out)).WithContext(ctx).Iter()
		var id gocql.UUID
		var p model.Payment
		for it.Scan(&id, &p.AccountID, &p.AmountMinor, &p.Currency, &p.Reference, &p.Status, &p.Reason, &p.CreatedAt, &p.UpdatedAt) {
			p.ID = id.String()
			out = append(out, p)
		}
		if err := it.Close(); err != nil {
			return nil, err
		}
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// AddLedgerEntries writes double-entry rows. Entry IDs are derived from the
// payment so a redelivered Kafka message does not duplicate entries.
func (st *Store) AddLedgerEntries(ctx context.Context, paymentID string, entries []model.LedgerEntry) error {
	pid, err := gocql.ParseUUID(paymentID)
	if err != nil {
		return err
	}
	b := st.s.NewBatch(gocql.LoggedBatch).WithContext(ctx)
	for i, e := range entries {
		// Deterministic timeuuid: payment's time, with clock-seq = entry index.
		eid := gocql.UUIDFromTime(pid.Time())
		eid[8] = byte(0x80 | i)
		b.Query(`INSERT INTO ledger_entries (account_id, entry_id, payment_id, direction, amount_minor, currency)
		         VALUES (?,?,?,?,?,?)`, e.AccountID, eid, pid, e.Direction, e.AmountMinor, e.Currency)
	}
	return st.s.ExecuteBatch(b)
}

func (st *Store) Ledger(ctx context.Context, account string, limit int) ([]model.LedgerEntry, error) {
	out := []model.LedgerEntry{}
	it := st.s.Query(`SELECT entry_id, payment_id, direction, amount_minor, currency FROM ledger_entries
	                  WHERE account_id = ? LIMIT ?`, account, limit).WithContext(ctx).Iter()
	var eid, pid gocql.UUID
	var e model.LedgerEntry
	for it.Scan(&eid, &pid, &e.Direction, &e.AmountMinor, &e.Currency) {
		e.AccountID, e.EntryID, e.PaymentID, e.CreatedAt = account, eid.String(), pid.String(), eid.Time()
		out = append(out, e)
	}
	return out, it.Close()
}

func IsNotFound(err error) bool { return err == gocql.ErrNotFound }

func Hosts(csv string) []string { return strings.Split(csv, ",") }
