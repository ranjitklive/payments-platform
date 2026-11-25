// Package model holds the types shared by RPC, Kafka events and storage.
package model

import "time"

const (
	StatusPending = "PENDING"
	StatusSettled = "SETTLED"
	StatusFailed  = "FAILED"
)

// Payment is the aggregate stored in Cassandra and returned over RPC/HTTP.
type Payment struct {
	ID          string    `json:"id"`
	AccountID   string    `json:"account_id"`
	AmountMinor int64     `json:"amount_minor"`
	Currency    string    `json:"currency"`
	Reference   string    `json:"reference"`
	Status      string    `json:"status"`
	Reason      string    `json:"reason,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type LedgerEntry struct {
	AccountID   string    `json:"account_id"`
	EntryID     string    `json:"entry_id"`
	PaymentID   string    `json:"payment_id"`
	Direction   string    `json:"direction"` // DEBIT or CREDIT
	AmountMinor int64     `json:"amount_minor"`
	Currency    string    `json:"currency"`
	CreatedAt   time.Time `json:"created_at"`
}

type CreatePaymentRequest struct {
	AccountID      string `json:"account_id"`
	AmountMinor    int64  `json:"amount_minor"`
	Currency       string `json:"currency"`
	Reference      string `json:"reference"`
	IdempotencyKey string `json:"idempotency_key"`
}

type GetPaymentRequest struct {
	ID string `json:"id"`
}
