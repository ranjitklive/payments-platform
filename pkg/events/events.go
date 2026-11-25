// Package events defines the Kafka topics and message schema.
package events

import "time"

const (
	TopicPaymentCreated = "payments.created"
	TopicPaymentSettled = "payments.settled"
	TopicPaymentFailed  = "payments.failed"
)

// PaymentEvent is the JSON payload on every payments.* topic.
type PaymentEvent struct {
	PaymentID   string    `json:"payment_id"`
	AccountID   string    `json:"account_id"`
	AmountMinor int64     `json:"amount_minor"`
	Currency    string    `json:"currency"`
	Reason      string    `json:"reason,omitempty"`
	OccurredAt  time.Time `json:"occurred_at"`
}
