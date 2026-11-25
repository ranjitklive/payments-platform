// payments-api accepts payments over gRPC (via Envoy), persists them to
// Cassandra and emits payments.created. It also serves read-only JSON
// endpoints for the internal React dashboard.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/example/payments-platform/pkg/env"
	"github.com/example/payments-platform/pkg/events"
	"github.com/example/payments-platform/pkg/kafkax"
	"github.com/example/payments-platform/pkg/model"
	"github.com/example/payments-platform/pkg/rpc"
	"github.com/example/payments-platform/pkg/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type server struct {
	db *store.Store
	kp *kafkax.Producer
}

func (s *server) CreatePayment(ctx context.Context, r *model.CreatePaymentRequest) (*model.Payment, error) {
	if r.AccountID == "" || r.AmountMinor <= 0 || len(r.Currency) != 3 {
		return nil, status.Error(codes.InvalidArgument, "account_id, positive amount_minor and 3-letter currency are required")
	}
	p, created, err := s.db.CreatePayment(ctx, r)
	if err != nil {
		slog.Error("create payment", "err", err)
		return nil, status.Error(codes.Internal, "could not store payment")
	}
	if !created {
		return p, nil // idempotent replay
	}
	ev := events.PaymentEvent{PaymentID: p.ID, AccountID: p.AccountID, AmountMinor: p.AmountMinor,
		Currency: p.Currency, OccurredAt: time.Now().UTC()}
	if err := s.kp.Publish(ctx, events.TopicPaymentCreated, p.AccountID, ev); err != nil {
		// The row is stored; a reconciler (or outbox, see README) would republish.
		slog.Error("publish created", "payment", p.ID, "err", err)
		return nil, status.Error(codes.Unavailable, "payment stored but not queued; retry with the same idempotency key")
	}
	return p, nil
}

func (s *server) GetPayment(ctx context.Context, r *model.GetPaymentRequest) (*model.Payment, error) {
	p, err := s.db.GetPayment(ctx, r.ID)
	if store.IsNotFound(err) {
		return nil, status.Error(codes.NotFound, "payment not found")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return p, nil
}

func (s *server) httpMux() *http.ServeMux {
	mux := http.NewServeMux()
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /v1/payments", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 || limit > 200 {
			limit = 50
		}
		ps, err := s.db.Recent(r.Context(), limit)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, ps)
	})
	mux.HandleFunc("GET /v1/payments/{id}", func(w http.ResponseWriter, r *http.Request) {
		p, err := s.db.GetPayment(r.Context(), r.PathValue("id"))
		if store.IsNotFound(err) {
			writeJSON(w, 404, map[string]string{"error": "not found"})
			return
		} else if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, p)
	})
	mux.HandleFunc("GET /v1/accounts/{id}/ledger", func(w http.ResponseWriter, r *http.Request) {
		es, err := s.db.Ledger(r.Context(), r.PathValue("id"), 100)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, es)
	})
	return mux
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Connect(ctx, store.Hosts(env.Get("CASSANDRA_HOSTS", "localhost")))
	if err != nil {
		slog.Error("cassandra", "err", err)
		os.Exit(1)
	}
	defer db.Close()
	kp := kafkax.NewProducer(kafkax.Brokers(env.Get("KAFKA_BROKERS", "localhost:29092")))
	defer kp.Close()
	s := &server{db: db, kp: kp}

	lis, err := net.Listen("tcp", env.Get("GRPC_ADDR", ":9090"))
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
	g := grpc.NewServer()
	rpc.Register(g, s)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(g, hs)
	go func() { slog.Info("grpc listening", "addr", lis.Addr()); _ = g.Serve(lis) }()

	h := &http.Server{Addr: env.Get("HTTP_ADDR", ":8080"), Handler: s.httpMux()}
	go func() { slog.Info("http listening", "addr", h.Addr); _ = h.ListenAndServe() }()

	<-ctx.Done()
	slog.Info("shutting down")
	g.GracefulStop()
	sc, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	_ = h.Shutdown(sc)
}
