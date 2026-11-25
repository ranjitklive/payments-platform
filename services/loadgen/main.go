// loadgen sends payments through Envoy over gRPC so the dashboard has data.
// Usage: loadgen [-addr localhost:8000] [-n 50] [-rate 5]
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/example/payments-platform/pkg/model"
	"github.com/example/payments-platform/pkg/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "localhost:8000", "Envoy address")
	n := flag.Int("n", 50, "number of payments")
	rate := flag.Int("rate", 5, "payments per second")
	flag.Parse()

	cc, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Close()
	c := rpc.NewClient(cc)

	accounts := []string{"acct-alice", "acct-bob", "acct-carol", "acct-dave"}
	tick := time.NewTicker(time.Second / time.Duration(*rate))
	defer tick.Stop()
	for i := 0; i < *n; i++ {
		<-tick.C
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		p, err := c.CreatePayment(ctx, &model.CreatePaymentRequest{
			AccountID:      accounts[rand.IntN(len(accounts))],
			AmountMinor:    int64(100 + rand.IntN(50000)),
			Currency:       "GBP",
			Reference:      fmt.Sprintf("order-%d", rand.IntN(1_000_000)),
			IdempotencyKey: fmt.Sprintf("loadgen-%d-%d", time.Now().UnixNano(), i),
		})
		cancel()
		if err != nil {
			log.Printf("payment %d: %v", i, err)
			continue
		}
		log.Printf("created %s %s %d %s", p.ID, p.AccountID, p.AmountMinor, p.Currency)
	}
}
