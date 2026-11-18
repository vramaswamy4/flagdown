// Command location-consumer keeps the Redis driver index current from the
// driver.locations stream, and sweeps out drivers who have stopped reporting.
package main

import (
	"context"
	"errors"
	"flagdown/services/location-consumer/internal/positions"
	"flagdown/shared/contracts"
	"flagdown/shared/env"
	"flagdown/shared/geo"
	"flagdown/shared/metrics"
	"flagdown/shared/retry"
	"flagdown/shared/stream"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	kafkaBrokers = env.GetString("KAFKA_BROKERS", "localhost:29092")
	redisAddr    = env.GetString("REDIS_ADDR", "localhost:6379")
	httpAddr     = env.GetString("HTTP_ADDR", ":8090")
	// A driver silent this long is taken off the map until they report again.
	staleAfter = time.Duration(env.GetInt("STALE_AFTER_SECONDS", 30)) * time.Second
)

const consumerGroup = "location-consumer"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	if err := retry.WithBackoff(ctx, retry.Config{MaxRetries: 20, InitialWait: time.Second, MaxWait: 10 * time.Second}, func() error {
		return rdb.Ping(ctx).Err()
	}); err != nil {
		log.Fatalf("reach Redis at %s: %v", redisAddr, err)
	}
	store := geo.NewStore(rdb)
	log.Println("Connected to Redis")

	cl, err := stream.Connect(ctx, kafkaBrokers,
		kgo.ConsumerGroup(consumerGroup),
		kgo.ConsumeTopics(contracts.DriverLocationsTopic),
		kgo.DisableAutoCommit(),
		// A new group starts at the newest positions; old ones are stale. After
		// a restart the group resumes from its committed offsets instead.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		// Commit what's been written before partitions move to another replica.
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, _ map[string][]int32) {
			_ = cl.CommitUncommittedOffsets(ctx)
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	if err := stream.EnsureTopic(ctx, cl, contracts.DriverLocationsTopic, 3); err != nil {
		log.Fatal(err)
	}
	log.Printf("Connected to Kafka, consuming %s as %s", contracts.DriverLocationsTopic, consumerGroup)

	go sweep(ctx, store)
	go serveHealth()

	if err := positions.Run(ctx, cl, store); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("consumer stopped: %v", err)
		os.Exit(1)
	}
	log.Println("Shutting down the location consumer")
}

func sweep(ctx context.Context, store *geo.Store) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			stale, err := store.Sweep(ctx, time.Now().Add(-staleAfter))
			if err != nil {
				log.Printf("sweep: %v", err)
			} else if len(stale) > 0 {
				log.Printf("took %d silent drivers off the map", len(stale))
			}
		}
	}
}

func serveHealth() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.Handle("GET /metrics", metrics.Handler())
	if err := http.ListenAndServe(httpAddr, mux); err != nil {
		log.Printf("health server: %v", err)
	}
}
