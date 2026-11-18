package positions

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"flagdown/shared/geo"
	"flagdown/shared/stream"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeIndex struct {
	recorded []contracts.DriverPosition
	err      error
}

func (f *fakeIndex) RecordPosition(ctx context.Context, p contracts.DriverPosition) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	f.recorded = append(f.recorded, p)
	return true, nil
}

func TestApply(t *testing.T) {
	ctx := context.Background()
	idx := &fakeIndex{}

	good, _ := json.Marshal(contracts.DriverPosition{DriverID: "d1", PackageSlug: "sedan", Latitude: 37.78, Longitude: -122.41, At: time.Now()})
	for _, value := range [][]byte{good, []byte("not json"), []byte(`{"driverID":"d2"}`)} {
		if err := Apply(ctx, idx, value); err != nil {
			t.Fatalf("Apply(%s): %v", value, err)
		}
	}
	if len(idx.recorded) != 1 || idx.recorded[0].DriverID != "d1" {
		t.Errorf("recorded %+v, want only the well-formed position", idx.recorded)
	}

	// Redis failing is different: that has to stop the consumer, uncommitted.
	down := &fakeIndex{err: errors.New("connection refused")}
	if err := Apply(ctx, down, good); err == nil {
		t.Error("an index failure was swallowed")
	}
}

// End to end against real Kafka and Redis: a position produced to the topic
// ends up in the index. Locally, with `tilt up` running:
//
//	KAFKA_BROKERS=localhost:29092 REDIS_ADDR=localhost:6379 go test ./services/location-consumer/...
func TestStreamToIndex(t *testing.T) {
	brokers, redisAddr := os.Getenv("KAFKA_BROKERS"), os.Getenv("REDIS_ADDR")
	if brokers == "" || redisAddr == "" {
		t.Skip("KAFKA_BROKERS and REDIS_ADDR not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, DB: 14}) // not the dev index
	t.Cleanup(func() { rdb.FlushDB(context.Background()); rdb.Close() })
	store := geo.NewStore(rdb)

	// A topic and group of the test's own, so a running consumer can't take
	// the records.
	topic := fmt.Sprintf("test.driver.locations.%d", time.Now().UnixNano())
	producer, err := stream.Connect(ctx, brokers, kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := stream.EnsureTopic(ctx, producer, topic, 3); err != nil {
		t.Fatal(err)
	}

	consumer, err := stream.Connect(ctx, brokers,
		kgo.ConsumerGroup(topic+".group"), kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go Run(runCtx, consumer, store)

	if err := store.Register(ctx, geo.Identity{ID: "d1", Name: "Ana Torres", PackageSlug: "sedan"}); err != nil {
		t.Fatal(err)
	}
	value, _ := json.Marshal(contracts.DriverPosition{DriverID: "d1", PackageSlug: "sedan", Latitude: 37.7885, Longitude: -122.4080, At: time.Now()})
	if err := producer.ProduceSync(ctx, &kgo.Record{Key: []byte("d1"), Value: value}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if got, _ := store.Nearest(ctx, "sedan", 37.7880, -122.4075, 1000, 5); len(got) == 1 && got[0].Name == "Ana Torres" {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("the produced position never reached the index")
}
