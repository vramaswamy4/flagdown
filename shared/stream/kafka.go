// Package stream connects services to Kafka, which carries the driver
// position stream.
package stream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"flagdown/shared/retry"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Connect makes a Kafka client and waits, with backoff, until the broker
// answers, so a service can start before Kafka is ready.
func Connect(ctx context.Context, brokers string, opts ...kgo.Opt) (*kgo.Client, error) {
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(strings.Split(brokers, ",")...)}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka client: %w", err)
	}
	err = retry.WithBackoff(ctx, retry.Config{MaxRetries: 20, InitialWait: time.Second, MaxWait: 10 * time.Second}, func() error {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return cl.Ping(pingCtx)
	})
	if err != nil {
		cl.Close()
		return nil, fmt.Errorf("reach Kafka at %s: %w", brokers, err)
	}
	return cl, nil
}

// EnsureTopic creates the topic if it doesn't exist. Partitions bound how many
// consumers in one group can share the work, so the stream gets several
// rather than the broker's default of one.
func EnsureTopic(ctx context.Context, cl *kgo.Client, topic string, partitions int32) error {
	t := kmsg.NewCreateTopicsRequestTopic()
	t.Topic = topic
	t.NumPartitions = partitions
	t.ReplicationFactor = 1 // one broker in development
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = append(req.Topics, t)

	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	if err := kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	return nil
}
