// Package positions applies the driver position stream to the Redis index.
package positions

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"flagdown/shared/geo"
	"fmt"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Index is where positions go.
type Index interface {
	RecordPosition(ctx context.Context, p contracts.DriverPosition) (bool, error)
}

// Apply writes one record's position. A record that can't be decoded is
// logged and skipped: it can never succeed, and holding the partition on it
// would freeze every driver behind it.
func Apply(ctx context.Context, index Index, value []byte) error {
	var p contracts.DriverPosition
	if err := json.Unmarshal(value, &p); err != nil || p.DriverID == "" || p.PackageSlug == "" {
		log.Printf("skipping malformed position: %s", value)
		return nil
	}
	if _, err := index.RecordPosition(ctx, p); err != nil {
		return err
	}
	positionsApplied.Inc()
	return nil
}

// Run consumes the stream until ctx is done. Offsets are committed only after
// a batch is written, so a crash replays at most the last batch; that's
// harmless because writing a position is idempotent.
func Run(ctx context.Context, cl *kgo.Client, store *geo.Store) error {
	for {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return ctx.Err()
		}
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, context.Canceled) {
				return ctx.Err()
			}
			log.Printf("fetch %s/%d: %v", fe.Topic, fe.Partition, fe.Err)
		}

		var failed error
		fetches.EachRecord(func(r *kgo.Record) {
			if failed != nil {
				return
			}
			if err := Apply(ctx, store, r.Value); err != nil {
				failed = fmt.Errorf("partition %d offset %d: %w", r.Partition, r.Offset, err)
			}
		})
		recordLag(fetches)
		if failed != nil {
			// Redis is unreachable. Not committing means these records come
			// back after the restart that follows.
			return failed
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			log.Printf("commit offsets: %v", err)
		}
	}
}
