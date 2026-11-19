package main

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"flagdown/shared/stream"
	"fmt"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// kafkaReplayer reads past positions back out of driver.locations. Kafka is
// a log: positions are kept for the topic's retention (7 days by default)
// whether anyone reads them or not, so replaying a trip stores nothing extra.
type kafkaReplayer struct {
	brokers string
	admin   *kgo.Client // for offset lookups
	topic   string      // driver.locations; tests use their own
}

// Replay returns driverID's positions reported between from and to, oldest
// first. For each partition it asks Kafka for the first offset at or after
// `from` (Kafka keeps a time index for exactly this) and the current end, then
// reads that range. Every partition is read and filtered by key, rather than
// computing the driver's partition, so a change in partition count can't
// silently return nothing.
func (k *kafkaReplayer) Replay(ctx context.Context, driverID string, from, to time.Time) ([]contracts.DriverPosition, error) {
	starts, err := k.offsets(ctx, from.UnixMilli())
	if err != nil {
		return nil, err
	}
	ends, err := k.offsets(ctx, -1) // -1: the offset the next record will get
	if err != nil {
		return nil, err
	}

	partitions := map[int32]kgo.Offset{}
	remaining := map[int32]int64{} // partition -> end offset still to reach
	for p, start := range starts {
		if start >= 0 && start < ends[p] {
			partitions[p] = kgo.NewOffset().At(start)
			remaining[p] = ends[p]
		}
	}
	out := []contracts.DriverPosition{}
	if len(partitions) == 0 {
		return out, nil
	}

	// A direct consumer, no group: nothing is committed, and it doesn't
	// disturb the location consumer's offsets.
	cl, err := stream.Connect(ctx, k.brokers, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		k.topic: partitions,
	}))
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	for len(remaining) > 0 {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("read positions: %w", err)
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return nil, fmt.Errorf("read partition %d: %w", errs[0].Partition, errs[0].Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			end, open := remaining[r.Partition]
			if !open {
				return
			}
			if r.Offset+1 >= end || r.Timestamp.After(to) {
				delete(remaining, r.Partition)
			}
			if string(r.Key) != driverID || r.Timestamp.After(to) {
				return
			}
			var p contracts.DriverPosition
			if json.Unmarshal(r.Value, &p) == nil {
				out = append(out, p)
			}
		})
	}
	// Each partition is in order; merge them (there is normally one).
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out, nil
}

// offsets asks the broker, per partition, for the first offset whose record
// timestamp is at or after ts (milliseconds), or for the end offset when ts
// is -1. A partition with nothing after ts gets -1.
func (k *kafkaReplayer) offsets(ctx context.Context, ts int64) (map[int32]int64, error) {
	meta := kmsg.NewPtrMetadataRequest()
	mt := kmsg.NewMetadataRequestTopic()
	mt.Topic = kmsg.StringPtr(k.topic)
	meta.Topics = append(meta.Topics, mt)
	metaResp, err := meta.RequestWith(ctx, k.admin)
	if err != nil {
		return nil, fmt.Errorf("topic metadata: %w", err)
	}
	if len(metaResp.Topics) != 1 || metaResp.Topics[0].ErrorCode != 0 {
		return nil, errors.New("topic metadata: " + k.topic + " not found")
	}

	req := kmsg.NewPtrListOffsetsRequest()
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = k.topic
	for _, p := range metaResp.Topics[0].Partitions {
		lp := kmsg.NewListOffsetsRequestTopicPartition()
		lp.Partition = p.Partition
		lp.Timestamp = ts
		t.Partitions = append(t.Partitions, lp)
	}
	req.Topics = append(req.Topics, t)

	// Sharded across partition leaders by the client; with one broker it's
	// one request.
	shards := k.admin.RequestSharded(ctx, req)
	out := map[int32]int64{}
	for _, shard := range shards {
		if shard.Err != nil {
			return nil, fmt.Errorf("list offsets: %w", shard.Err)
		}
		for _, rt := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, rp := range rt.Partitions {
				if rp.ErrorCode != 0 {
					return nil, fmt.Errorf("list offsets for partition %d: error code %d", rp.Partition, rp.ErrorCode)
				}
				out[rp.Partition] = rp.Offset
			}
		}
	}
	return out, nil
}
