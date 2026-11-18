package positions

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	positionsApplied = promauto.NewCounter(prometheus.CounterOpts{
		Name: "flagdown_positions_applied_total",
		Help: "Driver positions written to the Redis index.",
	})

	consumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "flagdown_kafka_consumer_lag",
		Help: "Records on each driver.locations partition not yet read by this consumer, as of its last fetch.",
	}, []string{"partition"})
)

// recordLag sets each fetched partition's lag: the partition's high watermark
// (the offset the next record will get) minus the offset after the last record
// this fetch returned. Kafka sends the watermark with every fetch, so this
// needs no extra request. A partition that sends nothing keeps its last value.
func recordLag(fetches kgo.Fetches) {
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		next := p.Records[len(p.Records)-1].Offset + 1
		consumerLag.WithLabelValues(strconv.Itoa(int(p.Partition))).Set(float64(p.HighWatermark - next))
	})
}
