package validation

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/segmentio/fasthash/fnv1a"
)

// NarrowMetricsMargin is how far ahead From and Until must be when they are set, and the old Until when
// it is changed. It covers the time that a process takes to load them, and the difference between the
// clocks of two processes.
const NarrowMetricsMargin = 10 * time.Minute

var errNarrowMetrics = errors.New("an entry of narrow_metrics needs from and at least 1 token")

// NarrowMetrics are metrics whose series live on a few tokens each, and so on a few ingesters, from
// From until Until. The series of other metrics are spread over the whole ring.
type NarrowMetrics struct {
	From    time.Time    `yaml:"from" json:"from" doc:"nocli|description=When distributors start to write these metrics to a few ingesters. Set it at least 10 minutes ahead, so that every process has loaded the entry by then. Otherwise queries can miss samples. Queries ask only these ingesters once -limits.shuffle-sharding-ingesters-lookback-period, -validation.create-grace-period and 10 more minutes have passed."`
	Until   time.Time    `yaml:"until,omitempty" json:"until,omitzero" doc:"nocli|description=When the entry ends, and distributors place its metrics like all others again unless another entry has them. Set it at least 10 minutes ahead. Change it only while the old time is also at least 10 minutes ahead; after that, let the entry end and add a new one. Keep an ended entry until the three periods described for from have passed since its end, and the ingesters have compacted the series of that time. If the entry is removed earlier, queries of a tenant with an ingestion_tenant_shard_size can miss samples, and ingesters can refuse new series: its metrics have the lower per-metric limit again, and with -ingester.owned-series-limit-enabled their old series count towards the per-user limit until the ingester restarts. If not set, the metrics stay on a few ingesters."`
	Tokens  int          `yaml:"tokens" json:"tokens" doc:"nocli|description=On how many ring tokens the series of each metric are. Each token belongs to one ingester per zone."`
	Metrics MetricHashes `yaml:"metric_hashes" json:"metric_hashes" doc:"nocli|description=The metric names, each as its 32-bit FNV-1a hash in big-endian order, together encoded as base64. Any other metric with one of these hashes is on the list too."`
}

func validateNarrowMetrics(narrow []NarrowMetrics) error {
	for _, n := range narrow {
		// Without From, queries would trust the entry at once and miss the series from before it.
		// The series are divided over Tokens, so it can't be 0.
		if n.From.IsZero() || n.Tokens < 1 {
			return errNarrowMetrics
		}
	}
	return nil
}

func (n *NarrowMetrics) endsAfter(t time.Time) bool {
	return n.Until.IsZero() || n.Until.After(t)
}

// activeAt reports whether writers use the entry at t.
func (n *NarrowMetrics) activeAt(t time.Time) bool {
	return !n.From.After(t) && n.endsAfter(t)
}

// NarrowTokensForWrite returns on how many tokens the series of metric are placed at now, or 0 if
// they are spread over the whole ring.
func NarrowTokensForWrite(narrow []NarrowMetrics, metric string, now time.Time) int {
	for i := range narrow {
		if n := &narrow[i]; n.activeAt(now) && n.Metrics.Has(metric) {
			return n.Tokens
		}
	}
	return 0
}

// NarrowTokensForRead returns on how many tokens all series of metric are that were written since
// now-lookback, or 0 if some can be anywhere in the ring. The clock of a writer can be up to
// NarrowMetricsMargin ahead or behind, so the entry must be active that much longer at both ends.
func NarrowTokensForRead(narrow []NarrowMetrics, metric string, now time.Time, lookback time.Duration) int {
	first, last := now.Add(-lookback-NarrowMetricsMargin), now.Add(NarrowMetricsMargin)
	for i := range narrow {
		n := &narrow[i]
		if n.From.After(last) || !n.endsAfter(first) || !n.Metrics.Has(metric) {
			continue
		}
		// Writers use the first entry that is active, so this one must be active all the time.
		if !n.activeAt(first) || !n.activeAt(last) {
			return 0
		}
		return n.Tokens
	}
	return 0
}

// MetricHashes is a set of metric names, kept as hashes so that a list of tens of thousands of names
// stays small in the runtime config.
type MetricHashes map[uint32]struct{}

// NewMetricHashes returns the set of the given metrics.
func NewMetricHashes(metrics ...string) MetricHashes {
	m := make(MetricHashes, len(metrics))
	for _, metric := range metrics {
		m[fnv1a.HashString32(metric)] = struct{}{}
	}
	return m
}

// Has reports whether metric is in the set.
func (m MetricHashes) Has(metric string) bool {
	_, ok := m[fnv1a.HashString32(metric)]
	return ok
}

// MarshalText implements encoding.TextMarshaler, for YAML and JSON.
func (m MetricHashes) MarshalText() ([]byte, error) {
	b := make([]byte, 0, 4*len(m))
	for _, hash := range slices.Sorted(maps.Keys(m)) {
		b = binary.BigEndian.AppendUint32(b, hash)
	}
	return base64.StdEncoding.AppendEncode(nil, b), nil
}

// UnmarshalText implements encoding.TextUnmarshaler, for YAML and JSON.
func (m *MetricHashes) UnmarshalText(text []byte) error {
	b, err := base64.StdEncoding.AppendDecode(nil, text)
	if err != nil {
		return fmt.Errorf("metric_hashes: %w", err)
	}
	if len(b)%4 != 0 {
		return fmt.Errorf("metric_hashes: %d bytes is not a multiple of 4", len(b))
	}
	*m = make(MetricHashes, len(b)/4)
	for hash := range slices.Chunk(b, 4) {
		(*m)[binary.BigEndian.Uint32(hash)] = struct{}{}
	}
	return nil
}
