package client

import (
	"github.com/prometheus/prometheus/model/labels"

	"github.com/cortexproject/cortex/pkg/cortexpb"
)

// ShardByUser returns the token of a tenant.
func ShardByUser(userID string) uint32 {
	return HashAdd32(HashNew32(), userID)
}

// ShardByMetricName returns the token of a metric. metricName is not retained.
func ShardByMetricName(userID string, metricName string) uint32 {
	return HashAdd32(ShardByUser(userID), metricName)
}

// ShardByAllLabelAdapters returns the token the distributor routes a series
// with when sharding by all labels. It depends on label order and skips empty values.
func ShardByAllLabelAdapters(userID string, lbls []cortexpb.LabelAdapter) uint32 {
	h := ShardByUser(userID)
	for _, l := range lbls {
		if len(l.Value) > 0 {
			h = HashAdd32(h, l.Name)
			h = HashAdd32(h, l.Value)
		}
	}
	return h
}

// ShardByAllLabels is ShardByAllLabelAdapters for labels.Labels, so the
// ingester computes the same token for the series it stores.
func ShardByAllLabels(userID string, lbls labels.Labels) uint32 {
	h := ShardByUser(userID)
	lbls.Range(func(l labels.Label) {
		if len(l.Value) > 0 {
			h = HashAdd32(h, l.Name)
			h = HashAdd32(h, l.Value)
		}
	})
	return h
}

// ShardByNarrowMetric returns token i of a metric whose series live on a few tokens.
func ShardByNarrowMetric(userID, metricName string, i uint32) uint32 {
	return mix32(ShardByMetricName(userID, metricName) + i)
}

// SeriesToken returns the token that a series is routed with: one of the narrowTokens tokens of its
// metric, or allLabels, its ShardByAllLabels token, if narrowTokens is 0.
func SeriesToken(userID, metricName string, allLabels uint32, narrowTokens int) uint32 {
	if narrowTokens == 0 {
		return allLabels
	}
	return ShardByNarrowMetric(userID, metricName, mix32(allLabels)%uint32(narrowTokens))
}

// mix32 is the finalizer of MurmurHash3, a bijection. HashAdd32 changes only the low bits for a
// change in the last bytes, so without mix32 the tokens of a metric would be next to each other.
func mix32(h uint32) uint32 {
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}
