package ingester

import (
	"context"
	"encoding/binary"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	cortex_tsdb "github.com/cortexproject/cortex/pkg/storage/tsdb"
	"github.com/cortexproject/cortex/pkg/util/spanlogger"
)

// lookupEmptySelector returns true if the selector of req is known to match no series in db, so that the
// answer is empty. Otherwise it returns the lookup to fill, or nil if this query must not be remembered.
func (i *Ingester) lookupEmptySelector(db *userTSDB, req *client.QueryRequest) (*cortex_tsdb.EmptySelectorLookup, bool) {
	// The regex limits depend on the label values of the tenant, so a query can be rejected later that is
	// not rejected now.
	if db == nil || db.postingCache == nil || i.cfg.EnableRegexMatcherLimits {
		return nil, false
	}
	cache := db.postingCache.EmptySelectors()
	if cache == nil {
		return nil, false
	}
	var buf [512]byte
	return cache.Get(db.db, appendSelectorKey(buf[:0], req.Matchers), metricNameFromRequest(req), req.StartTimestampMs, req.EndTimestampMs)
}

// answerEmptySelector does what a query without series does besides looking for them: it can be rejected
// by the limits, it fails if the caller is gone, and it is counted.
func (i *Ingester) answerEmptySelector(ctx context.Context, spanlog *spanlogger.SpanLogger) error {
	i.metrics.queries.Inc()

	done, err := i.trackInflightQueryRequest()
	if err != nil {
		return err
	}
	done()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	i.observeQuery(spanlog, 0, 0, 0, 0)
	return nil
}

// metricNameFromRequest returns the value of the first equality matcher on the metric name, or empty.
func metricNameFromRequest(req *client.QueryRequest) string {
	for _, m := range req.Matchers {
		if m.Type == client.EQUAL && m.Name == labels.MetricName {
			return m.Value
		}
	}
	return ""
}

// appendSelectorKey appends the matchers to b. Each string has its length in front, so that two different
// lists of matchers never have the same key.
func appendSelectorKey(b []byte, matchers []*client.LabelMatcher) []byte {
	for _, m := range matchers {
		b = binary.AppendUvarint(b, uint64(uint32(m.Type)))
		b = binary.AppendUvarint(b, uint64(len(m.Name)))
		b = append(b, m.Name...)
		b = binary.AppendUvarint(b, uint64(len(m.Value)))
		b = append(b, m.Value...)
	}
	return b
}
