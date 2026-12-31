package ingester

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const (
	narrowTestTenant = "tenant"
	narrowTestTokens = 4
	narrowTestOwned  = 2 // Of these tokens, by the ingester.
)

func narrowTestSeries(metric string, i int) labels.Labels {
	return labels.FromStrings(labels.MetricName, metric, "series", fmt.Sprint(i))
}

// newNarrowTestIngester returns an ingester, a metric that has narrowTestOwned tokens on it, the
// ingester's token ranges, and the limits of narrowTestTenant, which can be changed.
func newNarrowTestIngester(t *testing.T) (i *Ingester, metric string, ranges []ring.TokenRange, limits *validation.Limits) {
	desc := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), ownedTestLayout)
	ranges = ownedScenarioView(t, desc, narrowTestTenant, 0).ZonalOwnedRanges(ownershipTestInstanceID(0, 0))

	limits = &validation.Limits{}
	i = newOwnedSeriesTestIngester(t, "", &staticTenantLimits{limits: map[string]*validation.Limits{narrowTestTenant: limits}}, &desc)
	t.Cleanup(i.closeAllTSDB)

	for n, owned := 0, 0; owned != narrowTestOwned; n++ {
		metric, owned = fmt.Sprintf("metric_%d", n), 0
		for token := range uint32(narrowTestTokens) {
			if inRanges(ranges, client.ShardByNarrowMetric(narrowTestTenant, metric, token)) {
				owned++
			}
		}
	}
	return i, metric, ranges, limits
}

func openNarrowTestTSDB(t *testing.T, i *Ingester) *userTSDB {
	db, err := i.getOrCreateTSDB(narrowTestTenant, true)
	require.NoError(t, err)
	i.ownershipRefresher.refresh(context.Background(), []string{narrowTestTenant})
	return db
}

func TestNarrowMetrics_OwnedSeries(t *testing.T) {
	i, metric, ranges, limits := newNarrowTestIngester(t)
	db := openNarrowTestTSDB(t, i)
	narrow := []validation.NarrowMetrics{{From: time.Now().Add(-time.Minute), Tokens: narrowTestTokens, Metrics: validation.NewMetricHashes(metric)}}

	var series []labels.Labels
	add := func(from, to int, owns func(labels.Labels) bool) (owned int64) {
		for i := from; i < to; i++ {
			series = append(series, narrowTestSeries(metric, i))
			require.NoError(t, appendOwnedTestSeries(db, series[len(series)-1]))
			if owns(series[len(series)-1]) {
				owned++
			}
		}
		return owned
	}

	// Some series are there from before the metric became narrow, some come after it.
	owned := add(0, 500, func(s labels.Labels) bool {
		return inRanges(ranges, client.ShardByAllLabels(narrowTestTenant, s))
	})
	require.Equal(t, owned, db.ownedSeries.owned())
	limits.NarrowMetrics = narrow
	ownsNarrow := func(s labels.Labels) bool {
		return inRanges(ranges, client.SeriesToken(narrowTestTenant, metric, client.ShardByAllLabels(narrowTestTenant, s), narrowTestTokens))
	}
	ownedNarrow := add(500, 1000, ownsNarrow)
	require.InDelta(t, 250, ownedNarrow, 50, "the ingester owns 2 of 4 tokens")
	require.Equal(t, owned+ownedNarrow, db.ownedSeries.owned())

	// All of them leave the tracker, also those from before the change.
	deleted := map[chunks.HeadSeriesRef]labels.Labels{}
	for i, s := range series {
		deleted[chunks.HeadSeriesRef(i)] = s
	}
	db.PostDeletion(deleted)
	requireNoOwnedSeries(t, db)

	// A restart creates them again while it replays the WAL. By now the metric is narrow, so a series
	// from before the change counts only if its samples still come here.
	i.closeAllTSDB()
	db = openNarrowTestTSDB(t, i)
	owned = 0
	for _, s := range series {
		if ownsNarrow(s) {
			owned++
		}
	}
	require.Equal(t, int64(len(series)), db.ownedSeries.total())
	require.Equal(t, owned, db.ownedSeries.owned())

	// They also leave after the metric stopped being narrow.
	narrow[0].Until = time.Now()
	db.PostDeletion(deleted)
	requireNoOwnedSeries(t, db)
}

func requireNoOwnedSeries(t *testing.T, db *userTSDB) {
	t.Helper()
	require.Zero(t, db.ownedSeries.total())
	require.Zero(t, db.ownedSeries.owned())
	for i := range db.ownedSeries.stripes {
		require.Empty(t, db.ownedSeries.stripes[i].pendingRemove)
		require.True(t, db.ownedSeries.stripes[i].tokens.IsEmpty())
	}
}

// A new entry gives a metric other tokens. The head deletes the series from before that first.
func TestNarrowMetrics_OwnedSeries_OtherTokens(t *testing.T) {
	i, metric, _, limits := newNarrowTestIngester(t)
	db := openNarrowTestTSDB(t, i)

	add := func(tokens, from int) map[chunks.HeadSeriesRef]labels.Labels {
		entry := validation.NarrowMetrics{From: time.Now().Add(-time.Minute), Tokens: tokens, Metrics: validation.NewMetricHashes(metric)}
		limits.NarrowMetrics = append([]validation.NarrowMetrics{entry}, limits.NarrowMetrics...)
		added := map[chunks.HeadSeriesRef]labels.Labels{}
		for i := from; i < from+100; i++ {
			added[chunks.HeadSeriesRef(i)] = narrowTestSeries(metric, i)
			require.NoError(t, appendOwnedTestSeries(db, added[chunks.HeadSeriesRef(i)]))
		}
		return added
	}
	older, newer := add(narrowTestTokens, 0), add(1, 100)
	db.PostDeletion(older)
	require.Equal(t, int64(len(newer)), db.ownedSeries.total())
	db.PostDeletion(newer)
	requireNoOwnedSeries(t, db)
}

func TestNarrowMetrics_PerMetricLimit(t *testing.T) {
	i, metric, _, limits := newNarrowTestIngester(t)
	db := openNarrowTestTSDB(t, i)
	limits.MaxGlobalSeriesPerMetric = 1000
	wideLimit := db.limiter.maxSeriesPerMetric(narrowTestTenant)
	require.Less(t, wideLimit, 500)

	next := 0
	requireFull := func(metric string, want int) {
		t.Helper()
		for ; appendOwnedTestSeries(db, narrowTestSeries(metric, next)) == nil; next++ {
		}
		require.Equal(t, want, db.seriesInMetric.getSeriesCountForMetric(metric))
	}

	requireFull(metric, wideLimit)
	narrow := []validation.NarrowMetrics{{From: time.Now().Add(-48 * time.Hour), Tokens: narrowTestTokens, Metrics: validation.NewMetricHashes(metric)}}
	limits.NarrowMetrics = narrow
	requireFull("other", wideLimit)
	limits.MaxLocalSeriesPerMetric = wideLimit + 1
	requireFull(metric, wideLimit+1)
	limits.MaxLocalSeriesPerMetric = 0
	requireFull(metric, 1000)

	// The metric stopped being narrow, but its series are still here.
	narrow[0].Until = time.Now().Add(-24 * time.Hour)
	limits.MaxGlobalSeriesPerMetric = 1001
	requireFull(metric, 1001)
	limits.MaxGlobalSeriesPerMetric = 1002
	limits.NarrowMetrics = nil
	requireFull(metric, 1001)
}
