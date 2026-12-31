package distributor

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/user"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const narrowTestUser = "user"

// The tenant has two metrics with 100 series each: "narrow" is on its list, "wide" is not.
func TestDistributor_NarrowMetrics(t *testing.T) {
	const (
		numIngesters = 30
		numSeries    = 100
		tokens       = 2
	)
	limits := &validation.Limits{}
	flagext.DefaultValues(limits)
	limits.NarrowMetrics = []validation.NarrowMetrics{{From: time.Now().Add(time.Hour), Tokens: tokens, Metrics: validation.NewMetricHashes("narrow")}}
	ds, ingesters, _, r := prepare(t, prepConfig{
		numIngesters:         numIngesters,
		happyIngesters:       numIngesters,
		numDistributors:      1,
		shardByAllLabels:     true,
		shuffleShardEnabled:  true,
		shuffleShardSize:     3, // Not used while the entry is active.
		zoneAwarenessEnabled: true,
		limits:               limits,
	})
	ctx := user.InjectOrgID(context.Background(), narrowTestUser)

	// Queries go outside the shard before writes do.
	set, err := ds[0].GetIngestersForMetadata(ctx)
	require.NoError(t, err)
	require.Len(t, set.Instances, numIngesters)
	limits.NarrowMetrics[0].From = time.Now().Add(-24 * time.Hour)

	for _, metric := range []string{"narrow", "wide"} {
		req := makeWriteRequest(0, numSeries, 0, 0)
		for _, ts := range req.Timeseries {
			ts.Labels[0].Value = metric
			ts.Labels[1].Value = ts.Labels[2].Value // Series that differ only in the last label have close tokens.
		}
		_, err := ds[0].Push(ctx, req)
		require.NoError(t, err)
	}

	holders := func(metric string) (addrs []string) {
		copies := 0
		for i := range ingesters {
			held := 0
			for _, ts := range ingesters[i].series() {
				if ts.Labels[0].Value == metric {
					held++
				}
			}
			if held > 0 {
				addrs = append(addrs, "ip-ingester-"+strconv.Itoa(i))
			}
			copies += held
		}
		if copies < 3*numSeries {
			return nil // The last copies are still on their way.
		}
		return addrs
	}
	var owners []string
	for i := range uint32(tokens) {
		set, err := r.Get(client.ShardByNarrowMetric(narrowTestUser, "narrow", i), ring.WriteNoExtend, nil, nil, nil)
		require.NoError(t, err)
		owners = append(owners, set.GetAddresses()...)
	}
	require.Eventually(t, func() bool { return holders("narrow") != nil && holders("wide") != nil }, 5*time.Second, 10*time.Millisecond)
	require.ElementsMatch(t, owners, holders("narrow"))
	require.Greater(t, len(holders("wide")), numIngesters/2)
}
