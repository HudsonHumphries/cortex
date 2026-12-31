package distributor

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/user"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester"
	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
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
	ds[0].cfg.ExtendWrites = false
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

	for metric, wantIngesters := range map[string]int{"narrow": len(owners), "wide": numIngesters} {
		set, err := ds[0].GetIngestersForQuery(ctx, mustNewMatcher(labels.MatchEqual, model.MetricNameLabel, metric))
		require.NoError(t, err)
		require.Len(t, set.Instances, wantIngesters)
		require.Equal(t, 1, set.MaxUnavailableZones)

		resp, err := ds[0].QueryStream(ctx, 0, numSeries, false, mustNewMatcher(labels.MatchEqual, model.MetricNameLabel, metric))
		require.NoError(t, err)
		require.Len(t, resp.Chunkseries, numSeries)
	}
}

func TestDistributor_NarrowMetrics_Tokens(t *testing.T) {
	now := time.Now()
	list := []validation.NarrowMetrics{{From: now.Add(-24 * time.Hour), Tokens: 2, Metrics: validation.NewMetricHashes("narrow")}}
	byName := mustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "narrow")
	other := mustNewMatcher(labels.MatchEqual, "job", "narrow")

	d := newNarrowTestDistributor(0, list)
	want := []uint32{client.ShardByNarrowMetric(narrowTestUser, "narrow", 0), client.ShardByNarrowMetric(narrowTestUser, "narrow", 1)}
	require.Equal(t, want, d.narrowMetricTokens(narrowTestUser, now, []*labels.Matcher{other, byName}))
	require.Empty(t, d.narrowMetricTokens(narrowTestUser, now, []*labels.Matcher{other}))
	require.Empty(t, d.narrowMetricTokens(narrowTestUser, now, []*labels.Matcher{mustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, "narrow")}))

	d.cfg.ShardByAllLabels = false
	require.Empty(t, d.narrowMetricTokens(narrowTestUser, now, []*labels.Matcher{byName}))

	d.cfg.ShardByAllLabels = true
	d.cfg.ExtendWrites = true
	require.Empty(t, d.narrowMetricTokens(narrowTestUser, now, []*labels.Matcher{byName}))

	d.cfg.ExtendWrites = false
	d.limits = validation.NewOverrides(validation.Limits{NarrowMetrics: list}, nil) // No lookback period.
	require.Empty(t, d.narrowMetricTokens(narrowTestUser, now, []*labels.Matcher{byName}))
}

// The lookback period is 30 minutes, and samples can be dated 10 minutes ahead. A sample that was
// written at 12:04 and is dated 12:13 is still in the lookback period at 12:42.
func TestDistributor_NarrowMetrics_SamplesFromTheFuture(t *testing.T) {
	noon := time.Now()
	limits := *newNarrowTestDistributor(0, nil).limits.GetOverridesForUser(narrowTestUser)
	limits.ShuffleShardingIngestersLookbackPeriod = model.Duration(30 * time.Minute)
	limits.NarrowMetrics = []validation.NarrowMetrics{{From: noon.Add(-24 * time.Hour), Tokens: 1, Metrics: validation.NewMetricHashes("narrow")}}
	d := &Distributor{cfg: Config{ShardByAllLabels: true}, limits: validation.NewOverrides(limits, nil)}

	// In each zone, a new ingester registers at 12:00 and takes the metric's token at 12:05.
	token := client.ShardByNarrowMetric(narrowTestUser, "narrow", 0)
	instances := map[string]ring.InstanceDesc{}
	for i, zone := range []string{"a", "b", "c"} {
		for j, id := range []string{"new-" + zone, "old-" + zone, "other-" + zone} {
			instance := ring.InstanceDesc{Addr: id, Zone: zone, State: ring.ACTIVE, Timestamp: noon.Unix(), Tokens: []uint32{token + uint32(1+10*j+i)}}
			instance.RegisteredTimestamp = noon.Add(-24 * time.Hour).Unix()
			if j == 0 {
				instance.RegisteredTimestamp = noon.Unix()
			}
			instances[id] = instance
		}
	}
	r, _ := newNarrowTestRing(t, instances)
	d.ingestersRing = r

	asked := func(at time.Time) []string {
		set, err := d.ingestersForQuery(narrowTestUser, at, []*labels.Matcher{mustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "narrow")})
		require.NoError(t, err)
		return set.GetAddresses()
	}
	require.ElementsMatch(t, []string{"new-a", "new-b", "new-c", "old-a", "old-b", "old-c"}, asked(noon.Add(42*time.Minute)))
	require.ElementsMatch(t, []string{"new-a", "new-b", "new-c"}, asked(noon.Add(51*time.Minute)))

	// The metric became narrow at 12:00, but the writer's clock is late, so the sample can be anywhere.
	limits.NarrowMetrics[0].From = noon
	require.Len(t, asked(noon.Add(42*time.Minute)), len(instances))
	require.Len(t, asked(noon.Add(51*time.Minute)), 3)
}

const (
	narrowTestLookback = time.Hour
	narrowTestGrace    = 10 * time.Minute
	narrowTestStep     = 2 * time.Minute
	narrowTestSkew     = 2 * time.Minute
	narrowTestConfigs  = 4  // The newest and those of the last 3 steps, which some processes still have.
	narrowTestTokens   = 16 // Of each ingester.
)

// The ring and the list change all the time, and the tenant's shard is smaller than the ring. Every
// write and every query comes from a process whose clock is up to narrowTestSkew off and that may not
// know the last changes yet. A query must ask every ingester that got a sample of the lookback period,
// also for a metric that is never on the list.
func TestDistributor_NarrowMetrics_RandomChanges(t *testing.T) {
	type write struct {
		sample    time.Time // Its timestamp, which can be later than the write.
		ingesters []string
	}
	listed := []string{"narrow_0", "narrow_1"}
	for seed, shardSize := range []int{0, 3, 6, 12} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewSource(int64(seed)))
			now := time.Now()
			clock := func() time.Time {
				return now.Add(time.Duration(rnd.Int63n(int64(2*narrowTestSkew))) - narrowTestSkew)
			}

			instances := map[string]ring.InstanceDesc{}
			for i := range 30 {
				zone := string("abc"[i%3])
				instances[fmt.Sprintf("%s-%d", zone, i)] = newNarrowTestInstance(rnd, fmt.Sprintf("%s-%d", zone, i), zone, now.Add(-24*time.Hour))
			}
			ring1, setRing := newNarrowTestRing(t, instances)
			ring2, setLateRing := newNarrowTestRing(t, instances)

			var list []validation.NarrowMetrics
			distributors := []*Distributor{newNarrowTestDistributor(shardSize, list)} // The newest is the last.
			writes := map[string][]write{}
			narrowQueries, shardQueries := 0, 0

			for step := range 1000 {
				now = now.Add(narrowTestStep)
				setLateRing(instances)
				if rnd.Intn(4) == 0 {
					changeNarrowTestRing(rnd, instances, step, clock())
					setRing(instances)
				}
				list = changeNarrowTestList(rnd, list, listed, now)
				distributors = append(distributors, newNarrowTestDistributor(shardSize, list))
				distributors = distributors[max(0, len(distributors)-narrowTestConfigs):]

				for _, metric := range append(listed, "wide") {
					for range 6 {
						d, r := distributors[rnd.Intn(len(distributors))], ring1
						if rnd.Intn(2) == 0 {
							r = ring2
						}
						series := []cortexpb.LabelAdapter{{Name: model.MetricNameLabel, Value: metric}, {Name: "series", Value: fmt.Sprint(rnd.Int())}}
						limits := d.limits.GetOverridesForUser(narrowTestUser)
						sample := clock().Add(time.Duration(rnd.Int63n(int64(narrowTestGrace))))
						token, err := d.tokenForLabels(narrowTestUser, series, limits.NarrowMetrics, clock())
						require.NoError(t, err)
						set, err := r.ShuffleShard(narrowTestUser, limits.IngestionShardSize(clock())).Get(token, ring.WriteNoExtend, nil, nil, nil)
						require.NoError(t, err)
						writes[metric] = append(writes[metric], write{sample: sample, ingesters: set.GetAddresses()})
					}

					for _, d := range distributors {
						d.ingestersRing = ring1
						queryTime := clock()
						oldest := queryTime.Add(-narrowTestLookback)
						if len(d.limits.NarrowMetrics(narrowTestUser)) == 0 {
							// Shuffle sharding has no margin for clocks, late tokens, and samples from the future.
							oldest = oldest.Add(validation.NarrowMetricsMargin + narrowTestGrace)
						}
						set, err := d.ingestersForQuery(narrowTestUser, queryTime, []*labels.Matcher{mustNewMatcher(labels.MatchEqual, model.MetricNameLabel, metric)})
						require.NoError(t, err)
						for _, w := range writes[metric] {
							for _, id := range w.ingesters {
								if _, ok := instances[id]; ok && w.sample.After(oldest) {
									require.True(t, set.Includes(id), "step %d: the query for %s does not ask %s, which got a sample from %s ago", step, metric, id, now.Sub(w.sample))
								}
							}
						}
						if len(set.Instances) < len(instances) {
							if metric == "wide" {
								shardQueries++
							} else if len(d.limits.NarrowMetrics(narrowTestUser)) > 0 {
								narrowQueries++
							}
						}
					}
					writes[metric] = slices.DeleteFunc(writes[metric], func(w write) bool { return w.sample.Before(now.Add(-2 * narrowTestLookback)) })
				}
			}
			require.Greater(t, narrowQueries, 500, "too few queries asked only the ingesters of a narrow metric")
			if shardSize > 0 {
				require.Greater(t, shardQueries, 50, "too few queries asked only the tenant's shard")
			}
		})
	}
}

// newNarrowTestRing returns a zone-aware ring and a function that sets its instances.
func newNarrowTestRing(t *testing.T, instances map[string]ring.InstanceDesc) (*ring.Ring, func(map[string]ring.InstanceDesc)) {
	store, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { require.NoError(t, closer.Close()) })
	r, err := ring.New(ring.Config{
		KVStore:              kv.Config{Mock: store},
		HeartbeatTimeout:     time.Hour,
		ReplicationFactor:    3,
		ZoneAwarenessEnabled: true,
	}, ingester.RingKey, ingester.RingKey, log.NewNopLogger(), nil)
	require.NoError(t, err)

	set := func(instances map[string]ring.InstanceDesc) {
		require.NoError(t, store.CAS(context.Background(), ingester.RingKey, func(any) (any, bool, error) {
			return &ring.Desc{Ingesters: maps.Clone(instances)}, true, nil
		}))
	}
	setAndWait := func(instances map[string]ring.InstanceDesc) {
		set(instances)
		require.Eventually(t, func() bool {
			got, _, err := r.GetAllInstanceDescs(ring.Reporting)
			return err == nil && len(got) == len(instances) && !slices.ContainsFunc(got, func(i ring.InstanceDesc) bool {
				want := instances[i.Addr]
				return !i.Equal(&want)
			})
		}, 5*time.Second, time.Millisecond)
	}
	set(instances)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), r)) })
	return r, setAndWait
}

// newNarrowTestInstance returns an instance whose address is its ID.
func newNarrowTestInstance(rnd *rand.Rand, id, zone string, registered time.Time) ring.InstanceDesc {
	return ring.InstanceDesc{
		Addr:                id,
		Zone:                zone,
		State:               ring.ACTIVE,
		Timestamp:           time.Now().Unix(),
		RegisteredTimestamp: registered.Unix(),
		Tokens:              newNarrowTestTokens(rnd),
	}
}

func newNarrowTestTokens(rnd *rand.Rand) []uint32 {
	tokens := make([]uint32, narrowTestTokens)
	for i := range tokens {
		tokens[i] = rnd.Uint32()
	}
	slices.Sort(tokens)
	return tokens
}

func newNarrowTestDistributor(shardSize int, narrow []validation.NarrowMetrics) *Distributor {
	limits := validation.Limits{}
	flagext.DefaultValues(&limits)
	limits.IngestionTenantShardSize = shardSize
	limits.NarrowMetrics = narrow
	limits.ShuffleShardingIngestersLookbackPeriod = model.Duration(narrowTestLookback)
	limits.CreationGracePeriod = model.Duration(narrowTestGrace)
	return &Distributor{
		cfg:    Config{ShardByAllLabels: true, ShardingStrategy: util.ShardingStrategyShuffle},
		limits: validation.NewOverrides(limits, nil),
	}
}

// changeNarrowTestRing changes one ingester the way that its lifecycler does.
func changeNarrowTestRing(rnd *rand.Rand, instances map[string]ring.InstanceDesc, step int, now time.Time) {
	zone := string("abc"[rnd.Intn(3)])
	var ids []string
	readOnly := false
	for _, id := range slices.Sorted(maps.Keys(instances)) {
		if instances[id].Zone == zone {
			ids = append(ids, id)
			readOnly = readOnly || instances[id].State == ring.READONLY
		}
	}
	id := ids[rnd.Intn(len(ids))]
	instance := instances[id]
	switch op := rnd.Intn(10); {
	case op < 3 && len(ids) < 16: // A new one. It registered up to 4 minutes before it took its tokens.
		id = fmt.Sprintf("%s-new-%d", zone, step)
		instance = newNarrowTestInstance(rnd, id, zone, now.Add(-time.Duration(rnd.Intn(5))*time.Minute))
	case op < 5 && len(ids) > 6:
		delete(instances, id)
		return
	case op < 7 && instance.State == ring.READONLY:
		instance.State = ring.ACTIVE
		instance.RegisteredTimestamp = now.Unix()
	case op < 8 && instance.State == ring.ACTIVE && !readOnly:
		instance.State = ring.READONLY
	case op < 9 && instance.State == ring.ACTIVE:
		instance.Tokens = newNarrowTestTokens(rnd)
		instance.RenewedTimestamp = now.Unix()
	}
	instances[id] = instance
}

// changeNarrowTestList removes entries that ended long ago. Now and then it adds an entry for a metric,
// ends the one it has, or moves an end, 10 minutes ahead or more.
func changeNarrowTestList(rnd *rand.Rand, list []validation.NarrowMetrics, metrics []string, now time.Time) []validation.NarrowMetrics {
	list = slices.DeleteFunc(slices.Clone(list), func(n validation.NarrowMetrics) bool {
		return !n.Until.IsZero() && n.Until.Before(now.Add(-narrowTestLookback-narrowTestGrace-validation.NarrowMetricsMargin))
	})
	at := now.Add(validation.NarrowMetricsMargin + time.Duration(rnd.Intn(30))*time.Minute)
	for i, n := range list {
		// An end that is closer must stay: a writer that does not know the new one yet would write to the
		// whole ring after the old one, and queries would miss these samples.
		if rnd.Intn(32) == 0 && !n.Until.Before(now.Add(validation.NarrowMetricsMargin)) && at.After(n.From) {
			list[i].Until = at
		}
	}
	if rnd.Intn(32) > 0 {
		return list
	}
	metric := metrics[rnd.Intn(len(metrics))]
	for i, n := range list {
		if n.Until.IsZero() && n.Metrics.Has(metric) {
			if at.After(n.From) {
				list[i].Until = at
			}
			return list
		}
	}
	return append(list, validation.NarrowMetrics{From: at, Tokens: 1 + rnd.Intn(4), Metrics: validation.NewMetricHashes(metric)})
}
