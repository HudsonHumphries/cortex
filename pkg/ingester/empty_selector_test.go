package ingester

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
	storecache "github.com/thanos-io/thanos/pkg/store/cache"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/weaveworks/common/user"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/querysharding"
	"github.com/cortexproject/cortex/pkg/ring"
	cortex_tsdb "github.com/cortexproject/cortex/pkg/storage/tsdb"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

const (
	testMinute = int64(60 * 1000)
	testHour   = 60 * testMinute
)

// emptySelectorIngester is one ingester with one tenant, and blocks of 2 hours.
type emptySelectorIngester struct {
	*Ingester
	t   testing.TB
	ctx context.Context
	// afterLookup runs once, after the next postings lookup that was not answered by a cache and before
	// the query gets its result.
	afterLookup atomic.Pointer[func()]
}

func newEmptySelectorIngester(t testing.TB, maxBytes int64, change func(*Config)) *emptySelectorIngester {
	e := &emptySelectorIngester{t: t, ctx: user.InjectOrgID(context.Background(), userID)}
	cache := cortex_tsdb.PostingsCacheConfig{Enabled: true, Ttl: time.Hour, MaxBytes: 1 << 30}
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{2 * time.Hour}
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Only when the test asks for it.
	cfg.BlocksStorageConfig.TSDB.Retention = 1000 * time.Hour
	cfg.BlocksStorageConfig.TSDB.PostingsCache = cortex_tsdb.TSDBPostingsCacheConfig{
		Head: cache, Blocks: cache, EmptySelectorsMaxBytes: maxBytes,
		PostingsForMatchers: func(ctx context.Context, ix tsdb.IndexReader, ms ...*labels.Matcher) (index.Postings, error) {
			p, err := tsdb.PostingsForMatchers(ctx, ix, ms...)
			if f := e.afterLookup.Swap(nil); f != nil {
				(*f)()
			}
			return p, err
		},
	}
	if change != nil {
		change(&cfg)
	}
	limits := defaultLimitsTestConfig()
	limits.OutOfOrderTimeWindow = model.Duration(3 * time.Hour)

	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), i) })
	test.Poll(t, 5*time.Second, ring.ACTIVE, func() any { return i.lifecycler.GetState() })
	e.Ingester = i
	return e
}

func (e *emptySelectorIngester) push(ts int64, lbls ...string) error {
	_, err := e.Push(e.ctx, cortexpb.ToWriteRequest([]labels.Labels{labels.FromStrings(lbls...)}, []cortexpb.Sample{{Value: float64(ts), TimestampMs: ts}}, nil, nil, cortexpb.API))
	return err
}

func (e *emptySelectorIngester) mustPush(ts int64, lbls ...string) {
	e.t.Helper()
	require.NoError(e.t, e.push(ts, lbls...))
}

// query returns the samples in the range, one sorted string for each series.
func (e *emptySelectorIngester) query(from, through int64, ms ...*client.LabelMatcher) []string {
	e.t.Helper()
	s := &mockQueryStreamServer{ctx: e.ctx}
	require.NoError(e.t, e.QueryStream(&client.QueryRequest{StartTimestampMs: from, EndTimestampMs: through, Matchers: ms}, s))
	var res []string
	for _, ts := range s.series {
		var times []int64
		for _, c := range ts.Chunks {
			chk, err := chunkenc.FromData(chunkenc.EncXOR, c.Data)
			require.NoError(e.t, err)
			for it := chk.Iterator(nil); it.Next() != chunkenc.ValNone; {
				if at := it.AtT(); at >= from && at <= through {
					times = append(times, at)
				}
			}
		}
		slices.Sort(times)
		res = append(res, fmt.Sprint(cortexpb.FromLabelAdaptersToLabels(ts.Labels), slices.Compact(times)))
	}
	slices.Sort(res)
	return res
}

func (e *emptySelectorIngester) hits() int {
	return int(testutil.ToFloat64(e.metrics.expandedPostingsCacheMetrics.CacheHits.WithLabelValues("empty_selector")))
}

// requireHit checks that the query is answered with nothing, from the cache or not from it.
func (e *emptySelectorIngester) requireEmpty(hit bool, from, through int64, ms ...*client.LabelMatcher) {
	e.t.Helper()
	before := e.hits()
	require.Empty(e.t, e.query(from, through, ms...))
	require.Equal(e.t, hit, e.hits() == before+1, "answered from the cache")
}

func (e *emptySelectorIngester) compactHeadUntil(maxt int64) {
	db, err := e.getTSDB(userID)
	require.NoError(e.t, err)
	require.NoError(e.t, db.db.CompactHead(tsdb.NewRangeHead(db.Head(), db.Head().MinTime(), maxt-1)))
}

// addBlock writes a block with one series next to the others, without the head ever having had the series.
// It is loaded with the next compaction of the head.
func (e *emptySelectorIngester) addBlock(metric string, times ...int64) {
	db, err := e.getTSDB(userID)
	require.NoError(e.t, err)
	var samples []chunks.Sample
	for _, ts := range times {
		samples = append(samples, floatSample(ts))
	}
	series := storage.NewListSeries(labels.FromStrings(labels.MetricName, metric), samples)
	_, err = tsdb.CreateBlock([]storage.Series{series}, db.db.Dir(), 2*testHour, slog.New(slog.DiscardHandler))
	require.NoError(e.t, err)
}

// reloadBlocks loads the new blocks and drops the ones that are gone from the disk.
func (e *emptySelectorIngester) reloadBlocks() {
	db, err := e.getTSDB(userID)
	require.NoError(e.t, err)
	require.NoError(e.t, db.db.CompactOOOHead(context.Background())) // There is no out-of-order data, so it only reloads.
}

// matchersCacheFunc caches nothing, and runs before each matcher of a query is made.
type matchersCacheFunc func()

func (f matchersCacheFunc) GetOrSet(_ storecache.ConversionLabelMatcher, newItem storecache.NewItemFunc) (*labels.Matcher, error) {
	f()
	return newItem()
}

// floatSample is a sample at this time.
type floatSample int64

func (s floatSample) T() int64                      { return int64(s) }
func (s floatSample) F() float64                    { return 1 }
func (s floatSample) H() *histogram.Histogram       { return nil }
func (s floatSample) FH() *histogram.FloatHistogram { return nil }
func (s floatSample) Type() chunkenc.ValueType      { return chunkenc.ValFloat }
func (s floatSample) Copy() chunks.Sample           { return s }

func metricIs(name string) *client.LabelMatcher {
	return &client.LabelMatcher{Type: client.EQUAL, Name: labels.MetricName, Value: name}
}

func labelIs(name, value string) *client.LabelMatcher {
	return &client.LabelMatcher{Type: client.EQUAL, Name: name, Value: value}
}

// withHead fills the head from 0 to 4h with a series that no test asks for.
func (e *emptySelectorIngester) withHead() *emptySelectorIngester {
	for ts := int64(0); ts <= 4*testHour; ts += 10 * testMinute {
		e.mustPush(ts, labels.MetricName, "other")
	}
	return e
}

func TestEmptySelector_NewSeries(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	q := []*client.LabelMatcher{metricIs("m"), labelIs("a", "1")}
	e.requireEmpty(false, 3*testHour, 4*testHour, q...)
	e.requireEmpty(true, 3*testHour, 4*testHour, q...)
	e.requireEmpty(true, 3*testHour+testMinute, 5*testHour, q...)

	e.mustPush(4*testHour, labels.MetricName, "m2", "a", "1")
	e.requireEmpty(true, 3*testHour, 4*testHour, q...)

	e.mustPush(4*testHour, labels.MetricName, "m", "a", "1")
	require.Len(t, e.query(3*testHour, 4*testHour, q...), 1)
}

func TestEmptySelector_NewSeriesDuringTheQueryThatFillsTheEntry(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	push := func() { e.mustPush(4*testHour, labels.MetricName, "m", "a", "1") }
	e.afterLookup.Store(&push)
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	require.Nil(t, e.afterLookup.Load())
	require.Len(t, e.query(3*testHour, 4*testHour, metricIs("m")), 1)
}

func TestEmptySelector_NewBlock(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	e.requireEmpty(true, 3*testHour, 4*testHour, metricIs("m"))

	e.addBlock("m", 3*testHour, 3*testHour+30*testMinute)
	e.compactHeadUntil(2 * testHour)
	require.Len(t, e.query(3*testHour, 4*testHour, metricIs("m")), 1)
}

func TestEmptySelector_NewBlockDuringTheQueryThatFillsTheEntry(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.addBlock("m", 3*testHour, 3*testHour+30*testMinute)
	compact := func() { e.compactHeadUntil(2 * testHour) }
	e.afterLookup.Store(&compact)
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	require.Nil(t, e.afterLookup.Load())
	require.Len(t, e.query(3*testHour, 4*testHour, metricIs("m")), 1)
}

// The TSDB replaces its list of blocks every minute. This must not throw the entries away.
func TestEmptySelector_SameBlocksInANewList(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.compactHeadUntil(2 * testHour)
	e.requireEmpty(false, 0, 4*testHour, metricIs("m"))

	db, err := e.getTSDB(userID)
	require.NoError(t, err)
	before := db.Blocks()
	require.NotEmpty(t, before)
	e.reloadBlocks()
	require.NotSame(t, &before[0], &db.Blocks()[0])
	e.requireEmpty(true, 0, 4*testHour, metricIs("m"))
}

// Retention can drop one block while compaction adds another, so the count of blocks stays the same.
func TestEmptySelector_OneBlockReplacesAnother(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.compactHeadUntil(2 * testHour)
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	e.requireEmpty(true, 3*testHour, 4*testHour, metricIs("m"))

	db, err := e.getTSDB(userID)
	require.NoError(t, err)
	gone := db.Blocks()[0]
	require.NoError(t, os.Rename(gone.Dir(), gone.Dir()+".gone"))
	e.addBlock("m", 3*testHour, 3*testHour+30*testMinute)
	e.reloadBlocks()
	require.Len(t, db.Blocks(), 1)
	require.NotEqual(t, gone.Meta().ULID, db.Blocks()[0].Meta().ULID)
	require.Len(t, e.query(3*testHour, 4*testHour, metricIs("m")), 1)
}

// The query opens a block that was loaded after the lookup and is gone again before the next lookup. The empty
// postings of this block must not count for the one that the query did not open.
func TestEmptySelector_AnotherBlockOnlyDuringTheQueryThatFillsTheEntry(t *testing.T) {
	const unit = 4 * testHour / 100 // The head ends at 100.
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.addBlock("m", 35*unit)
	e.reloadBlocks()
	db, err := e.getTSDB(userID)
	require.NoError(t, err)
	require.Len(t, db.Blocks(), 1)
	first := db.Blocks()[0].Meta().ULID

	e.matchersCache = matchersCacheFunc(func() { // Runs between the lookup and the opening of the blocks.
		e.matchersCache = storecache.NoopMatchersCache
		e.addBlock("other", 10*unit, 20*unit-1)
		e.reloadBlocks()
	})
	e.requireEmpty(false, 10*unit, 19*unit, metricIs("m"))
	require.Len(t, db.Blocks(), 2)
	for _, b := range db.Blocks() {
		if b.Meta().ULID != first {
			require.NoError(t, os.Rename(b.Dir(), b.Dir()+".gone"))
		}
	}
	e.reloadBlocks()
	require.Len(t, db.Blocks(), 1)
	require.Equal(t, first, db.Blocks()[0].Meta().ULID)
	require.Len(t, e.query(10*unit, 39*unit, metricIs("m")), 1)
}

func TestEmptySelector_NewSeriesWithAnOldSample(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.requireEmpty(false, 2*testHour, 4*testHour, metricIs("m"))
	e.requireEmpty(true, 2*testHour, 4*testHour, metricIs("m"))

	e.mustPush(2*testHour+30*testMinute, labels.MetricName, "m") // Out of order for the head, inside the window.
	require.Len(t, e.query(2*testHour, 4*testHour, metricIs("m")), 1)
}

func TestEmptySelector_BlockDeleted(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.addBlock("m", testHour, testHour+testMinute)
	e.compactHeadUntil(2 * testHour)
	require.Len(t, e.query(testHour, 4*testHour, metricIs("m")), 1)
	e.requireEmpty(false, testHour, 4*testHour, metricIs("none"))

	db, err := e.getTSDB(userID)
	require.NoError(t, err)
	require.Len(t, db.Blocks(), 2)
	for _, b := range db.Blocks() {
		require.NoError(t, os.Rename(b.Dir(), b.Dir()+".gone"))
	}
	e.reloadBlocks()
	require.Empty(t, db.Blocks())
	e.requireEmpty(true, testHour, 4*testHour, metricIs("none"))
	e.requireEmpty(false, testHour, 4*testHour, metricIs("m"))
	e.requireEmpty(true, testHour, 4*testHour, metricIs("m"))
}

// The head compaction moves the only series of the metric into a block and removes it from the head.
func TestEmptySelector_SeriesMovedIntoABlock(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil)
	e.mustPush(0, labels.MetricName, "other")
	one, two := []*client.LabelMatcher{metricIs("m"), labelIs("a", "1")}, []*client.LabelMatcher{metricIs("m"), labelIs("a", "2")}
	e.requireEmpty(false, 0, 4*testHour, one...) // Before the series exists.
	e.mustPush(testMinute, labels.MetricName, "m", "a", "1")
	for ts := 10 * testMinute; ts <= 4*testHour; ts += 10 * testMinute { // In order: an out-of-order sample would make the head bypass the caches.
		e.mustPush(ts, labels.MetricName, "other")
	}
	require.Len(t, e.query(0, 4*testHour, one...), 1)
	require.Empty(t, e.query(3*testHour, 4*testHour, one...))
	e.requireEmpty(false, 0, 4*testHour, two...)
	e.requireEmpty(true, 0, 4*testHour, two...)

	db, err := e.getTSDB(userID)
	require.NoError(t, err)
	require.Equal(t, uint64(2), db.Head().NumSeries())
	e.compactHeadUntil(2 * testHour)
	require.Equal(t, uint64(1), db.Head().NumSeries())
	require.Len(t, db.Blocks(), 1)

	require.Len(t, e.query(0, 4*testHour, one...), 1)
	for range 2 {
		require.Empty(t, e.query(3*testHour, 4*testHour, one...))
		require.Empty(t, e.query(0, 4*testHour, two...))
	}
	e.requireEmpty(true, 0, 4*testHour, two...)

	e.mustPush(4*testHour, labels.MetricName, "m", "a", "2")
	require.Len(t, e.query(0, 4*testHour, two...), 1)
	require.Len(t, e.query(0, 4*testHour, one...), 1)
	e.mustPush(4*testHour, labels.MetricName, "m", "a", "1")
	require.Len(t, e.query(3*testHour, 4*testHour, one...), 1)
}

func TestEmptySelector_CallerCanceledDuringTheQuery(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.addBlock("m", testHour, testHour+testMinute)
	e.compactHeadUntil(2 * testHour)

	for _, metric := range []string{"m", "none"} {
		ctx, cancel := context.WithCancel(e.ctx)
		stop := func() { cancel() }
		e.afterLookup.Store(&stop)
		err := e.QueryStream(&client.QueryRequest{StartTimestampMs: testHour, EndTimestampMs: 4 * testHour, Matchers: []*client.LabelMatcher{metricIs(metric)}}, &mockQueryStreamServer{ctx: ctx})
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Len(t, e.query(testHour, 4*testHour, metricIs("m")), 1)
	require.Empty(t, e.query(testHour, 4*testHour, metricIs("none")))
}

func TestEmptySelector_CallerCanceledBeforeTheAnswer(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	ctx, cancel := context.WithCancel(e.ctx)
	cancel()
	err := e.QueryStream(&client.QueryRequest{StartTimestampMs: 3 * testHour, EndTimestampMs: 4 * testHour, Matchers: []*client.LabelMatcher{metricIs("m")}}, &mockQueryStreamServer{ctx: ctx})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, e.hits())
}

// The type of the matcher differs from a valid one only above its lowest byte.
func TestEmptySelector_InvalidMatcherType(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"), labelIs("a", "1"))
	e.requireEmpty(true, 3*testHour, 4*testHour, metricIs("m"), labelIs("a", "1"))
	invalid := &client.LabelMatcher{Type: client.EQUAL + 256, Name: "a", Value: "1"}
	err := e.QueryStream(&client.QueryRequest{StartTimestampMs: 3 * testHour, EndTimestampMs: 4 * testHour, Matchers: []*client.LabelMatcher{metricIs("m"), invalid}}, &mockQueryStreamServer{ctx: e.ctx})
	require.ErrorContains(t, err, "invalid matcher type")
}

func TestEmptySelector_EarlierStart(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil)
	e.mustPush(testHour, labels.MetricName, "m")
	e.withHead()
	e.compactHeadUntil(2 * testHour) // Now m is only in the block.

	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	e.requireEmpty(true, 3*testHour, 4*testHour, metricIs("m"))
	require.Len(t, e.query(0, 4*testHour, metricIs("m")), 1)
}

// The entry must also not be made by a query that ends before a block starts.
func TestEmptySelector_BlockAfterTheEndOfTheQuery(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.addBlock("m", 3*testHour+30*testMinute)
	e.compactHeadUntil(2 * testHour)

	e.requireEmpty(false, 3*testHour, 3*testHour+10*testMinute, metricIs("m"))
	require.Len(t, e.query(3*testHour, 4*testHour, metricIs("m")), 1)
}

func TestEmptySelector_QueryAfterTheHead(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.requireEmpty(false, 5*testHour, 6*testHour, metricIs("m")) // Makes no entry.
	e.requireEmpty(false, 4*testHour, 6*testHour, metricIs("m"))
	e.requireEmpty(true, 4*testHour, 6*testHour, metricIs("m"))
	e.requireEmpty(false, 5*testHour, 6*testHour, metricIs("m")) // Uses no entry.
}

// The head holds the series, but it has no samples in the range of the query. The sample that comes later
// does not create a series.
func TestEmptySelector_SeriesWithoutSamplesInTheRange(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil)
	e.mustPush(testHour, labels.MetricName, "m")
	e.withHead()
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
	require.Equal(t, 1.0, testutil.ToFloat64(e.metrics.expandedPostingsCacheMetrics.EmptyAnswersNotRemembered))
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))

	e.mustPush(4*testHour, labels.MetricName, "m")
	require.Len(t, e.query(3*testHour, 4*testHour, metricIs("m")), 1)
}

// The same for a series that only a block holds.
func TestEmptySelector_SeriesWithoutSamplesInTheRangeInABlock(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	times := []int64{3*testHour + 30*testMinute}
	for k := range int64(200) { // Enough for a chunk of their own.
		times = append(times, 2*testHour+k)
	}
	slices.Sort(times)
	e.addBlock("m", times...)
	e.compactHeadUntil(2 * testHour)
	e.requireEmpty(false, 2*testHour+30*testMinute, 3*testHour, metricIs("m"))
	require.Len(t, e.query(2*testHour+30*testMinute, 4*testHour, metricIs("m")), 1)
}

func TestEmptySelector_NoMetricName(t *testing.T) {
	for name, m := range map[string]*client.LabelMatcher{
		"no matcher": nil,
		"regex":      {Type: client.REGEX_MATCH, Name: labels.MetricName, Value: "m.*"},
		"not equal":  {Type: client.NOT_EQUAL, Name: labels.MetricName, Value: "x"},
		"empty":      metricIs(""),
	} {
		t.Run(name, func(t *testing.T) {
			e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
			q := []*client.LabelMatcher{labelIs("a", "1")}
			if m != nil {
				q = append(q, m)
			}
			e.requireEmpty(false, 3*testHour, 4*testHour, q...)
			e.requireEmpty(false, 3*testHour, 4*testHour, q...)
		})
	}
}

func TestEmptySelector_Sharded(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	query := func(metric string, shard int64) int {
		ms, err := client.FromLabelMatchers(storecache.NoopMatchersCache, []*client.LabelMatcher{metricIs(metric)})
		require.NoError(t, err)
		info, err := (&storepb.ShardInfo{ShardIndex: shard, TotalShards: 2, By: true, Labels: []string{"a"}}).Marshal()
		require.NoError(t, err)
		shardMatcher := labels.MustNewMatcher(labels.MatchEqual, querysharding.CortexShardByLabel, base64.StdEncoding.EncodeToString(info))
		req, err := client.ToQueryRequest(model.Time(3*testHour), model.Time(4*testHour), append(ms, shardMatcher))
		require.NoError(t, err)
		s := &mockQueryStreamServer{ctx: e.ctx}
		require.NoError(t, e.QueryStream(req, s))
		return len(s.series)
	}
	for a := range 10 {
		e.mustPush(4*testHour, labels.MetricName, "sharded", "a", fmt.Sprint(a))
	}
	// One shard can be empty while the other is not, and the shards never share an entry.
	for range 3 {
		require.Equal(t, 10, query("sharded", 0)+query("sharded", 1))
	}
	require.Zero(t, e.hits())
	require.Zero(t, query("m", 0)+query("m", 1)+query("m", 0)+query("m", 1))
	require.Equal(t, 2, e.hits())
}

func TestEmptySelector_LimitsAndMetrics(t *testing.T) {
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))

	queries := testutil.ToFloat64(e.metrics.queries)
	e.requireEmpty(true, 3*testHour, 4*testHour, metricIs("m"))
	require.Equal(t, queries+1, testutil.ToFloat64(e.metrics.queries))

	e.cfg.InstanceLimitsFn = func() *InstanceLimits { return &InstanceLimits{MaxInflightQueryRequests: 1} }
	e.inflightQueryRequests.Add(1)
	err := e.QueryStream(&client.QueryRequest{StartTimestampMs: 3 * testHour, EndTimestampMs: 4 * testHour, Matchers: []*client.LabelMatcher{metricIs("m")}}, &mockQueryStreamServer{ctx: e.ctx})
	require.ErrorIs(t, err, errTooManyInflightQueryRequests)
}

func TestEmptySelector_Disabled(t *testing.T) {
	for name, tc := range map[string]struct {
		maxBytes int64
		change   func(*Config)
	}{
		"no bytes":       {0, nil},
		"no head cache":  {1 << 20, func(cfg *Config) { cfg.BlocksStorageConfig.TSDB.PostingsCache.Head.Enabled = false }},
		"no block cache": {1 << 20, func(cfg *Config) { cfg.BlocksStorageConfig.TSDB.PostingsCache.Blocks.Enabled = false }},
		"regex limits":   {1 << 20, func(cfg *Config) { cfg.EnableRegexMatcherLimits = true }},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEmptySelectorIngester(t, tc.maxBytes, tc.change).withHead()
			e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
			e.requireEmpty(false, 3*testHour, 4*testHour, metricIs("m"))
		})
	}
}

// Two ingesters get the same series, compactions and queries, and only one has the cache.
func TestEmptySelector_SameAnswersAsWithoutTheCache(t *testing.T) {
	with, without := newEmptySelectorIngester(t, 1<<20, nil), newEmptySelectorIngester(t, 0, nil)
	seed := time.Now().UnixNano()
	t.Log("seed", seed)
	rnd := rand.New(rand.NewSource(seed))
	now, queries, found, pushed, refused := int64(0), 0, 0, 0, 0
	for step := range 4000 {
		now += rnd.Int63n(testMinute)
		for _, e := range []*emptySelectorIngester{with, without} {
			e.mustPush(now, labels.MetricName, "other")
		}
		if rnd.Intn(16) == 0 {
			ts := now
			if rnd.Intn(3) == 0 {
				ts -= rnd.Int63n(4 * testHour) // Out of order, sometimes too old.
			}
			lbls := []string{labels.MetricName, fmt.Sprint("m", rnd.Intn(16)), "a", fmt.Sprint(rnd.Intn(15)), "b", fmt.Sprint(rnd.Intn(10))}
			errWith, errWithout := with.push(ts, lbls...), without.push(ts, lbls...)
			require.Equal(t, errWithout == nil, errWith == nil, "%v and %v", errWith, errWithout)
			if errWith == nil {
				pushed++
			} else {
				refused++
			}
		}
		if step%100 == 99 {
			with.compactBlocks(context.Background(), false, nil)
			without.compactBlocks(context.Background(), false, nil)
		}
		for range 5 {
			q := []*client.LabelMatcher{metricIs(fmt.Sprint("m", rnd.Intn(16))), labelIs("a", fmt.Sprint(rnd.Intn(15)))}
			switch rnd.Intn(4) {
			case 0:
				q = append(q, labelIs("b", fmt.Sprint(rnd.Intn(10))))
			case 1:
				q = append(q, &client.LabelMatcher{Type: client.REGEX_MATCH, Name: "b", Value: "[1-4]"})
			}
			from := now - rnd.Int63n([]int64{10 * testMinute, testHour, 12 * testHour}[rnd.Intn(3)])
			through := now
			if rnd.Intn(4) == 0 {
				through = from + rnd.Int63n(now-from+testHour)
			}
			want := without.query(from, through, q...)
			require.Equal(t, want, with.query(from, through, q...), "step %d, %v from %d through %d", step, q, from, through)
			queries++
			found += len(want)
		}
	}
	m := with.metrics.expandedPostingsCacheMetrics
	miss := func(reason string) float64 {
		return testutil.ToFloat64(m.CacheMiss.WithLabelValues("empty_selector", reason))
	}
	db, err := with.getTSDB(userID)
	require.NoError(t, err)
	t.Logf("%d queries, %d series found, %d answered from the cache; misses: %v absent, %v series changed, %v new block, %v earlier start; %v empty but not remembered; %d pushed, %d refused, %d blocks",
		queries, found, with.hits(), miss("miss"), miss("series_changed"), miss("new_block"), miss("earlier_start"), testutil.ToFloat64(m.EmptyAnswersNotRemembered), pushed, refused, len(db.Blocks()))
	// The comparison must exercise both answers from the cache and answers with series (about 3% of the queries find some).
	require.Greater(t, with.hits(), queries/20)
	require.Greater(t, found, queries/100)
	for _, reason := range []string{"series_changed", "new_block", "earlier_start"} {
		require.Positive(t, miss(reason), reason)
	}
}

// A sample that was accepted is seen by the next query, while others ask for the same selector all the
// time and the head becomes blocks.
func TestEmptySelector_NewSeriesAreSeenAtOnce(t *testing.T) {
	const writers, perWriter = 4, 250
	e := newEmptySelectorIngester(t, 1<<20, nil).withHead()
	var round [writers]atomic.Int64
	clock := atomic.NewInt64(4 * testHour)
	selector := func(w, k int) []*client.LabelMatcher {
		return []*client.LabelMatcher{metricIs(fmt.Sprint("m", k%5)), labelIs("id", fmt.Sprintf("%d-%d", w, k))}
	}
	stop := make(chan struct{})
	var background, writing sync.WaitGroup
	loop := func(f func()) {
		background.Add(1)
		go func() {
			defer background.Done()
			for {
				select {
				case <-stop:
					return
				default:
					f()
				}
			}
		}()
	}
	for w := range writers {
		loop(func() { e.query(clock.Load()-20*testMinute, clock.Load(), selector(w, int(round[w].Load()))...) })
	}
	loop(func() {
		e.compactBlocks(context.Background(), false, nil)
		time.Sleep(20 * time.Millisecond)
	})
	missing := atomic.NewInt64(0)
	for w := range writers {
		writing.Add(1)
		go func() {
			defer writing.Done()
			for k := range perWriter {
				round[w].Store(int64(k))
				for range 3 {
					e.query(clock.Load()-20*testMinute, clock.Load(), selector(w, k)...)
				}
				ts := clock.Add(testMinute)
				if err := e.push(ts, labels.MetricName, fmt.Sprint("m", k%5), "id", fmt.Sprintf("%d-%d", w, k)); err != nil {
					t.Error(err)
					return
				}
				if len(e.query(ts-20*testMinute, ts, selector(w, k)...)) != 1 {
					missing.Add(1)
				}
			}
		}()
	}
	writing.Wait()
	close(stop)
	background.Wait()
	db, err := e.getTSDB(userID)
	require.NoError(t, err)
	t.Logf("%d answered from the cache, %d blocks", e.hits(), len(db.Blocks()))
	require.Zero(t, missing.Load())
	require.Positive(t, e.hits())
	require.NotEmpty(t, db.Blocks())
	for w := range writers {
		for k := range perWriter {
			require.Len(t, e.query(0, clock.Load(), selector(w, k)...), 1)
		}
	}
}
