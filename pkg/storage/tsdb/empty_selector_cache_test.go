package tsdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
)

func TestEmptySelectorCache_StaysWithinMaxBytes(t *testing.T) {
	const maxBytes, selectors = 1 << 20, 50000 // About six times what fits.
	c := newEmptySelectorCache("user", TSDBPostingsCacheConfig{EmptySelectorsMaxBytes: maxBytes}, NewPostingCacheMetrics(prometheus.NewRegistry()), newSeedByHash(16))
	for i := range selectors {
		c.set(fmt.Sprintf("selector-with-some-text-behind-it-%d", i), emptySelector{})
	}

	bytes, entries := int64(0), 0
	for i := range c.shards {
		s := &c.shards[i]
		require.LessOrEqual(t, s.bytes, c.maxShardBytes)
		want := int64(0)
		for k := range s.entries {
			want += int64(len(k)) + emptySelectorOverhead
		}
		require.Equal(t, want, s.bytes)
		bytes += s.bytes
		entries += len(s.entries)
	}
	require.Greater(t, bytes, int64(maxBytes*9/10))
	require.Less(t, entries, selectors/2)

	c.clear()
	for i := range c.shards {
		require.Empty(t, c.shards[i].entries)
		require.Zero(t, c.shards[i].bytes)
	}
}

// emptySelectorDB is a database with the series "m" in the head, and its caches.
type emptySelectorDB struct {
	*tsdb.DB
	t      *testing.T
	caches ExpandedPostingsCache
	now    time.Time
	miss   bool // The next lookup in the head misses its series.
}

func newEmptySelectorDB(t *testing.T, ttl time.Duration) *emptySelectorDB {
	db, err := tsdb.Open(t.TempDir(), nil, nil, tsdb.DefaultOptions(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	app := db.Appender(context.Background())
	_, err = app.Append(0, labels.FromStrings(labels.MetricName, "m"), 1, 1)
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	d := &emptySelectorDB{DB: db, t: t, now: time.Now()}
	cache := PostingsCacheConfig{Enabled: true, Ttl: ttl, MaxBytes: 1 << 20}
	d.caches = newBlocksPostingsForMatchersCache("user", TSDBPostingsCacheConfig{
		Head: cache, Blocks: cache, EmptySelectorsMaxBytes: 1 << 20,
		timeNow: func() time.Time { return d.now },
		PostingsForMatchers: func(ctx context.Context, ix tsdb.IndexReader, ms ...*labels.Matcher) (index.Postings, error) {
			if d.miss {
				d.miss = false
				return index.EmptyPostings(), nil
			}
			return tsdb.PostingsForMatchers(ctx, ix, ms...)
		},
	}, NewPostingCacheMetrics(prometheus.NewRegistry()), newSeedByHash(16))
	return d
}

// query returns whether a series is found, and whether the answer came from the empty selector cache.
func (d *emptySelectorDB) query(metric string, remember bool) (found, hit bool) {
	lookup, hit := d.caches.EmptySelectors().Get(d.DB, []byte(metric), metric, 0, 2)
	if hit {
		return false, true
	}
	ix, err := d.Head().Index()
	require.NoError(d.t, err)
	p, err := d.caches.PostingsForMatchers(lookup.WithContext(context.Background()), headULID, ix, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, metric))
	require.NoError(d.t, err)
	found = p.Next()
	if !found && remember {
		lookup.Remember()
	}
	return found, false
}

// If a lookup in the head is wrong, the cache must not repeat its answer for longer than the TTL of the head cache.
func TestEmptySelectorCache_ExpiresAfterTheTTL(t *testing.T) {
	const ttl = 10 * time.Minute
	for name, filledAfter := range map[string]time.Duration{"filled at once": 0, "filled from the head cache": ttl / 2} {
		t.Run(name, func(t *testing.T) {
			d := newEmptySelectorDB(t, ttl)
			start := d.now
			d.miss = true
			found, hit := d.query("m", filledAfter == 0)
			require.False(t, found || hit)
			if filledAfter > 0 {
				d.now = start.Add(filledAfter)
				found, hit = d.query("m", true)
				require.False(t, found || hit)
			}
			d.now = start.Add(ttl - 1)
			_, hit = d.query("m", true)
			require.True(t, hit)
			d.now = start.Add(ttl)
			found, _ = d.query("m", true)
			require.True(t, found)
		})
	}
}

func TestEmptySelectorCache_NoTTL(t *testing.T) {
	require.Nil(t, newEmptySelectorDB(t, 0).caches.EmptySelectors())
}

func TestEmptySelectorCache_FilledAgainAfterTheTTL(t *testing.T) {
	const ttl = 10 * time.Minute
	d := newEmptySelectorDB(t, ttl)
	for range 3 {
		_, hit := d.query("none", true)
		require.False(t, hit)
		_, hit = d.query("none", true)
		require.True(t, hit)
		d.now = d.now.Add(ttl)
	}
}
