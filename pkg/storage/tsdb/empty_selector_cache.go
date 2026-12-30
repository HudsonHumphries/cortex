package tsdb

import (
	"context"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/tsdb"
	"go.uber.org/atomic"
)

const (
	emptySelectorShards = 16
	// emptySelectorOverhead is roughly what an entry takes on the heap besides the bytes of its key: its
	// slot in the map, the empty slots around it, and the rounding of the key's allocation.
	emptySelectorOverhead = 128
)

// emptySelector is what must still hold for a selector to have no series: no series of its metric was
// created or deleted since seed was read, no block was added since blocksGen was read, and the query
// starts at from or later. It expires when the lookup in the head that it was made from, at headTime, is older
// than the TTL of the head cache.
type emptySelector struct {
	seed      int
	blocksGen uint64
	from      int64
	headTime  int64 // In Unix nanoseconds.
}

// EmptySelectorCache remembers the selectors of one tenant that match no series, neither in the head nor
// in any block that ends after emptySelector.from. A query for such a selector has an empty answer, so it
// does not need to open the head and the blocks.
//
// An entry that is wrong hides data from a query without an error. The seed and the generation of the
// blocks are therefore read before the lookups that fill the entry: a series or a block that arrives
// during these lookups makes the entry invalid from the start. The TTL of the head cache is
// the general limit for an entry that is wrong for any other reason.
type EmptySelectorCache struct {
	userID        string
	seeds         *seedByHash
	maxShardBytes int64
	headTTL       time.Duration
	timeNow       func() time.Time
	shards        [emptySelectorShards]emptySelectorShard

	knownBlocks    atomic.Pointer[knownBlocks]
	knownBlocksMtx sync.Mutex // Held while knownBlocks is replaced.

	requests, hits, nonCacheable, notRemembered                 prometheus.Counter
	missAbsent, missSeries, missBlock, missEarlier, missExpired prometheus.Counter
}

type emptySelectorShard struct {
	mtx     sync.RWMutex
	entries map[string]emptySelector
	bytes   int64
}

// knownBlocks is a list of blocks and its generation, which grows when a block is added.
type knownBlocks struct {
	blocks []*tsdb.Block
	gen    uint64
}

func newEmptySelectorCache(userID string, cfg TSDBPostingsCacheConfig, metrics *ExpandedPostingsCacheMetrics, seeds *seedByHash) *EmptySelectorCache {
	const name = "empty_selector"
	return &EmptySelectorCache{
		userID:        userID,
		seeds:         seeds,
		maxShardBytes: cfg.EmptySelectorsMaxBytes / emptySelectorShards,
		headTTL:       cfg.Head.Ttl,
		timeNow:       cfg.timeNow,
		requests:      metrics.CacheRequests.WithLabelValues(name),
		hits:          metrics.CacheHits.WithLabelValues(name),
		nonCacheable:  metrics.NonCacheableQueries.WithLabelValues(name),
		notRemembered: metrics.EmptyAnswersNotRemembered,
		missAbsent:    metrics.CacheMiss.WithLabelValues(name, "miss"),
		missSeries:    metrics.CacheMiss.WithLabelValues(name, "series_changed"),
		missBlock:     metrics.CacheMiss.WithLabelValues(name, "new_block"),
		missEarlier:   metrics.CacheMiss.WithLabelValues(name, "earlier_start"),
		missExpired:   metrics.CacheMiss.WithLabelValues(name, "expired"),
	}
}

// Get returns true if the selector is known to match no series in db from the time from on. Otherwise it
// returns the lookup that can fill the entry, or nil if this query must not fill one. The key identifies
// the selector, and metricName is the value of its equality matcher on the metric name, or empty.
func (c *EmptySelectorCache) Get(db *tsdb.DB, key []byte, metricName string, from, through int64) (*EmptySelectorLookup, bool) {
	// Without a metric name there is no seed that tells when a matching series is created.
	if metricName == "" {
		c.nonCacheable.Inc()
		return nil, false
	}
	// A query after the newest sample can miss postings, see blockChunkQuerierFunc in the ingester. A query
	// that ends before the head does not look into it.
	if head := db.Head(); from > head.MaxTime() || through < head.MinTime() {
		c.nonCacheable.Inc()
		return nil, false
	}
	c.requests.Inc()

	blocks := c.currentBlocks(db)
	now := emptySelector{seed: c.seeds.getSeedValue(c.userID, metricName), blocksGen: blocks.gen, from: from}

	s := c.shard(xxhash.Sum64(key))
	s.mtx.RLock()
	e, ok := s.entries[string(key)]
	s.mtx.RUnlock()

	switch {
	case !ok:
		c.missAbsent.Inc()
	case e.seed != now.seed:
		c.missSeries.Inc()
	case e.blocksGen != now.blocksGen:
		c.missBlock.Inc()
	case from < e.from:
		c.missEarlier.Inc()
	case c.timeNow().UnixNano()-e.headTime >= c.headTTL.Nanoseconds():
		c.missExpired.Inc()
	default:
		c.hits.Inc()
		return nil, true
	}
	return &EmptySelectorLookup{cache: c, db: db, key: string(key), entry: now, blocks: blocks.blocks}, false
}

// currentBlocks returns the blocks of db with their generation. The TSDB replaces its list every minute,
// also when no block was added.
func (c *EmptySelectorCache) currentBlocks(db *tsdb.DB) *knownBlocks {
	if known := c.knownBlocks.Load(); known != nil && sameList(known.blocks, db.Blocks()) {
		return known
	}
	c.knownBlocksMtx.Lock()
	defer c.knownBlocksMtx.Unlock()

	// Read the list again under the lock, so that an older list never replaces a newer one.
	next := &knownBlocks{blocks: db.Blocks()}
	if known := c.knownBlocks.Load(); known != nil {
		next.gen = known.gen
		ids := make(map[ulid.ULID]struct{}, len(known.blocks))
		for _, b := range known.blocks {
			ids[b.Meta().ULID] = struct{}{}
		}
		for _, b := range next.blocks {
			if _, ok := ids[b.Meta().ULID]; !ok {
				next.gen++
				break
			}
		}
	}
	c.knownBlocks.Store(next)
	return next
}

// sameList returns whether a and b are the same slice. The TSDB never changes a list in place, and a list
// that is still referenced cannot share its address with a new one.
func sameList(a, b []*tsdb.Block) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

func (c *EmptySelectorCache) shard(hash uint64) *emptySelectorShard {
	return &c.shards[hash%emptySelectorShards]
}

func (c *EmptySelectorCache) set(key string, e emptySelector) {
	s := c.shard(xxhash.Sum64String(key))
	s.mtx.Lock()
	defer s.mtx.Unlock()

	if old, ok := s.entries[key]; !ok {
		s.bytes += int64(len(key)) + emptySelectorOverhead
	} else if old.seed == e.seed && old.blocksGen == e.blocksGen && old.from <= e.from && old.headTime >= e.headTime {
		return
	}
	if s.entries == nil {
		s.entries = map[string]emptySelector{}
	}
	s.entries[key] = e

	// Evict in the random order of the map. Unlike with an LRU, rules that ask for more selectors than fit
	// still hit the ones that stayed, and a hit does not need the write lock.
	for k := range s.entries {
		if s.bytes <= c.maxShardBytes {
			break
		}
		delete(s.entries, k)
		s.bytes -= int64(len(k)) + emptySelectorOverhead
	}
}

func (c *EmptySelectorCache) clear() {
	for i := range c.shards {
		s := &c.shards[i]
		s.mtx.Lock()
		s.entries, s.bytes = nil, 0
		s.mtx.Unlock()
	}
}

// EmptySelectorLookup collects the results of the postings lookups of one query. It is not safe for
// concurrent use.
type EmptySelectorLookup struct {
	cache  *EmptySelectorCache
	db     *tsdb.DB
	key    string
	entry  emptySelector
	blocks []*tsdb.Block

	headEmpty   bool
	emptyBlocks int
}

type emptySelectorLookupKey struct{}

// WithContext returns a context that makes the expanded postings cache report to l.
func (l *EmptySelectorLookup) WithContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, emptySelectorLookupKey{}, l)
}

// recordEmptyLookup tells the lookup in ctx, if any, that the selector has no postings in the block. They
// were read from the index at the time at, in Unix nanoseconds.
func recordEmptyLookup(ctx context.Context, blockID ulid.ULID, at int64) {
	l, ok := ctx.Value(emptySelectorLookupKey{}).(*EmptySelectorLookup)
	if !ok {
		return
	}
	if isHeadBlock(blockID) {
		l.headEmpty = true
		l.entry.headTime = at
	} else {
		l.emptyBlocks++
	}
}

// Remember fills the entry after a query that succeeded and returned no series. An empty answer is not
// enough for that, because a series can exist without samples in the range of the query, and get some later.
// So the head and every block from the start of the query on must have been looked up without finding any
// postings. A query that ends before the last block did not look into it, so it never fills the entry. The
// blocks are only counted, so their list must still be the one that Get read.
func (l *EmptySelectorLookup) Remember() {
	want := 0
	for _, b := range l.blocks {
		if b.MaxTime() > l.entry.from {
			want++
		}
	}
	if !l.headEmpty || l.emptyBlocks != want || !sameList(l.blocks, l.db.Blocks()) {
		l.cache.notRemembered.Inc()
		return
	}
	l.cache.set(l.key, l.entry)
}
