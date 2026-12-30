package ingester

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"
)

// recordSortChunkQuerier records whether each Select asks for sorted series.
type recordSortChunkQuerier struct {
	storage.ChunkQuerier
	sorted *[]bool
}

func (q recordSortChunkQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, ms ...*labels.Matcher) storage.ChunkSeriesSet {
	*q.sorted = append(*q.sorted, sortSeries)
	return q.ChunkQuerier.Select(ctx, sortSeries, hints, ms...)
}

func TestIngester_OutOfOrderBlockIsOpenedUpToItsLastPossibleSample(t *testing.T) {
	for _, gracePeriod := range []time.Duration{10 * time.Minute, 40 * time.Minute} {
		t.Run(gracePeriod.String(), func(t *testing.T) {
			limits := defaultLimitsTestConfig()
			limits.CreationGracePeriod = model.Duration(gracePeriod)
			i, err := prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, nil, "", prometheus.NewRegistry())
			require.NoError(t, err)

			// In a synctest bubble, the ULID time of the block is exactly the time the test chose.
			synctest.Test(t, func(t *testing.T) {
				var blocksOpened int
				var sorted []bool
				open := i.blockChunkQuerierFunc(userID)
				opts := tsdb.DefaultOptions()
				opts.OutOfOrderTimeWindow = (24 * time.Hour).Milliseconds()
				opts.BlockChunkQuerierFunc = func(b tsdb.BlockReader, mint, maxt int64) (storage.ChunkQuerier, error) {
					q, err := open(b, mint, maxt)
					if err != nil || q == storage.NoopChunkedQuerier() {
						return q, err
					}
					if !isHead(b) {
						blocksOpened++
					}
					return recordSortChunkQuerier{ChunkQuerier: q, sorted: &sorted}, nil
				}
				db, err := tsdb.Open(t.TempDir(), promslog.NewNopLogger(), nil, opts, nil)
				require.NoError(t, err)
				defer db.Close()
				db.DisableCompactions()

				// query returns the timestamps from start to end.
				query := func(start, end int64) (timestamps []int64) {
					blocksOpened, sorted = 0, nil
					q, err := db.ChunkQuerier(start, end)
					require.NoError(t, err)
					defer q.Close()
					ss := q.Select(t.Context(), false, &storage.SelectHints{Start: start, End: end}, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test"))
					for ss.Next() {
						it := ss.At().Iterator(nil)
						for it.Next() {
							samples := it.At().Chunk.Iterator(nil)
							for samples.Next() != chunkenc.ValNone {
								timestamps = append(timestamps, samples.AtT())
							}
							require.NoError(t, samples.Err())
						}
						require.NoError(t, it.Err())
					}
					require.NoError(t, ss.Err())
					return timestamps
				}

				created := time.Date(2000, 1, 1, 17, 8, 0, 0, time.UTC)
				limit := created.Add(gracePeriod + time.Minute).UnixMilli()
				newest := limit + time.Minute.Milliseconds()
				outOfOrder := []int64{created.Add(-30 * time.Minute).UnixMilli(), created.UnixMilli(), created.Add(gracePeriod).UnixMilli(), limit}

				app := db.Appender(t.Context())
				for _, ts := range append([]int64{newest}, outOfOrder...) {
					_, err := app.Append(0, labels.FromStrings(labels.MetricName, "test"), ts, 1)
					require.NoError(t, err)
				}
				require.NoError(t, app.Commit())

				time.Sleep(time.Until(created))
				require.NoError(t, db.CompactOOOHead(t.Context()))
				require.Len(t, db.Blocks(), 1)
				require.Greater(t, db.Blocks()[0].MaxTime(), newest, "the time range of the block must cover all queries of this test")

				for n, ts := range outOfOrder {
					require.Equal(t, outOfOrder[n:], query(ts, limit))
					require.Equal(t, 1, blocksOpened)
				}

				require.Equal(t, []int64{newest}, query(limit+1, newest))
				require.Zero(t, blocksOpened)
				require.Equal(t, []bool{false}, sorted, "a query that only needs the head must not sort its series")
			})
		})
	}
}
