// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package wlog

import (
	"bytes"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/util/compression"
)

// TestCheckpointCopiesSeriesRecords checks that a checkpoint has the same bytes for the series that it keeps as the
// encoder, and that it does not decode their labels.
func TestCheckpointCopiesSeriesRecords(t *testing.T) {
	const n, perRecord = 20000, 100
	dir := t.TempDir()
	w, err := NewSize(nil, nil, dir, 64*pageSize, compression.None)
	require.NoError(t, err)
	defer w.Close()

	// Some series of the first half are kept, and none of the last hundred.
	keep := func(ref chunks.HeadSeriesRef) bool { return (ref > n/2 || ref%3 != 0) && ref <= n-perRecord }

	var enc record.Encoder
	var want [][]byte
	b := labels.NewScratchBuilder(20)
	for i := 0; i < n; i += perRecord {
		var all, kept []record.RefSeries
		for j := i + 1; j <= i+perRecord; j++ {
			b.Reset()
			for k := range 20 {
				b.Add(fmt.Sprintf("label_%02d", k), fmt.Sprintf("value-%d-%d", j, k))
			}
			s := record.RefSeries{Ref: chunks.HeadSeriesRef(j), Labels: b.Labels()}
			all = append(all, s)
			if keep(s.Ref) {
				kept = append(kept, s)
			}
		}
		require.NoError(t, w.Log(enc.Series(all, nil)))
		if len(kept) > 0 {
			want = append(want, enc.Series(kept, nil))
		}
	}
	_, err = w.NextSegment()
	require.NoError(t, err)
	first, last, err := Segments(dir)
	require.NoError(t, err)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	stats, err := Checkpoint(slog.New(slog.DiscardHandler), w, first, last-1, keep, math.MinInt64)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Equal(t, n, stats.TotalSeries)
	require.Equal(t, n/2/3+perRecord, stats.DroppedSeries)
	// To decode the labels takes an allocation for each series, or for each label.
	require.Less(t, after.Mallocs-before.Mallocs, uint64(n/10))

	cpdir, _, err := LastCheckpoint(dir)
	require.NoError(t, err)
	sr, err := NewSegmentsReader(cpdir)
	require.NoError(t, err)
	defer sr.Close()
	got, r := 0, NewReader(sr)
	for r.Next() {
		if rec := r.Record(); record.Type(rec[0]) == record.Series {
			require.Less(t, got, len(want))
			require.True(t, bytes.Equal(want[got], rec), "record %d", got)
			got++
		}
	}
	require.NoError(t, r.Err())
	require.Len(t, want, got)
}

// TestCheckpointOfDamagedSeriesRecord checks that a series record that ends too early stops the checkpoint.
func TestCheckpointOfDamagedSeriesRecord(t *testing.T) {
	var enc record.Encoder
	rec := enc.Series([]record.RefSeries{{Ref: 1, Labels: labels.FromStrings("a", "b")}, {Ref: 2, Labels: labels.FromStrings("c", "d")}}, nil)
	for cut := 1; cut < len(rec)-1; cut++ {
		dir := t.TempDir()
		w, err := NewSize(nil, nil, dir, 8*pageSize, compression.None)
		require.NoError(t, err)
		require.NoError(t, w.Log(rec[:len(rec)-cut]))
		_, err = w.NextSegment()
		require.NoError(t, err)
		_, err = Checkpoint(slog.New(slog.DiscardHandler), w, 0, 0, func(chunks.HeadSeriesRef) bool { return true }, math.MinInt64)
		if len(rec)-cut == 1+8+1+2+2 { // The first series alone is a whole record.
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "decode series", "%d bytes cut off", cut)
		}
		require.NoError(t, w.Close())
	}
}
