// Copyright 2022 The Prometheus Authors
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

package tsdb

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// oooTestHead is a head with an out-of-order window and nSeries series, of which the series whose index is a multiple of
// every have an out-of-order sample (none if every is 0). It returns the labels of those series.
func oooTestHead(t *testing.T, nSeries, every int) (*Head, []labels.Labels) {
	t.Helper()
	opts := DefaultHeadOptions()
	opts.ChunkDirRoot = t.TempDir()
	opts.OutOfOrderTimeWindow.Store(3600 * 1000)
	h, err := NewHead(nil, nil, nil, nil, opts, nil)
	require.NoError(t, err)
	require.NoError(t, h.Init(0))
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	app := h.Appender(context.Background())
	for i := range nSeries {
		_, err := app.Append(0, labels.FromStrings("__name__", fmt.Sprintf("metric_%d", i%7), "instance", fmt.Sprintf("host-%d", i)), 1000*1000, 1)
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())

	var late []labels.Labels
	app = h.Appender(context.Background())
	for i := 0; every > 0 && i < nSeries; i += every {
		lset := labels.FromStrings("__name__", fmt.Sprintf("metric_%d", i%7), "instance", fmt.Sprintf("host-%d", i))
		_, err := app.Append(0, lset, 500*1000, 2) // Older than the in-order sample.
		require.NoError(t, err)
		late = append(late, lset)
	}
	require.NoError(t, app.Commit())
	return h, late
}

// TestOOOCompactionHead_OnlyTheSeriesWithOutOfOrderSamples checks that the compaction head of the out-of-order samples
// lists exactly the series that have them, sorted by labels, and that its index reader resolves each of them.
func TestOOOCompactionHead_OnlyTheSeriesWithOutOfOrderSamples(t *testing.T) {
	h, late := oooTestHead(t, 200, 10)
	ch, err := NewOOOCompactionHead(context.Background(), h)
	require.NoError(t, err)
	require.Len(t, ch.postings, len(late))

	// Sorted by labels, as the block writer requires.
	var got []labels.Labels
	for _, ref := range ch.postings {
		s := h.series.getByID(chunks.HeadSeriesRef(ref))
		require.NotNil(t, s)
		got = append(got, s.lset)
	}
	sort.Slice(late, func(i, j int) bool { return labels.Compare(late[i], late[j]) < 0 })
	require.Equal(t, late, got)

	ir := NewOOOCompactionHeadIndexReader(ch)
	var builder labels.ScratchBuilder
	var chks []chunks.Meta
	for i, ref := range ch.postings {
		require.NoError(t, ir.Series(ref, &builder, &chks))
		require.Equal(t, got[i], builder.Labels())
		require.NotEmpty(t, chks)
	}
}

// TestOOOCompactionHead_SeriesCreatedDuringTheWalk checks that a series created while the compaction head is built does
// not make another series appear twice, which the block writer refuses, or go missing. The new series took its id before
// the others were created, so its id goes into the middle of the postings list and moves the ids after it.
func TestOOOCompactionHead_SeriesCreatedDuringTheWalk(t *testing.T) {
	h, late := oooTestHead(t, 20, 1) // Every series is late.
	id := chunks.HeadSeriesRef(h.lastSeriesID.Inc())
	// Series created after the id was taken, with a late sample too.
	for i := range 20 {
		lset := labels.FromStrings("__name__", "after_the_id", "instance", fmt.Sprintf("host-%d", i))
		for _, ts := range []int64{1000 * 1000, 500 * 1000} {
			app := h.Appender(context.Background())
			_, err := app.Append(0, lset, ts, 1)
			require.NoError(t, err)
			require.NoError(t, app.Commit())
		}
		late = append(late, lset)
	}
	// The walk waits for this series' lock, as it would for an append; the creation happens meanwhile.
	ms := h.series.getByHash(late[30].Hash(), late[30])
	require.NotNil(t, ms)
	ms.Lock()
	go func() {
		time.Sleep(100 * time.Millisecond)
		lset := labels.FromStrings("__name__", "created_during_the_walk", "instance", "host-new")
		_, _, err := h.getOrCreateWithOptionalID(id, lset.Hash(), lset, false)
		require.NoError(t, err)
		ms.Unlock()
	}()

	ch, err := NewOOOCompactionHead(context.Background(), h)
	require.NoError(t, err)
	for i, ref := range ch.postings {
		if i > 0 {
			a, b := h.series.getByID(chunks.HeadSeriesRef(ch.postings[i-1])), h.series.getByID(chunks.HeadSeriesRef(ref))
			require.Less(t, labels.Compare(a.lset, b.lset), 0, "series %d is listed twice or out of order", ref)
		}
	}
	require.Len(t, ch.postings, len(late))
}

// TestOOOCompactionHead_NoOutOfOrderSamples checks an empty compaction head.
func TestOOOCompactionHead_NoOutOfOrderSamples(t *testing.T) {
	h, _ := oooTestHead(t, 50, 0)
	ch, err := NewOOOCompactionHead(context.Background(), h)
	require.NoError(t, err)
	require.Empty(t, ch.postings)
}
