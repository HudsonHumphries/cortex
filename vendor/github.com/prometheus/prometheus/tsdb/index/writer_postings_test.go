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

package index

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// writerTestSeries returns n series, sorted by labels. Two of the labels are not in every series, and one has another value in
// each series, in an order that is not the order of the series.
func writerTestSeries(n int) []labels.Labels {
	series := make([]labels.Labels, 0, n)
	for i := range n {
		lset := []string{
			"__name__", fmt.Sprintf("metric_%d", i%7),
			"id", fmt.Sprintf("%06d", i),
			"mixed", fmt.Sprintf("%d", i*7919%n),
			"same", "id", // A value that is also a label name.
		}
		if i%5 != 0 {
			lset = append(lset, "sometimes", fmt.Sprintf("%d", i/500%3))
		}
		if i == n/2 {
			lset = append(lset, "once", "metric_1")
		}
		series = append(series, labels.FromStrings(lset...))
	}
	slices.SortFunc(series, labels.Compare)
	return series
}

// writeTestIndex writes an index with the series that add gives to the writer, and returns its path.
func writeTestIndex(t *testing.T, series []labels.Labels, add func(w *Writer, i int)) string {
	t.Helper()
	fn := filepath.Join(t.TempDir(), "index")
	w, err := NewWriter(context.Background(), fn)
	require.NoError(t, err)

	symbols := map[string]struct{}{}
	for _, lset := range series {
		lset.Range(func(l labels.Label) { symbols[l.Name], symbols[l.Value] = struct{}{}, struct{}{} })
	}
	sorted := make([]string, 0, len(symbols))
	for s := range symbols {
		sorted = append(sorted, s)
	}
	slices.Sort(sorted)
	for _, s := range sorted {
		require.NoError(t, w.AddSymbol(s))
	}
	for i := range series {
		add(w, i)
	}
	require.NoError(t, w.Close())

	files, err := os.ReadDir(filepath.Dir(fn))
	require.NoError(t, err)
	require.Len(t, files, 1, "a temporary file is left")
	return fn
}

func addTestSeries(t *testing.T, w *Writer, i int, lset labels.Labels) {
	t.Helper()
	require.NoError(t, w.AddSeries(storage.SeriesRef(i), lset, chunks.Meta{Ref: chunks.ChunkRef(8 + 100*i), MinTime: int64(i), MaxTime: int64(i) + 10}))
}

// TestWriter_Postings reads the postings of every label value back. There are more series than runs in a page, so that one label
// has its runs in the temporary file.
func TestWriter_Postings(t *testing.T) {
	ctx := context.Background()
	series := writerTestSeries(2*runsPageSize/runSize + 1000)
	fn := writeTestIndex(t, series, func(w *Writer, i int) { addTestSeries(t, w, i, series[i]) })

	r, err := NewFileReader(fn, DecodePostingsRaw)
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()

	k, v := AllPostingsKey()
	p, err := r.Postings(ctx, k, v)
	require.NoError(t, err)
	refs, err := ExpandPostings(p)
	require.NoError(t, err)
	require.Len(t, refs, len(series))

	expected := map[labels.Label][]storage.SeriesRef{}
	var b labels.ScratchBuilder
	var chks []chunks.Meta
	for i, ref := range refs {
		require.NoError(t, r.Series(ref, &b, &chks))
		require.True(t, labels.Equal(series[i], b.Labels()), "series %d", i)
		series[i].Range(func(l labels.Label) { expected[l] = append(expected[l], ref) })
	}

	got := map[labels.Label][]storage.SeriesRef{}
	names, err := r.LabelNames(ctx)
	require.NoError(t, err)
	for _, name := range names {
		values, err := r.SortedLabelValues(ctx, name, nil)
		require.NoError(t, err)
		for _, value := range values {
			p, err := r.Postings(ctx, name, value)
			require.NoError(t, err)
			got[labels.Label{Name: name, Value: value}], err = ExpandPostings(p)
			require.NoError(t, err)
		}
	}
	require.Equal(t, expected, got)

	// The sum of the file that the writer made when it read the series back to write the postings.
	file, err := os.ReadFile(fn)
	require.NoError(t, err)
	require.Equal(t, "cf09eafdea0723e5bd941b25fa5e0889f159098c9645f6bd19c63d4781789663", fmt.Sprintf("%x", sha256.Sum256(file)))
}

// TestWriter_RefusedSeries goes on after series that the writer refuses. They must leave nothing in the index.
func TestWriter_RefusedSeries(t *testing.T) {
	series := writerTestSeries(1000)
	expected, err := os.ReadFile(writeTestIndex(t, series, func(w *Writer, i int) { addTestSeries(t, w, i, series[i]) }))
	require.NoError(t, err)

	got, err := os.ReadFile(writeTestIndex(t, series, func(w *Writer, i int) {
		b := labels.NewBuilder(series[i])
		ref := storage.SeriesRef(i)
		require.ErrorContains(t, w.AddSeries(ref, b.Set("same", "no symbol").Labels()), "does not exist")
		require.ErrorContains(t, w.AddSeries(ref, b.Set("same", "id").Set("zz", "id").Labels()), "does not exist")
		if i > 0 {
			require.ErrorContains(t, w.AddSeries(ref, series[i-1]), "out-of-order")
			require.ErrorContains(t, w.AddSeries(ref, series[i/2]), "out-of-order")
		}
		addTestSeries(t, w, i, series[i])
	}))
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(expected), sha256.Sum256(got))
}

// TestWriter_ReusedLabelMemory gives the writer strings that change once it has the next series. It compares each series with the
// one before, so the last one must not change, but any older one may.
func TestWriter_ReusedLabelMemory(t *testing.T) {
	series := writerTestSeries(1000)
	expected, err := os.ReadFile(writeTestIndex(t, series, func(w *Writer, i int) { addTestSeries(t, w, i, series[i]) }))
	require.NoError(t, err)

	var bufs [2][1024]byte
	builders := [2]labels.ScratchBuilder{labels.NewScratchBuilder(0), labels.NewScratchBuilder(0)}
	got, err := os.ReadFile(writeTestIndex(t, series, func(w *Writer, i int) {
		buf := bufs[i%2][:]
		keep := func(s string) string {
			n := copy(buf, s)
			s = unsafe.String(&buf[0], n)
			buf = buf[n:]
			return s
		}
		b := &builders[i%2]
		b.Reset()
		series[i].Range(func(l labels.Label) { b.Add(keep(l.Name), keep(l.Value)) })
		var lset labels.Labels
		b.Overwrite(&lset)
		addTestSeries(t, w, i, lset)
	}))
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(expected), sha256.Sum256(got))
}

// TestWriter_LabelNameTwice adds a series that runs cannot hold. An index with it would be wrong, so there must be an error.
func TestWriter_LabelNameTwice(t *testing.T) {
	w, err := NewWriter(context.Background(), filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)
	for _, s := range []string{"1", "2", "a", "b"} {
		require.NoError(t, w.AddSymbol(s))
	}
	addTestSeries(t, w, 0, labels.FromStrings("a", "1", "a", "2"))
	addTestSeries(t, w, 1, labels.FromStrings("b", "1"))
	require.ErrorContains(t, w.Close(), `a series has label "a" twice`)
}

// TestLabelColumn_LargeFile writes pages behind the 64GiB that an index can have.
func TestLabelColumn_LargeFile(t *testing.T) {
	w, err := NewWriter(context.Background(), filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()

	const page = 1 << 36 / runsPageSize
	w.fP.pos = page * runsPageSize
	var c labelColumn
	for i := range uint32(2*runsPageSize/runSize + 1) {
		require.NoError(t, c.addRun(i, i, w.fP))
	}
	require.Equal(t, []uint32{page, page + 1}, c.pages)
}

// TestLabelColumn_WriteError writes a page to a file that is closed.
func TestLabelColumn_WriteError(t *testing.T) {
	f, err := NewFileWriter(filepath.Join(t.TempDir(), "runs"))
	require.NoError(t, err)
	require.NoError(t, f.f.Close())
	f.fbuf = bufio.NewWriterSize(f.f, 16) // So small that the page goes to the file at once.

	var c labelColumn
	for i := range uint32(runsPageSize / runSize) {
		require.NoError(t, c.addRun(i, i, f))
	}
	require.ErrorIs(t, c.addRun(0, 0, f), os.ErrClosed)
	require.Empty(t, c.pages)
}
