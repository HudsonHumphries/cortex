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
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
)

const (
	noValue      = math.MaxUint32 // The value of a run of series without the label.
	runSize      = 8
	runsPageSize = 1 << 12
)

// labelColumn has the values of one label name in all the series written so far. The series come sorted by labels, so
// neighbours often have the same value: the column has one entry for each run of them.
type labelColumn struct {
	name    string
	nameRef uint32

	// The value in the last series that had this label. It is a copy, because the caller's string may change.
	value    []byte
	valueRef uint32
	next     uint32 // The number of that series, plus one. 0 if no series had the label yet.
	twice    bool   // A series had this label twice, which runs cannot hold.

	// Runs, 8 bytes each: the value, and the first series that has it. Full pages go to the temporary file, so that there is
	// at most one page of them for each label name in memory.
	page  []byte
	pages []uint32 // The numbers of the pages in the file.
}

// add notes that series has the value valueRef, and that the series before it has another one or none.
func (c *labelColumn) add(series uint32, f *FileWriter) error {
	if series != c.next && c.next > 0 {
		if err := c.addRun(noValue, c.next, f); err != nil {
			return err
		}
	}
	return c.addRun(c.valueRef, series, f)
}

func (c *labelColumn) addRun(value, first uint32, f *FileWriter) error {
	if len(c.page) == runsPageSize {
		// Not f.Write: it refuses to go over the 64GiB that an index can have, but this file can be larger than the index.
		if _, err := f.fbuf.Write(c.page); err != nil {
			return fmt.Errorf("write label values to temporary file: %w", err)
		}
		c.pages = append(c.pages, uint32(f.pos/runsPageSize))
		f.pos += runsPageSize
		c.page = c.page[:0]
	}
	c.page = binary.LittleEndian.AppendUint64(c.page, uint64(value)<<32|uint64(first))
	return nil
}

// valueRun is a run of n series, from first on, with the same value.
type valueRun struct{ value, first, n uint32 }

// sortedRuns returns the runs of c by value, then by series. runs and buf are memory to reuse, and it returns both.
func (c *labelColumn) sortedRuns(f io.ReaderAt, runs, buf []valueRun) (_, _ []valueRun, _ error) {
	runs = slices.Grow(runs[:0], (len(c.pages)*runsPageSize+len(c.page))/runSize)
	open := false // The last run has no end yet.
	maxValue := uint32(0)
	read := func(page []byte) {
		for ; len(page) > 0; page = page[runSize:] {
			r := binary.LittleEndian.Uint64(page)
			value, first := uint32(r>>32), uint32(r)
			if open {
				runs[len(runs)-1].n = first - runs[len(runs)-1].first
			}
			if open = value != noValue; open {
				runs = append(runs, valueRun{value: value, first: first})
				maxValue = max(maxValue, value)
			}
		}
	}
	if len(c.pages) > 0 {
		page := make([]byte, runsPageSize)
		for _, n := range c.pages {
			if _, err := f.ReadAt(page, int64(n)*runsPageSize); err != nil {
				return nil, nil, fmt.Errorf("read label values from temporary file: %w", err)
			}
			read(page)
		}
	}
	read(c.page)
	if open {
		runs[len(runs)-1].n = c.next - runs[len(runs)-1].first
	}

	// A radix sort: 11 bits of the value at a time, the lowest first. It keeps the order of runs with the same value.
	buf = slices.Grow(buf[:0], len(runs))[:len(runs)]
	for shift := 0; maxValue>>shift > 0; shift += 11 {
		var pos [1 << 11]uint32
		for _, r := range runs {
			pos[r.value>>shift&(1<<11-1)]++
		}
		sum := uint32(0)
		for i, n := range pos {
			pos[i] = sum
			sum += n
		}
		for _, r := range runs {
			p := &pos[r.value>>shift&(1<<11-1)]
			buf[*p] = r
			*p++
		}
		runs, buf = buf, runs
	}
	return runs, buf, nil
}

// seriesLabel is a label of a series that is being added.
type seriesLabel struct {
	column   *labelColumn
	value    string // This and valueRef are only set if changed.
	valueRef uint32
	changed  bool // The value is not the one of the last series with this label.
}

// putLabels encodes the labels of the next series into buf2, and notes them in their columns. If one of them is not a symbol it
// fails before it notes any, so that the index stays right if the caller goes on with another series.
func (w *Writer) putLabels(lset labels.Labels) error {
	n := 0
	if err := lset.Validate(func(l labels.Label) error {
		if n == len(w.seriesLabels) {
			w.seriesLabels = append(w.seriesLabels, seriesLabel{})
		}
		// The label before in this place is of the last series, and most often has the same name.
		c := w.seriesLabels[n].column
		if c == nil || c.name != l.Name {
			var err error
			if c, err = w.column(l.Name); err != nil {
				return err
			}
		}
		sl := seriesLabel{column: c}
		if c.next == 0 || string(c.value) != l.Value {
			valueRef, ok := w.symbolCache[l.Value]
			if !ok {
				return fmt.Errorf("symbol entry for %q does not exist", l.Value)
			}
			sl.value, sl.valueRef, sl.changed = l.Value, valueRef, true
		}
		w.seriesLabels[n] = sl
		n++
		return nil
	}); err != nil {
		return err
	}
	w.seriesLabels = w.seriesLabels[:n]

	series := uint32(len(w.offsets))
	w.offsets = append(w.offsets, uint32(w.f.pos/seriesByteAlign))
	for _, sl := range w.seriesLabels {
		c := sl.column
		if c.next > series {
			c.twice = true
		}
		if sl.changed {
			c.value, c.valueRef = append(c.value[:0], sl.value...), sl.valueRef
		}
		if sl.changed || c.next != series {
			if err := c.add(series, w.fP); err != nil {
				return err
			}
		}
		c.next = series + 1
		w.buf2.PutUvarint32(c.nameRef)
		w.buf2.PutUvarint32(c.valueRef)
	}
	return nil
}

// column returns the column of a label name.
func (w *Writer) column(name string) (*labelColumn, error) {
	c, ok := w.columns[name]
	if !ok {
		nameRef, ok := w.symbolCache[name]
		if !ok {
			return nil, fmt.Errorf("symbol entry for %q does not exist", name)
		}
		c = &labelColumn{name: strings.Clone(name), nameRef: nameRef}
		w.columns[c.name] = c
	}
	return c, nil
}
