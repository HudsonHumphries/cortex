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

package tsdb

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// TestReloadBlocksWithOpenBlocks changes the block directories of a DB with two open blocks, and checks which blocks the
// next reload keeps, opens and drops.
func TestReloadBlocksWithOpenBlocks(t *testing.T) {
	newBlock := func(t *testing.T, dir string, mint int64) string {
		s := storage.NewListSeries(labels.FromStrings("a", "b"), []chunks.Sample{sample{t: mint, f: 1}})
		bDir, err := CreateBlock([]storage.Series{s}, dir, 0, promslog.NewNopLogger())
		require.NoError(t, err)
		return bDir
	}
	rename := func(t *testing.T, from, to string) { require.NoError(t, os.Rename(from, to)) }

	for name, tc := range map[string]struct {
		// prepare and change get the directories of two blocks with min time 1 and 2, before and after the DB opens them.
		prepare, change func(t *testing.T, dir, first, second string)
		// want has the min times of the blocks after a reload, and opened how many of them were not open before.
		want   []int64
		opened int
	}{
		"directory of an open block is gone": {
			change: func(t *testing.T, _, first, _ string) { require.NoError(t, os.RemoveAll(first)) },
			want:   []int64{2},
		},
		"meta.json of an open block is gone": {
			change: func(t *testing.T, _, first, _ string) {
				require.NoError(t, os.Remove(filepath.Join(first, metaFilename)))
			},
			want: []int64{1, 2},
		},
		"meta.json of an open block is damaged": {
			change: func(t *testing.T, _, first, _ string) {
				require.NoError(t, os.WriteFile(filepath.Join(first, metaFilename), []byte("{"), 0o666))
			},
			want: []int64{1, 2},
		},
		"new block": {
			change: func(t *testing.T, dir, _, _ string) { newBlock(t, dir, 3) },
			want:   []int64{1, 2, 3},
			opened: 1,
		},
		"new block without meta.json": {
			change: func(t *testing.T, dir, _, _ string) {
				require.NoError(t, os.Remove(filepath.Join(newBlock(t, dir, 3), metaFilename)))
			},
			want: []int64{1, 2},
		},
		"new block in a directory that is not named like a block": {
			change: func(t *testing.T, dir, _, _ string) { rename(t, newBlock(t, dir, 3), filepath.Join(dir, "backup")) },
			want:   []int64{1, 2},
		},
		"new block in a directory with another ID": {
			change: func(t *testing.T, dir, _, _ string) {
				rename(t, newBlock(t, dir, 3), filepath.Join(dir, ulid.MustNew(1, nil).String()))
			},
			want:   []int64{1, 2, 3},
			opened: 1,
		},
		"new block in its directory, which another block was opened from": {
			prepare: func(t *testing.T, dir, first, second string) {
				rename(t, second, filepath.Join(dir, "backup"))
				rename(t, first, second)
			},
			change: func(t *testing.T, dir, first, second string) {
				rename(t, second, first)
				rename(t, filepath.Join(dir, "backup"), second)
			},
			want:   []int64{1, 2},
			opened: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			first, second := newBlock(t, dir, 1), newBlock(t, dir, 2)
			if tc.prepare != nil {
				tc.prepare(t, dir, first, second)
			}
			db, err := Open(dir, promslog.NewNopLogger(), nil, nil, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			db.DisableCompactions()
			before := db.Blocks()

			tc.change(t, dir, first, second)
			require.NoError(t, db.reloadBlocks())

			after := db.Blocks()
			var mints []int64
			opened := 0
			for _, b := range after {
				mints = append(mints, b.MinTime())
				if !slices.Contains(before, b) {
					opened++
				}
			}
			require.Equal(t, tc.want, mints)
			require.Equal(t, tc.opened, opened)

			// All of them are open now, so the next reload changes nothing.
			require.NoError(t, db.reloadBlocks())
			require.Equal(t, after, db.Blocks())
		})
	}
}
