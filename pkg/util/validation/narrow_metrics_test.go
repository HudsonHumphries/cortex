package validation

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v2"
)

func TestNarrowMetrics_Config(t *testing.T) {
	// In 32-bit FNV-1a, "up" is 0x43430b20 and "http_requests_total" is 0x0fbcc9a5.
	const in = `
narrow_metrics:
  - from: 2026-12-30T12:00:00Z
    until: 2026-12-31T12:00:00Z
    tokens: 20
    metric_hashes: D7zJpUNDCyA=
  - from: 2026-12-31T18:00:00Z
    tokens: 40
    metric_hashes: ""
`
	want := []NarrowMetrics{
		{From: time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC), Until: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC), Tokens: 20, Metrics: NewMetricHashes("up", "http_requests_total")},
		{From: time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC), Tokens: 40, Metrics: MetricHashes{}},
	}
	var limits Limits
	require.NoError(t, yaml.UnmarshalStrict([]byte(in), &limits))
	require.Equal(t, want, limits.NarrowMetrics)
	require.True(t, limits.NarrowMetrics[0].Metrics.Has("up"))
	require.False(t, limits.NarrowMetrics[0].Metrics.Has("down"))

	asYAML, err := yaml.Marshal(limits.NarrowMetrics)
	require.NoError(t, err)
	var fromYAML []NarrowMetrics
	require.NoError(t, yaml.UnmarshalStrict(asYAML, &fromYAML))
	require.Equal(t, want, fromYAML)

	asJSON, err := json.Marshal(limits.NarrowMetrics)
	require.NoError(t, err)
	var fromJSON []NarrowMetrics
	require.NoError(t, json.Unmarshal(asJSON, &fromJSON))
	require.Equal(t, want, fromJSON)

	// A tenant without a list must not get the field: a version without it would refuse the file.
	asYAML, err = yaml.Marshal(Limits{})
	require.NoError(t, err)
	require.NotContains(t, string(asYAML), "narrow_metrics")
	asJSON, err = json.Marshal(Limits{})
	require.NoError(t, err)
	require.NotContains(t, string(asJSON), "narrow_metrics")

	for name, tc := range map[string]struct{ in, err string }{
		"no tokens":          {in: "{from: 2026-12-30T12:00:00Z}", err: errNarrowMetrics.Error()},
		"no from":            {in: "{tokens: 1}", err: errNarrowMetrics.Error()},
		"not base64":         {in: "{metric_hashes: '*'}", err: "metric_hashes"},
		"a part of a number": {in: "{metric_hashes: D7zJ}", err: "not a multiple of 4"},
	} {
		t.Run(name, func(t *testing.T) {
			var limits Limits
			require.ErrorContains(t, yaml.UnmarshalStrict(fmt.Appendf(nil, "narrow_metrics: [%s]", tc.in), &limits), tc.err)
		})
	}
}

func TestNarrowMetrics_Tokens(t *testing.T) {
	const lookback = 2 * time.Hour
	now := time.Now()
	set := NewMetricHashes("metric")
	entry := func(from, until time.Duration, tokens int) NarrowMetrics {
		n := NarrowMetrics{From: now.Add(from), Tokens: tokens, Metrics: set}
		if until != 0 {
			n.Until = now.Add(until)
		}
		return n
	}
	for name, tc := range map[string]struct {
		narrow              []NarrowMetrics
		wantWrite, wantRead int
	}{
		"no list":                              {},
		"not yet":                              {narrow: []NarrowMetrics{entry(time.Second, 0, 20)}},
		"starts now":                           {narrow: []NarrowMetrics{entry(0, 0, 20)}, wantWrite: 20},
		"a slow writer may have been late":     {narrow: []NarrowMetrics{entry(-lookback-NarrowMetricsMargin+time.Second, 0, 20)}, wantWrite: 20},
		"active for long enough":               {narrow: []NarrowMetrics{entry(-lookback-NarrowMetricsMargin, 0, 20)}, wantWrite: 20, wantRead: 20},
		"ends later":                           {narrow: []NarrowMetrics{entry(-24*time.Hour, NarrowMetricsMargin+time.Second, 20)}, wantWrite: 20, wantRead: 20},
		"a fast writer may be past the end":    {narrow: []NarrowMetrics{entry(-24*time.Hour, NarrowMetricsMargin, 20)}, wantWrite: 20},
		"ended":                                {narrow: []NarrowMetrics{entry(-24*time.Hour, -time.Second, 20)}},
		"moves to an entry behind it":          {narrow: []NarrowMetrics{entry(-24*time.Hour, -time.Hour, 20), entry(-time.Hour, 0, 80)}, wantWrite: 80},
		"moved to an entry behind it long ago": {narrow: []NarrowMetrics{entry(-24*time.Hour, -12*time.Hour, 20), entry(-12*time.Hour, 0, 80)}, wantWrite: 80, wantRead: 80},
		"two active entries, and the first is newer": {narrow: []NarrowMetrics{entry(-time.Hour, 0, 80), entry(-24*time.Hour, 0, 20)}, wantWrite: 80},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.wantWrite, NarrowTokensForWrite(tc.narrow, "metric", now))
			require.Equal(t, tc.wantRead, NarrowTokensForRead(tc.narrow, "metric", now, lookback))
			require.Zero(t, NarrowTokensForWrite(tc.narrow, "other", now))
			require.Zero(t, NarrowTokensForRead(tc.narrow, "other", now, lookback))
		})
	}
}

func TestNarrowMetrics_ShardSize(t *testing.T) {
	now := time.Now()
	limits := Limits{IngestionTenantShardSize: 10}
	require.Equal(t, 10, NewOverrides(limits, nil).IngestionTenantShardSize("user"))
	limits.NarrowMetrics = []NarrowMetrics{{From: now.Add(-time.Hour), Until: now.Add(time.Hour)}, {From: now.Add(2 * time.Hour)}}
	require.Zero(t, NewOverrides(limits, nil).IngestionTenantShardSize("user"))
	for after, want := range map[time.Duration]int{-2 * time.Hour: 10, 0: 0, time.Hour: 10, 2 * time.Hour: 0} {
		require.Equal(t, want, limits.IngestionShardSize(now.Add(after)), after)
	}
}
