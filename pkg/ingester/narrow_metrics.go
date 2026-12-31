package ingester

import (
	"slices"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

// seriesToken returns the token that distributors route a series with now.
func (u *userTSDB) seriesToken(metric labels.Labels) uint32 {
	allLabels := client.ShardByAllLabels(u.userID, metric)
	narrow := u.limits.NarrowMetrics(u.userID)
	if len(narrow) == 0 {
		return allLabels
	}
	metricName := metric.Get(labels.MetricName)
	return client.SeriesToken(u.userID, metricName, allLabels, validation.NarrowTokensForWrite(narrow, metricName, time.Now()))
}

// removeOwnedSeries undoes ownedSeries.add(seriesToken(metric)). The metric may have become narrow,
// or stopped being narrow, since then, so it looks for the token that the series was added with. A
// series that stays behind would count towards the tenant's limit until the ingester restarts.
func (u *userTSDB) removeOwnedSeries(metric labels.Labels) {
	metricName := metric.Get(labels.MetricName)
	// The oldest entry is the last, and the head deletes the oldest series first.
	for _, narrow := range slices.Backward(u.limits.NarrowMetrics(u.userID)) {
		if !narrow.Metrics.Has(metricName) {
			continue
		}
		// allLabels first: hardly any two series share it, while many share a narrow token.
		allLabels := client.ShardByAllLabels(u.userID, metric)
		if u.ownedSeries.removeIfTracked(allLabels) || u.ownedSeries.removeIfTracked(client.SeriesToken(u.userID, metricName, allLabels, narrow.Tokens)) {
			return
		}
	}
	u.ownedSeries.remove(u.seriesToken(metric))
}

// withinNarrowMetricLimit reports whether a metric can have another series because it is on the list.
// Few ingesters have all series of a narrow metric, so each of them can have as many as the global
// limit allows, and not only its part of an even split over all ingesters. That holds as long as the
// metric is on the list, also after it stopped being narrow, because its series are still here.
func (u *userTSDB) withinNarrowMetricLimit(metricName string) bool {
	if !slices.ContainsFunc(u.limits.NarrowMetrics(u.userID), func(n validation.NarrowMetrics) bool { return n.Metrics.Has(metricName) }) {
		return false
	}
	limit := minNonZero(u.limits.MaxLocalSeriesPerMetric(u.userID), u.limits.MaxGlobalSeriesPerMetric(u.userID))
	return u.seriesInMetric.getSeriesCountForMetric(metricName) < limit
}
