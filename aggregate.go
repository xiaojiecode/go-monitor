package monitor

import (
	"encoding/json"
	"fmt"
	"time"
)

var histogramBounds = [...]float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000}

type metricAggregate struct {
	session, dimension, metric, unit, grain string
	bucket                                  time.Time
	sequence                                uint64
	count                                   int64
	sum, min, max, last                     float64
	dirty                                   bool
}

type callAggregate struct {
	callRawRow
	grain                                 string
	bucket                                time.Time
	sequence                              uint64
	count, errorCount                     int64
	durationSum, durationMin, durationMax float64
	requestBytes, responseBytes           int64
	histogram                             [len(histogramBounds) + 1]int64
	dirty                                 bool
}

type aggregator struct {
	metrics map[string]*metricAggregate
	calls   map[string]*callAggregate
}

func newAggregator() *aggregator {
	return &aggregator{metrics: make(map[string]*metricAggregate), calls: make(map[string]*callAggregate)}
}

func (a *aggregator) addMetric(session, dimension, metric, unit string, value float64, at time.Time) {
	for _, grain := range []string{"minute", "hour"} {
		bucket := truncateBucket(at, grain)
		key := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%d", session, dimension, metric, grain, bucket.Unix())
		agg := a.metrics[key]
		if agg == nil {
			agg = &metricAggregate{session: session, dimension: dimension, metric: metric, unit: unit, grain: grain, bucket: bucket, min: value, max: value}
			a.metrics[key] = agg
		}
		agg.count++
		agg.sum += value
		agg.last = value
		agg.dirty = true
		if value < agg.min {
			agg.min = value
		}
		if value > agg.max {
			agg.max = value
		}
	}
}

func (a *aggregator) addCall(row callRawRow) {
	for _, grain := range []string{"minute", "hour"} {
		bucket := truncateBucket(row.CalledAt, grain)
		key := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%s\x00%s\x00%d", row.SessionID, row.Direction, row.Protocol, row.Route, row.Method, row.StatusCode, row.GRPCCode, grain, bucket.Unix())
		agg := a.calls[key]
		if agg == nil {
			agg = &callAggregate{callRawRow: row, grain: grain, bucket: bucket, durationMin: row.DurationMs, durationMax: row.DurationMs}
			a.calls[key] = agg
		}
		agg.count++
		agg.dirty = true
		if row.StatusCode >= 500 || (row.GRPCCode != "" && row.GRPCCode != "OK") {
			agg.errorCount++
		}
		agg.durationSum += row.DurationMs
		if row.DurationMs < agg.durationMin {
			agg.durationMin = row.DurationMs
		}
		if row.DurationMs > agg.durationMax {
			agg.durationMax = row.DurationMs
		}
		agg.requestBytes += row.RequestBytes
		agg.responseBytes += row.ResponseBytes
		agg.histogram[histogramBucket(row.DurationMs)]++
	}
}

func (a *aggregator) snapshots(now time.Time) ([]metricRollupRow, []callRollupRow) {
	metrics := make([]metricRollupRow, 0, len(a.metrics))
	for _, agg := range a.metrics {
		if !agg.dirty {
			continue
		}
		agg.sequence++
		metrics = append(metrics, metricRollupRow{SessionID: agg.session, Dimension: agg.dimension, Metric: agg.metric, Unit: agg.unit, Grain: agg.grain, BucketStart: agg.bucket, Sequence: agg.sequence, SampleCount: agg.count, Sum: agg.sum, Min: agg.min, Max: agg.max, Last: agg.last, CreatedAt: now})
	}
	calls := make([]callRollupRow, 0, len(a.calls))
	for _, agg := range a.calls {
		if !agg.dirty {
			continue
		}
		agg.sequence++
		histogram, _ := json.Marshal(agg.histogram)
		calls = append(calls, callRollupRow{SessionID: agg.SessionID, Direction: agg.Direction, Protocol: agg.Protocol, Route: agg.Route, Method: agg.Method, StatusCode: agg.StatusCode, GRPCCode: agg.GRPCCode, Grain: agg.grain, BucketStart: agg.bucket, Sequence: agg.sequence, Count: agg.count, ErrorCount: agg.errorCount, DurationSum: agg.durationSum, DurationMin: agg.durationMin, DurationMax: agg.durationMax, RequestBytes: agg.requestBytes, ResponseBytes: agg.responseBytes, Histogram: string(histogram), CreatedAt: now})
	}
	return metrics, calls
}

// markPersisted 仅在快照事务成功后清除脏标记；失败时保留以便下一次 flush 重试。
func (a *aggregator) markPersisted() {
	for _, agg := range a.metrics {
		agg.dirty = false
	}
	for _, agg := range a.calls {
		agg.dirty = false
	}
}

func (a *aggregator) discardClosed(now time.Time) {
	for key, agg := range a.metrics {
		if bucketClosed(agg.bucket, agg.grain, now) {
			delete(a.metrics, key)
		}
	}
	for key, agg := range a.calls {
		if bucketClosed(agg.bucket, agg.grain, now) {
			delete(a.calls, key)
		}
	}
}

func truncateBucket(at time.Time, grain string) time.Time {
	if grain == "hour" {
		return at.Truncate(time.Hour)
	}
	return at.Truncate(time.Minute)
}
func bucketClosed(bucket time.Time, grain string, now time.Time) bool {
	if grain == "hour" {
		return now.After(bucket.Add(time.Hour + time.Minute))
	}
	return now.After(bucket.Add(2 * time.Minute))
}
func histogramBucket(value float64) int {
	for i, bound := range histogramBounds {
		if value <= bound {
			return i
		}
	}
	return len(histogramBounds)
}
