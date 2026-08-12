// Package metrics provides bounded-cardinality, mergeable load-test metrics.
package metrics

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

const (
	DefaultMaxSeries          = 4096
	DefaultMaxTags            = 8
	DefaultMaxHistogramSeries = 32
	defaultShards             = 64
	lowestTrackable           = int64(1)
	highestTrackable          = int64(24 * time.Hour)
)

type Kind string

const (
	CounterKind   Kind = "counter"
	GaugeKind     Kind = "gauge"
	HistogramKind Kind = "histogram"
)

type Limits struct {
	MaxSeries          int `json:"max_series"`
	MaxTags            int `json:"max_tags"`
	MaxHistogramSeries int `json:"max_histogram_series"`
}

func (l Limits) WithDefaults() Limits {
	if l.MaxSeries <= 0 || l.MaxSeries > DefaultMaxSeries {
		l.MaxSeries = DefaultMaxSeries
	}
	if l.MaxTags <= 0 || l.MaxTags > DefaultMaxTags {
		l.MaxTags = DefaultMaxTags
	}
	if l.MaxHistogramSeries <= 0 || l.MaxHistogramSeries > DefaultMaxHistogramSeries {
		l.MaxHistogramSeries = DefaultMaxHistogramSeries
	}
	return l
}

type Tag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type Histogram struct {
	LowestTrackable  int64       `json:"lowest_trackable"`
	HighestTrackable int64       `json:"highest_trackable"`
	Significant      int         `json:"significant_figures"`
	Counts           []int64     `json:"counts"`
	Statistics       Percentiles `json:"statistics"`
}

type Gauge struct {
	Min      float64   `json:"min"`
	Max      float64   `json:"max"`
	Latest   float64   `json:"latest"`
	LatestAt time.Time `json:"latest_at"`
	Set      bool      `json:"set"`
}

type Series struct {
	Name      string     `json:"name"`
	Kind      Kind       `json:"kind"`
	Tags      []Tag      `json:"tags,omitempty"`
	Counter   float64    `json:"counter,omitempty"`
	Gauge     *Gauge     `json:"gauge,omitempty"`
	Histogram *Histogram `json:"histogram,omitempty"`
}

type Snapshot struct {
	Series   []Series `json:"series"`
	Overflow uint64   `json:"overflow"`
}

type mutableSeries struct {
	name      string
	kind      Kind
	tags      []Tag
	counter   float64
	gauge     Gauge
	histogram *hdr.Histogram
}

type shard struct {
	mu     sync.Mutex
	series map[string]*mutableSeries
}

// Store owns a set of sharded metric accumulators.
type Store struct {
	limits     Limits
	shards     []shard
	knownMu    sync.Mutex
	known      map[string]Kind
	histograms int
	next       atomic.Uint64
	overflow   atomic.Uint64
	now        func() time.Time
}

func NewStore(limits Limits) *Store {
	limits = limits.WithDefaults()
	s := &Store{limits: limits, known: make(map[string]Kind), now: time.Now}
	s.shards = make([]shard, defaultShards)
	for i := range s.shards {
		s.shards[i].series = make(map[string]*mutableSeries)
	}
	return s
}

// Recorder returns a recorder pinned to one shard. Reuse it for a VU.
func (s *Store) Recorder() *Recorder {
	return &Recorder{store: s, shard: int(s.next.Add(1)-1) % len(s.shards)}
}

type Recorder struct {
	store *Store
	shard int
	base  []Tag
}

// WithTags returns a recorder with validated tags pre-bound to every sample.
// It is useful for retaining a per-session or per-operation recorder in a VU.
func (r *Recorder) WithTags(tags ...Tag) (*Recorder, error) {
	combined := append(append([]Tag(nil), r.base...), tags...)
	_, normalized, err := canonical("bound", CounterKind, combined, r.store.limits.MaxTags)
	if err != nil {
		return nil, err
	}
	return &Recorder{store: r.store, shard: r.shard, base: normalized}, nil
}

func (r *Recorder) Counter(name string, delta float64, tags ...Tag) bool {
	return r.record(name, CounterKind, tags, func(series *mutableSeries) { series.counter += delta })
}

func (r *Recorder) Gauge(name string, value float64, tags ...Tag) bool {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		r.store.overflow.Add(1)
		return false
	}
	return r.record(name, GaugeKind, tags, func(series *mutableSeries) {
		now := r.store.now()
		if !series.gauge.Set {
			series.gauge = Gauge{Min: value, Max: value, Latest: value, LatestAt: now, Set: true}
			return
		}
		series.gauge.Min = min(series.gauge.Min, value)
		series.gauge.Max = max(series.gauge.Max, value)
		series.gauge.Latest = value
		series.gauge.LatestAt = now
	})
}

// Histogram records a positive scalar. Durations should be supplied as nanoseconds.
func (r *Recorder) Histogram(name string, value int64, tags ...Tag) bool {
	if value < lowestTrackable {
		value = lowestTrackable
	}
	if value > highestTrackable {
		value = highestTrackable
	}
	return r.record(name, HistogramKind, tags, func(series *mutableSeries) {
		_ = series.histogram.RecordValue(value)
	})
}

func (r *Recorder) record(name string, kind Kind, tags []Tag, update func(*mutableSeries)) bool {
	if len(r.base) > 0 {
		tags = append(append([]Tag(nil), r.base...), tags...)
	}
	key, normalized, err := canonical(name, kind, tags, r.store.limits.MaxTags)
	if err != nil || !r.store.ensureKnown(key, kind) {
		r.store.overflow.Add(1)
		return false
	}
	sh := &r.store.shards[r.shard]
	sh.mu.Lock()
	series := sh.series[key]
	if series == nil {
		series = &mutableSeries{name: name, kind: kind, tags: normalized}
		if kind == HistogramKind {
			series.histogram = hdr.New(lowestTrackable, highestTrackable, 2)
		}
		sh.series[key] = series
	}
	update(series)
	sh.mu.Unlock()
	return true
}

func (s *Store) ensureKnown(key string, kind Kind) bool {
	s.knownMu.Lock()
	defer s.knownMu.Unlock()
	if _, ok := s.known[key]; ok {
		return true
	}
	if len(s.known) >= s.limits.MaxSeries {
		return false
	}
	if kind == HistogramKind && s.histograms >= s.limits.MaxHistogramSeries {
		return false
	}
	s.known[key] = kind
	if kind == HistogramKind {
		s.histograms++
	}
	return true
}

func canonical(name string, kind Kind, tags []Tag, maxTags int) (string, []Tag, error) {
	if !validIdentifier(name, 128) {
		return "", nil, errors.New("metrics: invalid name")
	}
	if len(tags) > maxTags {
		return "", nil, fmt.Errorf("metrics: at most %d tags are allowed", maxTags)
	}
	normalized := append([]Tag(nil), tags...)
	sort.Slice(normalized, func(i, j int) bool { return normalized[i].Key < normalized[j].Key })
	var b strings.Builder
	b.WriteString(string(kind))
	b.WriteByte(0)
	b.WriteString(name)
	for i, tag := range normalized {
		if !validIdentifier(tag.Key, 128) || len(tag.Value) > 256 || strings.IndexByte(tag.Value, 0) >= 0 || (i > 0 && normalized[i-1].Key == tag.Key) {
			return "", nil, errors.New("metrics: invalid or duplicate tag")
		}
		b.WriteByte(0)
		b.WriteString(tag.Key)
		b.WriteByte('=')
		b.WriteString(tag.Value)
	}
	return b.String(), normalized, nil
}

func validIdentifier(value string, maximum int) bool {
	if value == "" || len(value) > maximum || strings.TrimSpace(value) != value {
		return false
	}
	for _, character := range value {
		if (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') || (character >= '0' && character <= '9') {
			continue
		}
		switch character {
		case '_', '-', '.', '/', ':':
			continue
		default:
			return false
		}
	}
	return true
}

func histogramData(h *hdr.Histogram) *Histogram {
	snapshot := h.Export()
	result := &Histogram{
		LowestTrackable:  snapshot.LowestTrackableValue,
		HighestTrackable: snapshot.HighestTrackableValue,
		Significant:      int(snapshot.SignificantFigures),
		Counts:           append([]int64(nil), snapshot.Counts...),
	}
	result.Statistics = result.Percentiles()
	return result
}

func importHistogram(h *Histogram) *hdr.Histogram {
	return hdr.Import(&hdr.Snapshot{
		LowestTrackableValue:  h.LowestTrackable,
		HighestTrackableValue: h.HighestTrackable,
		SignificantFigures:    int64(h.Significant),
		Counts:                append([]int64(nil), h.Counts...),
	})
}

// Snapshot returns a stable merged copy of the store.
func (s *Store) Snapshot() Snapshot {
	return s.collect(false)
}

// Drain atomically removes and returns all samples currently accumulated. The
// series cardinality registry remains intact, so a run cannot evade its limit
// by draining frequently.
func (s *Store) Drain() Snapshot {
	return s.collect(true)
}

func (s *Store) collect(reset bool) Snapshot {
	var overflow uint64
	if reset {
		overflow = s.overflow.Swap(0)
	} else {
		overflow = s.overflow.Load()
	}
	result := Snapshot{Overflow: overflow}
	merged := make(map[string]*mutableSeries)
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for key, source := range sh.series {
			dest := merged[key]
			if dest == nil {
				dest = &mutableSeries{name: source.name, kind: source.kind, tags: append([]Tag(nil), source.tags...), gauge: source.gauge, counter: source.counter}
				if source.histogram != nil {
					dest.histogram = hdr.Import(source.histogram.Export())
				}
				merged[key] = dest
				continue
			}
			dest.counter += source.counter
			mergeGauge(&dest.gauge, source.gauge)
			if source.histogram != nil {
				dest.histogram.Merge(source.histogram)
			}
		}
		if reset {
			sh.series = make(map[string]*mutableSeries)
		}
		sh.mu.Unlock()
	}
	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		m := merged[key]
		series := Series{Name: m.name, Kind: m.kind, Tags: m.tags, Counter: m.counter}
		if m.kind == GaugeKind {
			g := m.gauge
			series.Gauge = &g
		}
		if m.kind == HistogramKind {
			series.Histogram = histogramData(m.histogram)
		}
		result.Series = append(result.Series, series)
	}
	return result
}

func mergeGauge(dst *Gauge, src Gauge) {
	if !src.Set {
		return
	}
	if !dst.Set {
		*dst = src
		return
	}
	dst.Min = min(dst.Min, src.Min)
	dst.Max = max(dst.Max, src.Max)
	if src.LatestAt.After(dst.LatestAt) {
		dst.Latest = src.Latest
		dst.LatestAt = src.LatestAt
	}
}

// Merge combines source into destination by metric identity.
func Merge(destination *Snapshot, source Snapshot) error {
	combined := make(map[string]Series, len(destination.Series)+len(source.Series))
	for _, series := range destination.Series {
		key, _, err := canonical(series.Name, series.Kind, series.Tags, DefaultMaxTags)
		if err != nil {
			return err
		}
		combined[key] = series
	}
	for _, sourceSeries := range source.Series {
		key, _, err := canonical(sourceSeries.Name, sourceSeries.Kind, sourceSeries.Tags, DefaultMaxTags)
		if err != nil {
			return err
		}
		dest, ok := combined[key]
		if !ok {
			combined[key] = sourceSeries
			continue
		}
		if dest.Kind != sourceSeries.Kind {
			return fmt.Errorf("metrics: conflicting kinds for %s", dest.Name)
		}
		switch dest.Kind {
		case CounterKind:
			dest.Counter += sourceSeries.Counter
		case GaugeKind:
			if dest.Gauge == nil || sourceSeries.Gauge == nil {
				return fmt.Errorf("metrics: malformed gauge %s", dest.Name)
			}
			mergeGauge(dest.Gauge, *sourceSeries.Gauge)
		case HistogramKind:
			if dest.Histogram == nil || sourceSeries.Histogram == nil {
				return fmt.Errorf("metrics: malformed histogram %s", dest.Name)
			}
			h := importHistogram(dest.Histogram)
			if dropped := h.Merge(importHistogram(sourceSeries.Histogram)); dropped != 0 {
				return fmt.Errorf("metrics: histogram %s has incompatible ranges", dest.Name)
			}
			dest.Histogram = histogramData(h)
		default:
			return fmt.Errorf("metrics: unknown kind %q", dest.Kind)
		}
		combined[key] = dest
	}
	keys := make([]string, 0, len(combined))
	for key := range combined {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	destination.Series = destination.Series[:0]
	for _, key := range keys {
		destination.Series = append(destination.Series, combined[key])
	}
	destination.Overflow += source.Overflow
	return nil
}

type Percentiles struct {
	Count uint64  `json:"count"`
	Min   int64   `json:"min"`
	Mean  float64 `json:"mean"`
	P50   int64   `json:"p50"`
	P90   int64   `json:"p90"`
	P95   int64   `json:"p95"`
	P99   int64   `json:"p99"`
	P999  int64   `json:"p999"`
	Max   int64   `json:"max"`
}

func (h *Histogram) Percentiles() Percentiles {
	if h == nil {
		return Percentiles{}
	}
	value := importHistogram(h)
	return Percentiles{Count: uint64(value.TotalCount()), Min: value.Min(), Mean: value.Mean(), P50: value.ValueAtQuantile(50), P90: value.ValueAtQuantile(90), P95: value.ValueAtQuantile(95), P99: value.ValueAtQuantile(99), P999: value.ValueAtQuantile(99.9), Max: value.Max()}
}
