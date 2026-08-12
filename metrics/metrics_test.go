package metrics

import "testing"

func TestSnapshotMergesShardsAndHistograms(t *testing.T) {
	store := NewStore(Limits{MaxSeries: 10})
	a, b := store.Recorder(), store.Recorder()
	a.Counter("requests", 2, Tag{Key: "status", Value: "ok"})
	b.Counter("requests", 3, Tag{Key: "status", Value: "ok"})
	a.Histogram("latency", 10)
	b.Histogram("latency", 20)
	snapshot := store.Snapshot()
	if len(snapshot.Series) != 2 {
		t.Fatalf("got %d series", len(snapshot.Series))
	}
	for _, series := range snapshot.Series {
		if series.Name == "requests" && series.Counter != 5 {
			t.Fatalf("counter = %v", series.Counter)
		}
		if series.Name == "latency" && series.Histogram.Percentiles().Count != 2 {
			t.Fatalf("histogram count = %d", series.Histogram.Percentiles().Count)
		}
	}
}

func TestCardinalityLimit(t *testing.T) {
	store := NewStore(Limits{MaxSeries: 1})
	recorder := store.Recorder()
	if !recorder.Counter("one", 1) {
		t.Fatal("first series rejected")
	}
	if recorder.Counter("two", 1) {
		t.Fatal("second series accepted")
	}
	if store.Snapshot().Overflow != 1 {
		t.Fatal("overflow not counted")
	}
}

func TestPreboundTagsAndHistogramLimit(t *testing.T) {
	store := NewStore(Limits{MaxSeries: 10, MaxHistogramSeries: 1})
	recorder, err := store.Recorder().WithTags(Tag{Key: "operation", Value: "checkout"})
	if err != nil {
		t.Fatal(err)
	}
	if !recorder.Counter("requests", 1, Tag{Key: "status", Value: "ok"}) {
		t.Fatal("pre-bound counter rejected")
	}
	if !recorder.Histogram("latency", 10) || recorder.Histogram("size", 10) {
		t.Fatal("histogram series limit was not enforced")
	}
	if got := store.Snapshot().Overflow; got != 1 {
		t.Fatalf("overflow = %d", got)
	}
}

func FuzzMetricIdentity(f *testing.F) {
	f.Add("requests", "status", "ok")
	f.Add("bad name", "tag", "value")
	f.Fuzz(func(t *testing.T, name, key, value string) {
		store := NewStore(Limits{MaxSeries: 2})
		store.Recorder().Counter(name, 1, Tag{Key: key, Value: value})
		_ = store.Snapshot()
	})
}
