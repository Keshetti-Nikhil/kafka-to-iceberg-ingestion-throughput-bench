package kafkaiceberg

import "testing"

func TestSimulateIsDeterministic(t *testing.T) {
	p := Params{NEvents: 100_000, Writers: 4, Batch: 1000}
	a := Simulate(p)
	b := Simulate(p)
	if a != b {
		t.Fatalf("non-deterministic: %+v != %+v", a, b)
	}
}

func TestFileCountMatchesCommits(t *testing.T) {
	// 100k events, 4 writers, batch 1000 => 25k each => 25 commits each => 100 files.
	r := Simulate(Params{NEvents: 100_000, Writers: 4, Batch: 1000})
	if r.Files != 100 {
		t.Fatalf("expected 100 files, got %d", r.Files)
	}
}

func TestPerEventCommitsCollapseThroughput(t *testing.T) {
	small := Simulate(Params{NEvents: 100_000, Writers: 4, Batch: 1})
	large := Simulate(Params{NEvents: 100_000, Writers: 4, Batch: 1000})
	if large.ThroughputEps < small.ThroughputEps*100 {
		t.Fatalf("batching should be >100x faster: small=%.0f large=%.0f",
			small.ThroughputEps, large.ThroughputEps)
	}
	if small.Files <= large.Files {
		t.Fatalf("per-event commits should produce far more files")
	}
}

func TestSingleWriterHasNoConflicts(t *testing.T) {
	r := Simulate(Params{NEvents: 200_000, Writers: 1, Batch: 5000})
	if r.Conflicts != 0 {
		t.Fatalf("a single writer cannot conflict, got %d", r.Conflicts)
	}
}

func TestConflictsRiseWithWriters(t *testing.T) {
	one := Simulate(Params{NEvents: 400_000, Writers: 1, Batch: 20000})
	many := Simulate(Params{NEvents: 400_000, Writers: 16, Batch: 20000})
	if !(many.ConflictRate > one.ConflictRate) {
		t.Fatalf("conflict rate should rise with writers: 1=%.3f 16=%.3f",
			one.ConflictRate, many.ConflictRate)
	}
}

func TestThroughputPlateausUnderCommitBottleneck(t *testing.T) {
	// once the serialized commit is the bottleneck, more writers do not raise throughput.
	w2 := Simulate(Params{NEvents: 400_000, Writers: 2, Batch: 20000})
	w16 := Simulate(Params{NEvents: 400_000, Writers: 16, Batch: 20000})
	if w16.ThroughputEps > w2.ThroughputEps*1.1 {
		t.Fatalf("throughput should plateau, not scale: w2=%.0f w16=%.0f",
			w2.ThroughputEps, w16.ThroughputEps)
	}
	// ...while latency gets much worse.
	if w16.P99Ms <= w2.P99Ms {
		t.Fatalf("p99 latency should worsen with more contending writers")
	}
}

func TestRunBenchShape(t *testing.T) {
	s := RunBench(200_000)
	if len(s.BatchSweep) != len(BatchSizes) {
		t.Fatalf("batch sweep length mismatch")
	}
	if len(s.WriterSweep) != len(WriterCounts) {
		t.Fatalf("writer sweep length mismatch")
	}
}
