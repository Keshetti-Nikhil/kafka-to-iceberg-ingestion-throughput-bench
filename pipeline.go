// Package kafkaiceberg is a deterministic discrete-event simulation of a Kafka->Iceberg
// ingestion pipeline. Writer goroutines consume events, batch them into data files, and
// commit each file to a table catalog. The catalog serializes commits (Iceberg's
// optimistic-concurrency model): only one commit lands at a time, and a commit that has
// to wait for the catalog is a conflict that pays a retry cost. The simulation advances a
// virtual clock so results are exactly reproducible, independent of the host machine.
package kafkaiceberg

import (
	"container/heap"
	"sort"
)

// Params configures one simulated ingestion run.
type Params struct {
	NEvents      int     // total events to ingest
	Writers      int     // parallel writer goroutines
	Batch        int     // events per data file / commit
	EventCostNs  float64 // per-event consume+serialize cost
	CommitCostNs float64 // per-commit catalog cost (serialized)
	RetryCostNs  float64 // extra cost when a commit conflicts and must retry
}

// DefaultCosts returns realistic per-operation costs: a microsecond-ish per event, an
// 8ms catalog commit, and an equal retry penalty on conflict.
func DefaultCosts(p Params) Params {
	if p.EventCostNs == 0 {
		p.EventCostNs = 500
	}
	if p.CommitCostNs == 0 {
		p.CommitCostNs = 8_000_000
	}
	if p.RetryCostNs == 0 {
		p.RetryCostNs = 8_000_000
	}
	return p
}

// Result is the outcome of one run.
type Result struct {
	Writers       int     `json:"writers"`
	Batch         int     `json:"batch"`
	ThroughputEps float64 `json:"throughput_eps"` // events per second (virtual)
	Files         int     `json:"files"`          // data files == commits
	Conflicts     int     `json:"conflicts"`
	ConflictRate  float64 `json:"conflict_rate"`
	P50Ms         float64 `json:"p50_commit_ms"`
	P99Ms         float64 `json:"p99_commit_ms"`
	MakespanMs    float64 `json:"makespan_ms"`
}

type writer struct {
	clock float64 // virtual time this writer is free to act
	ready float64 // virtual time it next requests a commit
	left  int     // events still to process
}

type writerHeap []*writer

func (h writerHeap) Len() int           { return len(h) }
func (h writerHeap) Less(i, j int) bool { return h[i].ready < h[j].ready }
func (h writerHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *writerHeap) Push(x any)        { *h = append(*h, x.(*writer)) }
func (h *writerHeap) Pop() any {
	old := *h
	n := len(old)
	w := old[n-1]
	*h = old[:n-1]
	return w
}

// Simulate runs the discrete-event simulation and returns the aggregate result.
func Simulate(p Params) Result {
	p = DefaultCosts(p)
	if p.Writers < 1 {
		p.Writers = 1
	}
	if p.Batch < 1 {
		p.Batch = 1
	}

	h := &writerHeap{}
	base := p.NEvents / p.Writers
	rem := p.NEvents % p.Writers
	for i := 0; i < p.Writers; i++ {
		left := base
		if i < rem {
			left++
		}
		if left == 0 {
			continue
		}
		chunk := min(p.Batch, left)
		heap.Push(h, &writer{clock: 0, ready: float64(chunk) * p.EventCostNs, left: left})
	}

	catalogFree := 0.0
	var files, conflicts int
	var makespan float64
	latencies := make([]float64, 0, p.NEvents/p.Batch+p.Writers)

	for h.Len() > 0 {
		w := heap.Pop(h).(*writer)
		chunk := min(p.Batch, w.left)
		requestT := w.ready
		start := max(requestT, catalogFree)
		conflict := catalogFree > requestT // catalog busy => optimistic-concurrency conflict
		dur := p.CommitCostNs
		if conflict {
			dur += p.RetryCostNs
			conflicts++
		}
		end := start + dur
		catalogFree = end
		files++
		latencies = append(latencies, (start-requestT)+dur) // commit wait + duration

		w.left -= chunk
		w.clock = end
		if w.left > 0 {
			next := min(p.Batch, w.left)
			w.ready = end + float64(next)*p.EventCostNs
			heap.Push(h, w)
		} else if end > makespan {
			makespan = end
		}
	}

	sort.Float64s(latencies)
	makespanMs := makespan / 1e6
	return Result{
		Writers:       p.Writers,
		Batch:         p.Batch,
		ThroughputEps: float64(p.NEvents) / (makespan / 1e9),
		Files:         files,
		Conflicts:     conflicts,
		ConflictRate:  float64(conflicts) / float64(maxInt(files, 1)),
		P50Ms:         pct(latencies, 0.50) / 1e6,
		P99Ms:         pct(latencies, 0.99) / 1e6,
		MakespanMs:    makespanMs,
	}
}

func pct(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(q * float64(len(sorted)-1))
	return sorted[i]
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
