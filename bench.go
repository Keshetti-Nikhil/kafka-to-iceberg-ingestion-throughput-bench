package kafkaiceberg

// Summary holds both sweeps: throughput vs batch size (fixed writers) and throughput vs
// writer count (fixed batch), the two axes that govern ingestion into a commit-serialized
// table.
type Summary struct {
	NEvents      int      `json:"n_events"`
	BatchWriters int      `json:"batch_sweep_writers"`
	WriterBatch  int      `json:"writer_sweep_batch"`
	BatchSweep   []Result `json:"batch_sweep"`
	WriterSweep  []Result `json:"writer_sweep"`
}

// BatchSizes and WriterCounts are the swept values.
var (
	BatchSizes   = []int{1, 10, 100, 1000, 10000, 100000}
	WriterCounts = []int{1, 2, 4, 8, 16, 32}
)

// RunBench executes both sweeps for nEvents and returns the summary.
func RunBench(nEvents int) Summary {
	const batchSweepWriters = 4
	const writerSweepBatch = 20000

	batch := make([]Result, 0, len(BatchSizes))
	for _, b := range BatchSizes {
		batch = append(batch, Simulate(Params{NEvents: nEvents, Writers: batchSweepWriters, Batch: b}))
	}
	writer := make([]Result, 0, len(WriterCounts))
	for _, w := range WriterCounts {
		writer = append(writer, Simulate(Params{NEvents: nEvents, Writers: w, Batch: writerSweepBatch}))
	}
	return Summary{
		NEvents:      nEvents,
		BatchWriters: batchSweepWriters,
		WriterBatch:  writerSweepBatch,
		BatchSweep:   batch,
		WriterSweep:  writer,
	}
}
