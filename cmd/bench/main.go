// Command bench runs the Kafka->Iceberg ingestion simulation and writes results/summary.json.
// Usage: bench [n_events] [out_dir]
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	kafkaiceberg "kafkaiceberg"
)

func main() {
	nEvents := 4_000_000
	outDir := "results"
	if len(os.Args) > 1 {
		if v, err := strconv.Atoi(os.Args[1]); err == nil {
			nEvents = v
		}
	}
	if len(os.Args) > 2 {
		outDir = os.Args[2]
	}

	s := kafkaiceberg.RunBench(nEvents)

	fmt.Printf("Batch sweep (writers=%d):\n", s.BatchWriters)
	fmt.Printf("%-10s %14s %12s %10s %10s\n", "batch", "throughput/s", "files", "p99_ms", "conflicts")
	for _, r := range s.BatchSweep {
		fmt.Printf("%-10d %14.0f %12d %10.1f %10d\n", r.Batch, r.ThroughputEps, r.Files, r.P99Ms, r.Conflicts)
	}
	fmt.Printf("\nWriter sweep (batch=%d):\n", s.WriterBatch)
	fmt.Printf("%-10s %14s %12s %10s %12s\n", "writers", "throughput/s", "conflicts", "p99_ms", "conflict_%")
	for _, r := range s.WriterSweep {
		fmt.Printf("%-10d %14.0f %12d %10.1f %12.1f\n", r.Writers, r.ThroughputEps, r.Conflicts, r.P99Ms, r.ConflictRate*100)
	}

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		panic(err)
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	if err := os.WriteFile(filepath.Join(outDir, "summary.json"), b, 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("\nwrote %s/summary.json\n", outDir)
}
