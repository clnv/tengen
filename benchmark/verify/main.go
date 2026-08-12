package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/clnv/tengen"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: verify SUMMARY.json")
		os.Exit(2)
	}
	file, err := os.Open(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer file.Close()
	var summary tengen.Summary
	if err := json.NewDecoder(file).Decode(&summary); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ratio := 0.0
	if summary.OfferedRate > 0 {
		ratio = summary.CompletedRate / summary.OfferedRate
	}
	failed := counter(summary, "tengen_failed_total")
	dropped := counter(summary, "tengen_dropped_total")
	fmt.Printf("planned_duration=%s measured_duration=%s offered_rate=%.2f completed_rate=%.2f ratio=%.6f failed=%.0f dropped=%.0f degraded=%v\n", summary.PlannedDuration, summary.MeasuredDuration, summary.OfferedRate, summary.CompletedRate, ratio, failed, dropped, summary.Degraded)
	if summary.State != tengen.StateCompleted || summary.Degraded || summary.MeasuredDuration <= 0 || failed != 0 || ratio < 0.99 {
		os.Exit(1)
	}
}

func counter(summary tengen.Summary, name string) float64 {
	var total float64
	for _, series := range summary.Totals.Series {
		if series.Name == name {
			total += series.Counter
		}
	}
	return total
}
