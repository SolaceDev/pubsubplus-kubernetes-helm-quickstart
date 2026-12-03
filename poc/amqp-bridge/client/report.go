package main

import (
	"fmt"
	"io"
	"strings"
)

// Row is one line of the comparison table.
type Row struct {
	ID             string
	Rabbit, Bridge Outcome
	Verdict        string
}

func cell(o Outcome) string {
	if o.OK {
		return "ok " + o.Detail
	}
	return "FAIL " + o.Detail
}

// PrintTable writes an aligned "scenario | rabbitmq | bridge | verdict" table.
func PrintTable(w io.Writer, rows []Row) {
	header := []string{"scenario", "rabbitmq", "bridge", "verdict"}
	widths := make([]int, len(header))
	for i, h := range header {
		widths[i] = len(h)
	}
	cells := make([][]string, len(rows))
	for i, r := range rows {
		cells[i] = []string{r.ID, cell(r.Rabbit), cell(r.Bridge), r.Verdict}
		for j, c := range cells[i] {
			widths[j] = max(widths[j], len(c))
		}
	}
	line := func(cols []string) {
		parts := make([]string, len(cols))
		for i, c := range cols {
			parts[i] = fmt.Sprintf("%-*s", widths[i], c)
		}
		fmt.Fprintln(w, strings.TrimRight(strings.Join(parts, " | "), " "))
	}
	line(header)
	seps := make([]string, len(widths))
	for i, n := range widths {
		seps[i] = strings.Repeat("-", n)
	}
	fmt.Fprintln(w, strings.Join(seps, "-+-"))
	for _, c := range cells {
		line(c)
	}
}

// ExitCode is 1 if any row is a MISMATCH, or if RabbitMQ failed a scenario:
// RabbitMQ is the reference and is never expected to fail, so a failure
// there means the run proves nothing (for example both targets are down and
// every row "matches"). Otherwise 0.
func ExitCode(rows []Row) int {
	for _, r := range rows {
		if r.Verdict == "MISMATCH" || !r.Rabbit.OK {
			return 1
		}
	}
	return 0
}
