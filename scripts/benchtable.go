//go:build ignore

// benchtable turns `go test -bench` output into Markdown tables for the
// README. Rows are grouped by the part of the benchmark name before the
// first underscore and compared against the row named "Baseline". With
// -count=N it reports the median of the N runs.
//
// Usage:
//
//	go test ./benchmarks -run '^$' -bench . -benchmem -count=6 | go run scripts/benchtable.go
package main

import (
	"bufio"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

type row struct {
	name    string
	samples map[string][]float64 // unit -> values, one per run
}

type group struct {
	name string
	rows []*row
	idx  map[string]*row
}

var (
	cpuSuffix = regexp.MustCompile(`-(\d+)$`)
	titles    = map[string]string{
		"Overhead":        "Per-item overhead (no-op work)",
		"PoolThroughput":  "Worker pool throughput (no-op tasks)",
		"Latency":         "Latency-bound work (1 ms per item)",
		"Ordering":        "Cost of ordering (uneven work, 16 workers)",
		"Safety":          "Cost of panic recovery",
		"RetryCost":       "Cost of retry when the first attempt succeeds",
		"BatchThroughput": "Batching (batches of 100)",
	}
	order = []string{"Overhead", "PoolThroughput", "Latency", "Ordering", "Safety", "RetryCost", "BatchThroughput"}
)

func median(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func commas(f float64) string {
	s := strconv.FormatFloat(f, 'f', 0, 64)
	var out []byte
	for i, c := range []byte(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, c)
	}
	return string(out)
}

func ns(f float64) string {
	switch {
	case f >= 100:
		return commas(f)
	case f >= 10:
		return strconv.FormatFloat(f, 'f', 1, 64)
	default:
		return strconv.FormatFloat(f, 'f', 2, 64)
	}
}

func main() {
	groups := map[string]*group{}
	var cpu, goos, goarch string
	procs := 1
	runs := 0

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "cpu: "):
			cpu = strings.TrimPrefix(line, "cpu: ")
		case strings.HasPrefix(line, "goos: "):
			goos = strings.TrimPrefix(line, "goos: ")
		case strings.HasPrefix(line, "goarch: "):
			goarch = strings.TrimPrefix(line, "goarch: ")
		}
		if !strings.HasPrefix(line, "Benchmark") {
			continue
		}
		f := strings.Fields(line)
		if len(f) < 4 {
			continue
		}
		name := strings.TrimPrefix(f[0], "Benchmark")
		if m := cpuSuffix.FindStringSubmatch(name); m != nil {
			procs, _ = strconv.Atoi(m[1])
			name = cpuSuffix.ReplaceAllString(name, "")
		}
		g, r, ok := strings.Cut(name, "_")
		if !ok {
			continue
		}
		grp := groups[g]
		if grp == nil {
			grp = &group{name: g, idx: map[string]*row{}}
			groups[g] = grp
		}
		rw := grp.idx[r]
		if rw == nil {
			rw = &row{name: r, samples: map[string][]float64{}}
			grp.idx[r] = rw
			grp.rows = append(grp.rows, rw)
		}
		for i := 2; i+1 < len(f); i += 2 {
			if v, err := strconv.ParseFloat(f[i], 64); err == nil {
				rw.samples[f[i+1]] = append(rw.samples[f[i+1]], v)
			}
		}
		if n := len(rw.samples["ns/op"]); n > runs {
			runs = n
		}
	}
	if len(groups) == 0 {
		fmt.Fprintln(os.Stderr, "benchtable: no benchmark lines found on stdin")
		os.Exit(1)
	}

	fmt.Printf("_%s on %s/%s, %s, GOMAXPROCS=%d, median of %d runs._\n\n",
		runtime.Version(), goos, goarch, cpu, procs, runs)

	seen := map[string]bool{}
	var names []string
	for _, n := range order {
		if groups[n] != nil {
			names = append(names, n)
			seen[n] = true
		}
	}
	var rest []string
	for n := range groups {
		if !seen[n] {
			rest = append(rest, n)
		}
	}
	sort.Strings(rest)
	names = append(names, rest...)

	for _, gn := range names {
		g := groups[gn]
		title := titles[gn]
		if title == "" {
			title = gn
		}

		var base float64
		if b := g.idx["Baseline"]; b != nil {
			base = median(b.samples["ns/op"])
		}
		showRatio := base >= 50 // a ratio against a ~1ns baseline is meaningless
		hasItems := false
		for _, r := range g.rows {
			if len(r.samples["items/s"]) > 0 {
				hasItems = true
			}
		}

		fmt.Printf("#### %s\n\n", title)
		head := "| Benchmark | ns/op |"
		sep := "|---|---:|"
		if hasItems {
			head += " items/s |"
			sep += "---:|"
		}
		head += " B/op | allocs/op |"
		sep += "---:|---:|"
		if showRatio {
			head += " vs baseline |"
			sep += "---:|"
		}
		fmt.Println(head)
		fmt.Println(sep)

		for _, r := range g.rows {
			nsop := median(r.samples["ns/op"])
			line := fmt.Sprintf("| %s | %s |", r.name, ns(nsop))
			if hasItems {
				if v := r.samples["items/s"]; len(v) > 0 {
					line += fmt.Sprintf(" %s |", commas(median(v)))
				} else {
					line += " |"
				}
			}
			line += fmt.Sprintf(" %s | %s |",
				commas(median(orZero(r.samples["B/op"]))),
				commas(median(orZero(r.samples["allocs/op"]))))
			if showRatio {
				if r.name == "Baseline" {
					line += " 1.00x |"
				} else {
					line += fmt.Sprintf(" %.2fx |", nsop/base)
				}
			}
			fmt.Println(line)
		}
		fmt.Println()
	}
}

func orZero(v []float64) []float64 {
	if len(v) == 0 {
		return []float64{0}
	}
	return v
}
