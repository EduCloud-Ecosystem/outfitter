// outfitter-review prepares a staff review from Slurm accounting evidence.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
)

const maxEvidence = 65536
const lowPercent = 50 // Initial screening threshold, pending staff calibration.

var jobID = regexp.MustCompile(`^[0-9]+([_+][0-9]+)?$`)
var clusterName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
var nonzeroDigit = regexp.MustCompile(`[1-9]`)
var efficiency = regexp.MustCompile(`^([0-9]+(\.[0-9]+)?)% of (([0-9]+-)?[0-9]+:[0-5][0-9]:[0-5][0-9](\.[0-9]+)? core-walltime|[0-9]+(\.[0-9]+)? [KMGTPE]?i?B)( \([^()]*\))?$`)

type observation struct {
	Resource       string `json:"resource"`
	Status         string `json:"status"`
	Evidence       string `json:"evidence"`
	Interpretation string `json:"possible_explanation,omitempty"`
	Next           string `json:"staff_check,omitempty"`
}
type report struct {
	Cluster  string        `json:"cluster"`
	Job      string        `json:"job_id"`
	Findings []observation `json:"findings"`
}
type gpuEvidence struct {
	Cluster   string     `json:"cluster"`
	Job       string     `json:"job_id"`
	Allocated *int       `json:"allocated_gpus"`
	Complete  bool       `json:"full_job_coverage"`
	Busy      []*float64 `json:"mean_busy_percent_by_device"`
}

func readBounded(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, maxEvidence+1))
	if len(b) > maxEvidence {
		return nil, errors.New("evidence exceeds 64 KiB")
	}
	return b, err
}

func seff(r io.Reader) (map[string]string, error) {
	b, err := readBounded(r)
	if err != nil {
		return nil, err
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		switch key {
		case "Job ID", "Cluster", "State", "CPU Efficiency", "Memory Efficiency":
			if _, exists := fields[key]; exists {
				return nil, fmt.Errorf("repeated %s field; supply one job", key)
			}
			fields[key] = strings.TrimSpace(value)
		}
	}
	if !jobID.MatchString(fields["Job ID"]) || !clusterName.MatchString(fields["Cluster"]) || fields["State"] == "" {
		return nil, errors.New("expected one seff report with job ID, cluster and state")
	}
	return fields, nil
}

func readGPU(r io.Reader, cluster, job string) (*gpuEvidence, error) {
	b, err := readBounded(r)
	if err != nil {
		return nil, err
	}
	var g gpuEvidence
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&g); err != nil {
		return nil, errors.New("invalid GPU evidence record")
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected exactly one GPU record")
	}
	if g.Job != job || g.Cluster != cluster {
		return nil, errors.New("GPU evidence identifies a different job or cluster")
	}
	if g.Allocated == nil || *g.Allocated < 0 || len(g.Busy) > *g.Allocated {
		return nil, errors.New("invalid allocated GPU count")
	}
	for _, p := range g.Busy {
		if p == nil || *p < 0 || *p > 100 {
			return nil, errors.New("invalid per-device GPU activity")
		}
	}
	if g.Complete && len(g.Busy) != *g.Allocated {
		return nil, errors.New("complete coverage requires one mean per allocated device")
	}
	return &g, nil
}

func jobMetric(resource, raw string) (observation, float64) {
	o := observation{Resource: resource, Status: "unknown", Evidence: "No usable seff efficiency for this resource.", Next: "Obtain a completed seff report with measured use and a positive allocation."}
	m := efficiency.FindStringSubmatch(raw)
	if m == nil || !nonzeroDigit.MatchString(m[3]) || (resource == "CPU") != strings.HasSuffix(m[3], " core-walltime") {
		return o, -1
	}
	p, err := strconv.ParseFloat(m[1], 64)
	if err != nil || p < 0 || p > 100 {
		return o, -1
	}
	o.Next = ""
	o.Evidence = "seff: " + m[1] + "% of " + m[3]
	o.Status = "no low-use flag"
	if p < lowPercent {
		o.Status = "review"
	}
	return o, p
}

func gpuFinding(g *gpuEvidence) observation {
	o := observation{Resource: "GPU", Status: "unknown", Evidence: "No matching full-job GPU measurement.", Next: "Check allocated devices and per-device activity over the job. Slurm high-water marks alone cannot establish average use."}
	if g == nil {
		return o
	}
	if *g.Allocated == 0 {
		return observation{Resource: "GPU", Status: "not allocated", Evidence: "Staff evidence records zero allocated GPUs."}
	}
	if !g.Complete {
		o.Evidence = fmt.Sprintf("%d GPUs allocated; time or device coverage is incomplete.", *g.Allocated)
		return o
	}
	low := 0
	minBusy := 100.0
	maxBusy := 0.0
	for _, p := range g.Busy {
		minBusy = math.Min(minBusy, *p)
		maxBusy = math.Max(maxBusy, *p)
		if *p < lowPercent {
			low++
		}
	}
	o = observation{Resource: "GPU", Status: "no low-use flag", Evidence: fmt.Sprintf("Staff telemetry: full-job device means %.1f–%.1f%%; %d of %d below %d%%.", minBusy, maxBusy, low, *g.Allocated, lowPercent)}
	if low > 0 {
		o.Status = "review"
		o.Interpretation = "Input stalls, short GPU phases or uneven work across devices can produce this pattern."
		o.Next = "Check per-device timelines, memory needs and data transfer with the researcher before benchmarking a different device count."
	}
	return o
}

func review(fields map[string]string, g *gpuEvidence) report {
	out := report{Cluster: fields["Cluster"], Job: fields["Job ID"]}
	if fields["State"] != "COMPLETED (exit code 0)" {
		for _, name := range []string{"CPU", "memory", "GPU"} {
			out.Findings = append(out.Findings, observation{Resource: name, Status: "defer", Evidence: "Successful completion was not established.", Next: "Review termination, accounting completeness and workload correctness first."})
		}
		return out
	}
	cpu, _ := jobMetric("CPU", fields["CPU Efficiency"])
	mem, mp := jobMetric("memory", fields["Memory Efficiency"])
	if cpu.Status == "review" {
		cpu.Interpretation = "A serial phase, I/O wait or cores allocated to obtain enough memory can lower average CPU use."
		cpu.Next = "Check thread settings and phase timing. Compare a small representative run with fewer cores while holding output and memory headroom constant."
		if mp < 0 || mp >= 80 {
			cpu.Next = "Check memory per core and peak working set before proposing fewer cores; the current count may be needed for RAM."
		}
	}
	if mem.Status == "review" {
		mem.Interpretation = "The request may include headroom, or accounting may miss a short or distributed peak."
		mem.Next = "Inspect job-step peaks and representative larger inputs before trying a smaller memory request. Keep headroom and verify the result."
	}
	out.Findings = []observation{cpu, mem, gpuFinding(g)}
	return out
}

func run(args []string, in io.Reader, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("outfitter-review", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	gpu := f.String("gpu", "", "optional local job-matched GPU summary JSON")
	asJSON := f.Bool("json", false, "emit structured findings")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("pipe one seff report to stdin")
	}
	fields, err := seff(in)
	if err != nil {
		return err
	}
	var evidence *gpuEvidence
	if *gpu != "" {
		file, err := os.Open(*gpu)
		if err != nil {
			return err
		}
		defer file.Close()
		evidence, err = readGPU(file, fields["Cluster"], fields["Job ID"])
		if err != nil {
			return err
		}
	}
	r := review(fields, evidence)
	if *asJSON {
		return json.NewEncoder(out).Encode(r)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Staff review · %s job %s\n", r.Cluster, r.Job)
	for _, o := range r.Findings {
		fmt.Fprintf(&b, "\n%s — %s\n  %s\n", o.Resource, o.Status, o.Evidence)
		if o.Interpretation != "" {
			fmt.Fprintln(&b, "  Possible explanation:", o.Interpretation)
		}
		if o.Next != "" {
			fmt.Fprintln(&b, "  Staff check:", o.Next)
		}
	}
	_, err = io.WriteString(out, b.String())
	return err
}
func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}
