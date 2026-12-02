package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"
)

func TestStaffReport(t *testing.T) {
	raw, err := os.ReadFile("testdata/lynx.seff")
	if err != nil {
		t.Fatal(err)
	}
	input := string(raw) + "User/Group: private-user/private-group\n"
	var out bytes.Buffer
	err = run([]string{"--json", "--gpu", "testdata/lynx-gpu.json"}, strings.NewReader(input), &out, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "private-") {
		t.Fatal("identity printed")
	}
	var r report
	if err = json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if len(r.Findings) != 3 || r.Findings[0].Status != "review" || !strings.Contains(r.Findings[0].Next, "needed for RAM") || r.Findings[1].Status != "no low-use flag" || r.Findings[2].Status != "review" || !strings.Contains(r.Findings[2].Evidence, "1 of 2") {
		t.Fatal(r)
	}
	out.Reset()
	if err = run(nil, strings.NewReader(input), &out, io.Discard); err != nil || !strings.Contains(out.String(), "GPU — unknown") {
		t.Fatal(out.String(), err)
	}
}

func TestIncompleteAndInvalidEvidence(t *testing.T) {
	for _, input := range []string{"Job ID: 1\n", "Job ID: 1\nCluster: lynx\nState: RUNNING\nJob ID: 2", strings.Repeat("x", maxEvidence+1)} {
		if _, err := seff(strings.NewReader(input)); err == nil {
			t.Fatal("ambiguous evidence accepted")
		}
	}
	for _, state := range []string{"OUT_OF_MEMORY (exit code 1)", "CANCELLED", "RUNNING", "COMPLETED (exit code 2)"} {
		r := review(map[string]string{"State": state}, nil)
		for _, o := range r.Findings {
			if o.Status != "defer" {
				t.Fatal(o)
			}
		}
	}
	for _, raw := range []string{"", "0% of 0 GB", "999% of 8 GB", "25% of 00:10:00 core-walltime", "25% of 8 GBbroken"} {
		if o, _ := jobMetric("memory", raw); o.Status != "unknown" {
			t.Fatal(raw, o)
		}
	}
	o, _ := jobMetric("memory", "25.00% of 8.00 GB (2.00 GB/core)")
	if o.Status != "review" {
		t.Fatal(o)
	}
}

func TestGPUReviewNeedsJobAndCoverage(t *testing.T) {
	for _, raw := range []string{
		`{"cluster":"puma","job_id":"1","allocated_gpus":1}`,
		`{"cluster":"lynx","job_id":"2","allocated_gpus":1}`,
		`{"cluster":"lynx","job_id":"1","allocated_gpus":2,"full_job_coverage":true,"mean_busy_percent_by_device":[10]}`,
		`{"cluster":"lynx","job_id":"1","allocated_gpus":1,"mean_busy_percent_by_device":[null]}`,
		`{"cluster":"lynx","job_id":"1","allocated_gpus":1,"mean_busy_percent_by_device":[101]}`,
	} {
		if _, err := readGPU(strings.NewReader(raw), "lynx", "1"); err == nil {
			t.Fatal("invalid GPU summary accepted")
		}
	}
	for _, tc := range []struct{ record, status string }{
		{`{"cluster":"lynx","job_id":"1","allocated_gpus":0}`, "not allocated"},
		{`{"cluster":"lynx","job_id":"1","allocated_gpus":1}`, "unknown"},
		{`{"cluster":"lynx","job_id":"1","allocated_gpus":1,"full_job_coverage":true,"mean_busy_percent_by_device":[82]}`, "no low-use flag"},
	} {
		g, err := readGPU(strings.NewReader(tc.record), "lynx", "1")
		if err != nil || gpuFinding(g).Status != tc.status {
			t.Fatal(tc, err)
		}
	}
}
