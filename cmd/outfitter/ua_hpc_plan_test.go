package main

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestUAHPCPlan(t *testing.T) {
	var plan bytes.Buffer
	args := []string{"--account", "demo_lab", "--cpus", "2", "--minutes", "3", "--budget-cpu-minutes", "6"}
	if err := uaHPCPlan(args, &plan, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"#!/bin/bash", "#SBATCH --account=demo_lab", "#SBATCH --partition=standard", "#SBATCH --nodes=1", "#SBATCH --ntasks=1", "#SBATCH --cpus-per-task=2", "#SBATCH --time=3", "#SBATCH --no-requeue"} {
		if !strings.Contains("\n"+plan.String(), "\n"+line+"\n") {
			t.Fatalf("missing %q", line)
		}
	}
	dir := t.TempDir()
	batch := filepath.Join(dir, "job.slurm")
	work := filepath.Join(dir, "my job.sh")
	if err := os.WriteFile(batch, plan.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(work, []byte("printf '%s\\n' \"$#\" \"$1\"\nexit 17\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/bash", batch, work, "two words")
	cmd.Env = append(os.Environ(), "SLURM_JOB_ID=100")
	out, err := cmd.Output()
	if err == nil || cmd.ProcessState.ExitCode() != 17 || string(out) != "1\ntwo words\n" {
		t.Fatalf("workload output %q, err %v", out, err)
	}
	missing := exec.Command("/bin/bash", batch)
	missing.Env = cmd.Env
	if err := missing.Run(); err == nil {
		t.Fatal("missing workload accepted")
	}
}

func TestUAHPCPlanRefusal(t *testing.T) {
	for _, args := range [][]string{
		{}, {"--account", "lab\n#SBATCH --nodes=9", "--minutes", "1", "--budget-cpu-minutes", "1"},
		{"--account", "lab", "--minutes", "-1", "--budget-cpu-minutes", "1"},
		{"--account", "lab", "--cpus", "0", "--minutes", "1", "--budget-cpu-minutes", "1"},
		{"--account", "lab", "--cpus", "2", "--minutes", "3", "--budget-cpu-minutes", "5"},
		{"--account", "lab", "--cpus", "9223372036854775807", "--minutes", "2", "--budget-cpu-minutes", "9223372036854775807"},
		{"--account", "lab", "--minutes", "1", "--budget-cpu-minutes", "1", "extra"},
	} {
		var out bytes.Buffer
		if err := uaHPCPlan(args, &out, io.Discard); err == nil || out.Len() != 0 {
			t.Fatalf("accepted or emitted output for %q", args)
		}
	}
}
