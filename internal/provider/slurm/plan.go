// Package slurm renders the operator-mediated UA HPC CPU batch handoff.
package slurm

import (
	"errors"
	"fmt"
	"io"
	"regexp"
)

var accountName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

// WriteUABatch validates a single request before emitting any script.
func WriteUABatch(w io.Writer, account string, cpus, minutes, budget int64) error {
	if !accountName.MatchString(account) {
		return errors.New("supply the UA PI group using --account (letters, digits, underscores or hyphens)")
	}
	if cpus < 1 || minutes < 1 || budget < 1 {
		return errors.New("CPUs, minutes and the CPU-minute budget must all be positive")
	}
	if cpus > budget/minutes {
		return errors.New("requested CPUs × walltime exceeds --budget-cpu-minutes")
	}
	_, err := fmt.Fprintf(w, `#!/bin/bash
#SBATCH --job-name=educloud-cpu
#SBATCH --account=%s
#SBATCH --partition=standard
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=%d
#SBATCH --time=%d
#SBATCH --no-requeue
# Requested upper bound for one job: %d CPU-minutes.
set -eu
: "${SLURM_JOB_ID:?submit this file through Slurm}"
if [ "$#" -eq 0 ]; then
  echo 'Supply a Bash workload on the shared filesystem after the batch filename.' >&2
  exit 2
fi
exec /bin/bash -- "$@"
`, account, cpus, minutes, cpus*minutes)
	return err
}
