# University of Arizona CPU batch handoff v1

An operator can use `outfitter ua-hpc-plan` to generate a Slurm batch script for
one CPU job. The command only renders a file to stdout. It accepts an explicit
PI group, one task's CPU count, a walltime in whole minutes, and a per-job
ceiling in requested CPU-minutes. Refuse missing or malformed values, additional
arguments, and requests exceeding the ceiling before emitting a script.
Use one node, one task, the standard partition, and disable automatic requeue.
The operator supplies a shared-filesystem Bash workload and its arguments to
`sbatch`; arguments must retain their boundaries. Missing workload arguments
must fail the job. The script must propagate the workload's exit status.

The ceiling covers the requested CPUs multiplied by the requested duration of
one submission. Repeated submission creates another job. Group allocation,
memory-based billing, Slurm options overridden by the operator or environment,
actual usage, and final charges require scheduler evidence. The operator owns
submission, observation and cancellation. This handoff cannot reserve capacity
or produce a broker receipt. A scheduler job ID and its final accounting row
are required for live qualification.
