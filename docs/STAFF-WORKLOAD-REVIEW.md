# Staff review of completed jobs

A research computing consultant can use `outfitter-review` to decide which
workloads warrant a conversation. Start with a synthetic case on any machine
with Go. This example has low CPU utilization, high memory utilization, and
uneven use of two GPUs.

```sh
go run ./cmd/outfitter-review --gpu cmd/outfitter-review/testdata/lynx-gpu.json \
  < cmd/outfitter-review/testdata/lynx.seff
```

## Using authorized accounting evidence

Build with `go build -o outfitter-review ./cmd/outfitter-review`. On a cluster
where staff have approved access, pipe one completed job's ordinary English
`seff` output into the binary. Job ID and cluster are retained for staff to
locate the record. User, group, job name, command line and paths from the
accounting report are omitted from the output. Keep identifiable job references
in the approved staff environment.

```sh
seff "$jobid" | ./outfitter-review
```

The tool uses the reported CPU efficiency over allocated core-walltime and
the reported memory efficiency over allocated memory. These are screening
signals. Low CPU with high memory can mean the job needed the RAM associated
with those cores. Slurm's per-task MaxRSS for a parallel job is insufficient to
establish its aggregate peak. Check how the site's accounting measures each job.

GPU activity needs a separate, staff-prepared summary from approved telemetry.
The [example input](../cmd/outfitter-review/testdata/lynx-gpu.json) defines its
fields. Use one time-weighted utilization percentage for each allocated device
in consistent device order, over the same job interval. Set `full_job_coverage`
only when all devices and the full interval were observed. GPU memory, Slurm
high-water marks, a single snapshot and a missing MIG metric cannot establish
average device activity. Without the summary the GPU finding is unknown.
Supplying a different job or cluster fails the review.

## Making the decision

1. Inspect the job outcome and the evidence for each resource. V1 flags
   successful jobs below 50% as an initial triage setting. For CPUs it calls
   out coupled RAM when memory efficiency is at least 80% or missing. These
   are prototype thresholds for staff calibration, not campus policy.
2. Check comparable runs, phase timings, peak memory, device type and memory,
   workload correctness, and the user's throughput or turnaround goal. A human
   may dismiss the flag, request more evidence, or decide to contact the user.
3. If the researcher agrees, compare the same workload and input under two
   resource requests. Record matching scientific output, elapsed time, queue
   delay and allocated core-/GPU-hours. Track regressions, out-of-memory events
   and staff time. Count savings only after comparable runs support them.

Use `--json` for structured observations an agent can read. The current
implementation is deterministic. Agents could group repeat cases or draft
questions in a later version. Staff retain control over interpretation, contact
and any change to a job.

## Extending to more resources

| Resource | Evidence for an advisory review | Availability |
| --- | --- | --- |
| CPU, memory | Completed job's measured use and allocation | Slurm `seff` input |
| GPU | Device count and job-matched, full-interval activity for each device | Optional local summary |
| Storage and I/O | Reserved and used space, IOPS, throughput, wait time and data-retention needs | Proposed |
| Network | Link capacity, traffic, latency and inter-node stalls | Proposed |
| Cloud VMs and containers | Instance limits, usage over time, availability requirements and actual charges | Proposed |

A percentage from one site or provider does not establish comparable capacity
or a safe rightsize on another. Lynx and Puma can use the same review process
with their own node types, memory ratios, device capabilities and accounting
coverage. This version makes no numerical assumption about their relative size.

[UA resource optimization](https://hpcdocs.hpc.arizona.edu/running_jobs/resource_optimization/) ·
[UA job monitoring](https://hpcdocs.hpc.arizona.edu/running_jobs/monitoring_jobs_and_resources/) ·
[Slurm accounting](https://slurm.schedmd.com/sacct.html) · [Slurm GPU accounting](https://slurm.schedmd.com/gres.html)
