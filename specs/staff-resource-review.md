# Staff resource review v1

Given a completed Slurm job efficiency report, return separate CPU, memory and
GPU observations with their source, candidate explanations and a check a staff
member can make. The evidence belongs to a job on one cluster. A separate GPU
record must identify the same job and cluster and distinguish complete device
coverage from missing measurements. Ignore user/group names and workload text.
Fail closed on ambiguous input. For failed or incomplete jobs, defer sizing.

Output is advisory. Staff decide whether a finding is relevant and whether to
contact a researcher. The tool reads local evidence and writes a report to
stdout. It has no scheduling, messaging, model or provider client. Percentages
are screening signals. A counterfactual benchmark with correct output and
comparable runtime is required to claim a workload improvement.
