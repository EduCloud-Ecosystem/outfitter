# Run a CPU batch job on University of Arizona HPC

Outfitter prepares one job for the UA standard partition. Generate the batch
file on a machine with Go (see `go.mod`). The cluster needs only Bash, Slurm
and your workload's dependencies. Start in the repository root.

```sh
go build -o ./outfitter ./cmd/outfitter
./outfitter ua-hpc-plan --account YOUR_PI_GROUP --cpus 1 --minutes 2 \
  --budget-cpu-minutes 2 > info511.slurm && cat info511.slurm
```

Replace `YOUR_PI_GROUP` with the group whose allocation you may use. The
ceiling measures requested CPU-minutes for this submission. Two CPUs for three
minutes require a ceiling of at least six. This command runs locally and makes
no reservation. Generating a plan cannot determine remaining group hours.

## Campus rehearsal

1. Connect through your usual campus sign-in and select the intended cluster.
   Use `va` to inspect your group's allocation. Put the reviewed batch file and
   your Bash workload in a directory shared by the login and compute nodes.
2. For a first test, create a small workload and request scheduler validation
   from that directory. The validation step does not enqueue the job.

   ```sh
   printf '%s\n' 'printf "INFO511 %s\\n" "$SLURM_JOB_ID"' > smoke.sh
   sbatch --test-only info511.slurm ./smoke.sh
   ```

3. When ready to use the allocation, submit once and retain the returned job
   ID. Inspect any existing `SBATCH_*` environment settings first, since they
   can override the script's resource directives. Supply your own script and
   its arguments in place of `./smoke.sh` for subsequent runs.

   ```sh
   sbatch --parsable info511.slurm ./smoke.sh
   ```

4. Use the numeric job ID from the response (before any cluster suffix).
   From the same cluster, inspect status and the terminal accounting row.

   ```sh
   jobid=123456  # replace with the returned numeric job ID
   squeue -j "$jobid"
   sacct -j "$jobid" --format=JobID,State,ExitCode,AllocCPUS,Elapsed
   cat "slurm-${jobid}.out"
   ```

   The smoke job passes when the job row shows `COMPLETED`, exit code `0:0`,
   and the output says `INFO511` followed by that job's ID. Accounting can lag.
   An empty queue alone leaves the outcome unknown. After an interrupted submit,
   reconcile against your jobs using `squeue --me` and `sacct` before retrying.

5. To stop your accepted pending or running job, use `scancel "$jobid"` and
   verify its terminal state with `sacct`. A cancellation race can leave a job
   already completed. Keep the actual state and elapsed time.

The operator controls this handoff. Automatic submission, durable recovery,
settled campus charges and classroom integration need separate acceptance.
The first campus evidence should include the scheduler validation, submitted
job ID, terminal accounting row and corresponding output.

[UA batch directives](https://hpcdocs.hpc.arizona.edu/running_jobs/batch_jobs/batch_directives/) ·
[UA batch submission](https://hpcdocs.hpc.arizona.edu/running_jobs/batch_jobs/submitting_jobs/) ·
[UA allocations](https://hpcdocs.hpc.arizona.edu/resources/allocations/)
