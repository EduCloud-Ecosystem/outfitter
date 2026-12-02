# Outfitter


<!-- educloud-status-badges:start -->
[![License](https://img.shields.io/github/license/EduCloud-Ecosystem/outfitter)](https://github.com/EduCloud-Ecosystem/outfitter/blob/main/LICENSING.md)
[![Broker tests](https://github.com/EduCloud-Ecosystem/outfitter/actions/workflows/broker.yml/badge.svg?branch=main)](https://github.com/EduCloud-Ecosystem/outfitter/actions/workflows/broker.yml)
[![Open issues](https://img.shields.io/github/issues/EduCloud-Ecosystem/outfitter)](https://github.com/EduCloud-Ecosystem/outfitter/issues)
[![Contributing](https://img.shields.io/badge/contributions-guide-blue)](https://github.com/EduCloud-Ecosystem/outfitter/blob/main/CONTRIBUTING.md)
<!-- educloud-status-badges:end -->

> Working name — the compute-provisioning and brokering layer of EduCloud.
> (Repo/module name may change at the publish step; set in one atomic commit.)

**Outfitter provisions and brokers the compute that EduCloud courses run on.**
It gives the classroom layer (Cairn) and instructors one API to place workloads —
sandboxed grading jobs, student dev environments, batch runs — onto whatever
compute a program actually has: GitHub Codespaces, campus HPC, NSF ACCESS
(Jetstream2), Pegasus workflows, or plain Docker for local dev. It tracks what was
used and what it cost, and it will not spend past a budget you set.

> **Status: pre-alpha, local research proof of concept.** The reviewed-local
> Docker broker now executes pinned recipes with durable finite reservations and
> verified owned cleanup. It requires an explicit supervised-watchdog exception;
> stronger isolation, cloud provider acceptance and institutional readiness remain
> separate gates. Start with [the runnable contract](specs/09-reviewed-local-research-broker.md)
> and [operator runbook](docs/LOCAL-RESEARCH-BROKER.md).
> Private checkpoints and a held replacement with one-way source fencing are
> documented in the [local recovery runbook](docs/LOCAL-RECOVERY.md).
> Jetstream2 has a [read-only preflight and gated API seam](docs/JETSTREAM2-PREFLIGHT.md);
> the [durable native-SU journal and cleanup supervisor](docs/JETSTREAM2-NATIVE-ACCOUNTING.md)
> now have simulated-provider and process-recovery tests. Live worker creation has
> no CLI and remains subject to allocation and independent-host qualification.
> The [operator decision packet](docs/JETSTREAM2-OPERATOR-DECISION.md) remains blocked;
> the [offline rescue prototype](docs/JETSTREAM2-OFFLINE-RESCUE.md) exercises signed
> cleanup handoffs in local simulations and does not qualify live operation.
> The [offline metadata evaluator](docs/JETSTREAM2-OFFLINE-COMPATIBILITY.md) compares
> synthetic declarations with a profile; matching metadata never enables provisioning.
The [one-attempt offline experiment](docs/JETSTREAM2-OFFLINE-EXPERIMENT.md) enforces
that comparison in the simulated creator, with guest execution and live testing blocked.
The supplemental [operational decision packet](docs/JETSTREAM2-OPERATIONAL-DECISIONS.md)
proposes a private guest route and separates operator choices, engineering prerequisites
and later live authorization; no infrastructure or credential access is approved.

The [disabled Kubernetes attempt prototype](docs/KUBERNETES-OFFLINE-ATTEMPT.md)
uses temporary synthetic state and an injected fake API to exercise durable
target identity, one-Pod admission, conservative accounting and owned cleanup.
It has no live client, credential reader or CLI selection. Docker remains the
current development/acceptance backend; Kubernetes runtime qualification is open.

## University of Arizona HPC

Review completed jobs with the [staff workload advisor](docs/STAFF-WORKLOAD-REVIEW.md). It reads local CPU, memory and optional GPU measurements and proposes checks for a human reviewer.

Generate a finite, single-node CPU batch script with `outfitter ua-hpc-plan`.
The [operator walkthrough](docs/UA-HPC-BATCH.md) covers generating the script
locally, submitting a shared-filesystem workload, checking its exit status and
cancelling the job. Live campus qualification is pending.

## Why

EduCloud replaces GitHub Classroom without locking educators to one vendor. The
Git host is already a plugin in Cairn. Compute is the same problem one layer down:
a course might grade in Codespaces this term, on a Slurm cluster the next, and on
Jetstream2 when a grant pays for it. Instructors should not rewrite their course to
move, and no one should get a surprise bill.

Outfitter targets that gap:

- **Provider-agnostic.** Codespaces, HPC (SSH/Slurm), Jetstream2 (OpenStack),
  Pegasus, and local Docker sit behind one adapter interface. The compute backend
  is a plugin, not a foundation — the same design that makes Cairn host-agnostic.
- **Budget-safe by default.** Every provisioning request carries a ceiling and a
  teardown path. Idle environments get reclaimed. No path spends silently.
- **Honest cost reporting.** One normalized cost model across very different
  providers, attributed per course / assignment / student, exportable for grant
  reporting and F&A conversations.
- **Privacy-minimal.** Outfitter stores usage and cost metadata, never student
  records — the same stance as the rest of EduCloud.
- **AI-managed allocation, staged.** A planner with system-level knowledge
  (ledger, telemetry, budgets, course calendar) chooses and swaps providers
  inside the budget envelope: deterministic rules first, an LLM stage after
  the classroom pilot, each stage promoted only by shadow scoring
  (`specs/06`).

## Where it sits

```
      Cairn (classroom control plane, Go)
        │  "give me a graded sandbox / a student environment"
        ▼
   ┌─────────── Outfitter (this repo) ───────────┐
   │  broker API → policy (budget, quota, idle)  │
   │  cost model + attribution + reporting       │
   │  provider adapters ↓                        │
   └── Codespaces · HPC · Jetstream2 · Pegasus · Docker ──┘
```

Identity/federation come from Waypoint (Keycloak). Model routing is Portage's job,
not Outfitter's — Outfitter provisions machines, not model calls.

## Read in this order

| | |
|---|---|
| `DESIGN.md` | Architecture, the broker/adapter model, the stack decision, non-goals. Start here. |
| `specs/00-overview.md` | The problem, the actors, and the MVP cut. |
| `specs/01`–`06` | Adapter interface, cost model, budget/quota guards, Cairn integration, MVP scope, and the allocation planner (AI-managed compute in three gated stages). |
| `KICKOFF-PROMPT.md` | The prompt to open a Claude Code build session. |
| `HANDOFF.md` | Build phases, acceptance criteria, standing rules. |

## License

Apache-2.0 (code), DCO sign-off required. See `LICENSING.md`.

The [synthetic consumer handoff](docs/SYNTHETIC-CONSUMER-HANDOFF.md) adds one-attempt
job bindings, pure preflight and receipt lookup to the local broker. Its fixture
evidence does not authorize live Jetstream2 tests or production Cairn integration.
