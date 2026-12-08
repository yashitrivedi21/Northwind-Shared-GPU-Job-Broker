# Assumptions and Decisions

- The source data file `01a_trace.csv` was not present in the workspace. A local synthetic 7-day-like trace is included at `data/01a_trace.csv`; replay still accepts a supplied CSV. `replay.py` will generate another synthetic trace if no trace exists.
- Minutes are the simulated clock unit. A submitted job with requested GPUs is never preempted by high priority; high priority only controls queue order.
- Queue fairness is round-robin by team within each priority bucket. Priority bands are ordered high, normal, low. The alternative FIFO policy orders by priority and submission time.
- `gpu-s` and `gpu-m` fit 1-2 and 3-4 GPU jobs respectively; `gpu-l` fits 8-GPU jobs. A 2-GPU job can share a 4-GPU node.
- Capacity bursts, readiness, launch failures, minimum billing, and interruptible-node behavior are deterministic per seeded random generator.
- Interruptible nodes are modeled as 35% price. On simulated takeback, running jobs are requeued once and do not count as failed or cancelled.
- Idle node time is the whole node billing cost; in team reports, idle cost is divided equally among teams and compute cost is approximated as GPU-hours at $1 per GPU-hour. This is documented as a report assumption, not as a cloud invoice.
- Node launch costs are billed from launch; termination uses a 10-minute minimum. Failed never-ready launches remain alive until their provider failure at 15 minutes and are billed.
- Security isolation is not implemented by the core broker. The recommended deployment choice is dedicated node pools or runner labels; it would be an explicit policy extension rather than a silent mix of teams.

# Cuts

The 3-hour implementation prioritizes requirements 1-4 and 7, a replay, tests, and delivery files. Time-boxed cuts:
- No multi-instance distributed locking or leader election.
- No authentication, TLS, or team authorization.
- No Prometheus metrics or persistent audit log.
- No exact cloud invoice allocation by each node/GPU share.

# Next

1. Add team authorization and tenancy isolation.
2. Allocate node cost to jobs by GPU-seconds and record idle cost separately.
3. Add durable migration support and distributed scheduling.
4. Export metrics and dead-letter launch failures.
