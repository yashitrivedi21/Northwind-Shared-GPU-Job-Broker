# Assumptions and Decisions

- The supplied `01a_trace.csv` uses ISO-8601 `submitted_at` timestamps. Replay normalizes offset timestamps to UTC and derives simulated minutes from the earliest submission. Duplicate rows remain separate submissions because this trace has no idempotency key.
- The supplied trace includes a 16-GPU request at CSV line 393, while the largest provider node has 8 GPUs. That row is explicitly rejected and listed in the replay report; the other 493 rows are replayed. Three-GPU trace requests are allowed and scheduled on a 4-GPU node.
- Minutes are the simulated clock unit. A submitted job with requested GPUs is never preempted by high priority; high priority only controls queue order.
- Queue fairness is round-robin by team within each priority bucket. Priority bands are ordered high, normal, low. The alternative FIFO policy orders by priority and submission time.
- `gpu-s` and `gpu-m` fit 1-2 and up to 4 GPU jobs respectively; `gpu-l` fits up to 8-GPU jobs. A 2-GPU job can share a 4-GPU node.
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
