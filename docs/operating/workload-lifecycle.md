# Run and session lifecycle

`POST /v1/runs` and `POST /v1/sessions` are intentionally unavailable until the controller has a lifecycle owner that executes the requested workload. Valid requests with an operator token and an allowed provider return HTTP 501. Authentication and provider policy remain enforced; no new record, placement, event or provider call is made. Clients must not poll for an ID or interpret the response as an accepted job. Existing GET routes and session deletion retain their historical record semantics; no historical record is inferred to be running or deleted automatically.

## Requirements before enabling admission

- Persist a bounded typed request, immutable workload identity and absolute deadline with an idempotent owner/attempt identifier. Validate artifact/repository authority before scheduling; avoid storing credentials in the request.
- Reserve placement capacity and enqueue execution intent atomically, then deliver through the existing node ownership machinery. A process-local placeholder endpoint or VMM start alone cannot prove readiness or successful execution.
- Record guarded transitions and terminal receipts in the store. Repeated delivery or stale provider reports cannot reopen a terminal job; cancellation/expiry must fence late work and reclaim the underlying instance and capacity before claiming cleanup.
- Test ownership and crash/restart reconciliation, timeout vs readiness races, partial failures, cancellation, and capacity release against real supported runtime and durable storage before accepting requests. Idle timeout requires authenticated activity evidence; use an absolute max session duration independently.

No new worker, execution support, tenant authentication, or cancellation protocol is enabled by this gate.
