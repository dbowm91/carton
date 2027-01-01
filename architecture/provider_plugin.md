# Provider plugins

The `carton_provider::Provider` trait defines:

- `validate` / `plan_create`
- async `create`, `status`, `delete`, `endpoints`

| Type | Crate | Notes |
|------|-------|--------|
| `local-firecracker` | `carton-provider-firecracker` | Refuses create without KVM |
| `process-local` | `carton-provider-process` | Dev-only (`dev-process` feature) |
## Local Firecracker reservation and teardown

The provider reserves the existing instance naming layout before touching
the host network, leases, or VMM. Controller-generated instance IDs are
`inst_` plus 32 lowercase hex digits; their existing jail IDs omit that
single underscore. Short lowercase alphanumeric direct-harness IDs (for
example `smoke`) are permitted only if they cannot alias that layout.

Runtime roots and managed children must be real directories not writable
by group or other users. Their configured ancestors must be under trusted
operator control. In jailer mode the canonical executable must be named
`firecracker`, matching the stock jailer chroot layout. Carton exclusively
creates the VM directory, jail parent (when jailed), and a per-TAP claim
directory under `state_dir/taps`. A claim records the jail ID and allocated
IP. Existing directories, marker paths, or interfaces are not adopted.
A failed acquisition removes only the directories created by that attempt;
after host acquisition, rollback stops the owned child, removes only a TAP
whose creation succeeded, and releases the lease before removing owned
directories. Cleanup errors are returned; an uncertain remaining reservation
must not be recycled. In-memory IP lease state is restored on release
persistence failure.

The production provider reports a failed delete/cleanup when its reservation
cannot be verified, rather than claiming success. Legacy VMs without the
markers, or interrupted reservations after process restart, **are not
automatically reattached, killed, or scavenged**. Do not delete these files
or recycle the IP until the operator has independently established that the
corresponding resources do not belong to a live instance. The legacy direct
smoke adapter logs cleanup errors; use the checked teardown result to assert
success in new fixtures.

These reservations fail closed on replay but are not durable VM ownership
recovery. They assume a single provider process per state directory and no
external concurrent host resource mutations. They do not prove power-loss
durability, process identity after restart, or multi-provider IP allocation
safety. An alive VMM is not evidence of guest application readiness; the
existing positive status/endpoint reporting contract requires separate
guest-health qualification.
