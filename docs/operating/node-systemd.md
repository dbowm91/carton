# Carton node systemd units (M1)

Run the node agent and Firecracker workloads as root (or with capabilities for `ip`, `nft`, and KVM device access). Production nodes should use the **jailer** path; enable `plain_firecracker` only in dev.

## Prerequisites

- `/dev/kvm` readable by the service user (e.g. `sugarwookie` in `kvm` group on lab hosts).
- Bridge `carton0` with gateway `10.42.0.1/16` on the node; enable IPv4 forwarding and NAT for guest egress (`10.42.0.0/16`).
- Firecracker and jailer binaries pinned (e.g. `/usr/bin/firecracker`, `/usr/bin/jailer`).
- Artifact cache directory (`network.artifact_cache_dir`) and runtime state (`provider.state_dir`, default `/var/lib/carton/runtime`).

## `carton-node.service` (example)

```ini
[Unit]
Description=Carton node agent
After=network-online.target carton-bridge.service
Wants=network-online.target

[Service]
Type=simple
User=root
Group=root
Environment=CARTON_NODE_TOKEN=change-me
ExecStart=/usr/local/bin/carton serve-node --config-path /etc/carton
Restart=on-failure
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
```

Jailer is selected via `node.toml` (`provider.use_jailer = true`). Set `provider.jailer_uid` and `provider.jailer_gid` to a dedicated unprivileged account (defaults `1000` / `1000`; create a `carton` system user on the host with matching ids). The node agent itself still runs as root (or a privileged user) so it can configure taps, NAT, and jailer chroots; only the Firecracker process inside the jail drops privileges.

**Upgrade note:** Carton now rejects `jailer_uid = 0` and `jailer_gid = 0` when jailer mode is enabled. Labs that previously ran Firecracker as root inside the jail must set non-zero ids (or enable `plain_firecracker` for dev-only) before `serve-node` / `serve-controller` will start.

Set `provider.state_dir` in `node.toml` to a dedicated canonical absolute directory
for the node agent's IP lease file and VM/TAP reservations. The default remains
`/var/lib/carton/runtime` when omitted. Use only trusted operator-owned ancestors,
and do not share this directory between active providers or change it while any
of its guests or recovery reservations remain. The provider's existing ownership
checks still apply; configuring a different state directory does not move existing
VMs or clean up old reservations.

The provider prepares exclusive per-VM kernel and root filesystem copies before starting the jailer. The kernel copy is owned by the configured jail UID/GID with mode `0400`; the writable root filesystem copy uses mode `0600`. The verified artifact cache keeps its original owner, permissions and bytes. Failure to create or set the owner of a private copy stops creation before host networking is acquired.

Firecracker API sockets live under the jailer chroot (`jailer_chroot_base`); the provider connects on the host at `/srv/jailer/firecracker/<id>/root/run/firecracker.socket`.

A node-reported start failure transitions the instance to `failed` and records an `instance.failed` event in the controller's existing outbox. An operator can read or replay it using authenticated `/v1/events` (including `Last-Event-ID` within retention). The receipt includes the `instance_id`, closed `failure.stage` and `failure.reason`, optional launcher exit code or signal while waiting for the API socket, and `rollback_incomplete`. It reports what the node observed, not independently verified guest readiness. For example, `boot_copy` or `api_socket_wait` distinguishes setup from later Firecracker API configuration. The receipt never includes arbitrary provider messages, paths, credentials, or child stderr; older node reports without a typed failure emit `unknown`. A redelivered terminal report does not append a duplicate receipt, and this event does not represent successful VM teardown.


When a guest exits unexpectedly, `local-firecracker` `Provider::status` detects the exited child and reports failure. Host cleanup is attempted only for verified reservations; refused or incomplete cleanup is reported as a failure, not successful teardown. See [reservation and teardown limitations](../../architecture/provider_plugin.md#local-firecracker-reservation-and-teardown) before upgrading or recovering interrupted instances.

## `carton-bridge.service` (example)

```ini
[Unit]
Description=Carton VM bridge carton0
Before=carton-node.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/local/sbin/carton-net-up carton0 10.42.0.0/16
ExecStop=/usr/bin/ip link del carton0

[Install]
WantedBy=multi-user.target
```

Install an operator script or use documented `ip link` / `nft` commands to create the bridge, assign `10.42.0.1/16`, and add a masquerade rule for `10.42.0.0/16`.

## SynVoid upstream allowlist

Guest endpoints use `http://10.42.<x>.<y>:<port>`. Configure SynVoid `[agent_deploy].upstream_allowlist` with prefix `http://10.42.` (no localhost port forwarding).