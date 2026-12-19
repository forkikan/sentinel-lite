# ADR-0001: Local-Only Remediation and Log Tail Boundary

## Context
`sentinel-lite` targets memory-constrained edge hosts (`< 40 MB` RSS, zero third-party dependencies) while also accepting telemetry from peer nodes (such as a workstation or secondary LAN node). Previously, `Remediator` executed `restart_cmd` and `/api/logs/tail` read log files directly on the Control Plane host regardless of `probe.node_id`, creating silent misbehavior for remote nodes.

## Choice
Restrict `Remediation Level 1` command execution and `/api/logs/tail` filesystem reads strictly to the Control Plane's own `local_node_id`. Remote Edge Agents remain passive push-only telemetry and heartbeat reporters; remote probes must use `Remediation Level 0` or `2` (advisory-only), and remote `/api/logs/tail` requests fall back to `fallback_summary`. Config loading rejects `tier=1` with `restart_cmd` on non-local nodes when `local_node_id` is set.

## Reason
Supporting remote command execution would require a bidirectional command queue, signed payloads or mTLS, and an agent-side execution sandbox—turning a zero-dep edge observer into a remote execution surface (RCE risk) and blowing past the codebase and RSS budget. Keeping remote nodes strictly passive preserves the `< 40 MB` footprint and security boundary while still delivering full cross-node topology suppression (`parent_node` + `depends_on`).
