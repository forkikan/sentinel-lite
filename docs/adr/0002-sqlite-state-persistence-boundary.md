# ADR-0002: SQLite State Persistence Boundary for Edge Flash Longevity

## Context
Control Plane state previously lived entirely in Python memory (`_breakers`, `_open_incidents`, `_fail_streaks`, `_ok_streaks`, `_active_firing`). Restarting the Control Plane silently reset `OPEN` circuit breakers back to `CLOSED` (re-enabling restart storms) and orphaned `open` incidents in SQLite. Conversely, persisting every 5-second evaluation counter would cause unnecessary write amplification on OpenWrt eMMC/SD flash.

## Choice
Persist only low-frequency, safety-critical state transitions in SQLite:
1. Store per-service `CircuitBreakerState` in a dedicated `circuit_breakers` table and reload it on `Remediator` startup.
2. Rehydrate `_open_incidents` on `ControlPlane` startup from `incidents WHERE status='open'`.
3. Keep `SLOEngine` hysteresis counters (`_fail_streaks`, `_ok_streaks`, `_active_firing`) and `last_seen_ts` in memory only.

## Reason
Circuit breakers and open incidents change only on fault/recovery transitions (negligible flash writes), yet losing them breaks storm protection and MTTR accounting. Hysteresis counters change on every probe sample and safely reconverge within `min_fail_streak` probe intervals after a restart, making memory-only storage the right trade-off for embedded flash longevity.
