# Stage 2B.1 Physical Lifecycle & Reconnect Hotfix — Formal Closure Report

**Milestone:** Protocol Lab — Stage 2B.1 (Reconnect Lifecycle Hotfix + Live Two-Peer Control Sync)  
**Status:** **ACCEPTED AND CLOSED** (Implementation Frozen)  
**Date:** 2026-12-01  
**Repository `HEAD` Baseline:** `38ee2ae` (parent `8a13920`; live Protocol Lab & Stage 2B.1 changes in working tree)  
**Related Module Scope:** `apps/protocol-lab`, `@syncplay/protocol`, `@syncplay/peer-mesh`, `@syncplay/control-events`, `@syncplay/sync-engine`, `@syncplay/bootstrap-server`

---

## 1. Executive Acceptance Verdict

Based on the completed implementation verification, read-only post-ack handshake audit, source-level lifecycle inspection, and Final Physical Lifecycle Acceptance Review on real desktop and mobile hardware, **Stage 2B.1 is formally recorded as `ACCEPTED AND CLOSED`**.

Stage 2B.1 achieves live decentralized two-peer media control synchronization (`PLAY`, `PAUSE`, `SEEK`, `RATE_CHANGE`) over WebRTC DataChannels backed by `LeaderlessSyncEngine`, hardened reconnect lifecycle preservation across recoverable interruptions, pre-commit detached/rejoining command gating, and fail-closed engine identity protection across runtime loss.

---

## 2. Verified Synchronization & Lifecycle Outcomes

All of the following synchronization and lifecycle behaviors are verified across source inspection, automated Vitest runs, and physical two-device browser sessions:

1. **Normal two-peer WebRTC control synchronization:** Live `PLAY`, `PAUSE`, `SEEK`, and `RATE_CHANGE` intents flow through `SyncSessionBridge` → `ControlEventServiceImpl` → `LeaderlessSyncEngine` over `SessionScopedPeerMesh` and `PeerManager` DataChannels and converge across peers while DataChannels are open.
2. **Native ICE recovery while browser runtime and `PeerManager` survive:** When a temporary interruption causes ICE state `DISCONNECTED` without tearing down the JS runtime or Bootstrap signaling session, WebRTC native ICE recovery can restore transport continuity without creating a new `PeerManager`.
3. **Socket.IO automatic reconnection with `PeerManager` replacement:** When signaling drops and Socket.IO reconnects cleanly, `SessionCoordinator` replaces the `PeerManager` instance cleanly without discarding an active recoverable session.
4. **Preservation of `SyncSessionBridge` and `LeaderlessSyncEngine` across recoverable transport replacement:** Across recoverable reconnects and `Rejoin Saved`, `SessionCoordinator` retains the active `SyncSessionBridge` and underlying `LeaderlessSyncEngine` rather than discarding or replacing them.
5. **Correct local generation advancement:** Recoverable reconnects advance `localGeneration` monotonically; `SessionCoordinator` atomically synchronizes `updateLocalGeneration()` and `updateRemotePeerGeneration()` on `SyncSessionBridge` before attaching and binding the replacement `PeerManager`.
6. **Preservation of causal state across recoverable replacement:** `operationLog`, `replicationVector`, `localOriginSequence`, and `logicalClock` (alongside `stateVersion` and playback state) are preserved inside the retained `LeaderlessSyncEngine` across recoverable `PeerManager` replacement.
7. **Stale `PeerManager` callback and transport fencing:** Older `PeerManager` callbacks are fenced by generation/instance checks, and revoked `SessionScopedPeerMesh` instances reject outbound/inbound use from superseded session epochs (`sessionEpoch`).
8. **Manual `Rejoin Saved` lifecycle and same-engine preservation:** While the in-memory `SyncSessionBridge` matches saved `(roomId, peerId)`, manual `Rejoin Saved` preserves the same bridge and `LeaderlessSyncEngine` across re-signaling.
9. **Fail-closed behavior when original engine history is lost after reload:** If the page reloads or JS memory is lost, `SessionCoordinator` rejects `Rejoin Saved` rather than instantiating a fresh `LeaderlessSyncEngine` under the prior `peerId`.
10. **Bootstrap membership grace expiry and expired-membership rejection:** Silent client disconnects expire after the Bootstrap `30s` grace window (`GRACE_EXPIRED_UNCONFIRMED` on remote peers without fabricating `session:peer-left`), and expired-membership rejoin attempts are rejected by Bootstrap.
11. **Detached/rejoining command rejection before causal commit:** `SyncSessionBridge` evaluates `isControlReady()` before `ControlEventServiceImpl` / `LeaderlessSyncEngine` mutation across all command paths (including direct `executeIntent()` and `Retry Last`), rejecting commands attempted while detached or rejoining with zero partial mutation to `LeaderlessSyncEngine`.

---

## 3. Verified Recovery Path Distinctions

To prevent misinterpreting UI transport states or overclaiming mobile OS guarantees, Stage 2B.1 formally records the following five source-verified distinctions:

1. **ICE `DISCONNECTED` may recover natively without replacing `PeerManager`:** Transient connectivity pauses where the JS page remains suspended-in-memory (without signaling timeout/recreate) can self-heal via WebRTC ICE state transitions inside the existing `RTCPeerConnection` and `PeerManager`.
2. **Terminal WebRTC `FAILED` has NO automatic ICE-restart or self-recovery mechanism in current code:** Neither `WebRTCTransport` nor `PeerManager` currently issues automatic `restartIce()` or recreates a failed peer connection autonomously once `RTCPeerConnection` enters terminal `FAILED`.
3. **Recovery after terminal `FAILED` requires `PeerManager` replacement or explicit `Retry WebRTC`:** Exiting terminal `FAILED` requires either full `PeerManager` replacement through signaling reconnection (`Socket.IO` reconnect / manual rejoin) or an explicit `Retry WebRTC` (`retryPeer`) user action.
4. **Recoverable transport replacement preserves the synchronization engine and causal history:** Replacing `PeerManager` while `SyncSessionBridge` survives preserves the existing `LeaderlessSyncEngine`, causal clock, sequence counters, replication vector, and operation log.
5. **Browser reload or JS runtime loss destroys in-memory engine history and fails closed:** Because causal history is strictly in-memory in M2/Stage 2B.1, page reload destroys `SyncSessionBridge` and `LeaderlessSyncEngine`. The implementation intentionally refuses to reuse the old `peerId` with an empty history, forcing a fresh `Join Room` identity.

> **Important Physical Scope Note:** Tested physical iOS Safari background/resume sequences passed. However, Safari lifecycle behavior across arbitrary iOS memory-pressure or extended lock events depends on the OS suspending rather than discarding the WebKit page process; Stage 2B.1 therefore does **not** guarantee that every iOS background interruption will preserve the page runtime without reloading.

---

## 4. Verification Evidence Partition

Evidence supporting Stage 2B.1 closure is strictly partitioned into three distinct verification classes. Historical suite runs and final targeted runs are intentionally kept separate and are not conflated.

### 4.1 Automated Verification

| Evidence Set | Scope | Measured Result | Currency Relative to Final Acceptance Review |
|---|---|---|---|
| **Direct Final Read-Only Run (Part A)** | 5 test files in `apps/protocol-lab/src/__tests__/` (including `session-coordinator.test.ts`, `sync-session-bridge.test.ts`, telemetry/facade tests) | **5 files, 38 tests passed** (`0` failed, `0` skipped) | Executed directly during final read-only Stage 2B.1 verification |
| **Direct Final Read-Only Run (Part B)** | 13 additional test files covering `services/bootstrap-server/src/__tests__/protocol-lab-rejoin.integration.test.ts`, `@syncplay/peer-mesh`, and `@syncplay/control-events` | **13 files, 163 tests passed** (`0` failed, `0` skipped) | Executed directly during final read-only Stage 2B.1 verification |
| **Combined Final Direct Verification** | Union of Parts A & B above | **18 files, 201 tests passed** | Final read-only automated evidence baseline |
| **Historical Full-Workspace Report** | Earlier broader Stage 2B.1 implementation report across monorepo packages | **75 test files, 1,610 tests passed** | **Historical context only** — NOT rerun during final physical lifecycle acceptance review |

### 4.2 Physical Multi-Device Observations (Laptop Chrome + iPhone Safari)

- Two-peer live WebRTC control synchronization (`PLAY`, `PAUSE`, `SEEK`, `RATE_CHANGE`) verified interactively between Laptop Chrome and iPhone Safari.
- Repeated iPhone Safari background/resume recovery (`>5` test cycles) verified when Safari preserved the page runtime in memory.
- ICE-only recovery path observed when suspension ended before Bootstrap grace expiry or signaling teardown.
- Socket.IO reconnection and monotonic `localGeneration` advancement verified on recoverable transport replacement.
- `SyncSessionBridge` and `LeaderlessSyncEngine` causal history preservation verified across recoverable reconnections.
- Fail-closed behavior verified after iPhone power-off (`7–8 s`) triggered Safari reload, destroying in-memory engine history and causing `Rejoin Saved` to fail closed.
- Bootstrap `30 s` grace expiry (`GRACE_EXPIRED_UNCONFIRMED`) and fresh `Join Room` peer identity assignment observed cleanly.

### 4.3 Source-Level Verification

Direct inspection of `WebRTCTransport`, `PeerManager`, `SignalingClient`, `SessionCoordinator`, `SyncSessionBridge`, `StablePeerMeshFacade` / `SessionScopedPeerMesh`, `ControlEventServiceImpl`, and `LeaderlessSyncEngine` confirmed the lifecycle transitions, generation fencing, pre-commit `isControlReady()` gate, and recovery boundaries recorded in Sections 2 and 3.

---

## 5. Accepted M2 Limitations Preserved at Closure

Two architectural limitations are explicitly documented and accepted as outside Stage 2B.1 scope:

### Limitation 1 — Fresh Membership Historical Catch-Up
After browser reload or loss of the in-memory `LeaderlessSyncEngine`, a fresh `Join Room` creates a new `peerId` and fresh engine with an empty `operationLog` and `replicationVector`. Historical operations committed before the new join (or operations causally depending on pre-join history) are not automatically reconstructed or caught up, which can leave later remote causal operations buffered (`BUFFERED_PENDING_DEPENDENCY`) or start playback from divergent base state.  
**Deferred Target:** M3 (Anti-Entropy when uncompacted log history still exists across peers) and M4 (Snapshot & State Recovery when required history is compacted or exhausted).

### Limitation 2 — Post-Acknowledgement DataChannel Handshake Delivery Gap
After Bootstrap join acknowledgement and `attachTransport()`, `SessionCoordinator.checkControlReadiness()` (`isControlReady()`) returns ready, while real WebRTC DataChannels may still require `~50–500 ms` to complete DTLS/SCTP handshake and transition `dataChannelState` to `'open'`. Local commands issued during that interval pass `isControlReady()` and commit to the local `LeaderlessSyncEngine`, while `PeerManager.send()` fails to transmit across unopened remote DataChannels. Because `ControlEventServiceImpl.executeRetry()` / `Retry Last` (`PlaybackPage.lastOutboundEvent`) retains only **one** last outbound event, a burst of locally committed operations during the handshake window cannot all be recovered by `Retry Last`, and remote peers may hit `BUFFERED_PENDING_DEPENDENCY` on subsequent operations.  
**Deferred Target:** Known M2 architectural limitation requiring anti-entropy repair (M3) rather than claiming guaranteed delivery during channel handshake.

---

## 6. Optional Future Diagnostic Improvements (Non-Blocking & Unauthorized)

The following four diagnostic improvements were identified during physical lifecycle review and are recorded strictly as **OPTIONAL FUTURE DIAGNOSTIC IMPROVEMENTS** — they are **not** outstanding Stage 2B.1 acceptance requirements and are **not authorized for implementation**:

1. Persistent bridge/engine diagnostic checkpoints (read-only diagnostic metadata to aid post-reload investigation — explicitly NOT session state resurrection).
2. Explicit `PeerManager` instance identity and lifecycle transition logging.
3. Socket.IO reconnect-attempt and Bootstrap room-lifecycle timestamps in diagnostic logs.
4. Raw WebRTC `iceConnectionState` / `connectionState` and granular DataChannel lifecycle diagnostics.

---

## 7. Formal Freeze Statement

**Stage 2B.1 implementation is formally FROZEN (`ACCEPTED AND CLOSED`).**

- Zero production source files, zero test files, and zero package configurations were altered to record this closure.
- No further implementation edits may be made to Stage 2B.1 reconnection, readiness-gating, or live control-sync paths unless opened by a reproducible defect report or an explicitly authorized future milestone task (such as M3 Anti-Entropy integration).
- Next architectural work proceeds exclusively by first planning **M3 — Anti-Entropy** (see [`docs/M3_ANTI_ENTROPY_ARCHITECTURE_PROPOSAL.md`](../M3_ANTI_ENTROPY_ARCHITECTURE_PROPOSAL.md) and [`docs/M3_ANTI_ENTROPY_IMPLEMENTATION_PLAN.md`](../M3_ANTI_ENTROPY_IMPLEMENTATION_PLAN.md)), without beginning M3 production implementation until explicitly authorized.
