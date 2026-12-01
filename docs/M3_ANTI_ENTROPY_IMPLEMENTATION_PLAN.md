# M3 — Anti-Entropy Integration: Roadmap, Risk Register & Implementation Plan

**Milestone:** Protocol Lab & Live Runtime Track — Milestone M3 (Anti-Entropy Integration)  
**Status:** **PLANNING ONLY** (**Implementation NOT Authorized**)  
**Date:** 2026-12-01  
**Companion Architecture Document:** [`docs/M3_ANTI_ENTROPY_ARCHITECTURE_PROPOSAL.md`](./M3_ANTI_ENTROPY_ARCHITECTURE_PROPOSAL.md)  
**Stage 2B.1 Closure Record:** [`docs/reports/STAGE2B_1_PHYSICAL_LIFECYCLE_CLOSURE_REPORT.md`](./reports/STAGE2B_1_PHYSICAL_LIFECYCLE_CLOSURE_REPORT.md)

---

## 1. Updated Milestone & Roadmap Status

To prevent cross-track confusion between already-implemented core packages and live browser integration milestones, repository status is tracked cleanly across two distinct tracks:

| Track / Milestone | Scope | Current Status | Notes / Boundaries |
|---|---|---|---|
| **Core Packages: Phase 0–7.4 (`M1–M5`)** | `@syncplay/protocol`, `@syncplay/bootstrap-server`, `@syncplay/peer-mesh`, `@syncplay/control-events`, `@syncplay/sync-engine` (ordering + replication) | **ACCEPTED & FROZEN** | Algorithms and isolated unit/simulation tests implemented inside packages; live `apps/protocol-lab` runtime only integrates M2 ordering so far. |
| **Core Packages: Phase 7.5 (`M1–M4.3` recovery)** | `@syncplay/sync-engine/src/recovery/` | **IMPLEMENTED (REOPENED BY R43–R49)** | `0` runtime closures; not wired live; deferred until Track B remediation. |
| **Core Governance: Phase 7.5 `M5.0` (`R18–R49`)** | `docs/PHASE7_5_M5_0_*` decision & closure ledger | **DESIGN-ONLY · NOT ACCEPTED / NOT FROZEN** | `372` unexecuted future test specs; **Track B, M5.1, M5.1a strictly blocked and unauthorized**. |
| **Protocol Lab: M1 & M1.5** | `TopologyScene`, 3-axis membership/transport/RTT telemetry, 7-page Studio UI | **M1 ACCEPTED & FROZEN / M1.5 COMPLETED** | Physically validated LAN workflow (`apps/protocol-lab/README.md`). |
| **Protocol Lab: Stage 2B.1** | Live `PLAY`/`PAUSE`/`SEEK`/`RATE_CHANGE`, recoverable reconnect preservation, `isControlReady()` pre-commit gate, fail-closed reload protection | **`ACCEPTED AND CLOSED` · FROZEN** | Verified by `18 files / 201 tests` final direct run (+ distinct prior `75 files / 1,610 tests`), physical Chrome/iOS Safari lifecycle tests, and read-only audit; Limitations 1 & 2 preserved. |
| **Protocol Lab: M3 (Next Planned Milestone)** | Wire live anti-entropy (`TrustedTransportAdapter` + `AntiEntropyManager`), fix reactive causal gap & observer gaps, surface Page 4 replication diagnostics | **PROPOSAL & PLAN READY (UNAUTHORIZED)** | Requires explicit implementation authorization and phase-by-phase gating; strictly separated from M4 Snapshot Recovery and M5.0/Track B. |
| **Protocol Lab: M4 (Snapshot Catch-up Live)** | Wire chunked snapshot recovery for compacted horizons / fresh-join catch-up beyond M3 | **DEFERRED / BLOCKED** | Blocked behind M3 completion AND resolution of Phase 7.5 R43–R49 recovery findings / M5.0 authorization. |
| **Protocol Lab: Stage 2C** | HTML5 `<video>` media element adapter & continuous drift/seek correction | **FUTURE (UNAUTHORIZED)** | Not part of M3 planning or Stage 2B.1 closure. |

---

## 2. Risk & Unresolved Architectural Question Register

### 2.1 Technical Risks Discovered via Source Audit

| ID | Risk / Source Gap | Evidence in Current Codebase | Severity | Mitigation Planned in M3 Phases |
|---|---|---|---|---|
| **M3-R1** | **`SyncSessionBridge` lacks `TransportRegistrationCapability`** | `sync-session-bridge.ts#L103-112` constructs `LeaderlessSyncEngine` without `transportCapability`; `TrustedTransportAdapter` throws `'UNAUTHORIZED'` when registering inbound supplier/requester contexts without it. | **High** | Update bridge initialization (inside authorized M3 Phase M3.1) to inject `createTransportRegistrationCapability()`. |
| **M3-R2** | **No reactive trigger when live op hits `BUFFERED_PENDING_DEPENDENCY`** | `LeaderlessSyncEngine.receiveRemote` (`L2030-2055`) buffers missing-predecessor events without notifying `antiEntropyManager?.triggerReactiveDigest()` or `reconcileGaps()`. Out-of-order gaps stall until periodic tick (~5s) unless DataChannel just opened. | **High** | Add narrow reactive hook from `LeaderlessSyncEngine` on `BUFFERED_PENDING_DEPENDENCY` to trigger coalesced reactive digest + `reconcileGaps()`. |
| **M3-R3** | **Repaired & drained operations do not fire `onDecision`** | `LeaderlessSyncEngine.ingestRepairBatch` (`L2473`) and `drainPendingOperations()` call `admitOperation(..., undefined, ..., 'REPAIR_BATCH')`, bypassing `commitState`'s `if (event)` `notifyDecision` guard. | **High** | Ensure `SyncSessionBridge` telemetry & observers react reliably via dedicated repair/cascade event hook (and `onStateChange`), not solely `onDecision`. |
| **M3-R4** | **`SessionScopedPeerMesh.sendSerialized` bypasses `ScopedTransportObserver.onOutboundSend`** | `stable-peer-mesh-facade.ts#L135-152` returns `sendSerializedForSession(...)` directly without emitting `observer.onOutboundSend`. Repair requests/responses sent via `TrustedTransportAdapter` would be invisible in outbound telemetry. | **Medium** | Emit `onOutboundSend` (or pre-parsed safe header summary) from `SessionScopedPeerMesh.sendSerialized` in Phase M3.2. |
| **M3-R5** | **Dual-epoch terminology & staleness confusion** | `SessionCoordinator` manages facade `activeSessionEpoch` (`1, 2, ...` per room attach) while `LeaderlessSyncEngine.epoch` remains `1` (`epochCapability` unused). | **Medium** | Keep `SessionScopedPeerMesh` `sessionEpoch` strictly as local transport-wiring fence and document `LeaderlessSyncEngine.epoch` cleanly as protocol membership epoch. |
| **M3-R6** | **`RepairRequestPipeline` premature `NO_ELIGIBLE_REPAIR_SUPPLIER` exhaustion** | In `AntiEntropyManager.processRemoteDigest()` (`L137-147`) and `RepairRequestPipeline.drainQueue()` (`L924-942`), if Peer B receives `getPendingGaps()` or a digest before *another* surviving peer's digest arrives, `hasEligibleSupplier` returns `false` and marks `degraded` prematurely. Furthermore, `selectSupplier` (`L859-860`) requires one supplier to hold `[from..to]` (`<= 32` ops) contiguously. | **High** | Audit & design exact re-evaluation / clear-degraded recovery behavior when a *subsequent* peer digest arrives with matching history before hard-failing to M4. |
| **M3-R7** | **`StateDigest` outer `connectionGeneration` & `messageType` inconsistency** | `TrustedTransportAdapter.onBroadcastDigest` sends `'STATE_DIGEST'` omitting outer `msg.connectionGeneration`, while `SYNC_MESSAGE_TYPES.STATE_DIGEST` expects `'sync:state-digest'` and V2 schema. | **Medium** | Populate explicit `connectionGeneration` on all outbound anti-entropy envelopes; standardize outbound telemetry labeling cleanly. |
| **M3-R8** | **Live `getSctpMaxMessageSize` availability unknown across `PeerManager` -> `SessionScopedPeerMesh`** | `TrustedTransportAdapter` passes `mesh.getSctpMaxMessageSize?.(targetPeerId)`, but end-to-end live propagation in `apps/protocol-lab` across browsers/Safari needs verification. | **Low** | Verify `getSctpMaxMessageSize` passthrough on `SessionScopedPeerMesh` before Phase M3.2 and fall back safely to `<= 65536` ceiling when absent. |
| **M3-R9** | **Page reload identity replacement vs stale vector pollution** | Reload assigns new `peerId`; old `peerId` stays in peers' `replicationVector` (`MAX_VECTOR_ENTRIES = 64`), whereas Stage 2B.1 Limitation 1 leaves reloaded client at empty log if compaction ran or peers pruned old ops. | **Medium** | M3 cleanly replicates surviving `originPeerId` entries up to `64` origins; document M4 & vector-pruning bounds clearly without inventing unimplemented vector GC. |

### 2.2 Open Architectural Questions Requiring Resolution Before Authorization

1. **Premature `degraded` Recovery Semantics (`M3-R6`):** When Peer C reconnects or finishes sending its first `STATE_DIGEST` *after* Peer B already ran `drainQueue()` and set `degraded = true` (`NO_ELIGIBLE_REPAIR_SUPPLIER`) against only Peer A, should `recordPeerDigestKnowledge()` automatically recover/retry queued pending gaps rather than staying permanently `degraded` for uncompacted ranges?
2. **Envelope `messageType` Normalization (`M3-R7`):** Should M3 keep emitting `'STATE_DIGEST'`, `'REPAIR_REQUEST'`, `'OPERATION_BATCH'`, `'REPAIR_REJECTED'` (current `TrustedTransportAdapter` default) or standardize on `SYNC_MESSAGE_TYPES` (`'sync:*'`)? Both are already accepted on inbound by `TrustedTransportAdapter`.
3. **Repair Progress Visibility Contract (`Page 4` & `IReplicationDiagnosticsSource`):** Should per-peer digest knowledge (`RepairRequestPipeline.peerKnowledge`) be exposed via a read-only getter on `RepairRequestPipeline`/`AntiEntropyManager`, or exclusively via `engine.getPeerDigests()` plus `AntiEntropyStatus`?
4. **`LeaderlessSyncEngine` Repair & Cascade Decision Notification (`M3-R3`):** Should M3 introduce a narrow additive `onRepairApplied` / `onPendingDrained` observer, or synthesize non-null `originalEvent` descriptors ONLY if safe for existing invariants (avoiding unintended `ControlEventService` side effects)? Keeping an additive read-only observer avoids breaking existing `ControlEventService` contracts.
5. **Compaction Interaction Boundary:** Should log compaction (`CompactionManager`) remain disabled/manual in M3 until M4 snapshot transfer is safe, OR trigger only if all room peers are confirmed up to date (`V_epoch_safe`)? Keeping compaction deferred / gated cleanly preserves `[1..K]` in-memory history (`K = 256`) for M3 testing without hitting unimplemented M4 handoffs prematurely.

---

## 3. Proposed M3 Implementation Phases (Small Verifiable Steps)

All phases below are **PROPOSED PLANS ONLY** (`NOT AUTHORIZED`). Each phase requires explicit authorization before starting and must complete independently before advancing. Any proposed filenames or symbol names are **proposals** subject to design review.

### Phase M3.1 — Engine & Bridge Readiness Fixes (Additive Package Prerequisites)
- **Objective:** Close verified `@syncplay/sync-engine` and `apps/protocol-lab` boundary gaps preventing live reactive repair and accurate repair observability, **without** yet enabling background network digest/repair timers in UI sessions.
- **Scope:**
  - Wire optional `transportCapability` (`createTransportRegistrationCapability()`) in `SyncSessionBridge` engine creation *(if configured)*.
  - Emit additive read-only notification/telemetry when `LeaderlessSyncEngine.receiveRemote` enters `BUFFERED_PENDING_DEPENDENCY` and when repaired/drained ops commit without `originalEvent`.
  - Expose read-only diagnostic snapshot of replication/pipeline state (`IReplicationDiagnosticsSource` proposal) without exposing mutable `Map`/`Set` internals.
  - Propagate outer `connectionGeneration` in `TrustedTransportAdapter` outbound frames and forward `onOutboundSend` on `SessionScopedPeerMesh.sendSerialized`.
- **Likely Files / Packages Involved *(Proposal)*:**
  - `packages/sync-engine/src/engine/leaderless-sync-engine.ts`, `packages/sync-engine/src/replication/anti-entropy-manager.ts`, `repair-request-pipeline.ts`, `replication/types.ts`
  - `apps/protocol-lab/src/core/sync-session-bridge.ts`, `stable-peer-mesh-facade.ts`
- **Dependencies:** Stage 2B.1 Closure (satisfied) + Resolution of Open Questions #1–#4.
- **Tests Required:** Unit tests proving: (a) `BUFFERED_PENDING_DEPENDENCY` notifies reactive repair hook cleanly under fake clock; (b) cascaded drained ops & repair batches invoke additive repair/state observer cleanly; (c) `SessionScopedPeerMesh.sendSerialized` emits `onOutboundSend`; (d) no regressions in existing `@syncplay/sync-engine` / `apps/protocol-lab` suites.
- **Acceptance Criteria:** Fake-transport unit tests confirm all 4 fixes in isolation; existing Stage 2B.1 tests pass untouched (`0` regressions); live network anti-entropy traffic still disabled until M3.2.
- **Explicit Out of Scope:** Live background timers in Protocol Lab UI; Page 4 UI changes; M4 snapshot transfer; M5.0 / Track B custody code.

### Phase M3.2 — Live Anti-Entropy Runtime Binding (`SyncSessionBridge` + `SessionScopedPeerMesh`)
- **Objective:** Instantiate and bind `TrustedTransportAdapter` + `AntiEntropyManager` inside `SyncSessionBridge` cleanly over `SessionScopedPeerMesh`, preserving M3 state cleanly across Stage 2B.1 recoverable reconnects.
- **Scope:**
  - Attach `TrustedTransportAdapter` + `AntiEntropyManager` per `SyncSessionBridge` lifetime (`dispose()` on bridge teardown ONLY, *not* on recoverable `PeerManager` swap).
  - Resolve `M3-R6` multi-peer digest arrival / supplier failover interaction cleanly before live activation.
  - Inject Protocol Lab `rttProvider` and `getSctpMaxMessageSize` provider into `AntiEntropyManager` options.
  - Verify Stage 2B.1 `SessionCoordinator` recoverable `PeerManager` swap cancels stale-generation repairs via `onPeerGenerationChanged` and triggers reactive digest/reconciliation immediately once `dataChannelState === 'open'` (healing Limitation 2 handshake gaps!).
- **Likely Files / Packages Involved *(Proposal)*:**
  - `apps/protocol-lab/src/core/sync-session-bridge.ts`, `sync-telemetry.ts`, `session-coordinator.ts` (read-only hooks/wiring only; do not alter Stage 2B.1 readiness gate semantics)
- **Dependencies:** Phase M3.1 accepted.
- **Tests Required:** Multi-bridge headless integration tests (fake `PeerMesh` + fake `SchedulerClock`) testing Scenarios S1–S10, `Rejoin Saved` generation bump mid-repair, Limitation 2 `connecting -> open` handshake burst recovery, and clean disposal.
- **Acceptance Criteria:** Two or three simulated bridges over fake lossy/reordering `PeerMesh` converge identically (`replicationVector` & `PlaybackState`) across missed ops, concurrent bursts, generation changes, and mid-repair disconnects without a leader; `onHistoryExhausted` fires cleanly instead of hanging when range is permanently unavailable.
- **Explicit Out of Scope:** Page 4 UI rendering overhaul (M3.3); M4 snapshot installation; Bootstrap server modifications; HTML5 `<video>` adapter (Stage 2C).

### Phase M3.3 — Read-Only Replication & Repair Diagnostics UI (Page 4 & Events Telemetry)
- **Objective:** Expose live anti-entropy observability in `apps/protocol-lab` without adding protocol authority to the UI layer.
- **Scope:**
  - Extend `SyncTelemetryStore` / `TelemetrySnapshot` cleanly with read-only replication/anti-entropy metrics (`replicationVector`, `snapshotFrontier`, `pendingQueueSize`, `activeRequestsCount`, `pendingGapsCount`, `totalRepairsCompleted`, `totalRepairsFailed`, `degraded`, per-peer digest status, M4 `historyExhausted` indicator).
  - Wire `Page 4 (Leaderless Replication, #/replication)` cleanly to live telemetry while preserving its epistemic callout (*frontier agreement !== historical equality proof*).
  - Surface anti-entropy send/receive/repair events cleanly in `EventsPage` filters if helpful.
- **Likely Files / Packages Involved *(Proposal)*:**
  - `apps/protocol-lab/src/types/telemetry.ts`, `core/sync-telemetry.ts`, `core/telemetry-store.ts`, `ui/pages/replication-page.ts`, `ui/pages/events-page.ts`
- **Dependencies:** Phase M3.2 accepted.
- **Tests Required:** UI state/controller tests verifying Page 4 renders live vector, frontier, gap counts, `FRONTIER_AGREEMENT_ONLY` warnings, and clean reset/disposal when leaving rooms.
- **Acceptance Criteria:** Page 4 displays live convergence progress and clear honest M4 escalation warnings when `onHistoryExhausted` or `REQUIRES_SNAPSHOT_RECOVERY` occurs; zero stale metrics leaked after leave/reload.
- **Explicit Out of Scope:** Mutating engine state from Page 4; M4 snapshot download progress UI; M5.0 UI changes.

### Phase M3.4 — Automated Multi-Peer Headless & Browser WebRTC Convergence Verification
- **Objective:** Execute deterministic fault-injection suite plus controlled multi-tab Chrome & physical Laptop + iPhone Safari verification of M3 anti-entropy.
- **Scope:**
  - Deterministic headless simulation suite covering all 10 scenarios (including 3-peer partition, asymmetric drop, duplicate floods, mid-repair disconnect failover).
  - Automated multi-tab Chrome WebRTC test (2–3 peers) + physical LAN verification (Chrome + iOS Safari) validating Limitation 2 handshake burst healing and recoverable Safari background miss healing (`<= K=256` ops, `snapshotFrontier == 0`).
  - Document exact measured bounds (including explicit Limitation 1 / compacted horizon cases where M3 stops cleanly at M4 handoff).
- **Likely Files / Packages Involved *(Proposal)*:**
  - `apps/protocol-lab/src/__tests__/` (new M3 convergence integration tests), `docs/reports/` (future M3 verification report)
- **Dependencies:** Phases M3.1–M3.3 accepted.
- **Tests Required:** See Section 4 Test Strategy below.
- **Acceptance Criteria:** 100% pass across M3 deterministic tests, real Chrome WebRTC multi-peer convergence scenarios, and clean physical multi-device validation with honest documented M4 handoff boundaries.
- **Explicit Out of Scope:** M4 chunked snapshot execution; Stage 2C `<video>` media sync; production npm publish.

---

## 4. M3 Test Strategy (Not Yet Implemented / Executed)

> **Status Notice:** ZERO M3 integration tests for live `apps/protocol-lab` anti-entropy exist or have been run yet. Below is the proposed verification pyramid.

### 4.1 Layer 1 — Pure Unit & Component Determinism (Fake Clock + Fake `PeerMesh`, Zero Network)
Verify inside `packages/sync-engine` & `apps/protocol-lab` tests using deterministic `SchedulerClock` + scripted fault-injecting `PeerMesh`:
1. **Missing operation ranges (`S1`, `S5`):** `A` ahead `1..10`, `B` at `1..7` -> `B` slices `<= 32` ops and requests `[8..10]`, converges on ingestion. Large range (e.g., `75` ops) slices into `32 + 32 + 11` cleanly.
2. **Out-of-order causal arrival (`S7`):** `A:3` depends on `A:2` & `B:1` -> triggers `BUFFERED_PENDING_DEPENDENCY` -> reactive hook triggers repair -> pulls `A:2` & `B:1` -> `drainPendingOperations()` unblocks `A:3` and notifies observer.
3. **Duplicate repair responses (`S8`):** Inject identical `OPERATION_BATCH` twice (or after local advance) -> second rejected due to cleared `requestId`, replayed batch inside same log idempotent (`IGNORED_DUPLICATE`), altered payload triggers `REJECTED_IDENTITY_CONFLICT` + `degraded`.
4. **Concurrent operations (`S4`):** Peer A & Peer B generate concurrent independent ops while partitioned -> both exchange digests -> pull missing ranges -> identical final `OrderedOperationLog` & `PlaybackState` across permutations.
5. **Partial / insufficient history (`S9`, `S6b`):** Peer advertises `snapshotFrontier > missingFrom` or responds `REPAIR_REJECTED('OUTSIDE_HORIZON')` -> fails over to second peer if available; emits `onHistoryExhausted` when zero suppliers remain. Also verifies `FRONTIER_AGREEMENT_ONLY` (`historyVerified: false` when `k > 1`).
6. **Reconnect with stale replication vectors (`S2`, `S5`):** Peer misses ops across disconnect, reconnects with `localGeneration = 2` -> old `inFlightRequests` fail over cleanly, `dataChannelState === 'open'` triggers reactive repair -> converges.
7. **Interrupted repair (`S10`):** Supplier disconnects mid-request (before response or after partial batch prefix) -> `onPeerDisconnected` fails over immediately to remaining supplier or retries with `[1s, 2s, 4s]` backoff without leaking timers.
8. **Peer removal / epoch bump during repair:** Active supplier leaves or `connectionGeneration` jumps -> stale-gen batch dropped; remaining suppliers complete missing range.
9. **Multi-peer independent cross-repair (`S3a`):** Creator `A` disconnects after replicating `A:1..3` to `B` only; `C` later repairs `A:1..3` directly from `B` with `A` offline.
10. **Convergence without permanent leader:** Host/creator crashes permanently; `B` and `C` keep issuing ops concurrently and converge fully through peer-to-peer anti-entropy.

### 4.2 Layer 2 — Controlled Multi-Bridge Integration (Fake Transport + Real `ControlEventServiceImpl` + `LeaderlessSyncEngine`)
- Simulates `SyncSessionBridge` + `SessionScopedPeerMesh` + `TrustedTransportAdapter` + `AntiEntropyManager` end-to-end, specifically testing **Limitation 2**: issuing a rapid burst (`5+` commands) while `dataChannelState === 'connecting'`, transitioning to `'open'`, and proving all `5` operations replicate reliably without manual `Retry Last`.

### 4.3 Layer 3 — Real Browser WebRTC & Physical Device Tests (Cannot Be Replaced by Fake Clocks)
Because real ICE timing, SCTP framing limits, browser timer throttling, and iOS WebKit background suspension cannot be modeled faithfully by fake clocks:
- **Multi-tab Chrome (`>= 3` tabs over live Bootstrap `:3001`):** Burst commands during DataChannel negotiation, temporary network drop/reconnect (`Retry WebRTC` / Socket.IO), close creator tab while other 2 tabs converge.
- **Physical Laptop Chrome + iPhone Safari LAN:** Short Safari background suspend missing `3–10` laptop operations, resume -> verify automatic reactive catch-up (`replicationVector`, `PlaybackState`) once DataChannel reopens; verify Safari full reload -> fail-closed `Rejoin Saved` + fresh `Join Room` catches up **when uncompacted history remains on Laptop** and surfaces clear M4 handoff state if history exceeds M3 bounds.
