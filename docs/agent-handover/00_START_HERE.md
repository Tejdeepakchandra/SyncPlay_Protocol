# SyncPlay Protocol — Knowledge Handover: Start Here

**Document ID:** `docs/agent-handover/00_START_HERE.md`
**Target Recipient:** Gemini Hydrogen 4 (Incoming Principal Architect & Protocol Engineer)
**Authoring Agent:** Outgoing Long-Running Lead Systems Architect
**Current Git Baseline:** `8a13920df38c5d8e78a6358498d5c4146a489718` (Commit `8a13920`)
**Parent Commit:** `2813762df4328e649e00c183a5d024a7711ae289` (Commit `2813762`, M5.0-R18-R36)
**Branch:** `main` (Working tree: strictly clean)
**Active Milestone:** Phase 7.5 Sub-Milestone M5.0 (Architectural Decision & Specification)
**Authorization Boundary:** STRICTLY DOCUMENTATION-ONLY. Milestone M5.1 / M5.1a is **STRICTLY BLOCKED AND UNAUTHORIZED**.

---

## 1. Project Purpose & Core Mission

SyncPlay Protocol is an open-source, peer-to-peer, server-minimized media synchronization protocol and TypeScript SDK designed to synchronize multi-user video and audio playback across web browsers without a permanent central playback authority, server-side media clock, or fixed cluster leader.

### What SyncPlay IS:
- A distributed systems protocol for decentralized multi-master media playback synchronization.
- A client-side TypeScript SDK intended for direct distribution via npm.
- An extensible, algorithm-replaceable consensus framework separating transport, causal ordering, state machine replication, anti-entropy, and recovery arbitration behind strict runtime interfaces.
- A peer-mesh architecture utilizing lightweight bootstrap servers solely for session formation, peer discovery, and WebRTC signaling exchange.

### What SyncPlay IS NOT:
- It is NOT merely a bespoke "watch-party" front-end web application.
- It is NOT a centralized media relay server or server-clock authoritative broadcast system.
- It is NOT a standard WebRTC video/audio stream broadcaster; media files are loaded independently by each peer (e.g. HTML5 `<video>`, direct URLs, or streaming providers), while SyncPlay synchronizes playback parameters (playhead position, playback rate, paused/playing state, epoch barriers).
- It does NOT rely on WebRTC to provide consensus, ordering, clock synchronization, or reliability guarantees.

---

## 2. Source-of-Truth Hierarchy

When navigating the extensive repository documentation (over 160 Markdown files) and source packages, Gemini Hydrogen 4 must strictly adhere to the following explicit hierarchy of authority:

```
+----------------------------------------------------------------------------------------------------+
| TIER 1: AUTHORITATIVE DECISION DOCUMENTS                                                           |
| Target: docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md (HEAD: 8a13920)          |
| Contains the frozen, normative architectural specifications, invariants, algorithms, and tests.   |
+----------------------------------------------------------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| TIER 2: ACCEPTED & FROZEN ARCHITECTURE SPECIFICATIONS                                              |
| Specs: docs/PHASE7_2_HLD.md, PHASE7_3_*, PHASE7_4_ARCHITECTURE.md, PHASE7_5_ARCHITECTURE.md        |
| Defines the implemented foundations of Phase 0 through Phase 7.5-M4.3.                             |
+----------------------------------------------------------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| TIER 3: VERIFIED REPOSITORY SOURCE CODE & EXECUTED UNIT TESTS                                      |
| Code: packages/sync-engine, packages/protocol, packages/peer-mesh, packages/control-events          |
| Tests: packages/*/__tests__/*.test.ts (Must reflect actual executed repository tests only).       |
+----------------------------------------------------------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| TIER 4: FORMAL CORRECTION REPORTS                                                                  |
| Reports: docs/PHASE7_5_M5_0_R18_R37_CORRECTION_REPORT.md, R36_REPORT.md, R35_REPORT.md, etc.      |
| Detailed historical rationale and audit resolution records explaining why specific rules exist.    |
+----------------------------------------------------------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| TIER 5: SUPPLEMENTARY DESIGN, ROADMAPS & CONTEXT PROMPTS                                          |
| Context: docs/ai-context/*, docs/design/*, README.md, AGENTS.md                                    |
| Explanatory guides and historical context. Cannot override Tier 1 or Tier 2.                      |
+----------------------------------------------------------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| TIER 6: CONVERSATIONAL MEMORY & ASSISTANT SUMMARIES                                                |
| Any summary or assertion not backed by repository evidence must be labeled CONVERSATION-ONLY.      |
+----------------------------------------------------------------------------------------------------+
`

### Core Hierarchy Rules:
- **Actual source code and tests establish implementation behavior:** Verified source code and tests demonstrate executable behavior.
- **Accepted architecture decisions establish approved design:** Normative decision documents establish accepted architectural specifications.
- **Correction reports establish what was claimed and reviewed:** Reports document what was submitted, audited, and approved at each milestone.
- **Historical conversation context is supplementary:** Unrecorded conversation details provide background context only and cannot override repository evidence.
- **Proposed and future behavior must never be presented as implemented:** Architectural designs (including M5.0) and future test specifications (T01–T285) remain strictly design artifacts until authorized and implemented in M5.1.``

---

## 3. Mandatory Document Reading Order for Gemini Hydrogen 4

To acquire the necessary operational and architectural depth without getting overwhelmed by superseded revisions, read the documentation suite in this exact sequence:

1. **`docs/agent-handover/00_START_HERE.md`** (This document)
   *Understand purpose, baselines, boundaries, warnings, and complete the Knowledge Validation Exercise.*
2. **`docs/agent-handover/04_CURRENT_STATE_AND_R38.md`**
   *Understand the exact current repository state, the 8 independent R37 audit findings, and the immediate task (R38).*
3. **`docs/agent-handover/01_SYSTEM_ARCHITECTURE.md`**
   *Understand component boundaries, data flows, causal ordering, anti-entropy, and recovery mechanisms.*
4. **`docs/agent-handover/03_DECISIONS_AND_FAILED_APPROACHES.md`**
   *Understand why previous designs failed, the bugs discovered, and the invariants that must never be violated.*
5. **`docs/agent-handover/02_PHASE_HISTORY_AND_EVIDENCE.md`**
   *Understand the exact boundary between implemented code, tested code, designed specs, and future plans.*
6. **`docs/agent-handover/05_DOCUMENT_INDEX.md`**
   *Consult the categorized index of all 167 repository Markdown files when researching specific historical topics.*
7. **`docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md`** (Sections 1, 6, 8, 12, 15, 16, 19, 21)
   *Study the authoritative normative decision document before drafting R38 corrections.*

---

## 4. Implementation vs. Design Status Partition

Gemini Hydrogen 4 must maintain a strict, uncompromising separation between what is implemented in executable code versus what is designed in architectural decision documents:

| Component / Subsystem | Phase / Milestone | Status | Verified Repository Evidence |
|---|---|---|---|
| Monorepo & Build Scaffold | Phase 0 | **IMPLEMENTED & TESTED** | `package.json`, `pnpm-workspace.yaml`, `tsconfig.base.json` |
| Protocol Schemas & Envelopes | Phase 1 & 7.4 M1 | **IMPLEMENTED & TESTED** | `packages/protocol/src/` (Zod v4 schemas, packet validation) |
| Bootstrap Discovery & Signaling | Phase 2 | **IMPLEMENTED & TESTED** | `services/bootstrap-server/src/` (Express, Socket.IO, CORS, rooms) |
| WebRTC Peer Mesh & DataChannels | Phase 3 | **IMPLEMENTED & TESTED** | `packages/peer-mesh/src/` (`RTCPeerConnection`, generation guards) |
| RTT Measurement Engine | Phase 4 | **IMPLEMENTED & TESTED** | `packages/peer-mesh/src/rtt/` (Moving averages, jitter, freshness) |
| Control Events Layer | Phase 5 | **IMPLEMENTED & TESTED** | `packages/control-events/src/` (Deduplication, pipeline, routing) |
| Baseline SyncEngine | Phase 6 (M1–M5) | **IMPLEMENTED & TESTED** | `packages/sync-engine/src/baseline-sync-engine.ts` |
| Event Ordering & Conflict Engine | Phase 7.3 | **IMPLEMENTED & TESTED** | `packages/sync-engine/src/ordering/`, `conflict/`, `clock/` |
| State Replication & Anti-Entropy | Phase 7.4 (M1–M5) | **IMPLEMENTED & TESTED** | `packages/sync-engine/src/replication/`, `compaction/` |
| Snapshot Chunking & Pipeline | Phase 7.5 (M1–M4.2d) | **IMPLEMENTED & TESTED** | `packages/sync-engine/src/recovery/` (Assembler, pipelines, serializer) |
| Single-Root Installer & Drainer | Phase 7.5 (M4.3a–c) | **IMPLEMENTED & TESTED** | `packages/sync-engine/src/recovery/` (State machine, coordinator, drainer) |
| Multi-Peer Recovery Integration | Phase 7.5 (M4.3d) | **IMPLEMENTED & TESTED** | `packages/sync-engine/src/__tests__/recovery-acceptance-matrix.test.ts` |
| Concurrent Recovery Arbitration | Phase 7.5 (M5.0) | **ARCHITECTURE SPECIFIED** | `docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md` |
| Production M5 Runtime Implementation | Phase 7.5 (M5.1 / M5.1a) | **NOT IMPLEMENTED / BLOCKED** | **ZERO PRODUCTION CODE AUTHORIZED. DO NOT TOUCH CODE.** |

---

## 5. Immediate Next Task: Phase 7.5 M5.0-R18-R38

The outgoing agent has completed Sub-Milestone M5.0-R18-R37 at commit `8a13920`.
An independent architectural audit reviewed the R37 specification and identified **8 specific correctness findings** that must be resolved in **Sub-Milestone M5.0-R18-R38**:

1. **`#replaceCoreStateAtomic` No-Op on Attempt Mismatch:** In R37, if `expectedAttemptToClear` does not match `currentState.activeAttempt`, the method preserved the active attempt but proceeded to update root, gate state, and sequence. In R38, a mismatch must be an absolute no-op: state cannot transition if the attempt expectation fails.
2. **Startup Recovery Leadership Pre-Swap Revalidation:** In `_recoverAuthoritativeRootNoActiveAttempt`, the coordinator must revalidate its leadership context (not stopped, lease valid with guard margin) immediately adjacent to the atomic swap, identical to reconciliation.
3. **Intrinsic Dependency Table Completeness:** Align every built-in operation used in pseudocode with the explicit Intrinsic Dependency Table.
4. **Ordinary-Array Validation Contract:** Enforce ordinary-array input validation matching the claimed ordinary-object trust boundary.
5. **Complete Reconciliation Response Normalization:** Validate and freeze the full reconciliation response record, not merely its identity field.
6. **Strict Lowercase Hex Digest Verification:** Guarantee all digest fields are strictly 64-character lowercase hex strings (`/^[0-9a-f]{64}$/`).
7. **Attempt-Bound Conditional Cleanup:** Bind conditional attempt clearing strictly to exact attempt ownership.
8. **Step-Down Local vs. Durable Distinction:** Clearly separate process-local cleanup from durable uncertain-publication reconciliation evidence.

*See `docs/agent-handover/04_CURRENT_STATE_AND_R38.md` for full operational details.*

---

## 6. Strict Authorization Boundaries

Gemini Hydrogen 4 must observe the following constraints unconditionally:

- **Mode:** STRICTLY DOCUMENTATION-ONLY.
- **Production Code:** ZERO modifications permitted in `packages/*/src/**/*.ts` or `services/*/src/**/*.ts`.
- **Test Code:** ZERO modifications permitted in `packages/**/__tests__/**/*.ts` or test suites.
- **Package Config:** ZERO changes to `package.json`, `pnpm-workspace.yaml`, or `tsconfig*.json`.
- **Milestone Boundary:** Milestone M5.1, including M5.1a, remains **STRICTLY BLOCKED AND UNAUTHORIZED**.
- **No Unprompted Swarms or Subagents:** Do NOT spawn swarms or subagents unless explicitly instructed.
- **Do Not Commit Automatically:** Present diffs and request user approval before executing git commits.

---

## 7. Critical Warnings Against Repeating Historical Mistakes

1. **NEVER use `Uint8Array.prototype.slice()` in custody code:** Under ECMAScript §23.2.5.1, `slice()` queries `source.constructor[Symbol.species]`, allowing untrusted inputs to execute attacker code during defensive copying. Always use pristine allocation `new CapturedUint8Array(length)` and captured `%TypedArray%.prototype.set`.
2. **NEVER evaluate `Object.getPrototypeOf(val) !== Uint8Array.prototype`:** Global `Uint8Array.prototype` can be monkey-patched post-initialization. Always compare against module-captured `capturedUint8ArrayPrototype = CapturedUint8Array.prototype`.
3. **NEVER use `Array.prototype.push` when cloning arrays:** Use pre-sized destination arrays `new Array(len)` and assign via index.
4. **NEVER hash a mutable external root reference before cloning:** External callers can mutate references between hashing and adoption. Always deep-clone into a private candidate BEFORE computing the SHA-256 digest (`deepCloneAndFreezeValue(root)`).
5. **NEVER adopt store roots without re-checking leadership eligibility:** Always call `assertPostAwaitEligibility(attempt)` immediately prior to atomic installation to fence stale coordinators that lost leadership while awaiting I/O.
6. **NEVER use wall-clock timestamps for causal ordering:** Physical clocks drift and jump. Use Lamport logical timestamps with monotonic peer ID tie-breaking.
7. **NEVER confuse `messageId` with `logicalEventId`:** `messageId` identifies a single physical transmission over transport; `logicalEventId` identifies the immutable operation across all retries.

---

## 8. Knowledge Validation Exercise for Gemini Hydrogen 4

Before modifying any project documentation or proposing R38 edits, Gemini Hydrogen 4 must review and be prepared to answer the following 25 architectural questions. An incoming agent that cannot explain these failure scenarios does not possess sufficient understanding to work on the SyncPlay Protocol.

### Questions

#### Architecture & Topology
1. Why does SyncPlay Protocol use a bootstrap server, and why is that server strictly forbidden from maintaining playback state truth?
2. What distributed systems guarantees does WebRTC provide, and which guarantees must the SyncEngine provide itself?
3. What is the fundamental difference between `messageId` and `logicalEventId` in `packages/protocol`?
4. Why does the protocol distinguish between `peerId`, `socketId`, and `connectionGeneration`?

#### Causal Ordering & Clocks
5. Why are wall-clock timestamps (`Date.now()`) rejected as a globally reliable ordering key in SyncPlay?
6. How does the Lamport clock tie-breaking algorithm ensure total ordering across concurrent operations?
7. What is the difference between a peer's replication vector ($V_{rep}$) and its causal context ($C_{rep}$)?
8. What is a "sparse gap" in the operation log, and why must the engine not stall live playback when a non-causal gap is detected?

#### State Replication & Anti-Entropy
9. How does Phase 7.4 anti-entropy detect log divergence between peers without transmitting the entire operation log?
10. What is compaction, and how does the compaction frontier protect against fetching already-compacted history?
11. Why does the repair request pipeline use bounded batching and backoff rather than unbounded flooding?

#### Snapshot Transfer & Quarantine
12. Why must incoming snapshots be placed into a quarantine buffer rather than installed directly into the engine state?
13. What is the "single-root atomic snapshot installer", and why can state transition never occur in piecemeal chunks?
14. How does the quarantine drainer prevent concurrent live operations from interleaving with drained operations during state restoration?

#### Recovery Arbitration & Distributed Fencing
15. In Phase 7.5 M5.0, what are the three independent conditions that govern custody arbitration?
16. What is a "Level 3 Fencing Proof", and why is an absent database record insufficient to prove non-commitment?
17. What are the eight canonical dimensions of the `PublicationIdentity` tuple, and why must all eight be compared for reconciliation?
18. Why must `RECONCILED_COMMITTED` and `NOT_COMMITTED_FINAL` responses strictly discriminate between `publicationIdentity` and `attemptedIdentity`?

#### JavaScript Runtime & ECMAScript Semantics
19. Explain how ECMAScript `TypedArray.prototype.slice()` enables arbitrary user code execution via `Symbol.species`, and how R36 eliminated this vulnerability.
20. Why is `Object.getPrototypeOf(val) !== Uint8Array.prototype` unsafe in an environment where global built-ins may be tampered with post-initialization?
21. How does the intrinsic allocation probe `try { new CapturedUint8Array(buffer, 0, 0); } catch { ... }` detect detached ArrayBuffers deterministically without relying on `byteLength === 0`?
22. Why must array cloning in custody inspect elements via `Object.getOwnPropertyDescriptor` rather than reading `arr[i]`?
23. Why is defining own properties named `'__proto__'` hazardous when using standard object assignment, and how does `Object.defineProperty` prevent prototype mutation?

#### Operational & Milestone Governance
24. Explain the difference between Phase 7.5 Sub-Milestones M5.0 and M5.1. Which one is authorized?
25. Explain the two remaining architectural bugs in R37 regarding `#replaceCoreStateAtomic` attempt mismatch handling and startup recovery leadership revalidation.

---

## 9. Validation Exercise Answer Key & Evaluation Rubric

### Answers

1. **Bootstrap Server Authority Boundary:** The bootstrap server handles WebRTC signaling, room membership, and initial peer discovery. It is strictly forbidden from maintaining playback truth to preserve the server-minimized, decentralized research model: if the bootstrap server crashes or partitions, connected peers must continue playing in sync autonomously.
2. **WebRTC Non-Guarantees:** WebRTC provides point-to-point UDP-based transport, encryption (DTLS/SRTP), and SCTP DataChannels. It does NOT provide multi-peer consensus, total event ordering, causal delivery, clock synchronization, or persistence. The SyncEngine must provide all higher-level distributed systems semantics.
3. **`messageId` vs `logicalEventId`:** `messageId` represents a single physical transmission attempt over the network. If a packet is dropped and re-sent, the retransmission receives a NEW `messageId`. `logicalEventId` identifies the immutable operation itself and remains IDENTICAL across all retransmissions, enabling deduplication.
4. **Peer Identity vs Connection State:** `peerId` is the durable logical identity of a user across sessions. `socketId` is the ephemeral transport connection to the signaling server. `connectionGeneration` is a monotonic counter incremented on each reconnect to discard stale, in-flight signaling messages from prior connections.
5. **Rejection of Wall-Clock Timestamps:** Local physical clocks drift, experience NTP synchronization steps, and have arbitrary offsets. Using wall clocks causes causal inversions (an effect having an earlier timestamp than its cause) and split-brain playback divergence.
6. **Lamport Deterministic Tie-Breaking:** Operations carry a monotonic Lamport timestamp $L$. When comparing concurrent operations with identical Lamport timestamps ($L_A = L_B$), total ordering is deterministically resolved using a lexicographical tie-break on the originating author's unique identifier: $\langle L_A, 	ext{authorId}_A
angle < \langle L_B, 	ext{authorId}_B
angle$.
7. **$V_{rep}$ vs $C_{rep}$:** The replication vector $V_{rep}[P]$ records the highest contiguous sequence number received and applied from peer $P$. The causal context $C_{rep}[P]$ includes all known sequence numbers, including non-contiguous operations stored in the pending queue awaiting missing causal dependencies.
8. **Sparse Gaps:** A sparse gap occurs when operation sequence $N+2$ is received while sequence $N+1$ is missing. If $N+2$ does not causally depend on $N+1$, live playback must continue uninterrupted while the anti-entropy subsystem fetches $N+1$ in the background.
9. **Anti-Entropy Digest Exchange:** Peers periodically exchange compact state digests containing their replication vectors ($V_{rep}$) and range fingerprints (Merkle or XOR polynomial hashes). If digests match, logs are identical; if they diverge, peers compute exact sequence deltas and issue targeted repair requests.
10. **Compaction Frontier:** Compaction truncates old, immutable operation logs into baseline snapshots to bound memory growth. The compaction frontier records the highest sequence included in the snapshot. A peer cannot request operations prior to this frontier; it must instead fetch the complete snapshot.
11. **Repair Request Backpressure:** Unbounded repair flooding causes network congestion collapse and head-of-line blocking on DataChannels. The pipeline enforces bounded concurrency, exponential backoff, and deduplication of pending repair intervals.
12. **Quarantine Buffer Rationale:** An incoming snapshot represents untrusted foreign state. Directly installing it could crash the engine or overwrite valid local history if the snapshot is corrupted or superseded. The quarantine buffer isolates the snapshot while verifying integrity, authorization signatures, and epoch bounds.
13. **Single-Root Atomic Installer:** Snapshot installation must swap the entire engine state (state, vector, logs, pending queues) in a single synchronous tick. If applied piecemeal, concurrent events arriving during installation would observe a corrupted, half-migrated state machine.
14. **Quarantine Drainer Mutual Exclusion:** The drainer acquires an exclusive custody gate latch (`BARRIER_PENDING` / `RECONCILING_CUSTODY`). Live inbound events are redirected to a temporary buffer until the quarantine drain and state reconciliation complete.
15. **Three Independent Conditions in M5.0:**
    - (1) Execution Outcome (whether the operation Promise resolved or rejected).
    - (2) Recovery Custody (whether the drainer or store owns custody).
    - (3) Settlement Barrier (whether the latch pin is held, pending, or released with evidence).
16. **Level 3 Fencing Proof:** In distributed systems with asynchronous networks, a record's absence from a database query does not prove the transaction was never committed (it might be in-flight, partitioned, or delayed). Level 3 non-commitment proof requires an explicit, durable, terminal tombstone (`TERMINAL_ATTEMPT_FENCED`) that actively fences in-flight writes.
17. **Eight Canonical Dimensions of PublicationIdentity:**
    $\langle 	ext{clusterTerm}, 	ext{bootGeneration}, 	ext{bootInstanceId}, 	ext{publicationSequence}, 	ext{attemptId}, 	ext{candidateRootDigest}, 	ext{expectedPriorSequence}, 	ext{expectedPriorRootDigest}
angle$. All eight dimensions must match to guarantee that the store response corresponds to the exact in-flight attempt context.
18. **Strict Response Identity Discrimination:** `RECONCILED_COMMITTED` proves a commit occurred and must carry `publicationIdentity`. `NOT_COMMITTED_FINAL` proves terminal non-commitment and must carry `attemptedIdentity`. Mixing or omitting these fields indicates a malformed or corrupted store adapter.
19. **Species Constructor Elimination:** ECMAScript `TypedArray.prototype.slice()` looks up `source.constructor[Symbol.species]`. If a hostile object overrides `constructor` or `Symbol.species`, executing `slice()` executes attacker code. R36 eliminated `slice()`, replacing it with `new CapturedUint8Array(length)` (pristine constructor) and `%TypedArray%.prototype.set` (raw byte copy).
20. **Captured Prototype Invariant:** If code evaluates `Object.getPrototypeOf(val) !== Uint8Array.prototype`, a malicious script can replace `globalThis.Uint8Array.prototype = {}` post-initialization, causing subsequent checks to validate against the attacker's object. R37 captured `capturedUint8ArrayPrototype` at module load.
21. **Intrinsic Allocation Probe for Detached Buffers:** Calling `new CapturedUint8Array(buffer, 0, 0)` invokes ECMAScript §23.2.5.1 `AllocateTypedArray`. If `buffer` is detached, it throws `TypeError` unconditionally, even for zero offset and length. If the buffer is a valid zero-length buffer (`new ArrayBuffer(0)`), it succeeds without throwing.
22. **Descriptor-Based Array Inspection:** Accessing array elements via `arr[i]` executes getter traps if `arr` has accessor properties. `Object.getOwnPropertyDescriptor(arr, 'i')` inspects the descriptor directly, allowing detection of accessors (`desc.get !== undefined`) and non-enumerable elements without executing user code.
23. **Safe Own-Property Creation for `__proto__`:** Assigning `obj['__proto__'] = val` invokes `Object.prototype.__proto__` setter, altering the object's prototype. Using `Object.defineProperty(obj, '__proto__', { value: val, ... })` creates an ordinary own data property named `'__proto__'` without invoking the prototype setter.
24. **M5.0 vs M5.1 Authorization:** M5.0 is the architectural decision and formal specification document. M5.1 is the production runtime implementation. M5.0 is active and authorized; M5.1 is **STRICTLY BLOCKED AND UNAUTHORIZED**.
25. **R37 Review Bugs to be Fixed in R38:**
    - Bug 1: `#replaceCoreStateAtomic` currently updates root, gate, and sequence even when `expectedAttemptToClear` mismatches `currentState.activeAttempt`. On mismatch, it must perform a complete no-op.
    - Bug 2: `_recoverAuthoritativeRootNoActiveAttempt` validates leadership at the start but does not revalidate leadership immediately adjacent to the atomic swap. Stale coordinators that lose leadership during candidate cloning could adopt roots.
