# SyncPlay Protocol — Architectural Decisions & Failed Approaches Archive

**Document ID:** `docs/agent-handover/03_DECISIONS_AND_FAILED_APPROACHES.md`
**Target Recipient:** Gemini Hydrogen 4
**Authoring Agent:** Outgoing Long-Running Lead Systems Architect
**Current Baseline Commit:** `8a13920` (M5.0-R18-R37)
**Parent Baseline Commit:** `2813762` (M5.0-R18-R36)
**Status:** HISTORICAL REASONING, FAILURE ANALYSIS & ARCHITECTURAL INVARIANTS

---

## 1. Executive Purpose

In long-running distributed systems projects, incoming agents frequently reintroduce previously rejected designs or repeat subtle correctness bugs because they see only the final rules without understanding the **concrete failures that forced those rules into existence**.

This document records the critical architectural failures, race conditions, ECMAScript runtime pitfalls, and rejected alternatives discovered across Phases 0 through 7.5. **Gemini Hydrogen 4 must treat these lessons as frozen constraints.**

---

## 2. Core Protocol & Distributed Systems Failures

### 2.1 Event Identity vs. Transport Message Identity (`logicalEventId` vs. `messageId`)
- **Initial Flawed Design:** The protocol originally used a single `id` field in the message envelope to identify both the network packet and the logical playback operation.
- **Why It Failed:** In an unreliable WebRTC network, packets drop. When the transport retransmitted an unacknowledged event, the receiver’s deduplication cache observed the same `id` and dropped it. Conversely, if the sender generated a new `id` on retransmission, the receiver treated it as a distinct operation, causing double seeks or duplicate pause toggles.
- **The Authoritative Correction (Decision D8, Commit `b20c36b`):** Separated identity into two orthogonal fields in `ProtocolMessage`:
  - `messageId: string`: A unique UUID generated fresh for every single physical packet transmission over transport.
  - `logicalEventId: string`: A stable UUID identifying the immutable logical operation, preserved identically across all retransmissions, gossip hops, and repairs.
- **Frozen Invariant:** Deduplication caches and state logs MUST key exclusively on `logicalEventId`. Network telemetry and transport acks key on `messageId`.

---

### 2.2 Author Identity vs. Transport Supplier Identity
- **Initial Flawed Design:** In Phase 7.2, the receiver authenticated operations using the `senderPeerId` from the transport envelope.
- **Why It Failed (Phase 7.3 Audit):** In a multi-peer mesh, peers forward operations on behalf of partitioned or indirect peers (gossip / repair). If peer $B$ forwards an operation originally created by peer $A$, checking the signature against the transport supplier ($B$) fails because $B$ did not author the operation. If the check is loosened to trust the supplier, malicious peer $B$ can spoof arbitrary operations from peer $A$.
- **The Authoritative Correction (Phase 7.3-R3 / R5-G, Commit `e49b81a`):** Explicitly separated:
  - `authorPeerId`: The permanent author identity bound to the operation payload and author cryptographic signature.
  - `supplierPeerId`: The immediate transport neighbor delivering the packet.
- **Frozen Invariant:** Cryptographic signatures and Lamport sequences are validated against `authorPeerId`. Transport rate limiting and capability tokens are validated against `supplierPeerId`.

---

### 2.3 Causal Context ($C_{rep}$) vs. Contiguous Replication Vector ($V_{rep}$)
- **Initial Flawed Design:** The engine tracked received state using a single vector clock $V[P]$.
- **Why It Failed:** In asynchronous networks, packets arrive out of order (e.g. sequence 5 arrives before sequence 4). If $V[P]$ was updated to 5, the engine lost track of missing sequence 4, causing permanent state divergence. If $V[P]$ was held at 3 until 4 arrived, the engine stalled processing sequence 5 even when sequence 5 had no causal dependency on sequence 4.
- **The Authoritative Correction (Phase 7.4-M2, Commit `2224f6d`):** Separated contiguous history from pending history:
  - $V_{rep}[P] = k$: Guarantees that ALL operations up to $k$ from peer $P$ have been contiguously received, verified, and applied.
  - $C_{rep}[P]$: The causal context containing all known sequence numbers, including sparse non-contiguous operations stored in the pending queue.
- **Frozen Invariant:** $V_{rep}$ advances ONLY contiguously ($k \to k+1$). Non-causal sparse gaps trigger background repair without stalling independent playback events.

---

### 2.4 Wall-Clock Timestamps vs. Lamport Logical Clocks
- **Initial Flawed Design:** Early prototypes used `Date.now()` to determine which playback operation "won" in a conflict (Last-Write-Wins).
- **Why It Failed:** Browser physical clocks are never synchronized. A user whose system clock is 2 seconds fast permanently overwrites all playback actions from other users. During NTP sync steps or daylight saving shifts, physical clocks jump backwards, causing causal inversions.
- **The Authoritative Correction (Phase 6 M1 / Phase 7.3, Commit `d4d0c1a`):** Replaced wall-clock timestamps with Lamport logical clocks with deterministic tie-breaking:
  $$\langle L_E, \text{authorId}_E, \text{seq}_E \rangle$$
- **Frozen Invariant:** Physical wall-clock time is strictly prohibited as a state-ordering key.

---

### 2.5 Compaction Frontier Truncation Holes
- **Initial Flawed Design:** A node compacting its log deleted operations older than 10 seconds.
- **Why It Failed:** A lagging peer reconnecting after 15 seconds issued a `REPAIR_REQUEST` for sequence range $[100 \dots 150]$. The compacted node no longer had those operations and returned an empty batch. The requester assumed it was up to date, silently corrupting its playback position.
- **The Authoritative Correction (Phase 7.4-M3, Commit `5d151e7`):** Introduced explicit compaction frontiers ($F_{comp}$):
  - Every snapshot binds the exact sequence frontier $F_{comp}$.
  - Any repair request covering sequences $\le F_{comp}$ receives an explicit `RANGE_ALREADY_COMPACTED` error, forcing the peer to abort repair and initiate a full snapshot recovery.
- **Frozen Invariant:** Nodes must never silently return empty batches for pruned ranges.

---

### 2.6 Split-Brain State Injection via Unfenced Membership Epochs
- **Initial Flawed Design:** In early Phase 7.5 recovery, when a peer reconnected, it immediately broadcast its last known state to the room.
- **Why It Failed:** If the peer was disconnected during a room epoch transition (e.g. media URL changed, new playlist item loaded), broadcasting its stale state from the old epoch overwrote the active epoch's state, causing the room to jump back to old videos.
- **The Authoritative Correction (Phase 7.5-M2, Commit `6fddcf9`):** Introduced membership epoch fencing:
  - State roots and operations are bound to an immutable `epochId` and `clusterTerm`.
  - Operations from prior epochs are discarded (`STALE_EPOCH_REJECTED`).
  - Operations from future epochs are placed in the `FutureEpochBuffer` until the local node receives the epoch transition certificate.

---

## 3. Snapshot Recovery & Arbitration Failures

### 3.1 Conflation of Transaction Execution, Recovery Custody, and Settlement Barrier
- **Initial Flawed Design (Pre-R18):** Early M5 recovery treated store publication as a single atomic Promise. If the Promise timed out, the coordinator assumed the operation failed and immediately unlocked the synchronization latch.
- **Why It Failed:** In distributed networks, a timed-out Promise does NOT mean the write failed; the write may be in-flight and commit milliseconds later. If the coordinator unlocks the latch and allows Attempt 2 to start, Attempt 1's late commit collides with Attempt 2, causing split-brain custody corruption.
- **The Authoritative Correction (Phase 7.5 M5.0-R18, Commit `74d9440`):** Enforced the strict separation of three independent conditions:
  1. Execution Outcome (Resolved / Rejected / Unconfirmed).
  2. Recovery Custody (`DRAINER_HELD` / `STORE_HELD` / `IN_FLIGHT`).
  3. Settlement Barrier (`HELD` / `PENDING` / `RELEASED_WITH_EVIDENCE`).
- **Frozen Invariant:** A timed-out publication attempt MUST latch the gate in `RECONCILING_CUSTODY`. Custody can only be reclaimed after obtaining definitive Level 3 evidence.

---

### 3.2 The "Absent Database Record" Fallacy (Level 3 Fencing Proofs)
- **Initial Flawed Design (R28–R31):** When reconciling an uncertain publication attempt, the coordinator queried the store. If the store returned "no commit found", the coordinator concluded the attempt was aborted and rolled back.
- **Why It Failed (R31 Review Blocker):** An absent record does not prove non-commitment unless the store provides linearizable fencing. An in-flight request delayed in a network queue could arrive at the store *after* the query and commit successfully.
- **The Authoritative Correction (Phase 7.5 M5.0-R32 / R33, Commits `2dfc2d1`, `8347e5c`):** Replaced passive queries with active terminal fencing:
  - Non-commitment requires a persisted `TERMINAL_ATTEMPT_FENCED` tombstone bound to the complete publication identity tuple.
  - The tombstone atomically fences the sequence number in the store consensus log, guaranteeing that delayed in-flight attempts will be rejected by the store.
- **Frozen Invariant:** Passive absence of a record is never evidence of non-commitment. Fencing must be actively and durably established.

---

### 3.3 Truncated & Loose Publication Identity Comparison
- **Initial Flawed Design (R34):** Reconciliation compared only `publicationSequence` and `candidateRootDigest`.
- **Why It Failed (R35 Review Blocker):** If a coordinator stepped down, rebooted, and generated a new attempt with the same sequence number, comparing only sequence and digest could match a stale attempt from a previous term or boot instance.
- **The Authoritative Correction (Phase 7.5 M5.0-R36 / R37, Commits `2813762`, `8a13920`):** Mandated the 8-dimensional `PublicationIdentity` tuple:
  $$\langle \mathbf{clusterTerm}, \mathbf{bootGeneration}, \mathbf{bootInstanceId}, \mathbf{publicationSequence}, \mathbf{attemptId}, \mathbf{candidateRootDigest}, \mathbf{expectedPriorSequence}, \mathbf{expectedPriorRootDigest} \rangle$$
  All 8 fields must be normalized (`normalizePublicationIdentity`) and verified for exact equality (`publicationIdentityEquals`).
- **Frozen Invariant:** Any identity mismatch fails closed immediately into `RECONCILING_CUSTODY`.

---

### 3.4 Store Reference Mutation Race (Clone-Before-Hash)
- **Initial Flawed Design (R35):** When the store returned an authoritative root during reconciliation, the coordinator computed the SHA-256 digest on the returned object, verified the hash, and then deep-cloned it into local storage.
- **Why It Failed (R36 Review Blocker):** In asynchronous JavaScript runtimes, if the store adapter (or another asynchronous microtask) retained a reference to the returned object, it could mutate properties *after* the SHA-256 digest was computed but *before* deep-cloning completed. The coordinator would install a mutated candidate whose content no longer matched the verified hash.
- **The Authoritative Correction (Phase 7.5 M5.0-R37, Commit `8a13920`):** Mandated **Universal Clone-Before-Hash Adoption**:
  - The coordinator defensively deep-clones store-returned roots into private candidates (`deepCloneAndFreezeValue`) BEFORE computing the SHA-256 digest or validating schema.
  - **The candidate hashed is strictly the candidate installed.**

---

### 3.5 Superseded Attempt State Adoption Race
- **Initial Flawed Design (R36):** An asynchronous reconciliation attempt awaited store I/O. While waiting, the coordinator lease expired, renewed, and registered a new active attempt. When the first attempt’s Promise finally resolved, it adopted its root into local state.
- **Why It Failed (R37 Review Blocker):** The delayed attempt overwrote newer state established by the second attempt.
- **The Authoritative Correction (Phase 7.5 M5.0-R37, Commit `8a13920`):**
  - Active attempt contexts are immutable runtime records.
  - `assertPostAwaitEligibility(attempt)` verifies coordinator not stopped, term matches, lease is valid, and `attempt === this.#state.activeAttempt`.
  - Conditional cleanup via `clearActiveAttemptIfMatches(expectedAttemptId)` ensures delayed rejections cannot clear newer registered attempts.

---

### 3.6 Torn State Reads via Sequential Field Assignment
- **Initial Flawed Design (R36):** State updates in `reconcileAuthoritativeCustody` assigned `#custodyRoot = nextRoot`, then `#custodyGateState = 'ACTIVE'`, then `#publicationSequence = nextSeq`.
- **Why It Failed (R37 Review Blocker):** If an observer inspected coordinator properties or an exception was thrown between assignments, observers could witness an updated root with an obsolete gate state, causing torn reads.
- **The Authoritative Correction (Phase 7.5 M5.0-R37, Commit `8a13920`):** Consolidated all core coordinator state into a single immutable `CoordinatorCustodyState` record. Updates execute synchronously via `#replaceCoreStateAtomic`, swapping the reference in a single atomic assignment.

---

## 4. JavaScript Runtime & ECMAScript Semantics Pitfalls

### 4.1 ECMAScript `TypedArray.prototype.slice()` Species Constructor Exploit
- **The Vulnerability (R35 Blocker A):** R35 used `Reflect.apply(Uint8Array.prototype.slice, source, [0])` for defensive byte copying. Under ECMAScript §23.2.5.1, `slice()` invokes `species`: it accesses `source.constructor[Symbol.species]`. If untrusted code passes an object with a getter on `constructor` or `Symbol.species`, executing `slice()` dispatches to arbitrary user code during what was supposed to be a safe internal copy.
- **The Authoritative Correction (R36-A, Commit `2813762`):** Eliminated `slice()` completely. Replaced with explicit allocation using the captured pristine constructor `new CapturedUint8Array(length)` and raw byte copying via captured `%TypedArray%.prototype.set`.
- **Frozen Invariant:** Never call `slice()` on untrusted TypedArrays.

---

### 4.2 Dynamic Prototype Inspection & Monkey-Patching
- **The Vulnerability (R36 Blocker):** R36 evaluated `Object.getPrototypeOf(val) !== Uint8Array.prototype`. If host application code monkey-patched `globalThis.Uint8Array.prototype = {}` post-initialization, subsequent prototype validations evaluated against the tampered object.
- **The Authoritative Correction (R37-A, Commit `8a13920`):** Captured `capturedUint8ArrayPrototype = CapturedUint8Array.prototype` once at module load. All checks compare against this captured reference.
- **Frozen Invariant:** Never access `.prototype` dynamically on global constructors post-initialization.

---

### 4.3 Ambiguous Detached ArrayBuffer Detection
- **The Vulnerability (R36 Blocker):** In runtimes lacking `ArrayBuffer.prototype.detached`, code checked `buffer.byteLength === 0`. However, a valid zero-length buffer (`new ArrayBuffer(0)`) also has `byteLength === 0`, causing legitimate empty byte arrays to be falsely rejected as detached.
- **The Authoritative Correction (R37-A, Commit `8a13920`):** Introduced the intrinsic allocation probe fallback:
  ```typescript
  try {
    new CapturedUint8Array(buffer, 0, 0);
  } catch {
    throw new TypeError('Uint8Array backing ArrayBuffer is detached');
  }
  ```
  Under ECMAScript §23.2.5.1 `AllocateTypedArray`, invoking `new Uint8Array(buffer, 0, 0)` throws `TypeError` if `buffer` is detached, even with length 0, but succeeds on legitimate zero-length buffers.

---

### 4.4 Array Property Getter Traps & `push` Tampering
- **The Vulnerability (R36 Blocker):** Reading `arr[i]` invokes getter traps if `arr` defines an accessor property at that index. Calling `arr.push()` invokes `Array.prototype.push`, which could be monkey-patched.
- **The Authoritative Correction (R37-B, Commit `8a13920`):** Implemented descriptor-based array cloning:
  - Validates `length` via own descriptor.
  - Checks every index $0 \le i < length$ via `Object.getOwnPropertyDescriptor(arr, String(i))`, rejecting accessors (`desc.get !== undefined`) without invoking getters.
  - Pre-sizes destination array `new Array(len)` and assigns via index `clone[i] = ...`, eliminating `Array.prototype.push`.

---

### 4.5 Prototype Pollution via Own Property Named `'__proto__'`
- **The Vulnerability (R29 Blocker):** Cloning an object with `clone['__proto__'] = val` invokes `Object.prototype.__proto__` setter, altering `clone`'s prototype to `val` instead of creating an own property.
- **The Authoritative Correction (R30-2 / R37-B, Commit `8a13920`):** All own properties are defined strictly via module-captured `capturedDefineProperty(clone, key, { value, writable: true, enumerable: true, configurable: true })`.
- **Frozen Invariant:** Never use bare property assignment `obj[key] = val` when copying untrusted keys.
