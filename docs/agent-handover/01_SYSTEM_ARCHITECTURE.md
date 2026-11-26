# SyncPlay Protocol — Complete System Architecture Specification

**Document ID:** `docs/agent-handover/01_SYSTEM_ARCHITECTURE.md`
**Target Recipient:** Gemini Hydrogen 4
**Authoring Agent:** Outgoing Long-Running Lead Systems Architect
**Current Baseline Commit:** `8a13920` (M5.0-R18-R37)
**Parent Baseline Commit:** `2813762` (M5.0-R18-R36)
**Status:** ARCHITECTURAL SPECIFICATION & SYSTEM REFERENCE

---

## 1. Problem Statement & Research Motivation

### 1.1 The Decentralized Playback Synchronization Problem
Synchronizing continuous media playback (video and audio) among multiple distributed participants in web browsers has historically relied on **centralized media clock authorities**. In traditional architectures (e.g. Syncplay desktop, Teleparty, or hosted watch-party backends):
1. A central playback server acts as the absolute authority, maintaining a master playhead clock.
2. Clients transmit intent (pause, play, seek) to the server.
3. The server orders operations, stamps an authoritative wall-clock execution time, and broadcasts state updates to all participants.

While conceptually straightforward, this centralized model exhibits major systemic drawbacks:
- **Server Infrastructure Cost & Operational Burden:** The server must maintain persistent stateful connections and compute playback state for millions of concurrent rooms.
- **Latency Inefficiency:** Operations between two geographically proximate peers must travel back and forth to a distant central server, causing visible playback stutter and lag.
- **Single Point of Failure & Partition Vulnerability:** If the central server becomes unreachable, crashes, or is rate-limited, synchronization collapses completely across all active rooms.

### 1.2 The SyncPlay Research Goal
SyncPlay Protocol addresses a fundamental distributed systems question:
**Can multiple untrusted web browser peers achieve robust, low-latency, causal playback state convergence across lossy, asynchronous, and partitioned peer-to-peer networks without a permanent central playback authority, server-side media clock, or fixed cluster leader?**

To solve this, SyncPlay designs a **server-minimized, leaderless, multi-master replication protocol** built directly on top of browser-native WebRTC DataChannels, separating ephemeral session formation from persistent, peer-driven state machine replication.

---

## 2. Goals and Non-Goals

### Goals
- **Server-Minimized Coordination:** Utilize a lightweight bootstrap server strictly for room formation, peer discovery, and WebRTC signaling exchange. The bootstrap server NEVER stores, modifies, or validates playback state.
- **Leaderless Peer Mesh:** Any connected peer can initiate playback actions (play, pause, seek, rate change). State convergence is achieved deterministically through decentralized causal ordering, replication vectors, and anti-entropy.
- **Replaceable Consensus & State Engine:** Design the protocol around rigid interface boundaries (`SyncEngine`, `ControlEventService`, `PeerMesh`, `RttService`) so the underlying synchronization or consensus algorithms can be swapped without modifying transport or application code.
- **Causal Consistency with Total Deterministic Ordering:** Guarantee that operations causally dependent on prior operations are applied in order, while concurrent operations resolve deterministically via Lamport logical timestamps and author tie-breaking.
- **Autonomous Partition Healing & Compaction:** Enable partitioned or lagging peers to discover missing operation history via compact state digests, request bounded repair batches, and restore authoritative state via encapsulated snapshots.

### Non-Goals
- **Universal Peer-to-Peer Video Streaming:** SyncPlay does NOT transmit raw audio/video streams over WebRTC. Media files are loaded independently by each peer (via standard URLs, HTML5 `<video>`, or streaming services); SyncPlay synchronizes the *control parameters* of the player.
- **Byzantine Fault Tolerance for Large Public Networks:** SyncPlay assumes a cooperative peer-mesh model within private or authenticated rooms. It protects against message corruption, reordering, duplicate delivery, network partitions, and malicious payload tampering, but does not implement full BFT consensus (e.g. PBFT / Raft / Paxos) across thousands of untrusted nodes.
- **Arbitrary Large-Scale Meshes:** The initial transport slice targets small-to-medium rooms ($N \le 16$) using a full or semi-full WebRTC mesh ($O(N^2)$ DataChannels). Scaling to hundreds of peers is deferred to future hierarchical or gossip-overlay phases.

---

## 3. High-Level System Architecture & Component Boundaries

```
+----------------------------------------------------------------------------------------------------+
|                                    APPLICATION / SDK INTEGRATION LAYER                             |
|                                                                                                    |
|  +----------------------------------------------------------------------------------------------+  |
|  |                 Public SyncPlay SDK (RoomClient, MediaAdapter, PlaybackSyncHook)             |  |
|  +-----------------------------------------------^----------------------------------------------+  |
|                                                  | Events / State Change Callbacks
|  +-----------------------------------------------v----------------------------------------------+  |
|  |                                  CORE SYNC ENGINE SUBSYSTEM                                  |  |
|  |                                                                                              |  |
|  |  +---------------------------+  +---------------------------+  +--------------------------+  |  |
|  |  |   Control Events Layer    |  |       SyncEngine          |  |   Recovery Coordinator   |  |  |
|  |  | - Intent Validation       |  | - Lamport / Vector Clocks  |  | - State Machine          |  |  |
|  |  | - 1000-op Deduplication   |  | - Ordered Operation Log   |  | - Quarantine Buffer      |  |  |
|  |  | - Outbound Rate Limiting  |  | - Conflict Resolution     |  | - Inbound/Outbound Pipe  |  |  |
|  |  +-------------+-------------+  +-------------+-------------+  +-------------+------------+  |  |
|  |                |                              |                              |               |  |
|  |                +------------------------------+------------------------------+               |  |
|  |                                               |                                              |  |
|  |                                 +-------------v-------------+                                |  |
|  |                                 |    Anti-Entropy Manager   |                                |  |
|  |                                 | - Replication Vectors     |                                |  |
|  |                                 | - Sparse Gap Tracking     |                                |  |
|  |                                 | - Repair Pipeline (M2/M3) |                                |  |
|  |                                 +-------------+-------------+                                |  |
|  +-----------------------------------------------|----------------------------------------------+  |
|                                                  | Inbound / Outbound Protocol Envelopes
|  +-----------------------------------------------v----------------------------------------------+  |
|  |                                   PEER TRANSPORT & SIGNALING                                 |  |
|  |                                                                                              |  |
|  |  +-----------------------------------+              +-------------------------------------+  |  |
|  |  |             Peer Mesh             |              |           Bootstrap Client          |  |  |
|  |  | - RTCPeerConnection Lifecycle    |              | - Room Join / Leave / Heartbeat     |  |  |
|  |  | - SCTP DataChannels               |<------------>| - WebSocket Signaling Relay         |  |  |
|  |  | - RTT Moving Average Engine      |              | - Connection Generation Guards      |  |  |
|  |  +-----------------+-----------------+              +------------------+------------------+  |  |
+-----------------------|---------------------------------------------------|------------------------+
                        | WebRTC DataChannels (Peer-to-Peer)                | WebSocket / HTTPS
                        v                                                   v
           +--------------------------+                        +--------------------------+
           |       Remote Peers       |                        |     Bootstrap Server     |
           |  (WebRTC Mesh Network)   |                        | (Discovery & Signaling)  |
           +--------------------------+                        +--------------------------+
```

---

## 4. Package Structure and Concrete Responsibilities

The monorepo contains four core packages and one backend service:

### 4.1 `packages/protocol` (Shared Schemas & Envelopes)
- **Role:** The authoritative, versioned definition of all protocol message envelopes, payload schemas, and serialization formats.
- **Dependencies:** Zod v4 for runtime type validation.
- **Key Primitives:**
  - `ProtocolMessage<T>`: The universal message envelope containing `protocolVersion`, `messageType`, `sessionId`, `senderPeerId`, `messageId`, `logicalEventId`, and `payload`.
  - **Envelope Distinction:** `messageId` (UUID identifying a single network packet transmission) is strictly distinct from `logicalEventId` (UUID identifying the immutable logical playback operation). Retransmitted operations retain the identical `logicalEventId` but receive a new `messageId`.
  - **Payload Size Limits:** Independent byte-length enforcement (default 64 KB limit per message; snapshot chunks up to 1 MB bounded chunking).

### 4.2 `services/bootstrap-server` (Signaling & Membership Relay)
- **Role:** Ephemeral session coordination and peer discovery.
- **Stack:** Node.js, Express, Socket.IO.
- **Responsibilities:**
  - Session and room lifecycle (create, join, leave, list peers).
  - WebRTC signaling relay (SDP Offer/Answer exchange, ICE candidates).
  - CORS middleware and generation guards (`connectionGeneration`).
  - Strict Boundary: The bootstrap server has ZERO knowledge of playback timestamps, video URLs, or playback state.

### 4.3 `packages/peer-mesh` (WebRTC Connection Management & RTT)
- **Role:** Manages browser-native WebRTC peer connections and SCTP DataChannels.
- **Responsibilities:**
  - `RTCPeerConnection` lifecycle management with automatic renegotiation and ICE candidate handling.
  - Multi-peer DataChannel multiplexing (unreliable/reliable channel configuration).
  - **Generation Guards:** Discards incoming signaling offers/answers from stale `connectionGeneration` epochs during network reconnects.
  - **RTT Measurement Engine:** Bounded sliding-window ping/pong measurement tracking round-trip time, moving averages, variance (jitter), and sample freshness. RTT is used solely for network telemetry; it is NEVER used to calculate absolute clock offset.

### 4.4 `packages/control-events` (Pipeline & Deduplication)
- **Role:** Validates, rate-limits, and deduplicates user playback intents before submission to the engine.
- **Responsibilities:**
  - Ingests raw player intents (e.g. `play`, `pause`, `seek`).
  - Bounded deduplication sliding window (tracks up to 1,000 recent `logicalEventId` entries).
  - Outbound backpressure and rate-limiting queue.
  - Dispatches validated events to `SyncEngine`.

### 4.5 `packages/sync-engine` (Core Synchronization, Ordering, & Recovery)
- **Role:** The heart of the protocol, implementing causal state machine replication, anti-entropy, and recovery arbitration.
- **Sub-modules:**
  - `clock/`: Lamport logical clock and vector clock implementations.
  - `ordering/`: `OrderedOperationLog`, causal dependency validation, and total deterministic ordering.
  - `conflict/`: Deterministic tie-breaking rules and conflict resolution policies.
  - `replication/`: Replication vectors ($V_{rep}$), causal context ($C_{rep}$), sparse gap tracking, and repair pipelines.
  - `compaction/`: Log truncation, baseline snapshot generation, and compaction frontiers.
  - `recovery/`: Snapshot chunking, serialization, quarantine buffering, single-root atomic installation, recovery coordinator, and quarantine drainer.

---

## 5. Core Algorithms & Exact Semantics

### 5.1 Lamport Logical Clock & Deterministic Tie-Breaking
Every state-mutating operation $E$ is stamped with a tuple:
$$\langle L_E, \text{authorId}_E, \text{seq}_E \rangle$$
where:
- $L_E \in \mathbb{N}_{\ge 1}$ is the Lamport timestamp. On event generation by peer $P$, $L_P \leftarrow L_P + 1$. On receiving an event with timestamp $L_{in}$, $L_P \leftarrow \max(L_P, L_{in}) + 1$.
- $\text{authorId}_E$ is the stable, unique string identifier of the originating peer.
- $\text{seq}_E$ is the author's strictly monotonic per-peer sequence number.

**Deterministic Total Order Predicate ($A \prec B$):**
Operation $A$ strictly precedes operation $B$ ($A \prec B$) if and only if:
1. $L_A < L_B$, or
2. $L_A = L_B$ and $\text{authorId}_A < \text{authorId}_B$ (lexicographical string comparison), or
3. $L_A = L_B$, $\text{authorId}_A = \text{authorId}_B$, and $\text{seq}_A < \text{seq}_B$.

### 5.2 Replication Vectors ($V_{rep}$) vs. Causal Context ($C_{rep}$)
To support asynchronous gap detection without blocking unrelated operations:
- **Replication Vector ($V_{rep}$):** A map from peer ID to sequence number, where $V_{rep}[P] = k$ guarantees that ALL operations from peer $P$ up to sequence $k$ have been contiguously received, verified, and applied to local state.
- **Causal Context ($C_{rep}$):** A map recording all known operation sequence numbers, including non-contiguous operations stored in the pending dependency queue.
- **Sparse Gap Detection:** If an operation arrives with author $P$ and $\text{seq} = k+2$ while $V_{rep}[P] = k$, the engine detects a missing sequence $k+1$. If sequence $k+2$ declares no causal dependency on $k+1$, live playback is NOT stalled; $k+2$ is held in the pending queue or applied provisionally while the anti-entropy pipeline issues a repair request for $k+1$.

### 5.3 Anti-Entropy Digest Exchange & Repair Pipeline
1. **Periodic Digest Exchange:** Every peer periodically broadcasts a compact `STATE_DIGEST` containing its current $V_{rep}$ and a range fingerprint (Merkle root or cumulative hash).
2. **Delta Identification:** Upon receiving a digest, peer $A$ compares its local vector against the remote vector:
   $$\text{Missing Range} = [V_{rep}^A[P] + 1, \dots, V_{rep}^B[P]]$$
3. **Targeted Repair Batching:** Peer $A$ transmits a `REPAIR_REQUEST` specifying the exact missing sequence range. Peer $B$ responds with an `OPERATION_BATCH` sliced directly from its `OrderedOperationLog`.
4. **Admission Verification:** Sliced operations pass through the identical immutable Phase 7.3 admission pipeline (signature verification, capability gating, Lamport validation) before updating $V_{rep}$.

### 5.4 Log Compaction & Snapshot Frontiers
As operation logs grow indefinitely, memory must be bounded:
1. When log length exceeds `MAX_LOG_SIZE` (e.g. 5,000 operations), the engine computes a baseline snapshot representing the full playback state at sequence frontier $F_{comp}$.
2. Operations prior to $F_{comp}$ are truncated from the active log.
3. If a severely lagging or reconnecting peer requests operations below $F_{comp}$, the responder rejects the repair request with `RANGE_ALREADY_COMPACTED`, signaling that the requester must perform a full state snapshot transfer.

### 5.5 Quarantine Buffering & Single-Root Atomic Installation
During state recovery:
1. **Quarantine Buffer:** Inbound snapshot chunks are collected in an isolated buffer (`QuarantineBuffer`). Untrusted chunks are verified for hash integrity, sequence contiguity, and epoch validity.
2. **Atomic Installation:** Once fully assembled, the `SingleRootSnapshotInstaller` swaps the engine's core state (playhead, paused state, replication vector, log frontier) in a single synchronous tick:
   $$\text{State}_{old} \xrightarrow{\text{Atomic Pointer Swap}} \text{State}_{new}$$
3. **Quarantine Drain:** Live events buffered during snapshot transfer are drained through the `QuarantineDrainer` and deterministically re-applied onto the newly installed snapshot root.

---

## 6. Concurrent Recovery Arbitration (Phase 7.5 M5.0)

Phase 7.5 Sub-Milestone M5.0 addresses the critical distributed edge case: **What happens when an asynchronous publication or state recovery operation fails, times out, or encounters a leadership race?**

### 6.1 The Three Independent Conditions
Earlier designs conflated transaction execution with recovery ownership. M5.0 establishes the strict separation of three independent conditions:
1. **Execution Outcome:** Whether the operation Promise resolved successfully, rejected with an error, or remained unconfirmed.
2. **Recovery Custody:** Whether recovery custody is owned by the local Drainer (`DRAINER_HELD`), transferred to the Authoritative Store (`STORE_HELD`), or pending in-flight (`IN_FLIGHT`).
3. **Settlement Barrier:** Whether the local synchronization gate latch is `HELD`, `PENDING`, or `RELEASED_WITH_EVIDENCE`.

### 6.2 The Canonical 8-Dimensional Publication Identity
Every publication attempt binds an immutable 8-dimensional tuple:
$$\text{PublicationIdentity} = \langle \mathbf{clusterTerm}, \mathbf{bootGeneration}, \mathbf{bootInstanceId}, \mathbf{publicationSequence}, \mathbf{attemptId}, \mathbf{candidateRootDigest}, \mathbf{expectedPriorSequence}, \mathbf{expectedPriorRootDigest} \rangle$$
- All reconciliation requests and durable store responses verify strict field-by-field equality across all 8 dimensions (`publicationIdentityEquals`).
- Any attempt-specific reconciliation response carrying mismatched fields fails closed into `RECONCILING_CUSTODY`.

### 6.3 Universal Clone-Before-Hash Adoption
To eliminate races where an external store adapter mutates a returned candidate root between SHA-256 digest computation and state installation:
- The coordinator defensively deep-clones store-returned roots into private candidates (`deepCloneAndFreezeValue`) BEFORE computing the digest or asserting schema invariants.
- **The candidate hashed is strictly the candidate installed.**

### 6.4 Single Immutable Coordinator-State Record
To eliminate torn state reads across microtasks:
- All core coordinator state is held in a single frozen record:
  ```typescript
  interface CoordinatorCustodyState {
    readonly root: Readonly<CustodyRoot>;
    readonly gateState: CustodyGateState;
    readonly publicationSequence: number;
    readonly activeAttempt: Readonly<ActiveAttemptContext> | null;
  }
  ```
- State transitions execute via `#replaceCoreStateAtomic`, which prepares the complete next record and updates the reference synchronously.

---

## 7. Trust and Failure Model

| Component / Layer | Trust Model | Assumptions & Failure Handling |
|---|---|---|
| **Bootstrap Server** | Semi-trusted | Untrusted for state truth. If compromised, it can disrupt signaling or drop connections, but CANNOT corrupt playback state, forge Lamport history, or alter consensus. |
| **Peer Transport (WebRTC)** | Untrusted network | Asynchronous, lossy, reordering network. Packets may arrive out of order, be duplicated, or drop. Handled via DTLS/SCTP, explicit message deduplication, and anti-entropy repair. |
| **Authoritative Store Adapter** | Trusted boundary | In-memory, SQLite, or distributed store adapters implement the linearizable protocol contract. Assumed to supply ordinary JavaScript objects and byte views; arbitrary Proxies and shared memory are excluded. |
| **Host Realm / Application** | Hostile runtime boundary | Protects against prototype pollution (`__proto__`), post-initialization monkey-patching of global intrinsics (captured prototypes), and species constructor tampering via `EncapsulatedByteArray`. |

---

## 8. Browser SDK Integration Boundary

The protocol is consumed by client applications through the clean, modular SDK layer:

```typescript
// Conceptual Public SDK Usage
import { SyncPlayClient, HTML5MediaAdapter } from '@syncplay/sdk';

const videoElement = document.querySelector('video')!;
const mediaAdapter = new HTML5MediaAdapter(videoElement);

const client = new SyncPlayClient({
  bootstrapUrl: 'https://bootstrap.syncplay.org',
  roomId: 'movie-night-42',
  peerId: 'alice-browser-uuid',
  mediaAdapter
});

await client.join();
```

### SDK Integration Rules:
1. **Decoupled Playback Loop:** The media player’s local clock never drives the protocol state directly; user interactions (clicks, slider drags) generate `ControlIntent` events sent to the `ControlEventService`.
2. **State Application Without Echo:** When the `SyncEngine` emits an authoritative state update, the `MediaAdapter` applies playhead shifts using an internal `isApplyingExternalUpdate` flag to prevent local player events from echoing back into the network as new intents.
3. **Health & State Telemetry:** The client surfaces observable telemetry: peer list, RTT estimates, replication vector, and gate state (`ACTIVE`, `RECONCILING_CUSTODY`), allowing front-end UIs to display sync status without inspecting protocol internals.
