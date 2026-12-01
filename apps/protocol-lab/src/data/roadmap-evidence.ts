import type { BadgeTone } from '../ui/components/status-badge.js';

export type EvidenceStatus =
  | 'IMPLEMENTED & TESTED'
  | 'BROWSER-VERIFIED'
  | 'ARCHITECTURE-DESIGNED'
  | 'IMPLEMENTED (REOPENED)'
  | 'IN PROGRESS (M1.5)'
  | 'PLANNED (FUTURE)'
  | 'DESIGN-ONLY · NOT ACCEPTED';

export interface RoadmapMilestoneEntry {
  readonly id: string;
  readonly phase: string;
  readonly title: string;
  readonly status: EvidenceStatus;
  readonly tone: BadgeTone;
  readonly packages: string;
  readonly summary: string;
  readonly bullets: ReadonlyArray<string>;
  readonly evidenceSource: string;
}

export const M5_0_GOVERNANCE_SUMMARY = {
  acceptanceStatus: 'NOT ACCEPTED / NOT FROZEN',
  trackBAuthorization: 'STRICTLY BLOCKED AND UNAUTHORIZED (M5.1 / M5.1a UNAUTHORIZED)',
  runtimeClosures: '0 / 16 open audit findings resolved in runtime code',
  futureTestSpecs: '372 unexecuted future specifications (T01–T370 + Track B suites)',
} as const;

export const PROTOCOL_ROADMAP_EVIDENCE: ReadonlyArray<RoadmapMilestoneEntry> = [
  {
    id: 'phase-0-1',
    phase: 'Phase 0 & Phase 1',
    title: 'Monorepo Workspace & Versioned Wire Envelope',
    status: 'IMPLEMENTED & TESTED',
    tone: 'live',
    packages: '@syncplay/protocol',
    summary: 'Strict message envelope separation between messageId and logicalEventId with Zod v4 validation and 64 KB size caps.',
    bullets: [
      '6 test suites under packages/protocol/src/__tests__/ covering envelope schemas, optional Phase 7 causal headers, and snapshot admission bounds.',
      'ProtocolMessageSchema accepts optional originPeerId, membershipEpoch, connectionGeneration, logicalTimestamp, originSequenceNumber, and causalContext.',
    ],
    evidenceSource: 'packages/protocol/src/envelope.ts · validation.ts',
  },
  {
    id: 'phase-2',
    phase: 'Phase 2',
    title: 'Server-Minimized Bootstrap Signaling & Room Relay',
    status: 'IMPLEMENTED & TESTED',
    tone: 'live',
    packages: '@syncplay/bootstrap-server',
    summary: 'Express HTTP room creation/join and Socket.IO signaling relay with server-derived sender identity.',
    bullets: [
      'Bootstrap server owns room membership and relay only; never holds or arbitrates playback sync truth.',
      '3 unit/integration test suites in services/bootstrap-server/src/__tests__/ plus live M1 multi-device relay.',
    ],
    evidenceSource: 'services/bootstrap-server/src/gateway/signaling.gateway.ts',
  },
  {
    id: 'phase-3-4',
    phase: 'Phase 3 & Phase 4',
    title: 'WebRTC Peer Mesh, Generation Fencing & Monotonic RTT Engine',
    status: 'BROWSER-VERIFIED',
    tone: 'live',
    packages: '@syncplay/peer-mesh',
    summary: 'Deterministic offerer/glare resolution, connection-generation guards, DataChannels, and bounded RTT percentiles.',
    bullets: [
      '6 test suites in packages/peer-mesh/src/__tests__/ covering PeerManager, IceQueue, generation guards, OffererPolicy, and RttEngine.',
      'RTT samples track monotonic probe latency only (never global clock offset or one-way skew).',
    ],
    evidenceSource: 'packages/peer-mesh/src/peer-manager.ts · rtt/rtt-engine.ts',
  },
  {
    id: 'phase-5-6',
    phase: 'Phase 5 & Phase 6',
    title: 'Control Events Layer & Baseline SyncEngine',
    status: 'IMPLEMENTED & TESTED',
    tone: 'live',
    packages: '@syncplay/control-events · @syncplay/sync-engine (BaselineSyncEngine)',
    summary: 'Validated PLAY/PAUSE/SEEK/RATE_CHANGE intents, composite deduplication, rate limits, retry, and local baseline reduction.',
    bullets: [
      '6 unit/integration suites in packages/control-events/src/__tests__/ plus baseline-engine and reducer tests in @syncplay/sync-engine.',
      'Verified in apps/demo against BaselineSyncEngine; not yet bridged live to LeaderlessSyncEngine.',
    ],
    evidenceSource: 'packages/control-events/src/control-event-service.ts · apps/demo/src/main.ts',
  },
  {
    id: 'phase-7-3-7-4',
    phase: 'Phase 7.1 – 7.4',
    title: 'Leaderless SyncEngine, Lamport Clocks & Anti-Entropy Repair',
    status: 'IMPLEMENTED & TESTED',
    tone: 'preview',
    packages: '@syncplay/sync-engine (LeaderlessSyncEngine, replication/)',
    summary: 'Causal total-order operation log (K=256), PendingDependencyQueue, digest comparison, and bounded repair pipeline.',
    bullets: [
      '46 total test suites under packages/sync-engine/src/__tests__/ covering causal ordering, digests, repair pipelines, and isolated M4 recovery.',
      'Not yet wired into ControlEventServiceImpl (live broadcast drops at receiveRemote with INVALID_CLOCK until M2 stamping bridge) or Protocol Lab.',
    ],
    evidenceSource: 'packages/sync-engine/src/engine/leaderless-sync-engine.ts · replication/anti-entropy-manager.ts',
  },
  {
    id: 'phase-7-5-m4',
    phase: 'Phase 7.5 M1–M4.3',
    title: 'Snapshot V2 & Recovery Pipelines (Isolated Subsystem Only)',
    status: 'IMPLEMENTED (REOPENED)',
    tone: 'partial',
    packages: '@syncplay/sync-engine/src/recovery/ · snapshot.ts',
    summary: 'Chunked snapshot outbound/inbound pipelines, QuarantineBuffer, FutureEpochBuffer, and single-root SnapshotInstaller.',
    bullets: [
      'Passed historical isolated M4.3 tests, but reopened by R43–R49 source audits: LeaderlessSyncEngine ignores recoveryActive in receive() (R43-F02), drainer/epoch key gaps (R43-F04/F07, R49-N01..N03), and unguarded crypto.randomUUID() in snapshot.ts:54,196.',
      'Not wired into TrustedTransportAdapter.bindPeerMesh() for live SNAPSHOT_* DataChannel transport.',
    ],
    evidenceSource: 'docs/PHASE7_5_M5_0_R18_R43_INDEPENDENT_SAFETY_AUDIT.md',
  },
  {
    id: 'phase-7-5-m5',
    phase: 'Phase 7.5 M5.0 (R18–R49)',
    title: 'Concurrent Recovery Custody Arbitration & Linearizable Store',
    status: 'DESIGN-ONLY · NOT ACCEPTED',
    tone: 'design-only',
    packages: 'docs/PHASE7_5_M5_0_* only (0 runtime files)',
    summary: 'Normative specification for consensus custody fences, publication barriers, and async recovery bridge. M5.0 is NOT accepted or frozen.',
    bullets: [
      '0 / 16 R43/R46/R49 findings have runtime code closures; 372 future test specs remain unexecuted.',
      'Production runtime implementation of Track B, M5.1, and M5.1a is strictly blocked and unauthorized.',
    ],
    evidenceSource: 'docs/PHASE7_5_M5_0_R18_R49_EDGE_CASE_AND_CLOSURE_LEDGER.md',
  },
  {
    id: 'lab-m1',
    phase: 'Protocol Lab · M1',
    title: 'Equal-Peer 3D WebRTC Mesh, Membership Grace & RTT Telemetry',
    status: 'BROWSER-VERIFIED',
    tone: 'live',
    packages: 'apps/protocol-lab (SessionCoordinator · TelemetryStore · TopologyScene)',
    summary: 'Physical 3-device validation completed (Laptop 1 + Laptop 2 + Android Phone, room FwVQl7aF5Iw8) over Vite LAN + Public STUN.',
    bullets: [
      'Enforces three-axis model (local session, remote membership incl. GRACE_EXPIRED_UNCONFIRMED, remote transport/DataChannel).',
      'Backed by 6 unit tests in apps/protocol-lab/src/__tests__/session-coordinator.test.ts.',
    ],
    evidenceSource: 'apps/protocol-lab/src/core/session-coordinator.ts',
  },
  {
    id: 'lab-m1-5',
    phase: 'Protocol Lab · M1.5 (Current)',
    title: 'Dark Graphite Studio Shell, 7-Page Navigation & Honest Placeholders',
    status: 'IN PROGRESS (M1.5)',
    tone: 'preview',
    packages: 'apps/protocol-lab (AppShell · HashRouter · 7 Pages)',
    summary: 'Rebuilds UI foundation while preserving M1 coordinator/store/Three.js scene and surfacing exact package readiness on Pages 2–7.',
    bullets: [
      'Physical 3-device regression validation must be re-run after M1.5 completion before claiming post-redesign multi-device sign-off.',
    ],
    evidenceSource: 'apps/protocol-lab/src/ui/shell/app-shell.ts',
  },
  {
    id: 'lab-m2-m4',
    phase: 'Protocol Lab · M2 – M4',
    title: 'Live Control Sync + Media Adapter (M2), Anti-Entropy (M3), M4 Recovery',
    status: 'PLANNED (FUTURE)',
    tone: 'planned',
    packages: '@syncplay/control-events · @syncplay/sync-engine · apps/protocol-lab',
    summary: 'Authorized sequentially: M2A stamps outbound control events from engine operationLog; M2B adds HTMLVideoElement adapter & Inspector.',
    bullets: [
      'M3 wires TrustedTransportAdapter + AntiEntropyManager for live digests and gap repair on Page 4.',
      'M4 runtime telemetry on Page 6 waits until confirmed M4.3/R43/R49 source bugs are resolved.',
    ],
    evidenceSource: 'M2A/M2B Proposals (awaiting separate authorization after M1.5)',
  },
];
