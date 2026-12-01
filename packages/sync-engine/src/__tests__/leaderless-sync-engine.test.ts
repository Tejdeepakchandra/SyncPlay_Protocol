/**
 * Unit tests for LeaderlessSyncEngine.
 *
 * Verifies:
 * - Public SyncEngine contract compliance
 * - Local authoring (sequence increment, Lamport tick, causal context stamping)
 * - Remote event validation, clock update without increment, frontier merge
 * - Missing dependency buffering in PendingDependencyQueue
 * - Strict No-Forwarding enforcement on live broadcasts
 * - Sequence collision rejection
 * - Listener exception isolation
 */

import { describe, it, expect, beforeEach, vi } from 'vitest';
import {
  LeaderlessSyncEngine,
  createEpochTransitionCapability,
  createTransportRegistrationCapability,
  createAuthenticatedSupplierContext,
} from '../engine/leaderless-sync-engine.js';
import type { OperationOutcomeObservation } from '../types.js';
import { RepairRequestPipeline } from '../replication/repair-request-pipeline.js';
import { SyncEngineError } from '../errors.js';
import { PROTOCOL_VERSION, type StateSnapshotPayloadV2 } from '@syncplay/protocol';
import type { AnyControlSyncEvent } from '@syncplay/control-events';

function makeSnapshotV2(
  snapshotId: string,
  snapshotFrontier: Record<string, number>,
  maxLogicalTimestamp: number,
  originFrontierTimestamps: Record<string, number>,
  status: 'paused' | 'playing' = 'paused',
  anchorPos: number = 0,
  playbackRate: number = 1.0,
): StateSnapshotPayloadV2 {
  return {
    formatVersion: 2,
    snapshotId,
    sessionId: 'session-001',
    membershipEpoch: 1,
    authorPeerId: 'peer-snapshot-author',
    snapshotFrontier,
    maxLogicalTimestamp,
    originFrontierTimestamps,
    compactedCheckpoints: Object.entries(originFrontierTimestamps).map(
      ([originPeerId, logicalTimestamp]) => ({
        originPeerId,
        sequenceNumber: snapshotFrontier[originPeerId] ?? 1,
        logicalTimestamp,
      }),
    ),
    state: {
      status,
      anchorPositionMs: anchorPos,
      playbackRate,
    },
    sha256Digest: '0'.repeat(64),
  };
}

function makeLocalEvent(
  logicalEventId: string,
  messageType: 'PLAY' | 'PAUSE' | 'SEEK' | 'RATE_CHANGE',
  payload: unknown,
): AnyControlSyncEvent {
  return {
    origin: 'local',
    localTimestamp: 1000,
    message: {
      protocolVersion: PROTOCOL_VERSION,
      messageType,
      sessionId: 'session-001',
      senderPeerId: 'peer-local',
      messageId: `msg-${logicalEventId}`,
      logicalEventId,
      payload,
    },
  };
}

function makeRemoteEvent(
  logicalEventId: string,
  senderPeerId: string,
  messageType: 'PLAY' | 'PAUSE' | 'SEEK' | 'RATE_CHANGE',
  payload: unknown,
  logicalTimestamp: number,
  originSequenceNumber: number,
  causalContext: Record<string, number> = {},
  membershipEpoch: number = 1,
  originPeerId?: string,
): AnyControlSyncEvent {
  return {
    origin: 'remote',
    localTimestamp: 1000,
    message: {
      protocolVersion: PROTOCOL_VERSION,
      messageType,
      sessionId: 'session-001',
      senderPeerId,
      originPeerId: originPeerId ?? senderPeerId,
      messageId: `msg-${logicalEventId}`,
      logicalEventId,
      logicalTimestamp,
      originSequenceNumber,
      causalContext,
      membershipEpoch,
      payload,
    },
  };
}

describe('LeaderlessSyncEngine', () => {
  let engine: LeaderlessSyncEngine;

  beforeEach(() => {
    engine = new LeaderlessSyncEngine({
      sessionId: 'session-001',
      localPeerId: 'peer-local',
      clock: { now: () => 1000 },
    });
  });

  describe('initial state and lifecycle', () => {
    it('initializes in active paused state at position 0', () => {
      expect(engine.isDisposed).toBe(false);
      expect(engine.getState().status).toBe('paused');
      expect(engine.getState().anchorPositionMs).toBe(0);
      expect(engine.getState().playbackRate).toBe(1.0);
      expect(engine.getState().stateVersion).toBe(0);
      expect(engine.logicalClock).toBe(0);
    });

    it('rejects local events when disposed', () => {
      engine.dispose();
      expect(engine.isDisposed).toBe(true);
      expect(() =>
        engine.receive(makeLocalEvent('op-1', 'PLAY', {})),
      ).toThrow(SyncEngineError);
    });

    it('safely isolates remote events when disposed', () => {
      engine.dispose();
      const remote = makeRemoteEvent('op-1', 'peer-remote', 'PLAY', {}, 1, 1);
      engine.receive(remote);
      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_DISPOSED');
    });
  });

  describe('local event authoring', () => {
    it('authors local PLAY: increments clock to 1, sequence to 1, transitions state to playing', () => {
      engine.receive(makeLocalEvent('op-play', 'PLAY', {}));

      expect(engine.logicalClock).toBe(1);
      expect(engine.localFrontier['peer-local']).toBe(1);
      expect(engine.replicationFrontier['peer-local']).toBe(1);
      expect(engine.getState().status).toBe('playing');
      expect(engine.getState().stateVersion).toBe(1);
      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');
    });

    it('subsequent local events increment Lamport clock and sequence counter', () => {
      engine.receive(makeLocalEvent('op-play', 'PLAY', {}));
      expect(engine.logicalClock).toBe(1);

      engine.receive(makeLocalEvent('op-pause', 'PAUSE', {}));
      expect(engine.logicalClock).toBe(2);
      expect(engine.localFrontier['peer-local']).toBe(2);
      expect(engine.getState().status).toBe('paused');
    });
  });

  describe('remote event validation and receipt', () => {
    it('accepts valid remote event and advances clock without an extra increment', () => {
      // Remote peer-A authors first event with timestamp 1, seq 1, causalContext {}
      const remote = makeRemoteEvent('rem-1', 'peer-A', 'PLAY', {}, 1, 1, {});
      engine.receive(remote);

      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');
      expect(engine.getState().status).toBe('playing');
      expect(engine.logicalClock).toBe(1); // max(0, 1) without +1
      expect(engine.replicationFrontier['peer-A']).toBe(1);
      expect(engine.localFrontier['peer-A']).toBe(1);
    });

    it('buffers remote event when predecessor sequence is missing (gap)', () => {
      // Receives sequence 2 from peer-A when sequence 1 is missing
      const remoteGap = makeRemoteEvent('rem-2', 'peer-A', 'PLAY', {}, 2, 2, { 'peer-A': 1 });
      engine.receive(remoteGap);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('BUFFERED_PENDING_DEPENDENCY');
      expect(engine.pendingQueueSize).toBe(1);
      // Clock and replication vector MUST NOT advance!
      expect(engine.logicalClock).toBe(0);
      expect(engine.replicationFrontier['peer-A']).toBeUndefined();
      expect(engine.getState().status).toBe('paused');
    });

    it('buffers remote event when cross-origin causal dependency is missing', () => {
      // Receives event from peer-B seq 1 claiming dependency on peer-A: 5, but local has no peer-A
      const remoteMissingDep = makeRemoteEvent(
        'rem-b1',
        'peer-B',
        'PLAY',
        {},
        6,
        1,
        { 'peer-A': 5 },
      );
      engine.receive(remoteMissingDep);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('BUFFERED_PENDING_DEPENDENCY');
      expect(engine.pendingQueueSize).toBe(1);
      expect(engine.logicalClock).toBe(0);
    });

    it('rejects live broadcast when originPeerId does not match senderPeerId (Strict No-Forwarding)', () => {
      const forwarded = makeRemoteEvent(
        'fwd-1',
        'peer-intermediary',
        'PLAY',
        {},
        1,
        1,
        {},
        1,
        'peer-author', // Different origin!
      );
      engine.receive(forwarded);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_INVALID');
      expect(engine.logicalClock).toBe(0);
    });

    it('rejects sequence collision from same origin', () => {
      const ev1 = makeRemoteEvent('ev-1', 'peer-A', 'PLAY', {}, 1, 1);
      engine.receive(ev1);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');

      // Different logicalEventId for same origin sequence 1
      const evCollision = makeRemoteEvent('ev-collision', 'peer-A', 'PAUSE', {}, 1, 1);
      engine.receive(evCollision);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_SEQUENCE_CONFLICT');
    });

    it('treats identical logicalEventId as IGNORED_DUPLICATE', () => {
      const ev1 = makeRemoteEvent('ev-1', 'peer-A', 'PLAY', {}, 1, 1);
      engine.receive(ev1);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');

      // Duplicate delivery
      engine.receive(ev1);
      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('IGNORED_DUPLICATE');
    });
  });

  describe('Phase 7.3-R1 Exact Lamport & Causal Validation 8-Case Matrix', () => {
    it('Case 1: e.causalContext is empty -> expectedTimestamp is exactly 1', () => {
      const evGenesis = makeRemoteEvent('ev-gen', 'peer-A', 'PLAY', {}, 1, 1, {});
      engine.receive(evGenesis);

      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');
      expect(engine.logicalClock).toBe(1); // Exactly 1
    });

    it('Case 2: e.causalContext has 1 dependency -> expectedTimestamp is 1 + depClock', () => {
      // First, peer-A produces event with L=1
      engine.receive(makeRemoteEvent('ev-a1', 'peer-A', 'PLAY', {}, 1, 1, {}));
      expect(engine.logicalClock).toBe(1);

      // Peer-B produces event with causalContext { peer-A: 1 } -> expected = 1 + 1 = 2
      const evB = makeRemoteEvent('ev-b1', 'peer-B', 'SEEK', { targetPositionMs: 5000 }, 2, 1, { 'peer-A': 1 });
      engine.receive(evB);

      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');
      expect(engine.logicalClock).toBe(2);
    });

    it('Case 3: e.causalContext has multiple dependencies across origins -> expectedTimestamp is 1 + max(depClocks)', () => {
      engine.importSnapshotV2(
        makeSnapshotV2('snap-1', { 'peer-A': 1 }, 10, { 'peer-A': 10 }),
      );
      engine.receive(makeRemoteEvent('ev-b1', 'peer-B', 'PLAY', {}, 11, 1, { 'peer-A': 1 })); // L=11
      engine.receive(makeRemoteEvent('ev-c1', 'peer-C', 'SEEK', { targetPositionMs: 1000 }, 12, 1, { 'peer-A': 1, 'peer-B': 1 })); // L=12

      // Now peer-D depends on peer-A: 1 (10), peer-B: 1 (11), peer-C: 1 (12)
      // Expected = 1 + max(10, 11, 12) = 13
      const evD = makeRemoteEvent('ev-d1', 'peer-D', 'RATE_CHANGE', { playbackRate: 1.5 }, 13, 1, {
        'peer-A': 1,
        'peer-B': 1,
        'peer-C': 1,
      });
      engine.receive(evD);

      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');
      expect(engine.logicalClock).toBe(13);
    });

    it('Case 4: dependency timestamp is in operation log vs compacted checkpoints -> both resolved correctly', () => {
      engine.importSnapshotV2(
        makeSnapshotV2('snap-1', { 'peer-A': 1 }, 20, { 'peer-A': 20 }),
      );

      // Ingest log operation for peer-B: 1 with L=21
      engine.receive(makeRemoteEvent('ev-b1', 'peer-B', 'PLAY', {}, 21, 1, { 'peer-A': 1 }));

      // Peer-C depends on peer-A: 1 (compacted checkpoint L=20) and peer-B: 1 (retained log L=21)
      // Expected = 1 + max(20, 21) = 22
      const evC = makeRemoteEvent('ev-c1', 'peer-C', 'PAUSE', {}, 22, 1, {
        'peer-A': 1,
        'peer-B': 1,
      });
      engine.receive(evC);

      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('APPLIED');
      expect(engine.logicalClock).toBe(22);
    });

    it('Case 5: dependency timestamp is missing from both log and checkpoints -> rejects with REJECTED_OUTSIDE_HORIZON', () => {
      const snap: StateSnapshotPayloadV2 = {
        formatVersion: 2,
        snapshotId: 'snap-no-cp',
        sessionId: 'session-001',
        membershipEpoch: 1,
        authorPeerId: 'peer-author',
        snapshotFrontier: { 'peer-A': 5 },
        maxLogicalTimestamp: 50,
        originFrontierTimestamps: {},
        compactedCheckpoints: [],
        state: { status: 'paused', anchorPositionMs: 0, playbackRate: 1.0 },
        sha256Digest: '0'.repeat(64),
      };
      engine.importSnapshotV2(snap);

      const evMissing = makeRemoteEvent('ev-b1', 'peer-B', 'PLAY', {}, 10, 1, { 'peer-A': 1 });
      engine.receive(evMissing);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_OUTSIDE_HORIZON');
    });

    it('Case 6: author sends L(e) < expected -> rejects with REJECTED_CAUSAL_VIOLATION', () => {
      engine.receive(makeRemoteEvent('ev-a1', 'peer-A', 'PLAY', {}, 1, 1, {}));

      // Expected is 1 + 1 = 2, but author claims 1
      const evUnder = makeRemoteEvent('ev-b1', 'peer-B', 'PLAY', {}, 1, 1, { 'peer-A': 1 });
      engine.receive(evUnder);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');
      expect(engine.logicalClock).toBe(1);
    });

    it('Case 7: author sends L(e) > expected -> rejects with REJECTED_CAUSAL_VIOLATION (INVALID_LOGICAL_TIMESTAMP)', () => {
      engine.receive(makeRemoteEvent('ev-a1', 'peer-A', 'PLAY', {}, 1, 1, {}));

      // Expected is 1 + 1 = 2, but author claims 5
      const evOver = makeRemoteEvent('ev-b1', 'peer-B', 'PLAY', {}, 5, 1, { 'peer-A': 1 });
      engine.receive(evOver);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');
      expect(engine.logicalClock).toBe(1);
    });

    it('Case 8: author sends L(e) == expected -> accepts with APPLIED', () => {
      engine.receive(makeRemoteEvent('ev-a1', 'peer-A', 'PLAY', {}, 1, 1, {}));

      // Expected is 1 + 1 = 2, author claims exactly 2
      const evExact = makeRemoteEvent('ev-b1', 'peer-B', 'PLAY', {}, 2, 1, { 'peer-A': 1 });
      engine.receive(evExact);

      expect(engine.getLastDecision()?.accepted).toBe(true);
      expect(engine.getLastDecision()?.code).toBe('NO_OP'); // playing -> playing
      expect(engine.logicalClock).toBe(2);
    });

    it('Predecessor check: originSequenceNumber > 1 missing author predecessor in causalContext is rejected', () => {
      engine.receive(makeRemoteEvent('ev-a1', 'peer-A', 'PLAY', {}, 1, 1, {}));

      // Peer-A sends seq 2 (L=2) but causalContext is EMPTY instead of { 'peer-A': 1 }
      const evMissingPred = makeRemoteEvent('ev-a2', 'peer-A', 'PAUSE', {}, 2, 2, {});
      engine.receive(evMissingPred);

      expect(engine.getLastDecision()?.accepted).toBe(false);
      expect(engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');
    });

    it('Local authoring prevents clock inflation beyond declared frontier', () => {
      engine.receive(makeLocalEvent('loc-1', 'PLAY', {}));
      expect(engine.logicalClock).toBe(1);

      engine.receive(makeLocalEvent('loc-2', 'PAUSE', {}));
      expect(engine.logicalClock).toBe(2);
      expect(engine.localFrontier['peer-local']).toBe(2);
    });
  });

  // ───────────────────────────────────────────────────────────────────────────
  // Phase 7.5 M3.1 (M3-R3): Engine-Owned Operation Outcome Observation
  // ───────────────────────────────────────────────────────────────────────────
  describe('M3-R3: Engine-Owned onOperationOutcome Observation', () => {
    it('emits frozen BATCH-level rejections with authentic or undefined senderPeerId and no fabricated op metadata', () => {
      const cap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        transportCapability: cap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 2);

      const observations: Readonly<OperationOutcomeObservation>[] = [];
      const decisions: unknown[] = [];
      authEngine.onOperationOutcome((obs) => observations.push(obs));
      authEngine.onDecision((e, d) => decisions.push({ e, d }));

      // 1. Unauthenticated context -> senderPeerId MUST be undefined
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-unauth',
          sessionId: 'session-001',
          supplierPeerId: 'spoofed-peer',
          originPeerId: 'peer-origin',
          fromSequence: 1,
          toSequence: 1,
          membershipEpoch: 1,
          operations: [],
        },
        { supplierPeerId: 'spoofed-peer', connectionGeneration: 1 } as any,
      );

      expect(observations).toHaveLength(1);
      const unauth = observations[0]!;
      expect(Object.isFrozen(unauth)).toBe(true);
      expect(Object.isFrozen(unauth.decision)).toBe(true);
      expect(unauth.scope).toBe('BATCH');
      expect(unauth.source).toBe('REPAIR_BATCH');
      expect(unauth.requestId).toBe('req-unauth');
      expect(unauth.originPeerId).toBe('peer-origin');
      expect(unauth.senderPeerId).toBeUndefined();
      expect(unauth.logicalEventId).toBeUndefined();
      expect(unauth.messageType).toBeUndefined();
      expect(unauth.logicalTimestamp).toBeUndefined();
      expect(unauth.originSequenceNumber).toBeUndefined();

      // 2. Authenticated stale context (gen 1 < active 2) -> authentic senderPeerId, no fabricated op metadata
      const staleCtx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, cap);
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-stale',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-origin',
          fromSequence: 1,
          toSequence: 1,
          membershipEpoch: 1,
          operations: [],
        },
        staleCtx,
      );

      expect(observations).toHaveLength(2);
      const stale = observations[1]!;
      expect(stale.scope).toBe('BATCH');
      expect(stale.source).toBe('REPAIR_BATCH');
      expect(stale.senderPeerId).toBe('peer-supplier');
      expect(stale.decision.code).toBe('REJECTED_INVALID');
      expect(stale.logicalEventId).toBeUndefined();
      expect(stale.messageType).toBeUndefined();
      expect(stale.logicalTimestamp).toBeUndefined();
      expect(stale.originSequenceNumber).toBeUndefined();
      expect(decisions).toHaveLength(0);

      authEngine.dispose();
    });

    it('emits per-operation outcomes without synthetic onDecision across applied, duplicate, buffered, compacted, and conflict paths', () => {
      const cap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        transportCapability: cap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 1);

      const observations: Readonly<OperationOutcomeObservation>[] = [];
      const decisions: Array<{ id: string | undefined; code: string }> = [];
      authEngine.onOperationOutcome((obs) => observations.push(obs));
      authEngine.onDecision((e, d) =>
        decisions.push({ id: e?.message?.logicalEventId, code: d.code }),
      );

      // Normal remote live event still emits onDecision and NOT onOperationOutcome
      authEngine.receive(makeRemoteEvent('live-1', 'peer-A', 'PLAY', {}, 1, 1, {}));
      expect(decisions).toHaveLength(1);
      expect(observations).toHaveLength(0);

      const ctx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, cap);

      // Repair batch with duplicate of live-1, new applied op peer-B:1, and buffered peer-B:3
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-ops-1',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: '',
          fromSequence: 1,
          toSequence: 3,
          membershipEpoch: 1,
          operations: [
            {
              logicalEventId: 'live-1',
              originPeerId: 'peer-A',
              membershipEpoch: 1,
              messageType: 'PLAY',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: {},
            },
            {
              logicalEventId: 'b-1',
              originPeerId: 'peer-B',
              membershipEpoch: 1,
              messageType: 'PAUSE',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: {},
            },
            {
              logicalEventId: 'b-3',
              originPeerId: 'peer-B',
              membershipEpoch: 1,
              messageType: 'SEEK',
              logicalTimestamp: 3,
              originSequenceNumber: 3,
              causalContext: { 'peer-B': 2 },
              payload: { targetPositionMs: 2500 },
            },
          ],
        },
        ctx,
      );

      // ZERO synthetic onDecision emissions during repair batch!
      expect(decisions).toHaveLength(1);
      expect(observations.map((o) => o.decision.code)).toEqual([
        'IGNORED_DUPLICATE',
        'APPLIED',
        'BUFFERED_PENDING_DEPENDENCY',
      ]);
      expect(observations[1]!.logicalEventId).toBe('b-1');
      expect(observations[1]!.messageType).toBe('PAUSE');
      expect(observations[1]!.senderPeerId).toBe('peer-supplier');
      expect(observations[2]!.logicalEventId).toBe('b-3');

      // Delivering missing peer-B:2 via repair batch emits REPAIR_BATCH for b-2 and PENDING_DRAIN for b-3
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-ops-2',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-B',
          fromSequence: 2,
          toSequence: 2,
          membershipEpoch: 1,
          operations: [
            {
              logicalEventId: 'b-2',
              originPeerId: 'peer-B',
              membershipEpoch: 1,
              messageType: 'PLAY',
              logicalTimestamp: 2,
              originSequenceNumber: 2,
              causalContext: { 'peer-B': 1 },
              payload: {},
            },
          ],
        },
        ctx,
      );

      expect(decisions).toHaveLength(1);
      expect(observations).toHaveLength(5);
      expect(observations[3]!.source).toBe('REPAIR_BATCH');
      expect(observations[3]!.logicalEventId).toBe('b-2');
      expect(observations[3]!.decision.code).toBe('APPLIED');

      expect(observations[4]!.scope).toBe('OPERATION');
      expect(observations[4]!.source).toBe('PENDING_DRAIN');
      expect(observations[4]!.logicalEventId).toBe('b-3');
      expect(observations[4]!.requestId).toBeUndefined();
      expect(observations[4]!.decision.code).toBe('APPLIED');

      // Already-compacted check emits IGNORED_ALREADY_COMPACTED without synthetic onDecision
      authEngine.importSnapshotV2(
        makeSnapshotV2('snap-c', { 'peer-C': 3 }, 10, { 'peer-C': 3 }),
      );
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-compacted',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-C',
          fromSequence: 3,
          toSequence: 3,
          membershipEpoch: 1,
          operations: [
            {
              logicalEventId: 'c-3',
              originPeerId: 'peer-C',
              membershipEpoch: 1,
              messageType: 'PLAY',
              logicalTimestamp: 3,
              originSequenceNumber: 3,
              causalContext: {},
              payload: {},
            },
          ],
        },
        ctx,
      );
      expect(decisions).toHaveLength(1);
      expect(observations[5]!.decision.code).toBe('IGNORED_ALREADY_COMPACTED');
      expect(observations[5]!.source).toBe('REPAIR_BATCH');

      authEngine.dispose();
    });

    it('emits only a single reorderedReplay observation without duplicating existing log ops and isolates listener exceptions', () => {
      const cap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        transportCapability: cap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 1);

      // Existing operations in log at Lamport L=1 and L=2
      authEngine.receive(makeRemoteEvent('a-1', 'peer-A', 'PLAY', {}, 1, 1, {}));
      authEngine.receive(
        makeRemoteEvent('a-2', 'peer-A', 'SEEK', { targetPositionMs: 9000 }, 2, 2, {
          'peer-A': 1,
        }),
      );

      const throwingListener = vi.fn(() => {
        throw new Error('Observer crash');
      });
      const goodObservations: Readonly<OperationOutcomeObservation>[] = [];
      authEngine.onOperationOutcome(throwingListener);
      authEngine.onOperationOutcome((obs) => goodObservations.push(obs));

      // Reorder repair insert from peer-Z at L=1 (strictly before a-2 L=5)
      const ctx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, cap);
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-reorder',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-Z',
          fromSequence: 1,
          toSequence: 1,
          membershipEpoch: 1,
          operations: [
            {
              logicalEventId: 'z-1',
              originPeerId: 'peer-Z',
              membershipEpoch: 1,
              messageType: 'PAUSE',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: {},
            },
          ],
        },
        ctx,
      );

      // Only 1 observation for z-1 (existing a-1 and a-2 were NOT re-emitted!)
      expect(throwingListener).toHaveBeenCalledTimes(1);
      expect(goodObservations).toHaveLength(1);
      expect(goodObservations[0]!.logicalEventId).toBe('z-1');
      expect(goodObservations[0]!.reorderedReplay).toBe(true);
      expect(authEngine.getStats().listenerErrorCount).toBe(1);

      authEngine.dispose();
    });

    it('defers observations when recoveryActive is true and flushes sequentially, plus locks pipeline on conflict', () => {
      const cap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        transportCapability: cap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 1);

      const pipeline = new RepairRequestPipeline(authEngine, { onBroadcastDigest: vi.fn() });
      const obsList: Readonly<OperationOutcomeObservation>[] = [];
      authEngine.onOperationOutcome((obs) => obsList.push(obs));

      const ctx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, cap);

      authEngine.setRecoveryMode(true);
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-rec-mode',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-A',
          fromSequence: 1,
          toSequence: 1,
          membershipEpoch: 1,
          operations: [
            {
              logicalEventId: 'a-1',
              originPeerId: 'peer-A',
              membershipEpoch: 1,
              messageType: 'PLAY',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: {},
            },
          ],
        },
        ctx,
      );

      // Deferred while recoveryActive === true
      expect(obsList).toHaveLength(0);
      authEngine.flushDeferredNotifications();
      expect(obsList).toHaveLength(1);
      expect(obsList[0]!.logicalEventId).toBe('a-1');
      authEngine.setRecoveryMode(false);

      // Trigger identity conflict through engine.ingestRepairBatch directly -> locks pipeline permanentDegraded
      authEngine.ingestRepairBatch(
        {
          requestId: 'req-conflict',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-A',
          fromSequence: 1,
          toSequence: 1,
          membershipEpoch: 1,
          operations: [
            {
              logicalEventId: 'a-1',
              originPeerId: 'peer-A',
              membershipEpoch: 1,
              messageType: 'SEEK',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: { targetPositionMs: 777 },
            },
          ],
        },
        ctx,
      );

      expect(obsList).toHaveLength(2);
      expect(obsList[1]!.decision.code).toBe('REJECTED_IDENTITY_CONFLICT');
      expect(pipeline.getStatus().degraded).toBe(true);
      expect(pipeline.getStatus().degradedReason).toBe('REJECTED_IDENTITY_CONFLICT');

      pipeline.dispose();
      authEngine.dispose();
    });
  });

  describe('M3.1.1: Direct ingestRepairBatch Membership Epoch Hardening', () => {
    it('enforces batch-level membershipEpoch when present and rejects empty batches omitting membershipEpoch', () => {
      const epochCap = createEpochTransitionCapability('coord-1', 'session-001');
      const transportCap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        epochCapability: epochCap,
        transportCapability: transportCap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 1);
      authEngine.transitionEpoch(2, epochCap);

      const observations: Readonly<OperationOutcomeObservation>[] = [];
      authEngine.onOperationOutcome((obs) => observations.push(obs));
      const ctx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, transportCap);

      const baseOp = {
        logicalEventId: 'op-a1',
        originPeerId: 'peer-A',
        membershipEpoch: 2,
        messageType: 'PLAY' as const,
        logicalTimestamp: 1,
        originSequenceNumber: 1,
        causalContext: {},
        payload: {},
      };

      for (const invalidEpoch of [0, -1, 1.5, Number.NaN, '2']) {
        const res = authEngine.ingestRepairBatch(
          {
            requestId: `req-invalid-${String(invalidEpoch)}`,
            sessionId: 'session-001',
            supplierPeerId: 'peer-supplier',
            originPeerId: 'peer-A',
            fromSequence: 1,
            toSequence: 1,
            membershipEpoch: invalidEpoch as unknown as number,
            operations: [baseOp],
          },
          ctx,
        );
        expect(res).toHaveLength(1);
        expect(res[0]!.accepted).toBe(false);
        expect(res[0]!.code).toBe('REJECTED_INVALID');
      }

      for (const mismatchedEpoch of [1, 3]) {
        const res = authEngine.ingestRepairBatch(
          {
            requestId: `req-mismatch-${mismatchedEpoch}`,
            sessionId: 'session-001',
            supplierPeerId: 'peer-supplier',
            originPeerId: 'peer-A',
            fromSequence: 1,
            toSequence: 1,
            membershipEpoch: mismatchedEpoch,
            operations: [
              {
                ...baseOp,
                logicalEventId: `op-mismatch-${mismatchedEpoch}`,
                membershipEpoch: mismatchedEpoch,
              },
            ],
          },
          ctx,
        );
        expect(res).toHaveLength(1);
        expect(res[0]!.accepted).toBe(false);
        expect(res[0]!.code).toBe('REJECTED_OBSOLETE_EPOCH');
      }

      // Empty batch omitting membershipEpoch must fail closed pre-loop
      const emptyRes = authEngine.ingestRepairBatch(
        {
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-A',
          fromSequence: 1,
          toSequence: 1,
          operations: [],
        } as any,
        ctx,
      );
      expect(emptyRes).toHaveLength(1);
      expect(emptyRes[0]!.accepted).toBe(false);
      expect(emptyRes[0]!.code).toBe('REJECTED_INVALID');

      expect(observations).toHaveLength(8);
      for (const obs of observations) {
        expect(Object.isFrozen(obs)).toBe(true);
        expect(Object.isFrozen(obs.decision)).toBe(true);
        expect(obs.scope).toBe('BATCH');
        expect(obs.source).toBe('REPAIR_BATCH');
        expect(obs.senderPeerId).toBe('peer-supplier');
      }

      expect(authEngine.pendingQueueSize).toBe(0);
      expect(authEngine.logSize).toBe(0);
      expect(authEngine.replicationFrontier).toEqual({});
      expect(authEngine.getState().status).toBe('paused');
      expect(authEngine.getState().stateVersion).toBe(0);

      authEngine.dispose();
    });

    it('validates every raw operation membershipEpoch before duplicate lookup, pendingQueue, or admitOperation', () => {
      const epochCap = createEpochTransitionCapability('coord-1', 'session-001');
      const transportCap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        epochCapability: epochCap,
        transportCapability: transportCap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 1);
      authEngine.transitionEpoch(2, epochCap);

      const ctx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, transportCap);

      // Seed one valid epoch-2 operation so duplicate & out-of-order pendingQueue paths are exercised
      const seedRes = authEngine.ingestRepairBatch(
        {
          requestId: 'req-seed',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-A',
          fromSequence: 1,
          toSequence: 1,
          membershipEpoch: 2,
          operations: [
            {
              logicalEventId: 'op-a1',
              originPeerId: 'peer-A',
              membershipEpoch: 2,
              messageType: 'PLAY',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: {},
            },
          ],
        },
        ctx,
      );
      expect(seedRes[0]!.code).toBe('APPLIED');
      const stateAfterSeed = authEngine.getState();

      const observations: Readonly<OperationOutcomeObservation>[] = [];
      authEngine.onOperationOutcome(() => {
        throw new Error('observer boom');
      });
      authEngine.onOperationOutcome((obs) => observations.push(obs));

      const invalidCases = [
        { label: 'missing-op-epoch', epoch: undefined, seq: 3, id: 'op-a3-missing', expected: 'REJECTED_INVALID' },
        { label: 'zero-op-epoch', epoch: 0, seq: 3, id: 'op-a3-zero', expected: 'REJECTED_INVALID' },
        { label: 'float-op-epoch', epoch: 2.5, seq: 3, id: 'op-a3-float', expected: 'REJECTED_INVALID' },
        { label: 'nan-op-epoch', epoch: Number.NaN, seq: 3, id: 'op-a3-nan', expected: 'REJECTED_INVALID' },
        { label: 'stale-out-of-order-op', epoch: 1, seq: 3, id: 'op-a3-stale', expected: 'REJECTED_OBSOLETE_EPOCH' },
        { label: 'future-out-of-order-op', epoch: 3, seq: 3, id: 'op-a3-future', expected: 'REJECTED_OBSOLETE_EPOCH' },
        { label: 'stale-duplicate-id-op', epoch: 1, seq: 1, id: 'op-a1', expected: 'REJECTED_OBSOLETE_EPOCH' },
      ] as const;

      for (const tc of invalidCases) {
        const res = authEngine.ingestRepairBatch(
          {
            requestId: `req-${tc.label}`,
            sessionId: 'session-001',
            supplierPeerId: 'peer-supplier',
            originPeerId: 'peer-A',
            fromSequence: tc.seq,
            toSequence: tc.seq,
            membershipEpoch: 2,
            operations: [
              {
                logicalEventId: tc.id,
                originPeerId: 'peer-A',
                membershipEpoch: tc.epoch as number,
                messageType: 'SEEK',
                logicalTimestamp: 2,
                originSequenceNumber: tc.seq,
                causalContext: tc.seq === 3 ? { 'peer-A': 2 } : {},
                payload: { targetPositionMs: 4321 },
              },
            ],
          },
          ctx,
        );
        expect(res).toHaveLength(1);
        expect(res[0]!.accepted).toBe(false);
        expect(res[0]!.code).toBe(tc.expected);
      }

      expect(observations).toHaveLength(invalidCases.length);
      for (const obs of observations) {
        expect(Object.isFrozen(obs)).toBe(true);
        expect(Object.isFrozen(obs.decision)).toBe(true);
        expect(obs.scope).toBe('OPERATION');
        expect(obs.source).toBe('REPAIR_BATCH');
      }
      expect(authEngine.getStats().listenerErrorCount).toBe(invalidCases.length);
      expect(authEngine.pendingQueueSize).toBe(0);
      expect(authEngine.logSize).toBe(1);
      expect(authEngine.getOperationLog().get('op-a3-stale')).toBeUndefined();
      expect(authEngine.getOperationLog().get('op-a3-future')).toBeUndefined();
      expect(authEngine.replicationFrontier).toEqual({ 'peer-A': 1 });
      expect(authEngine.getState()).toBe(stateAfterSeed);

      authEngine.dispose();
    });

    it('rejects invalid operations individually in mixed batches while preserving valid admission, buffering, and Phase 7.3 omitted-metadata compatibility', () => {
      const epochCap = createEpochTransitionCapability('coord-1', 'session-001');
      const transportCap = createTransportRegistrationCapability('t-1', 'session-001');
      const authEngine = new LeaderlessSyncEngine({
        sessionId: 'session-001',
        localPeerId: 'peer-local',
        clock: { now: () => 1000 },
        epochCapability: epochCap,
        transportCapability: transportCap,
      });
      authEngine.authorizePeerGeneration('peer-supplier', 1);
      const ctx = createAuthenticatedSupplierContext(authEngine, 'peer-supplier', 1, transportCap);

      // Phase 7.3 compatibility batch omitting sessionId and batch.membershipEpoch works cleanly at epoch 1
      const compatDecisions = authEngine.ingestRepairBatch(
        {
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-compat',
          fromSequence: 1,
          toSequence: 1,
          operations: [
            {
              logicalEventId: 'compat-1',
              originPeerId: 'peer-compat',
              membershipEpoch: 1,
              messageType: 'PLAY',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: {},
            },
          ],
        } as any,
        ctx,
      );
      expect(compatDecisions.map((d) => d.code)).toEqual(['APPLIED']);
      expect(authEngine.replicationFrontier['peer-compat']).toBe(1);
      expect(authEngine.getState().status).toBe('playing');

      // Mixed Phase 7.3 compatibility batch (omitted sessionId & batch.membershipEpoch): valid op applies, future op rejects individually
      const compatMixedDecisions = authEngine.ingestRepairBatch(
        {
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-compat',
          fromSequence: 2,
          toSequence: 3,
          operations: [
            {
              logicalEventId: 'compat-2-valid',
              originPeerId: 'peer-compat',
              membershipEpoch: 1,
              messageType: 'SEEK',
              logicalTimestamp: 2,
              originSequenceNumber: 2,
              causalContext: { 'peer-compat': 1 },
              payload: { targetPositionMs: 750 },
            },
            {
              logicalEventId: 'compat-3-future',
              originPeerId: 'peer-compat',
              membershipEpoch: 2,
              messageType: 'PAUSE',
              logicalTimestamp: 3,
              originSequenceNumber: 3,
              causalContext: { 'peer-compat': 2 },
              payload: {},
            },
          ],
        } as any,
        ctx,
      );
      expect(compatMixedDecisions.map((d) => d.code)).toEqual([
        'APPLIED',
        'REJECTED_OBSOLETE_EPOCH',
      ]);
      expect(authEngine.replicationFrontier['peer-compat']).toBe(2);
      expect(authEngine.getOperationLog().get('compat-3-future')).toBeUndefined();

      // Advance to epoch 2 and send mixed batch on same origin (missing seq 2 has stale epoch; seq 3 valid) plus bad other-origin op
      authEngine.transitionEpoch(2, epochCap);
      const observations: Readonly<OperationOutcomeObservation>[] = [];
      authEngine.onOperationOutcome((obs) => observations.push(obs));

      const mixedDecisions = authEngine.ingestRepairBatch(
        {
          requestId: 'req-mixed-1',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: '',
          fromSequence: 1,
          toSequence: 3,
          membershipEpoch: 2,
          operations: [
            {
              logicalEventId: 'm-c1',
              originPeerId: 'peer-C',
              membershipEpoch: 2,
              messageType: 'SEEK',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: { targetPositionMs: 1200 },
            },
            {
              logicalEventId: 'm-c2-stale',
              originPeerId: 'peer-C',
              membershipEpoch: 1,
              messageType: 'SEEK',
              logicalTimestamp: 2,
              originSequenceNumber: 2,
              causalContext: { 'peer-C': 1 },
              payload: { targetPositionMs: 9000 },
            },
            {
              logicalEventId: 'm-d1-future',
              originPeerId: 'peer-D',
              membershipEpoch: 3,
              messageType: 'SEEK',
              logicalTimestamp: 1,
              originSequenceNumber: 1,
              causalContext: {},
              payload: { targetPositionMs: 5000 },
            },
            {
              logicalEventId: 'm-c3-valid',
              originPeerId: 'peer-C',
              membershipEpoch: 2,
              messageType: 'PAUSE',
              logicalTimestamp: 3,
              originSequenceNumber: 3,
              causalContext: { 'peer-C': 2 },
              payload: {},
            },
          ],
        },
        ctx,
      );

      expect(mixedDecisions.map((d) => d.code)).toEqual([
        'APPLIED',
        'REJECTED_OBSOLETE_EPOCH',
        'REJECTED_OBSOLETE_EPOCH',
        'BUFFERED_PENDING_DEPENDENCY',
      ]);
      expect(observations.map((o) => o.decision.code)).toEqual([
        'APPLIED',
        'REJECTED_OBSOLETE_EPOCH',
        'REJECTED_OBSOLETE_EPOCH',
        'BUFFERED_PENDING_DEPENDENCY',
      ]);
      expect(authEngine.getOperationLog().get('m-c1')).toBeDefined();
      expect(authEngine.getOperationLog().get('m-c2-stale')).toBeUndefined();
      expect(authEngine.getOperationLog().get('m-d1-future')).toBeUndefined();
      expect(authEngine.replicationFrontier['peer-C']).toBe(1);
      expect(authEngine.replicationFrontier['peer-D']).toBeUndefined();
      expect(authEngine.pendingQueueSize).toBe(1);
      expect(authEngine.getPendingGaps()).toEqual([
        { originPeerId: 'peer-C', fromSequence: 2, toSequence: 2 },
      ]);
      expect(authEngine.getState().status).toBe('playing');

      // Delivering valid epoch-2 m-c2 drains buffered valid m-c3-valid
      const drainDecisions = authEngine.ingestRepairBatch(
        {
          requestId: 'req-mixed-drain',
          sessionId: 'session-001',
          supplierPeerId: 'peer-supplier',
          originPeerId: 'peer-C',
          fromSequence: 2,
          toSequence: 2,
          membershipEpoch: 2,
          operations: [
            {
              logicalEventId: 'm-c2-valid',
              originPeerId: 'peer-C',
              membershipEpoch: 2,
              messageType: 'SEEK',
              logicalTimestamp: 2,
              originSequenceNumber: 2,
              causalContext: { 'peer-C': 1 },
              payload: { targetPositionMs: 2200 },
            },
          ],
        },
        ctx,
      );
      expect(drainDecisions.map((d) => d.code)).toEqual(['APPLIED']);
      expect(authEngine.replicationFrontier['peer-C']).toBe(3);
      expect(authEngine.pendingQueueSize).toBe(0);
      expect(authEngine.getState().status).toBe('paused');

      authEngine.dispose();
    });
  });
});
