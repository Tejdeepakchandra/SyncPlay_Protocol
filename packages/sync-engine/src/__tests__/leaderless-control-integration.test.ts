/**
 * Stage 2A Cross-Package Integration Suite:
 * @syncplay/protocol + @syncplay/control-events + @syncplay/sync-engine (LeaderlessSyncEngine)
 * over deterministic in-memory PeerMesh mocks (non-WebRTC).
 *
 * Verifies all Stage 2A contract guarantees:
 * 1. Atomic single-commit causal stamping & envelope immutability.
 * 2. Exact match between locally committed operation and wire-published ProtocolMessage.
 * 3. Multi-peer control propagation (PLAY, PAUSE, SEEK, RATE_CHANGE).
 * 4. Rejection of missing/malformed causal metadata & No-Forwarding violations.
 * 5. Transport + engine rejection of stale and unannounced connectionGeneration.
 * 6. Full backward compatibility with BaselineSyncEngine / apps/demo contracts.
 * 7. Retry preserving logicalEventId + causal identity, fresh messageId, and active generation updates.
 * 8. Deterministic convergence across concurrent 2-peer and 3-peer delivery orders.
 * 9. Out-of-order causal buffering (PendingDependencyQueue) and automatic drain/unblock.
 */

import { describe, it, expect, vi } from 'vitest';
import {
  PROTOCOL_VERSION,
  validateMessage,
  type ProtocolMessage,
} from '@syncplay/protocol';
import type {
  PeerMesh,
  InboundMessage,
  PeerStatus,
  SendResult,
} from '@syncplay/peer-mesh';
import {
  ControlEventServiceImpl,
  type AnyControlSyncEvent,
  type SyncEventReceiver,
} from '@syncplay/control-events';
import { BaselineSyncEngine } from '../baseline-sync-engine.js';
import { LeaderlessSyncEngine } from '../engine/leaderless-sync-engine.js';
import { SyncEngineError } from '../errors.js';

interface QueuedTransmission {
  readonly fromPeerId: string;
  readonly toPeerId: string;
  readonly message: ProtocolMessage;
  deliver(): void;
}

class ControlledMockMeshNetwork {
  private readonly handlersByPeer = new Map<string, Set<(msg: InboundMessage) => void>>();
  private readonly statusHandlersByPeer = new Map<string, Set<(s: PeerStatus) => void>>();
  private readonly peersByNode = new Map<string, Map<string, PeerStatus>>();
  private readonly sentHistoryByPeer = new Map<string, Array<{ toPeerId: string; message: ProtocolMessage }>>();
  public readonly outboundQueue: QueuedTransmission[] = [];
  public autoDeliver = true;

  public registerPeer(peerId: string): PeerMesh {
    this.handlersByPeer.set(peerId, new Set());
    this.statusHandlersByPeer.set(peerId, new Set());
    this.peersByNode.set(peerId, new Map());
    this.sentHistoryByPeer.set(peerId, []);

    const mesh: PeerMesh = {
      connect: vi.fn().mockResolvedValue(undefined),
      disconnect: vi.fn(),
      send: vi.fn((targetPeerId: string, message: ProtocolMessage): SendResult => {
        const peerStatus = this.peersByNode.get(peerId)?.get(targetPeerId);
        if (!peerStatus || peerStatus.state !== 'CONNECTED' || peerStatus.dataChannelState !== 'open') {
          return { ok: false, error: 'Peer not connected' };
        }
        // Simulate wire JSON serialization boundary
        const wireCopy = JSON.parse(JSON.stringify(message)) as ProtocolMessage;
        this.sentHistoryByPeer.get(peerId)!.push({ toPeerId: targetPeerId, message: wireCopy });

        const deliver = () => {
          const targets = this.handlersByPeer.get(targetPeerId);
          if (!targets) return;
          for (const handler of targets) {
            handler({ fromPeerId: peerId, message: JSON.parse(JSON.stringify(wireCopy)) as ProtocolMessage });
          }
        };

        if (this.autoDeliver) {
          deliver();
        } else {
          this.outboundQueue.push({
            fromPeerId: peerId,
            toPeerId: targetPeerId,
            message: wireCopy,
            deliver,
          });
        }

        return { ok: true };
      }),
      getPeerStatus: (targetPeerId: string) => this.peersByNode.get(peerId)?.get(targetPeerId),
      listPeers: () => [...(this.peersByNode.get(peerId)?.values() ?? [])],
      onMessage: (handler) => {
        const set = this.handlersByPeer.get(peerId)!;
        set.add(handler);
        return () => {
          set.delete(handler);
        };
      },
      onPeerStatus: (handler) => {
        const set = this.statusHandlersByPeer.get(peerId)!;
        set.add(handler);
        return () => {
          set.delete(handler);
        };
      },
      dispose: vi.fn().mockResolvedValue(undefined),
    };

    return mesh;
  }

  public connectBiDirectional(
    peerA: string,
    peerB: string,
    genA: number = 1,
    genB: number = 1,
    timestampMs: number = 1000,
  ): void {
    this.setRemoteStatus(peerA, {
      peerId: peerB,
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: genB,
      lastUpdatedAt: timestampMs,
    });
    this.setRemoteStatus(peerB, {
      peerId: peerA,
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: genA,
      lastUpdatedAt: timestampMs,
    });
  }

  public setRemoteStatus(observerPeerId: string, status: PeerStatus): void {
    const map = this.peersByNode.get(observerPeerId);
    if (!map) return;
    map.set(status.peerId, status);
    const handlers = this.statusHandlersByPeer.get(observerPeerId);
    if (handlers) {
      for (const h of handlers) h(status);
    }
  }

  public getSentMessages(peerId: string): ReadonlyArray<{ toPeerId: string; message: ProtocolMessage }> {
    return this.sentHistoryByPeer.get(peerId) ?? [];
  }

  public deliverNextMatching(fromPeerId: string, toPeerId: string): boolean {
    const idx = this.outboundQueue.findIndex(
      (q) => q.fromPeerId === fromPeerId && q.toPeerId === toPeerId,
    );
    if (idx === -1) return false;
    const [tx] = this.outboundQueue.splice(idx, 1);
    tx!.deliver();
    return true;
  }

  public injectRawInbound(toPeerId: string, fromPeerId: string, message: ProtocolMessage): void {
    const handlers = this.handlersByPeer.get(toPeerId);
    if (!handlers) return;
    for (const h of handlers) {
      h({ fromPeerId, message });
    }
  }
}

interface PeerStack {
  peerId: string;
  mesh: PeerMesh;
  controlService: ControlEventServiceImpl;
  engine: LeaderlessSyncEngine;
  decisions: Array<{ event: AnyControlSyncEvent; code: string; accepted: boolean }>;
  stateChanges: number;
}

function createPeerStack(
  network: ControlledMockMeshNetwork,
  peerId: string,
  sessionId: string,
  clockMs: () => number,
  options?: {
    localConnectionGeneration?: number;
    minPlaybackRate?: number;
    maxPlaybackRate?: number;
  },
): PeerStack {
  const mesh = network.registerPeer(peerId);
  const clock = { now: clockMs };
  const controlService = new ControlEventServiceImpl(mesh, {
    sessionId,
    localPeerId: peerId,
    clock,
  });
  const engine = new LeaderlessSyncEngine({
    sessionId,
    localPeerId: peerId,
    clock,
    localConnectionGeneration: options?.localConnectionGeneration,
    minPlaybackRate: options?.minPlaybackRate,
    maxPlaybackRate: options?.maxPlaybackRate,
  });

  const stack: PeerStack = {
    peerId,
    mesh,
    controlService,
    engine,
    decisions: [],
    stateChanges: 0,
  };

  engine.onStateChange(() => {
    stack.stateChanges++;
  });
  engine.onDecision((event, decision) => {
    stack.decisions.push({ event, code: decision.code, accepted: decision.accepted });
  });

  controlService.setReceiver(engine);
  return stack;
}

describe('Stage 2A — Leaderless Control-Events Atomic Stamping Integration', () => {
  const SESSION_ID = 'stage-2a-session';

  it('stamps all 6 causal & generation fields atomically and commits exactly once per local intent', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    const alice = createPeerStack(network, 'peer-alice', SESSION_ID, () => now, {
      localConnectionGeneration: 2,
    });
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now);
    bob.engine.authorizePeerGeneration('peer-alice', 2);
    network.connectBiDirectional('peer-alice', 'peer-bob', 2, 1, now);

    const receiveSpy = vi.spyOn(alice.engine, 'receive');
    const stampSpy = vi.spyOn(alice.engine, 'receiveLocalForOutbound');

    const res = await alice.controlService.getControls().play(4500);
    expect(res.accepted).toBe(true);
    expect(res.deliveredCount).toBe(1);

    // Exactly one atomic local commit (receive() must NOT be called in addition)
    expect(stampSpy).toHaveBeenCalledTimes(1);
    expect(receiveSpy).not.toHaveBeenCalled();
    expect(alice.engine.getStats().eventsAppliedCount).toBe(1);
    expect(alice.engine.logSize).toBe(1);
    expect(alice.engine.getState().stateVersion).toBe(1);
    expect(alice.engine.logicalClock).toBe(1);
    expect(alice.decisions).toHaveLength(1);
    expect(alice.stateChanges).toBe(1);

    // Inspect exact wire message published by ControlEventServiceImpl
    const sent = network.getSentMessages('peer-alice');
    expect(sent).toHaveLength(1);
    const wireMsg = sent[0]!.message;

    expect(validateMessage(wireMsg).ok).toBe(true);
    expect(wireMsg.originPeerId).toBe('peer-alice');
    expect(wireMsg.membershipEpoch).toBe(1);
    expect(wireMsg.connectionGeneration).toBe(2);
    expect(wireMsg.logicalTimestamp).toBe(1);
    expect(wireMsg.originSequenceNumber).toBe(1);
    expect(wireMsg.causalContext).toEqual({});
    expect(wireMsg.logicalEventId).toBe(res.logicalEventId);

    // Local decision event carries identical stamped envelope metadata
    expect(alice.decisions[0]!.event.message).toEqual(wireMsg);
    expect(Object.isFrozen(alice.decisions[0]!.event.message)).toBe(true);
    expect(Object.isFrozen(alice.decisions[0]!.event.message.causalContext)).toBe(true);

    // Bob's engine applied the remote stamped operation
    expect(bob.engine.getState().status).toBe('playing');
    expect(bob.engine.getState().anchorPositionMs).toBe(4500);
    expect(bob.engine.logicalClock).toBe(1);
    expect(bob.engine.replicationFrontier).toEqual({ 'peer-alice': 1 });

    // Bob issues SEEK next -> causalContext MUST include peer-alice: 1 and L = 2
    now = 2000;
    const seekRes = await bob.controlService.getControls().seek(12000);
    expect(seekRes.accepted).toBe(true);
    const bobWire = network.getSentMessages('peer-bob')[0]!.message;
    expect(bobWire.originPeerId).toBe('peer-bob');
    expect(bobWire.membershipEpoch).toBe(1);
    expect(bobWire.connectionGeneration).toBe(1);
    expect(bobWire.logicalTimestamp).toBe(2);
    expect(bobWire.originSequenceNumber).toBe(1);
    expect(bobWire.causalContext).toEqual({ 'peer-alice': 1 });

    // Alice replies with PAUSE -> causalContext covers both peer-alice:1 and peer-bob:1, L = 3
    now = 3000;
    await alice.controlService.getControls().pause(12500);
    const alicePauseWire = network.getSentMessages('peer-alice')[1]!.message;
    expect(alicePauseWire.logicalTimestamp).toBe(3);
    expect(alicePauseWire.originSequenceNumber).toBe(2);
    expect(alicePauseWire.causalContext).toEqual({ 'peer-alice': 1, 'peer-bob': 1 });
    expect(alice.engine.getState().status).toBe('paused');
    expect(bob.engine.getState().status).toBe('paused');

    // Bob sets playbackRate 1.5 -> causalContext covers peer-alice:2 and peer-bob:1, L = 4
    now = 4000;
    await bob.controlService.getControls().setPlaybackRate(1.5);
    const bobRateWire = network.getSentMessages('peer-bob')[1]!.message;
    expect(bobRateWire.logicalTimestamp).toBe(4);
    expect(bobRateWire.originSequenceNumber).toBe(2);
    expect(bobRateWire.causalContext).toEqual({ 'peer-alice': 2, 'peer-bob': 1 });
    expect(alice.engine.getState().playbackRate).toBe(1.5);
    expect(bob.engine.getState().playbackRate).toBe(1.5);
  });

  it('aborts broadcast and leaves local causal sequence/clock clean when local validation fails', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    // Engine stricter than ControlEventService default [0.25..4.0]
    const alice = createPeerStack(network, 'peer-alice', SESSION_ID, () => now, {
      minPlaybackRate: 0.5,
      maxPlaybackRate: 2.0,
    });
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now);
    network.connectBiDirectional('peer-alice', 'peer-bob', 1, 1, now);

    // Rate 0.3 passes ControlEventService boundary (>=0.25) but fails engine minPlaybackRate (0.5)
    const badRes = await alice.controlService.getControls().setPlaybackRate(0.3);
    expect(badRes.accepted).toBe(false);
    expect(badRes.error?.code).toBe('ENGINE_ERROR');
    expect(network.getSentMessages('peer-alice')).toHaveLength(0);
    expect(alice.controlService.getStats().deduplication.size).toBe(0);

    // Zero sequence hole, zero clock advance, zero log pollution
    expect(alice.engine.logicalClock).toBe(0);
    expect(alice.engine.logSize).toBe(0);
    expect(alice.engine.getState().stateVersion).toBe(0);

    // Next valid intent still gets originSequenceNumber = 1 and logicalTimestamp = 1
    const goodRes = await alice.controlService.getControls().play(1000);
    expect(goodRes.accepted).toBe(true);
    const sent = network.getSentMessages('peer-alice')[0]!.message;
    expect(sent.originSequenceNumber).toBe(1);
    expect(sent.logicalTimestamp).toBe(1);
    expect(bob.engine.getState().status).toBe('playing');

    // Duplicate local logicalEventId rejected cleanly without advancing sequence or clock
    const firstStamped = alice.decisions[0]!.event;
    expect(() => alice.engine.receiveLocalForOutbound(firstStamped)).toThrow(SyncEngineError);
    expect(alice.engine.logicalClock).toBe(1);
    expect(alice.engine.logSize).toBe(1);
  });

  it('rejects remote events missing or corrupting causal metadata', () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now);
    network.registerPeer('peer-alice');
    network.connectBiDirectional('peer-alice', 'peer-bob', 1, 1, now);

    // 1. Missing logicalTimestamp
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-alice',
      messageId: 'msg-no-ts',
      logicalEventId: 'evt-no-ts',
      membershipEpoch: 1,
      originSequenceNumber: 1,
      causalContext: {},
      payload: { targetPositionMs: 1000 },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');

    // 2. Missing originSequenceNumber (must NOT silently default to 1)
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-alice',
      messageId: 'msg-no-seq',
      logicalEventId: 'evt-no-seq',
      membershipEpoch: 1,
      logicalTimestamp: 1,
      causalContext: {},
      payload: { targetPositionMs: 1000 },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');

    // 3. Missing causalContext (must NOT silently default to {})
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-alice',
      messageId: 'msg-no-ctx',
      logicalEventId: 'evt-no-ctx',
      membershipEpoch: 1,
      logicalTimestamp: 1,
      originSequenceNumber: 1,
      payload: { targetPositionMs: 1000 },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');

    // 4. Inflated Lamport timestamp (L = 5 when expected L = 1)
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-alice',
      messageId: 'msg-bad-clock',
      logicalEventId: 'evt-bad-clock',
      membershipEpoch: 1,
      logicalTimestamp: 5,
      originSequenceNumber: 1,
      causalContext: {},
      payload: { targetPositionMs: 1000 },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');

    // 5. Self-referential causalContext (dep seq >= originSeq)
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-alice',
      messageId: 'msg-self-cycle',
      logicalEventId: 'evt-self-cycle',
      membershipEpoch: 1,
      logicalTimestamp: 2,
      originSequenceNumber: 1,
      causalContext: { 'peer-alice': 1 },
      payload: { targetPositionMs: 1000 },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_CAUSAL_VIOLATION');

    // 6. Strict No-Forwarding violation on live broadcast (originPeerId !== senderPeerId)
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-charlie',
      messageId: 'msg-forwarded',
      logicalEventId: 'evt-forwarded',
      membershipEpoch: 1,
      logicalTimestamp: 1,
      originSequenceNumber: 1,
      causalContext: {},
      payload: { targetPositionMs: 1000 },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_INVALID');

    // State and clock remain clean
    expect(bob.engine.logicalClock).toBe(0);
    expect(bob.engine.logSize).toBe(0);
    expect(bob.engine.getState().stateVersion).toBe(0);
  });

  it('rejects stale and unannounced connectionGeneration at both transport and engine boundaries', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now);
    network.registerPeer('peer-alice');
    network.connectBiDirectional('peer-alice', 'peer-bob', 2, 1, now);
    bob.engine.authorizePeerGeneration('peer-alice', 2);

    // Transport drops gen 1 (< 2)
    network.injectRawInbound('peer-bob', 'peer-alice', {
      protocolVersion: PROTOCOL_VERSION,
      messageType: 'PLAY',
      sessionId: SESSION_ID,
      senderPeerId: 'peer-alice',
      originPeerId: 'peer-alice',
      messageId: 'msg-gen-1',
      logicalEventId: 'evt-gen-1',
      membershipEpoch: 1,
      connectionGeneration: 1,
      logicalTimestamp: 1,
      originSequenceNumber: 1,
      causalContext: {},
      payload: { targetPositionMs: 2000 },
    });
    expect(bob.controlService.getStats().inboundDroppedCount).toBe(1);
    expect(bob.engine.logSize).toBe(0);

    // Direct engine delivery also rejects stale gen 1 and unannounced gen 3
    bob.engine.receive({
      origin: 'remote',
      localTimestamp: now,
      message: {
        protocolVersion: PROTOCOL_VERSION,
        messageType: 'PLAY',
        sessionId: SESSION_ID,
        senderPeerId: 'peer-alice',
        originPeerId: 'peer-alice',
        messageId: 'msg-gen-1-direct',
        logicalEventId: 'evt-gen-1-direct',
        membershipEpoch: 1,
        connectionGeneration: 1,
        logicalTimestamp: 1,
        originSequenceNumber: 1,
        causalContext: {},
        payload: { targetPositionMs: 2000 },
      },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_INVALID');

    bob.engine.receive({
      origin: 'remote',
      localTimestamp: now,
      message: {
        protocolVersion: PROTOCOL_VERSION,
        messageType: 'PLAY',
        sessionId: SESSION_ID,
        senderPeerId: 'peer-alice',
        originPeerId: 'peer-alice',
        messageId: 'msg-gen-3-direct',
        logicalEventId: 'evt-gen-3-direct',
        membershipEpoch: 1,
        connectionGeneration: 3,
        logicalTimestamp: 1,
        originSequenceNumber: 1,
        causalContext: {},
        payload: { targetPositionMs: 2000 },
      },
    });
    expect(bob.engine.getLastDecision()?.accepted).toBe(false);
    expect(bob.engine.getLastDecision()?.code).toBe('REJECTED_INVALID');
    expect(bob.engine.logSize).toBe(0);
  });

  it('preserves BaselineSyncEngine and apps/demo contracts unmodified', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    const meshA = network.registerPeer('peer-alice');
    const meshB = network.registerPeer('peer-bob');
    network.connectBiDirectional('peer-alice', 'peer-bob', 1, 1, now);

    const svcA = new ControlEventServiceImpl(meshA, {
      sessionId: SESSION_ID,
      localPeerId: 'peer-alice',
      clock: { now: () => now },
    });
    const svcB = new ControlEventServiceImpl(meshB, {
      sessionId: SESSION_ID,
      localPeerId: 'peer-bob',
      clock: { now: () => now },
    });

    const engineA = new BaselineSyncEngine({
      sessionId: SESSION_ID,
      localPeerId: 'peer-alice',
      clock: { now: () => now },
    });
    const engineB = new BaselineSyncEngine({
      sessionId: SESSION_ID,
      localPeerId: 'peer-bob',
      clock: { now: () => now },
    });

    let lastAEvent: AnyControlSyncEvent | undefined;
    engineA.onDecision((evt) => {
      lastAEvent = evt;
    });

    svcA.setReceiver(engineA);
    svcB.setReceiver(engineB);

    const playRes = await svcA.getControls().play(3000);
    expect(playRes.accepted).toBe(true);
    expect(engineA.getState().status).toBe('playing');
    expect(engineA.getState().anchorPositionMs).toBe(3000);
    expect(engineB.getState().status).toBe('playing');
    expect(engineB.getState().anchorPositionMs).toBe(3000);

    // BaselineSyncEngine path leaves distributed causal headers unset unless configured
    const wire = network.getSentMessages('peer-alice')[0]!.message;
    expect(wire.logicalTimestamp).toBeUndefined();
    expect(wire.connectionGeneration).toBeUndefined();

    // Retry matching apps/demo pattern continues to work without re-applying
    expect(lastAEvent).toBeDefined();
    const retryRes = await svcA.getControls().retry(lastAEvent!);
    expect(retryRes.accepted).toBe(true);
    expect(engineA.getState().stateVersion).toBe(1);
    expect(svcB.getStats().deduplication.duplicateCount).toBe(1);

    // Simulated receiver error (apps/demo toggle behavior) aborts broadcast cleanly
    const throwingReceiver: SyncEventReceiver = {
      receive() {
        throw new Error('Simulated UI failure toggle');
      },
    };
    svcA.setReceiver(throwingReceiver);
    const errRes = await svcA.getControls().pause();
    expect(errRes.accepted).toBe(false);
    expect(errRes.error?.code).toBe('ENGINE_ERROR');
    expect(engineB.getState().status).toBe('playing');
  });

  it('handles retry with fresh messageId, preserved causal identity, and active generation after reconnect', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    network.autoDeliver = false;

    const alice = createPeerStack(network, 'peer-alice', SESSION_ID, () => now, {
      localConnectionGeneration: 1,
    });
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now, {
      localConnectionGeneration: 1,
    });
    network.connectBiDirectional('peer-alice', 'peer-bob', 1, 1, now);

    // 1. Alice executes seek(8000) while on generation 1, but packet is lost (never delivered to Bob)
    const seekRes = await alice.controlService.getControls().seek(8000);
    expect(seekRes.accepted).toBe(true);
    const initialDecision = alice.decisions[0]!;
    const lostPacket = network.outboundQueue.shift()!;
    expect(lostPacket.message.connectionGeneration).toBe(1);
    expect(lostPacket.message.logicalTimestamp).toBe(1);
    expect(lostPacket.message.originSequenceNumber).toBe(1);

    // 2. Alice disconnects and rejoins at generation 2; both sides authorize gen 2
    now = 5000;
    alice.engine.authorizePeerGeneration('peer-alice', 2);
    bob.engine.authorizePeerGeneration('peer-alice', 2);
    network.connectBiDirectional('peer-alice', 'peer-bob', 2, 1, now);

    // 3. Alice retries the original generation-1 operation over the new gen-2 connection
    const retryRes = await alice.controlService.getControls().retry(initialDecision.event);
    expect(retryRes.accepted).toBe(true);
    expect(retryRes.logicalEventId).toBe(seekRes.logicalEventId);

    // Local engine was NOT re-committed or ticked again
    expect(alice.engine.logSize).toBe(1);
    expect(alice.engine.logicalClock).toBe(1);
    expect(alice.engine.getState().stateVersion).toBe(1);
    expect(alice.decisions).toHaveLength(1);

    // Retried packet carries fresh messageId, current sender generation 2, and identical causal metadata
    expect(network.outboundQueue).toHaveLength(1);
    const retryTx = network.outboundQueue[0]!;
    expect(retryTx.message.messageId).not.toBe(lostPacket.message.messageId);
    expect(retryTx.message.logicalEventId).toBe(lostPacket.message.logicalEventId);
    expect(retryTx.message.originPeerId).toBe('peer-alice');
    expect(retryTx.message.membershipEpoch).toBe(1);
    expect(retryTx.message.logicalTimestamp).toBe(1);
    expect(retryTx.message.originSequenceNumber).toBe(1);
    expect(retryTx.message.causalContext).toEqual({});
    expect(retryTx.message.connectionGeneration).toBe(2);

    // Deliver retry packet -> Bob accepts cleanly under active gen 2!
    expect(network.deliverNextMatching('peer-alice', 'peer-bob')).toBe(true);
    expect(bob.engine.getState().anchorPositionMs).toBe(8000);
    expect(bob.engine.logicalClock).toBe(1);
    expect(bob.engine.replicationFrontier).toEqual({ 'peer-alice': 1 });

    // Stale delayed gen-1 original arriving later MUST be rejected by Bob
    network.injectRawInbound('peer-bob', 'peer-alice', lostPacket.message);
    expect(bob.controlService.getStats().inboundDroppedCount).toBe(1);
    expect(bob.engine.logSize).toBe(1);

    // Same-generation retry duplicate arriving after Bob already accepted is deduplicated cleanly
    await alice.controlService.getControls().retry(initialDecision.event);
    expect(network.deliverNextMatching('peer-alice', 'peer-bob')).toBe(true);
    expect(bob.controlService.getStats().deduplication.duplicateCount).toBe(1);
    expect(bob.engine.logSize).toBe(1);
  });

  it('converges deterministically under concurrent 2-peer and 3-peer operations in differing delivery orders', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    network.autoDeliver = false;

    const alice = createPeerStack(network, 'peer-alice', SESSION_ID, () => now);
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now);
    const charlie = createPeerStack(network, 'peer-charlie', SESSION_ID, () => now);

    network.connectBiDirectional('peer-alice', 'peer-bob', 1, 1, now);
    network.connectBiDirectional('peer-alice', 'peer-charlie', 1, 1, now);
    network.connectBiDirectional('peer-bob', 'peer-charlie', 1, 1, now);

    // Initial synchronized PLAY(0) from Alice delivered to Bob and Charlie
    await alice.controlService.getControls().play(0);
    expect(network.deliverNextMatching('peer-alice', 'peer-bob')).toBe(true);
    expect(network.deliverNextMatching('peer-alice', 'peer-charlie')).toBe(true);

    // Concurrently at L=2: Alice seeks 11000, Bob sets rate 1.75x, Charlie seeks 22000 & pauses
    now = 2000;
    await alice.controlService.getControls().seek(11000);
    await bob.controlService.getControls().setPlaybackRate(1.75);
    await charlie.controlService.getControls().seek(22000);
    await charlie.controlService.getControls().pause(22000);

    // Deliver in three completely different permutations across the 3 peers:
    // Order for Alice: Charlie(seek, pause), Bob(rate)
    expect(network.deliverNextMatching('peer-charlie', 'peer-alice')).toBe(true);
    expect(network.deliverNextMatching('peer-charlie', 'peer-alice')).toBe(true);
    expect(network.deliverNextMatching('peer-bob', 'peer-alice')).toBe(true);

    // Order for Bob: Alice(seek), Charlie(pause out-of-order first -> buffer, then seek -> unblock)
    expect(network.deliverNextMatching('peer-alice', 'peer-bob')).toBe(true);
    const charlieToBobTxs = network.outboundQueue.filter(
      (q) => q.fromPeerId === 'peer-charlie' && q.toPeerId === 'peer-bob',
    );
    expect(charlieToBobTxs).toHaveLength(2);
    // Deliver Charlie's seq 2 (pause) BEFORE seq 1 (seek) to test buffering inside convergence
    const pauseIdx = network.outboundQueue.indexOf(charlieToBobTxs[1]!);
    network.outboundQueue.splice(pauseIdx, 1)[0]!.deliver();
    expect(bob.engine.pendingQueueSize).toBe(1);
    expect(network.deliverNextMatching('peer-charlie', 'peer-bob')).toBe(true);
    expect(bob.engine.pendingQueueSize).toBe(0);

    // Order for Charlie: Bob(rate), Alice(seek)
    expect(network.deliverNextMatching('peer-bob', 'peer-charlie')).toBe(true);
    expect(network.deliverNextMatching('peer-alice', 'peer-charlie')).toBe(true);
    expect(network.outboundQueue).toHaveLength(0);

    // Verify all 3 peers converged bit-for-bit on status, position, rate, Lamport clock, frontiers & fingerprints
    const stateA = alice.engine.getState();
    const stateB = bob.engine.getState();
    const stateC = charlie.engine.getState();

    expect(stateA.status).toBe('paused');
    expect(stateB.status).toBe('paused');
    expect(stateC.status).toBe('paused');

    expect(stateA.anchorPositionMs).toBe(stateB.anchorPositionMs);
    expect(stateB.anchorPositionMs).toBe(stateC.anchorPositionMs);
    expect(stateA.anchorPositionMs).toBe(22000);

    expect(stateA.playbackRate).toBe(1.75);
    expect(stateB.playbackRate).toBe(1.75);
    expect(stateC.playbackRate).toBe(1.75);

    expect(alice.engine.logicalClock).toBe(3);
    expect(bob.engine.logicalClock).toBe(3);
    expect(charlie.engine.logicalClock).toBe(3);

    const expectedFrontier = { 'peer-alice': 2, 'peer-bob': 1, 'peer-charlie': 2 };
    expect(alice.engine.replicationFrontier).toEqual(expectedFrontier);
    expect(bob.engine.replicationFrontier).toEqual(expectedFrontier);
    expect(charlie.engine.replicationFrontier).toEqual(expectedFrontier);

    expect(alice.engine.createLocalDigest().historyFingerprints).toEqual(
      bob.engine.createLocalDigest().historyFingerprints,
    );
    expect(bob.engine.createLocalDigest().historyFingerprints).toEqual(
      charlie.engine.createLocalDigest().historyFingerprints,
    );
  });

  it('buffers out-of-order causal events and unblocks cleanly when cross-origin dependency arrives', async () => {
    let now = 1000;
    const network = new ControlledMockMeshNetwork();
    network.autoDeliver = false;

    const alice = createPeerStack(network, 'peer-alice', SESSION_ID, () => now);
    const bob = createPeerStack(network, 'peer-bob', SESSION_ID, () => now);
    const charlie = createPeerStack(network, 'peer-charlie', SESSION_ID, () => now);

    network.connectBiDirectional('peer-alice', 'peer-bob', 1, 1, now);
    network.connectBiDirectional('peer-alice', 'peer-charlie', 1, 1, now);
    network.connectBiDirectional('peer-bob', 'peer-charlie', 1, 1, now);

    // 1. Alice produces op1: PLAY(2000) -> deliver ONLY to Bob (Charlie has not seen it yet)
    await alice.controlService.getControls().play(2000);
    expect(network.deliverNextMatching('peer-alice', 'peer-bob')).toBe(true);

    // 2. Bob produces op2: SEEK(9000) causally depending on { peer-alice: 1 } -> deliver to Charlie FIRST!
    now = 2000;
    await bob.controlService.getControls().seek(9000);
    expect(network.deliverNextMatching('peer-bob', 'peer-charlie')).toBe(true);

    // Charlie MUST buffer Bob's op (dependency peer-alice:1 unmet) without advancing clock or state
    expect(charlie.engine.getLastDecision()?.code).toBe('BUFFERED_PENDING_DEPENDENCY');
    expect(charlie.engine.pendingQueueSize).toBe(1);
    expect(charlie.engine.logicalClock).toBe(0);
    expect(charlie.engine.getState().status).toBe('paused');
    expect(charlie.engine.getState().anchorPositionMs).toBe(0);

    // 3. Finally deliver Alice's op1 to Charlie -> Charlie unblocks Bob's seek automatically!
    expect(network.deliverNextMatching('peer-alice', 'peer-charlie')).toBe(true);

    expect(charlie.engine.pendingQueueSize).toBe(0);
    expect(charlie.engine.logicalClock).toBe(2);
    expect(charlie.engine.getState().status).toBe('playing');
    expect(charlie.engine.getState().anchorPositionMs).toBe(9000);
    expect(charlie.engine.replicationFrontier).toEqual({ 'peer-alice': 1, 'peer-bob': 1 });

    // Deliver Bob's seek to Alice as well -> full convergence
    expect(network.deliverNextMatching('peer-bob', 'peer-alice')).toBe(true);
    expect(alice.engine.getState().status).toBe('playing');
    expect(alice.engine.getState().anchorPositionMs).toBe(9000);
    expect(bob.engine.getState().status).toBe('playing');
    expect(bob.engine.getState().anchorPositionMs).toBe(9000);
  });
});
