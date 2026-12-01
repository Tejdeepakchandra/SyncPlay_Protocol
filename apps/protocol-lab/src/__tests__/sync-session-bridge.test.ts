import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  PROTOCOL_VERSION,
  type ConnectionGeneration,
  type PeerId,
  type ProtocolMessage,
  type SessionId,
} from '@syncplay/protocol';
import type {
  InboundMessage,
  PeerDescriptor,
  PeerStatus,
  RttEstimate,
  RttSample,
  RttService,
  SendResult,
  Unsubscribe,
} from '@syncplay/peer-mesh';
import {
  SessionCoordinator,
  type IPeerManager,
  type ISignalingClient,
  type JoinRoomAck,
  type SignalingPeerDisconnectedEvent,
  type SignalingPeerJoinedEvent,
  type SignalingPeerLeftEvent,
} from '../core/session-coordinator.js';
import { TelemetryStore } from '../core/telemetry-store.js';
import { SyncSessionBridge } from '../core/sync-session-bridge.js';
import { StablePeerMeshFacade } from '../core/stable-peer-mesh-facade.js';
import type { AnyControlSyncEvent } from '@syncplay/control-events';
import {
  SyncEngineError,
  createEpochTransitionCapability,
  createTransportRegistrationCapability,
} from '@syncplay/sync-engine';
import type { SyncTelemetryEntry } from '../core/sync-telemetry.js';

class TestSignalingClient implements ISignalingClient {
  disposed = false;
  joinResponses: Array<() => Promise<JoinRoomAck>> = [];

  private connectHandlers = new Set<() => void>();
  private disconnectHandlers = new Set<(reason: string) => void>();
  private peerJoinedHandlers = new Set<(event: SignalingPeerJoinedEvent) => void>();
  private peerLeftHandlers = new Set<(event: SignalingPeerLeftEvent) => void>();
  private peerDisconnectedHandlers = new Set<
    (event: SignalingPeerDisconnectedEvent) => void
  >();

  connect(_serverUrl: string): void {}

  async joinRoom(): Promise<JoinRoomAck> {
    const next = this.joinResponses.shift();
    if (next) return next();
    return { ok: true };
  }

  onConnect(handler: () => void): Unsubscribe {
    this.connectHandlers.add(handler);
    return () => this.connectHandlers.delete(handler);
  }

  onDisconnect(handler: (reason: string) => void): Unsubscribe {
    this.disconnectHandlers.add(handler);
    return () => this.disconnectHandlers.delete(handler);
  }

  onPeerJoined(handler: (event: SignalingPeerJoinedEvent) => void): Unsubscribe {
    this.peerJoinedHandlers.add(handler);
    return () => this.peerJoinedHandlers.delete(handler);
  }

  onPeerLeft(handler: (event: SignalingPeerLeftEvent) => void): Unsubscribe {
    this.peerLeftHandlers.add(handler);
    return () => this.peerLeftHandlers.delete(handler);
  }

  onPeerDisconnected(
    handler: (event: SignalingPeerDisconnectedEvent) => void,
  ): Unsubscribe {
    this.peerDisconnectedHandlers.add(handler);
    return () => this.peerDisconnectedHandlers.delete(handler);
  }

  emitConnect(): void {
    for (const h of [...this.connectHandlers]) h();
  }

  emitDisconnect(reason: string): void {
    for (const h of [...this.disconnectHandlers]) h(reason);
  }

  emitPeerJoined(event: SignalingPeerJoinedEvent): void {
    for (const h of [...this.peerJoinedHandlers]) h(event);
  }

  listenerCount(): number {
    return (
      this.connectHandlers.size +
      this.disconnectHandlers.size +
      this.peerJoinedHandlers.size +
      this.peerLeftHandlers.size +
      this.peerDisconnectedHandlers.size
    );
  }

  dispose(): void {
    this.disposed = true;
    this.connectHandlers.clear();
    this.disconnectHandlers.clear();
    this.peerJoinedHandlers.clear();
    this.peerLeftHandlers.clear();
    this.peerDisconnectedHandlers.clear();
  }
}

class TestTransportPeerManager implements IPeerManager {
  readonly peers = new Map<PeerId, PeerStatus>();
  readonly sentMessages: Array<{ targetPeerId: PeerId; message: ProtocolMessage }> = [];
  readonly connectCalls: PeerDescriptor[] = [];
  disposed = false;

  readonly messageHandlers = new Set<(msg: InboundMessage) => void>();
  readonly statusHandlers = new Set<(status: PeerStatus) => void>();
  readonly sampleHandlers = new Set<(sample: RttSample) => void>();

  onSendHook?: (targetPeerId: PeerId, message: ProtocolMessage) => SendResult;

  constructor(
    readonly localPeerId: PeerId,
    readonly sessionId: SessionId,
    readonly localGeneration: ConnectionGeneration,
  ) {}

  bindToRoom(_roomId: SessionId): void {}

  async connect(peer: PeerDescriptor): Promise<void> {
    this.connectCalls.push(peer);
    const status: PeerStatus = {
      peerId: peer.peerId,
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: peer.generation,
      lastUpdatedAt: Date.now(),
    };
    this.peers.set(peer.peerId, status);
    this.emitStatus(status);
  }

  disconnect(peerId: PeerId): void {
    this.peers.delete(peerId);
  }

  send(peerId: PeerId, message: ProtocolMessage): SendResult {
    const peer = this.peers.get(peerId);
    if (!peer || peer.state !== 'CONNECTED' || peer.dataChannelState !== 'open') {
      return { ok: false, error: 'Peer not connected' };
    }
    const copy = JSON.parse(JSON.stringify(message)) as ProtocolMessage;
    this.sentMessages.push({ targetPeerId: peerId, message: copy });
    if (this.onSendHook) {
      return this.onSendHook(peerId, copy);
    }
    return { ok: true };
  }

  getPeerStatus(peerId: PeerId): PeerStatus | undefined {
    return this.peers.get(peerId);
  }

  listPeers(): PeerStatus[] {
    return [...this.peers.values()];
  }

  getPeerGeneration(peerId: PeerId): ConnectionGeneration | undefined {
    return this.peers.get(peerId)?.generation;
  }

  getSctpMaxMessageSize(): number | undefined {
    return 65_536;
  }

  getRttService(): RttService {
    return {
      start: () => undefined,
      stop: () => undefined,
      getEstimate: (_peerId: PeerId): RttEstimate | undefined => undefined,
      onSample: (handler: (sample: RttSample) => void) => {
        this.sampleHandlers.add(handler);
        return () => this.sampleHandlers.delete(handler);
      },
      dispose: () => this.sampleHandlers.clear(),
    };
  }

  onMessage(handler: (message: InboundMessage) => void): Unsubscribe {
    this.messageHandlers.add(handler);
    return () => this.messageHandlers.delete(handler);
  }

  onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe {
    this.statusHandlers.add(handler);
    return () => this.statusHandlers.delete(handler);
  }

  emitInbound(inbound: InboundMessage): void {
    for (const h of [...this.messageHandlers]) h(inbound);
  }

  emitStatus(status: PeerStatus): void {
    this.peers.set(status.peerId, status);
    for (const h of [...this.statusHandlers]) h(status);
  }

  listenerCount(): number {
    return this.messageHandlers.size + this.statusHandlers.size + this.sampleHandlers.size;
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    this.peers.clear();
    this.messageHandlers.clear();
    this.statusHandlers.clear();
    this.sampleHandlers.clear();
  }
}

function makeHttpRoomResponse(roomId: string, peerId: string) {
  return new Response(
    JSON.stringify({
      roomId,
      peerId,
      membershipToken: `tok-${roomId}-${peerId}`,
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    }),
    { status: 201, headers: { 'Content-Type': 'application/json' } },
  );
}

async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 12; i += 1) {
    await Promise.resolve();
  }
}

describe('SyncSessionBridge & SessionCoordinator Lifecycle (Stage 2B)', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('does not create SyncSessionBridge until room join succeeds, then stamps & routes via facade', async () => {
    let monoTime = 1000;
    let wallTime = 10_000;
    const store = new TelemetryStore(() => wallTime);
    const signaling = new TestSignalingClient();
    const managers: TestTransportPeerManager[] = [];

    signaling.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-alpha',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));

    const coordinator = new SessionCoordinator({
      store,
      nowFn: () => wallTime,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-alpha', 'peer-a')),
      storage: null,
    });

    const observedBridges: Array<SyncSessionBridge | null> = [];
    coordinator.onSyncBridgeChange((b) => observedBridges.push(b));
    expect(observedBridges).toEqual([null]);
    expect(coordinator.getSyncBridge()).toBeNull();

    // HTTP createRoom succeeded, Socket.IO not connected yet -> still NO bridge
    await coordinator.createRoom('', 'lan-host');
    expect(coordinator.getSyncBridge()).toBeNull();

    // Connect Socket.IO -> session established -> bridge created & configured
    signaling.emitConnect();
    await flushMicrotasks();

    const bridge = coordinator.getSyncBridge();
    expect(bridge).not.toBeNull();
    expect(observedBridges).toEqual([null, bridge]);
    expect(bridge!.sessionId).toBe('room-alpha');
    expect(bridge!.localPeerId).toBe('peer-a');
    expect(bridge!.getLocalGeneration()).toBe(1);
    expect(bridge!.isDisposed).toBe(false);

    // Outbound intent commits once in LeaderlessSyncEngine and publishes stamped envelope via pm[0]
    const res = await bridge!.getControls().play(4000);
    expect(res.accepted).toBe(true);
    expect(res.deliveredCount).toBe(1);

    const pm = managers[0]!;
    expect(pm.sentMessages).toHaveLength(1);
    const wire = pm.sentMessages[0]!.message;
    expect(wire.originPeerId).toBe('peer-a');
    expect(wire.membershipEpoch).toBe(1);
    expect(wire.connectionGeneration).toBe(1);
    expect(wire.logicalTimestamp).toBe(1);
    expect(wire.originSequenceNumber).toBe(1);
    expect(wire.causalContext).toEqual({});

    // Bridge engine committed exactly once
    expect(bridge!.getPlaybackState().status).toBe('playing');
    expect(bridge!.getPlaybackState().anchorPositionMs).toBe(4000);
    expect(bridge!.getPlaybackState().stateVersion).toBe(1);

    // Observational telemetry captures authentic bridge lifecycle and protocol events
    const telemetryEntries = bridge!.getTelemetryStore().getSnapshot().entries;
    const kinds = telemetryEntries.map((e) => e.kind);
    expect(kinds).toContain('bridge_created');
    expect(kinds).toContain('outbound_stamped');
    expect(kinds).toContain('engine_decision');
    expect(kinds).toContain('transport_send');

    await coordinator.dispose();
    expect(bridge!.isDisposed).toBe(true);
    expect(coordinator.getSyncBridge()).toBeNull();
  });

  it('survives local generation replacement while updating engine generation and routing to new PeerManager', async () => {
    let monoTime = 1000;
    let wallTime = 10_000;
    const store = new TelemetryStore(() => wallTime);
    const signaling = new TestSignalingClient();
    const managers: TestTransportPeerManager[] = [];

    signaling.joinResponses.push(
      async () => ({
        ok: true,
        snapshot: {
          roomId: 'room-gen',
          peers: [
            { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
            { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
          ],
        },
      } as unknown as JoinRoomAck),
      async () => ({
        ok: true,
        snapshot: {
          roomId: 'room-gen',
          peers: [
            { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 2 },
            { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
          ],
        },
      } as unknown as JoinRoomAck),
    );

    const coordinator = new SessionCoordinator({
      store,
      nowFn: () => wallTime,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-gen', 'peer-a')),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');
    signaling.emitConnect();
    await flushMicrotasks();

    const bridge = coordinator.getSyncBridge()!;
    const pm1 = managers[0]!;
    const capturedEvents: AnyControlSyncEvent[] = [];
    const unsubDecision = bridge.onDecision((evt) => capturedEvents.push(evt));

    const firstPlay = await bridge.getControls().play(1500);
    expect(firstPlay.accepted).toBe(true);
    expect(pm1.sentMessages).toHaveLength(1);
    expect(pm1.sentMessages[0]!.message.connectionGeneration).toBe(1);

    // Simulate Socket.IO disconnect and reconnect advancing localGeneration 1 -> 2
    monoTime = 2000;
    wallTime = 20_000;
    signaling.emitDisconnect('transport close');
    signaling.emitConnect();
    await flushMicrotasks();

    expect(managers).toHaveLength(2);
    const pm2 = managers[1]!;
    expect(pm1.disposed).toBe(true);
    expect(pm2.localGeneration).toBe(2);

    // Same SyncSessionBridge instance stays active with preserved state & updated generation
    expect(coordinator.getSyncBridge()).toBe(bridge);
    expect(bridge.getLocalGeneration()).toBe(2);
    expect(bridge.getEngine().getLocalConnectionGeneration()).toBe(2);
    expect(bridge.getEngine().getPeerGeneration('peer-a')).toBe(2);
    expect(bridge.getEngine().logicalClock).toBe(1);

    // Retry of the gen-1 event routes exclusively via pm2 with active gen 2 and fresh messageId
    const retryRes = await bridge.getControls().retry(capturedEvents[0]!);
    expect(retryRes.accepted).toBe(true);
    expect(pm1.sentMessages).toHaveLength(1);
    expect(pm2.sentMessages).toHaveLength(1);
    expect(pm2.sentMessages[0]!.message.connectionGeneration).toBe(2);
    expect(pm2.sentMessages[0]!.message.logicalEventId).toBe(
      capturedEvents[0]!.message.logicalEventId,
    );
    expect(pm2.sentMessages[0]!.message.messageId).not.toBe(
      capturedEvents[0]!.message.messageId,
    );
    expect(pm2.sentMessages[0]!.message.logicalTimestamp).toBe(1);

    // Subsequent new control intent stamps seq=2, L=2, gen=2 on pm2
    monoTime = 3000;
    const seekRes = await bridge.getControls().seek(9000);
    expect(seekRes.accepted).toBe(true);
    expect(pm2.sentMessages).toHaveLength(2);
    expect(pm2.sentMessages[1]!.message.connectionGeneration).toBe(2);
    expect(pm2.sentMessages[1]!.message.originSequenceNumber).toBe(2);
    expect(pm2.sentMessages[1]!.message.logicalTimestamp).toBe(2);

    const genEntries = bridge
      .getTelemetryStore()
      .getSnapshot()
      .entries.filter((e) => e.kind === 'generation_changed');
    expect(genEntries).toHaveLength(1);
    expect(genEntries[0]!.connectionGeneration).toBe(2);

    unsubDecision();
    await coordinator.dispose();
  });

  it('prevents events from a replaced or left session from leaking into a new session', async () => {
    let monoTime = 1000;
    const store = new TelemetryStore(() => monoTime);
    const signalings: TestSignalingClient[] = [];
    const managers: TestTransportPeerManager[] = [];
    let nextRoomId = 'room-one';

    const coordinator = new SessionCoordinator({
      store,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => {
        const s = new TestSignalingClient();
        signalings.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse(nextRoomId, 'peer-a')),
      storage: null,
    });

    // Session 1: room-one
    await coordinator.createRoom('', 'lan-host');
    signalings[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-one',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    signalings[0]!.emitConnect();
    await flushMicrotasks();

    const bridge1 = coordinator.getSyncBridge()!;
    const pm1 = managers[0]!;
    await bridge1.getControls().play(5000);
    expect(pm1.sentMessages).toHaveLength(1);

    // Switch directly to Session 2: room-two
    nextRoomId = 'room-two';
    await coordinator.createRoom('', 'lan-host');
    signalings[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-two',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-c', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    signalings[1]!.emitConnect();
    await flushMicrotasks();

    const bridge2 = coordinator.getSyncBridge()!;
    const pm2 = managers[1]!;
    expect(bridge2).not.toBe(bridge1);
    expect(bridge1.isDisposed).toBe(true);
    expect(bridge2.sessionId).toBe('room-two');
    expect(bridge2.getEngine().logicalClock).toBe(0);
    expect(bridge2.getEngine().logSize).toBe(0);

    // Calling old bridge1 controls after session replacement fails cleanly & does NOT leak into pm2
    const oldCall = await bridge1.getControls().seek(7777);
    expect(oldCall.accepted).toBe(false);
    expect(oldCall.error?.code).toBe('DISPOSED');
    expect(pm2.sentMessages).toHaveLength(0);

    // Stray inbound message injected into old pm1 must NOT reach bridge2
    pm1.emitInbound({
      fromPeerId: 'peer-b',
      message: {
        protocolVersion: PROTOCOL_VERSION,
        messageType: 'SEEK',
        sessionId: 'room-one',
        senderPeerId: 'peer-b',
        originPeerId: 'peer-b',
        messageId: 'msg-stale-room1',
        logicalEventId: 'evt-stale-room1',
        membershipEpoch: 1,
        connectionGeneration: 1,
        logicalTimestamp: 2,
        originSequenceNumber: 1,
        causalContext: {},
        payload: { targetPositionMs: 9999 },
      },
    });
    expect(bridge2.getEngine().logSize).toBe(0);

    // Explicit leave disposes bridge2 cleanly
    await coordinator.leave();
    expect(bridge2.isDisposed).toBe(true);
    expect(coordinator.getSyncBridge()).toBeNull();
    expect(pm2.disposed).toBe(true);

    await coordinator.dispose();
  });

  it('connects two SessionCoordinators end-to-end across mocked PeerManagers and records accurate inbound telemetry without fabrication', async () => {
    let monoTime = 1000;
    const peerMsA = new TelemetryStore(() => monoTime);
    const peerMsB = new TelemetryStore(() => monoTime);
    const sigA = new TestSignalingClient();
    const sigB = new TestSignalingClient();
    const pmByPeer = new Map<PeerId, TestTransportPeerManager>();

    const wirePair = (peerId: PeerId, pm: TestTransportPeerManager) => {
      pmByPeer.set(peerId, pm);
      pm.onSendHook = (targetPeerId, message) => {
        const targetPm = pmByPeer.get(targetPeerId);
        if (!targetPm) return { ok: false, error: 'Target peer not wired' };
        targetPm.emitInbound({ fromPeerId: peerId, message });
        return { ok: true };
      };
    };

    const joinPayload = {
      ok: true,
      snapshot: {
        roomId: 'room-sync-2b',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck;
    sigA.joinResponses.push(async () => joinPayload);
    sigB.joinResponses.push(async () => joinPayload);

    const coordA = new SessionCoordinator({
      store: peerMsA,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigA,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        wirePair(localPeerId, pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-sync-2b', 'peer-a')),
      storage: null,
    });

    const coordB = new SessionCoordinator({
      store: peerMsB,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigB,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        wirePair(localPeerId, pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-sync-2b', 'peer-b')),
      storage: null,
    });

    await coordA.createRoom('', 'lan-host');
    await coordB.joinRoom('', 'room-sync-2b', 'lan-host');
    sigA.emitConnect();
    sigB.emitConnect();
    await flushMicrotasks();

    const bridgeA = coordA.getSyncBridge()!;
    const bridgeB = coordB.getSyncBridge()!;

    // Peer A sends valid PLAY(3500) -> Peer B applies via bridgeB
    const playRes = await bridgeA.getControls().play(3500);
    expect(playRes.accepted).toBe(true);
    expect(bridgeB.getPlaybackState().status).toBe('playing');
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(3500);
    expect(bridgeB.getEngine().logicalClock).toBe(1);

    // Invalid rate rejected locally -> must NOT fabricate outbound_stamped or transport_send
    const entriesBeforeBad = bridgeA.getTelemetryStore().getSnapshot().entries.length;
    const badRate = await bridgeA.executeIntent({ type: 'RATE_CHANGE', playbackRate: 99 });
    expect(badRate.accepted).toBe(false);
    const newEntriesA: SyncTelemetryEntry[] = bridgeA
      .getTelemetryStore()
      .getSnapshot()
      .entries.slice(entriesBeforeBad);
    expect(newEntriesA.map((e) => e.kind)).toEqual(['local_intent_rejected']);

    // Inbound stale generation injected on pmB is captured accurately as inbound_control_dropped
    sigB.emitPeerJoined({
      roomId: 'room-sync-2b',
      peerId: 'peer-a',
      generation: 2,
      peers: [],
    });
    await flushMicrotasks();

    pmByPeer.get('peer-b')!.emitInbound({
      fromPeerId: 'peer-a',
      message: {
        protocolVersion: PROTOCOL_VERSION,
        messageType: 'PAUSE',
        sessionId: 'room-sync-2b',
        senderPeerId: 'peer-a',
        originPeerId: 'peer-a',
        messageId: 'msg-stale-2',
        logicalEventId: 'evt-stale-2',
        membershipEpoch: 1,
        connectionGeneration: 1,
        logicalTimestamp: 2,
        originSequenceNumber: 2,
        causalContext: { 'peer-a': 1 },
        payload: {},
      },
    });
    const droppedB = bridgeB
      .getTelemetryStore()
      .getSnapshot()
      .entries.filter((e) => e.kind === 'inbound_control_dropped');
    expect(droppedB).toHaveLength(1);
    expect(bridgeB.getPlaybackState().status).toBe('playing');

    await coordA.dispose();
    await coordB.dispose();
  });

  it('cleans up listeners without leaking resources across repeated create/leave cycles', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signalings: TestSignalingClient[] = [];
    const managers: TestTransportPeerManager[] = [];

    const coordinator = new SessionCoordinator({
      store,
      createSignalingClient: () => {
        const s = new TestSignalingClient();
        signalings.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-cycle', 'peer-a')),
      storage: null,
    });

    const bridgesSeen: SyncSessionBridge[] = [];
    const unsubBridge = coordinator.onSyncBridgeChange((b) => {
      if (b) bridgesSeen.push(b);
    });

    for (let i = 0; i < 6; i += 1) {
      await coordinator.createRoom('', 'lan-host');
      const sig = signalings[i]!;
      sig.joinResponses.push(async () => ({
        ok: true,
        snapshot: {
          roomId: 'room-cycle',
          peers: [{ peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
        },
      } as unknown as JoinRoomAck));
      sig.emitConnect();
      await flushMicrotasks();

      const bridge = coordinator.getSyncBridge()!;
      await bridge.getControls().seek(1000 + i);
      expect(bridge.getEngine().logSize).toBe(1);

      await coordinator.leave();
      expect(bridge.isDisposed).toBe(true);
      expect(sig.listenerCount()).toBe(0);
      expect(managers[i]!.listenerCount()).toBe(0);
    }

    expect(bridgesSeen).toHaveLength(6);
    expect(new Set(bridgesSeen.map((b) => b.bridgeId)).size).toBe(6);

    unsubBridge();
    await coordinator.dispose();
  });
});

describe('Stage 2B.1 Hotfix — Pre-Commit Command Gate, Repeated Manual Rejoin & Identity Isolation', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('SyncSessionBridge enforces isControlReady across getControls() and direct executeIntent() before engine mutation', async () => {
    const facade = new StablePeerMeshFacade();
    const pm = new TestTransportPeerManager('peer-a', 'room-gate', 1);
    facade.attachTransport(pm, {
      sessionEpoch: 1,
      sessionId: 'room-gate',
      localPeerId: 'peer-a',
      localGeneration: 1,
    });
    const scopedMesh = facade.createSessionScopedMesh(1, 'room-gate');
    await pm.connect({ peerId: 'peer-b', sessionId: 'room-gate', generation: 1 });

    let ready = true;
    const bridge = new SyncSessionBridge({
      sessionId: 'room-gate',
      localPeerId: 'peer-a',
      localGeneration: 1,
      mesh: scopedMesh,
      initialPeerGenerations: [{ peerId: 'peer-b', generation: 1 }],
      clock: { now: () => 1000 },
      isControlReady: () =>
        ready
          ? { ok: true }
          : { ok: false, reason: 'Transport rejoining; wait for ACTIVE session' },
    });

    const recordedEvents: AnyControlSyncEvent[] = [];
    const unsub = bridge.onDecision((evt, dec) => {
      if (evt.origin === 'local' && dec.accepted) {
        recordedEvents.push(evt);
      }
    });

    // Ready -> play commits cleanly
    const initialPlay = await bridge.getControls().play(2000);
    expect(initialPlay.accepted).toBe(true);
    expect(recordedEvents).toHaveLength(1);
    expect(bridge.getDiagnosticSnapshot().localOriginSequence).toBe(1);
    expect(bridge.getDiagnosticSnapshot().logicalClock).toBe(1);

    // Block readiness -> every command path including executeIntent() and retry() rejects pre-commit
    ready = false;
    const results = [
      await bridge.getControls().pause(2500),
      await bridge.getControls().seek(9000),
      await bridge.getControls().setPlaybackRate(1.5),
      await bridge.getControls().retry(recordedEvents[0]!),
      await bridge.executeIntent({ type: 'PLAY', targetPositionMs: 4000 }),
      await bridge.executeIntent({ type: 'SEEK', targetPositionMs: 12_000 }),
    ];

    for (const res of results) {
      expect(res.accepted).toBe(false);
      expect(res.error?.code).toBe('ENGINE_ERROR');
      expect(res.error?.message).toContain('Transport rejoining');
    }

    // Zero engine partial mutation & zero outbound messages emitted while blocked
    expect(bridge.getDiagnosticSnapshot().localOriginSequence).toBe(1);
    expect(bridge.getDiagnosticSnapshot().logicalClock).toBe(1);
    expect(bridge.getDiagnosticSnapshot().logSize).toBe(1);
    expect(bridge.getPlaybackState().status).toBe('playing');
    expect(bridge.getPlaybackState().anchorPositionMs).toBe(2000);
    expect(bridge.getPlaybackState().playbackRate).toBe(1);
    expect(recordedEvents).toHaveLength(1);
    expect(pm.sentMessages).toHaveLength(1);

    const rejectedTelemetry = bridge
      .getTelemetryStore()
      .getSnapshot()
      .entries.filter((e) => e.kind === 'local_intent_rejected');
    expect(rejectedTelemetry).toHaveLength(6);

    // Backwards compatibility when isControlReady is omitted
    const compatBridge = new SyncSessionBridge({
      sessionId: 'room-compat',
      localPeerId: 'peer-a',
      localGeneration: 1,
      mesh: scopedMesh,
    });
    const compatPlay = await compatBridge.getControls().play(500);
    // Mesh session mismatch fails publish send cleanly, while bridge itself did not block call
    expect(compatPlay.accepted).toBe(true);
    compatBridge.dispose();

    unsub();
    bridge.dispose();
    await facade.dispose();
  });

  it('rejects multiple commands during detached rejoin and retries pre-disconnect op cleanly at gen 2', async () => {
    let monoTime = 1000;
    const storeA = new TelemetryStore(() => monoTime);
    const storeB = new TelemetryStore(() => monoTime);
    const sigA = new TestSignalingClient();
    const sigsB: TestSignalingClient[] = [];
    const pmsByPeer = new Map<PeerId, TestTransportPeerManager>();
    const managersB: TestTransportPeerManager[] = [];

    const makePeerManagerFactory =
      (peerLabel: 'A' | 'B') =>
      (localPeerId: PeerId, sessionId: SessionId, gen: ConnectionGeneration) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        pmsByPeer.set(localPeerId, pm);
        if (peerLabel === 'B') managersB.push(pm);
        pm.onSendHook = (targetPeerId, message) => {
          const targetPm = pmsByPeer.get(targetPeerId);
          if (!targetPm || targetPm.disposed) {
            return { ok: false, error: 'Target peer transport unavailable' };
          }
          targetPm.emitInbound({ fromPeerId: localPeerId, message });
          return { ok: true };
        };
        return pm;
      };

    const coordA = new SessionCoordinator({
      store: storeA,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigA,
      createPeerManager: makePeerManagerFactory('A'),
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-gate-2p', 'peer-a')),
      storage: null,
    });
    const coordB = new SessionCoordinator({
      store: storeB,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => {
        const s = new TestSignalingClient();
        sigsB.push(s);
        return s;
      },
      createPeerManager: makePeerManagerFactory('B'),
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-gate-2p', 'IrYni2XVxs')),
      storage: null,
    });

    await coordA.createRoom('', 'lan-host');
    sigA.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gate-2p',
        peers: [{ peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    sigA.emitConnect();
    await flushMicrotasks();

    await coordB.joinRoom('', 'room-gate-2p', 'lan-host');
    sigsB[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gate-2p',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'IrYni2XVxs', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigsB[0]!.emitConnect();
    await flushMicrotasks();
    sigA.emitPeerJoined({ roomId: 'room-gate-2p', peerId: 'IrYni2XVxs', generation: 1, peers: [] });
    await flushMicrotasks();

    const bridgeA = coordA.getSyncBridge()!;
    const bridgeB = coordB.getSyncBridge()!;

    // Peer B executes a valid operation BEFORE disconnecting (gen 1)
    const preDisconnectDecisions: AnyControlSyncEvent[] = [];
    const unsubB = bridgeB.onDecision((evt, dec) => {
      if (evt.origin === 'local' && dec.accepted) preDisconnectDecisions.push(evt);
    });
    const preOp = await bridgeB.getControls().play(3000);
    expect(preOp.accepted).toBe(true);
    expect(preDisconnectDecisions).toHaveLength(1);
    const savedPreEvent = preDisconnectDecisions[0]!;
    expect(savedPreEvent.message.connectionGeneration).toBe(1);
    expect(savedPreEvent.message.originSequenceNumber).toBe(1);
    expect(bridgeA.getPlaybackState().anchorPositionMs).toBe(3000);

    // Peer B begins manual rejoin: transport detached while join ack is pending
    const sentCountOnPm1BeforeRejoin = managersB[0]!.sentMessages.length;
    await coordB.rejoinWithCredentials({
      roomId: 'room-gate-2p',
      peerId: 'IrYni2XVxs',
      membershipToken: 'tok-room-gate-2p-IrYni2XVxs',
      serverUrl: '',
      icePreset: 'lan-host',
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    });

    // Multiple commands attempted during detached/rejoining window (Play -> Seek -> Rate -> executeIntent -> Retry)
    const r1 = await bridgeB.getControls().pause(3500);
    const r2 = await bridgeB.getControls().seek(15_000);
    const r3 = await bridgeB.getControls().setPlaybackRate(2);
    const r4 = await bridgeB.executeIntent({ type: 'SEEK', targetPositionMs: 22_000 });
    const r5 = await bridgeB.getControls().retry(savedPreEvent);
    for (const r of [r1, r2, r3, r4, r5]) {
      expect(r.accepted).toBe(false);
      expect(r.error?.code).toBe('ENGINE_ERROR');
    }

    // Zero engine mutations or stale pm1 sends occurred during detached window
    expect(bridgeB.getDiagnosticSnapshot().localOriginSequence).toBe(1);
    expect(bridgeB.getDiagnosticSnapshot().logicalClock).toBe(1);
    expect(bridgeB.getDiagnosticSnapshot().logSize).toBe(1);
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(3000);
    expect(bridgeB.getPlaybackState().playbackRate).toBe(1);
    expect(managersB[0]!.sentMessages).toHaveLength(sentCountOnPm1BeforeRejoin);

    // Complete rejoin at gen 2; Peer A learns gen 2 via session:peer-joined
    sigsB[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gate-2p',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'IrYni2XVxs', role: 'MEMBER', presence: 'CONNECTED', generation: 2 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigsB[1]!.emitConnect();
    await flushMicrotasks();
    sigA.emitPeerJoined({ roomId: 'room-gate-2p', peerId: 'IrYni2XVxs', generation: 2, peers: [] });
    await flushMicrotasks();

    // Exact same bridge & causal state preserved at gen 2
    expect(coordB.getSyncBridge()).toBe(bridgeB);
    expect(bridgeB.getLocalGeneration()).toBe(2);

    // Retrying pre-disconnect gen-1 event routes over pm2 with gen 2 & preserved logical identity
    const pmB2 = managersB[1]!;
    const retryRes = await bridgeB.getControls().retry(savedPreEvent);
    expect(retryRes.accepted).toBe(true);
    expect(retryRes.deliveredCount).toBe(1);
    expect(pmB2.sentMessages).toHaveLength(1);
    expect(pmB2.sentMessages[0]!.message.connectionGeneration).toBe(2);
    expect(pmB2.sentMessages[0]!.message.logicalEventId).toBe(savedPreEvent.message.logicalEventId);
    expect(pmB2.sentMessages[0]!.message.originSequenceNumber).toBe(1);
    expect(pmB2.sentMessages[0]!.message.logicalTimestamp).toBe(1);
    expect(pmB2.sentMessages[0]!.message.messageId).not.toBe(savedPreEvent.message.messageId);

    // Immediately issue new gen-2 commands -> monotonic seq 2, 3 and full convergence on Peer A
    // (Seek 18_000 while playing at monoTime=2000 -> setPlaybackRate(1.5) at monoTime=3000 re-anchors to 19_000 ms)
    monoTime = 2000;
    const seekAfter = await bridgeB.getControls().seek(18_000);
    monoTime = 3000;
    const rateAfter = await bridgeB.getControls().setPlaybackRate(1.5);
    expect(seekAfter.accepted).toBe(true);
    expect(rateAfter.accepted).toBe(true);
    expect(bridgeB.getDiagnosticSnapshot().localOriginSequence).toBe(3);
    expect(bridgeA.getPlaybackState().anchorPositionMs).toBe(19_000);
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(19_000);
    expect(bridgeA.getPlaybackState().playbackRate).toBe(1.5);
    expect(bridgeA.getDiagnosticSnapshot().replicationFrontier).toEqual(
      bridgeB.getDiagnosticSnapshot().replicationFrontier,
    );

    unsubB();
    await coordA.dispose();
    await coordB.dispose();
  });

  it('Verification #3: preserves bridge and converges bidirectionally across repeated manual rejoin gen 1 -> 2 -> 3 with stale transport fencing', async () => {
    let monoTime = 1000;
    const sigA = new TestSignalingClient();
    const sigsB: TestSignalingClient[] = [];
    const pmsByPeer = new Map<PeerId, TestTransportPeerManager>();
    const managersB: TestTransportPeerManager[] = [];

    const makePmFactory =
      (injectStaleOnDispose: boolean) =>
      (localPeerId: PeerId, sessionId: SessionId, gen: ConnectionGeneration) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        pmsByPeer.set(localPeerId, pm);
        if (injectStaleOnDispose) {
          managersB.push(pm);
          const origDispose = pm.dispose.bind(pm);
          pm.dispose = async () => {
            // Simulate stale CLOSED status & stale inbound frame emitted during disposal
            pm.emitStatus({
              peerId: 'peer-a',
              state: 'CLOSED',
              dataChannelState: null,
              generation: gen,
              lastUpdatedAt: Date.now(),
            });
            pm.emitInbound({
              fromPeerId: 'peer-a',
              message: {
                protocolVersion: PROTOCOL_VERSION,
                messageType: 'SEEK',
                sessionId,
                senderPeerId: 'peer-a',
                originPeerId: 'peer-a',
                messageId: `stale-dispose-${gen}`,
                logicalEventId: `evt-stale-dispose-${gen}`,
                membershipEpoch: 1,
                connectionGeneration: 1,
                logicalTimestamp: 999,
                originSequenceNumber: 99,
                causalContext: {},
                payload: { targetPositionMs: 99_999 },
              },
            });
            await origDispose();
          };
        }
        pm.onSendHook = (targetPeerId, message) => {
          const targetPm = pmsByPeer.get(targetPeerId);
          if (!targetPm || targetPm.disposed) return { ok: false, error: 'Peer unavailable' };
          targetPm.emitInbound({ fromPeerId: localPeerId, message });
          return { ok: true };
        };
        return pm;
      };

    const coordA = new SessionCoordinator({
      store: new TelemetryStore(() => monoTime),
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigA,
      createPeerManager: makePmFactory(false),
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-gen3', 'peer-a')),
      storage: null,
    });
    const coordB = new SessionCoordinator({
      store: new TelemetryStore(() => monoTime),
      syncClock: { now: () => monoTime },
      createSignalingClient: () => {
        const s = new TestSignalingClient();
        sigsB.push(s);
        return s;
      },
      createPeerManager: makePmFactory(true),
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-gen3', 'IrYni2XVxs')),
      storage: null,
    });

    await coordA.createRoom('', 'lan-host');
    sigA.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gen3',
        peers: [{ peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    sigA.emitConnect();
    await flushMicrotasks();

    await coordB.joinRoom('', 'room-gen3', 'lan-host');
    sigsB[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gen3',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'IrYni2XVxs', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigsB[0]!.emitConnect();
    await flushMicrotasks();
    sigA.emitPeerJoined({ roomId: 'room-gen3', peerId: 'IrYni2XVxs', generation: 1, peers: [] });
    await flushMicrotasks();

    const bridgeA = coordA.getSyncBridge()!;
    const bridgeB = coordB.getSyncBridge()!;
    const initialBridgeId = bridgeB.bridgeId;

    await bridgeA.getControls().seek(15_000);
    await bridgeB.getControls().play(15_000);
    expect(bridgeB.getPlaybackState().status).toBe('playing');

    // Rejoin cycle 1: gen 1 -> gen 2
    await coordB.rejoinWithCredentials({
      roomId: 'room-gen3',
      peerId: 'IrYni2XVxs',
      membershipToken: 'tok-room-gen3-IrYni2XVxs',
      serverUrl: '',
      icePreset: 'lan-host',
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    });
    sigsB[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gen3',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'IrYni2XVxs', role: 'MEMBER', presence: 'CONNECTED', generation: 2 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigsB[1]!.emitConnect();
    await flushMicrotasks();
    sigA.emitPeerJoined({ roomId: 'room-gen3', peerId: 'IrYni2XVxs', generation: 2, peers: [] });
    await flushMicrotasks();

    expect(coordB.getSyncBridge()?.bridgeId).toBe(initialBridgeId);
    expect(bridgeB.getLocalGeneration()).toBe(2);
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(15_000);

    monoTime = 2000;
    await bridgeB.getControls().setPlaybackRate(1.5);
    await bridgeA.getControls().seek(20_000);
    expect(bridgeA.getPlaybackState().playbackRate).toBe(1.5);
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(20_000);

    // Rejoin cycle 2: gen 2 -> gen 3
    await coordB.rejoinWithCredentials({
      roomId: 'room-gen3',
      peerId: 'IrYni2XVxs',
      membershipToken: 'tok-room-gen3-IrYni2XVxs',
      serverUrl: '',
      icePreset: 'lan-host',
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    });
    sigsB[2]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-gen3',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'IrYni2XVxs', role: 'MEMBER', presence: 'CONNECTED', generation: 3 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigsB[2]!.emitConnect();
    await flushMicrotasks();
    sigA.emitPeerJoined({ roomId: 'room-gen3', peerId: 'IrYni2XVxs', generation: 3, peers: [] });
    await flushMicrotasks();

    expect(coordB.getSyncBridge()?.bridgeId).toBe(initialBridgeId);
    expect(bridgeB.getLocalGeneration()).toBe(3);

    monoTime = 3000;
    await bridgeB.getControls().seek(30_000);
    expect(bridgeA.getPlaybackState().anchorPositionMs).toBe(30_000);
    expect(bridgeA.getDiagnosticSnapshot().replicationFrontier).toEqual(
      bridgeB.getDiagnosticSnapshot().replicationFrontier,
    );
    expect(bridgeA.getDiagnosticSnapshot().logicalClock).toBe(
      bridgeB.getDiagnosticSnapshot().logicalClock,
    );

    await coordA.dispose();
    await coordB.dispose();
  });

  it('Verification #4: fresh join after Leave and new room creation start with clean engines without leaking prior state', async () => {
    const sigs: TestSignalingClient[] = [];
    let httpPeer = 'peer-initial';
    let httpRoom = 'room-alpha';

    const coordinator = new SessionCoordinator({
      store: new TelemetryStore(() => Date.now()),
      createSignalingClient: () => {
        const s = new TestSignalingClient();
        sigs.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) =>
        new TestTransportPeerManager(localPeerId, sessionId, gen),
      fetchFn: vi.fn(async () => makeHttpRoomResponse(httpRoom, httpPeer)),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');
    sigs[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-alpha',
        peers: [{ peerId: 'peer-initial', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    sigs[0]!.emitConnect();
    await flushMicrotasks();

    const b1 = coordinator.getSyncBridge()!;
    await b1.getControls().play(4000);
    await b1.getControls().setPlaybackRate(2);
    expect(b1.getDiagnosticSnapshot().localOriginSequence).toBe(2);

    // Leave disposes bridge, then fresh join receives a NEW peerId with zero leaked history
    await coordinator.leave();
    expect(b1.isDisposed).toBe(true);
    expect(coordinator.getSyncBridge()).toBeNull();

    httpPeer = 'peer-fresh-2';
    await coordinator.joinRoom('', 'room-alpha', 'lan-host');
    sigs[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-alpha',
        peers: [{ peerId: 'peer-fresh-2', role: 'MEMBER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    sigs[1]!.emitConnect();
    await flushMicrotasks();

    const b2 = coordinator.getSyncBridge()!;
    expect(b2).not.toBe(b1);
    expect(b2.localPeerId).toBe('peer-fresh-2');
    expect(b2.getDiagnosticSnapshot().localOriginSequence).toBe(0);
    expect(b2.getDiagnosticSnapshot().logicalClock).toBe(0);
    expect(b2.getDiagnosticSnapshot().logSize).toBe(0);
    expect(b2.getPlaybackState().anchorPositionMs).toBe(0);
    expect(b2.getPlaybackState().playbackRate).toBe(1);

    // Create a brand new room -> fresh roomId & peerId, zero leakage
    httpRoom = 'room-beta';
    httpPeer = 'peer-owner-beta';
    await coordinator.createRoom('', 'lan-host');
    sigs[2]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-beta',
        peers: [{ peerId: 'peer-owner-beta', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    sigs[2]!.emitConnect();
    await flushMicrotasks();

    const b3 = coordinator.getSyncBridge()!;
    expect(b2.isDisposed).toBe(true);
    expect(b3.sessionId).toBe('room-beta');
    expect(b3.localPeerId).toBe('peer-owner-beta');
    expect(b3.getDiagnosticSnapshot().localOriginSequence).toBe(0);
    expect(b3.getDiagnosticSnapshot().logSize).toBe(0);

    await coordinator.dispose();
  });

  it('captures synchronous inbound events during bindToRoom() and shows honest M2 gap boundary (BUFFERED_PENDING_DEPENDENCY)', async () => {
    const store = new TelemetryStore(() => Date.now());
    const sigs: TestSignalingClient[] = [];

    const coordinator = new SessionCoordinator({
      store,
      createSignalingClient: () => {
        const s = new TestSignalingClient();
        sigs.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new TestTransportPeerManager(localPeerId, sessionId, gen);
        pm.bindToRoom = () => {
          if (gen === 2) {
            pm.emitStatus({
              peerId: 'peer-a',
              state: 'CONNECTED',
              dataChannelState: 'open',
              generation: 1,
              lastUpdatedAt: Date.now(),
            });
            // Synchronous inbound op seq 1 from peer-a immediately on bindToRoom()
            pm.emitInbound({
              fromPeerId: 'peer-a',
              message: {
                protocolVersion: PROTOCOL_VERSION,
                messageType: 'SEEK',
                sessionId: 'room-sync-gap',
                senderPeerId: 'peer-a',
                originPeerId: 'peer-a',
                messageId: 'msg-a-1',
                logicalEventId: 'evt-a-1',
                membershipEpoch: 1,
                connectionGeneration: 1,
                logicalTimestamp: 1,
                originSequenceNumber: 1,
                causalContext: {},
                payload: { targetPositionMs: 7000 },
              },
            });
            // Gapped op seq 3 (missed seq 2 while offline): M2 buffers as BUFFERED_PENDING_DEPENDENCY
            pm.emitInbound({
              fromPeerId: 'peer-a',
              message: {
                protocolVersion: PROTOCOL_VERSION,
                messageType: 'PLAY',
                sessionId: 'room-sync-gap',
                senderPeerId: 'peer-a',
                originPeerId: 'peer-a',
                messageId: 'msg-a-3',
                logicalEventId: 'evt-a-3',
                membershipEpoch: 1,
                connectionGeneration: 1,
                logicalTimestamp: 3,
                originSequenceNumber: 3,
                causalContext: { 'peer-a': 2 },
                payload: { targetPositionMs: 9000 },
              },
            });
          }
        };
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-sync-gap', 'peer-b')),
      storage: null,
    });

    await coordinator.joinRoom('', 'room-sync-gap', 'lan-host');
    sigs[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-sync-gap',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigs[0]!.emitConnect();
    await flushMicrotasks();

    await coordinator.rejoinWithCredentials({
      roomId: 'room-sync-gap',
      peerId: 'peer-b',
      membershipToken: 'tok-room-sync-gap-peer-b',
      serverUrl: '',
      icePreset: 'lan-host',
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    });
    sigs[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-sync-gap',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 2 },
        ],
      },
    } as unknown as JoinRoomAck));
    sigs[1]!.emitConnect();
    await flushMicrotasks();

    const bridge = coordinator.getSyncBridge()!;
    // Synchronous seq 1 applied (not dropped); skipped seq 3 buffered cleanly awaiting M3 repair
    expect(bridge.getPlaybackState().anchorPositionMs).toBe(7000);
    expect(bridge.getDiagnosticSnapshot().replicationFrontier['peer-a']).toBe(1);
    expect(bridge.getDiagnosticSnapshot().pendingQueueSize).toBe(1);
    const bufferedDecisions = bridge
      .getTelemetryStore()
      .getSnapshot()
      .entries.filter((e) => e.decisionCode === 'BUFFERED_PENDING_DEPENDENCY');
    expect(bufferedDecisions).toHaveLength(1);

    await coordinator.dispose();
  });

  it('M3.1 private capability injection encapsulates capabilities and preserves pre-commit isolation', async () => {
    const facade = new StablePeerMeshFacade();
    const pm = new TestTransportPeerManager('peer-a', 'room-cap', 3);
    facade.attachTransport(pm, {
      sessionEpoch: 1,
      sessionId: 'room-cap',
      localPeerId: 'peer-a',
      localGeneration: 3,
    });
    const scopedMesh = facade.createSessionScopedMesh(1, 'room-cap');
    await pm.connect({ peerId: 'peer-b', sessionId: 'room-cap', generation: 1 });

    let controlReady = false;
    const bridge = new SyncSessionBridge({
      sessionId: 'room-cap',
      localPeerId: 'peer-a',
      localGeneration: 3,
      mesh: scopedMesh,
      clock: { now: () => 1000 },
      isControlReady: () =>
        controlReady
          ? { ok: true }
          : { ok: false, reason: 'Blocked pre-commit readiness gate' },
    });

    // 1. Private capabilities must NOT leak on bridge surface, snapshots, or enumerable keys
    const bridgeAny = bridge as unknown as Record<string, unknown>;
    expect(bridgeAny['transportCapability']).toBeUndefined();
    expect(bridgeAny['epochCapability']).toBeUndefined();
    expect(Object.keys(bridge)).not.toContain('transportCapability');
    expect(Object.keys(bridge)).not.toContain('epochCapability');
    expect(JSON.stringify(bridge.getDiagnosticSnapshot())).not.toContain('transport-cap');
    expect(JSON.stringify(bridge.getDiagnosticSnapshot())).not.toContain('epoch-cap');

    // 2. Engine rejects forged/external capabilities cleanly (UNAUTHORIZED)
    const engine = bridge.getEngine();
    expect(engine.hasExplicitLocalConnectionGeneration()).toBe(true);
    expect(engine.getLocalConnectionGeneration()).toBe(3);

    const forgedTransportCap = createTransportRegistrationCapability('rogue', 'room-cap');
    const forgedEpochCap = createEpochTransitionCapability('rogue', 'room-cap');
    expect(() =>
      engine.registerInboundSupplierContext('peer-b', 1, forgedTransportCap),
    ).toThrowError(SyncEngineError);
    expect(() =>
      engine.registerInboundRequesterContext('peer-b', 1, forgedTransportCap),
    ).toThrowError(SyncEngineError);
    expect(() => engine.transitionEpoch(2, forgedEpochCap)).toThrowError(SyncEngineError);

    // 3. Pre-commit readiness gate still blocks state mutation cleanly
    const blocked = await bridge.getControls().play(1234);
    expect(blocked.accepted).toBe(false);
    expect(bridge.getDiagnosticSnapshot().logSize).toBe(0);
    expect(bridge.getDiagnosticSnapshot().localOriginSequence).toBe(0);
    expect(pm.sentMessages).toHaveLength(0);

    controlReady = true;
    const allowed = await bridge.getControls().play(1234);
    expect(allowed.accepted).toBe(true);
    expect(bridge.getDiagnosticSnapshot().logSize).toBe(1);
    expect(pm.sentMessages).toHaveLength(1);
    expect(pm.sentMessages[0]!.message.connectionGeneration).toBe(3);

    bridge.dispose();
  });
});
