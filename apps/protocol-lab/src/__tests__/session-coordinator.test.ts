import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type {
  ConnectionGeneration,
  PeerId,
  SessionId,
} from '@syncplay/protocol';
import type {
  InboundMessage,
  PeerDescriptor,
  PeerStatus,
  RttEstimate,
  RttSample,
  RttService,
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

class MockSignalingClient implements ISignalingClient {
  readonly callOrder: string[] = [];
  connectUrl: string | null = null;
  disposed = false;
  joinResponses: Array<() => Promise<JoinRoomAck>> = [];

  private connectHandlers = new Set<() => void>();
  private disconnectHandlers = new Set<(reason: string) => void>();
  private peerJoinedHandlers = new Set<(event: SignalingPeerJoinedEvent) => void>();
  private peerLeftHandlers = new Set<(event: SignalingPeerLeftEvent) => void>();
  private peerDisconnectedHandlers = new Set<
    (event: SignalingPeerDisconnectedEvent) => void
  >();

  connect(serverUrl: string): void {
    this.callOrder.push('connect');
    this.connectUrl = serverUrl;
  }

  async joinRoom(
    _roomId: SessionId,
    _peerId: PeerId,
    _membershipToken: string,
  ): Promise<JoinRoomAck> {
    this.callOrder.push('joinRoom');
    const next = this.joinResponses.shift();
    if (next) return next();
    return { ok: true };
  }

  onConnect(handler: () => void): Unsubscribe {
    this.callOrder.push('onConnect');
    this.connectHandlers.add(handler);
    return () => {
      this.connectHandlers.delete(handler);
    };
  }

  onDisconnect(handler: (reason: string) => void): Unsubscribe {
    this.callOrder.push('onDisconnect');
    this.disconnectHandlers.add(handler);
    return () => {
      this.disconnectHandlers.delete(handler);
    };
  }

  onPeerJoined(handler: (event: SignalingPeerJoinedEvent) => void): Unsubscribe {
    this.callOrder.push('onPeerJoined');
    this.peerJoinedHandlers.add(handler);
    return () => {
      this.peerJoinedHandlers.delete(handler);
    };
  }

  onPeerLeft(handler: (event: SignalingPeerLeftEvent) => void): Unsubscribe {
    this.callOrder.push('onPeerLeft');
    this.peerLeftHandlers.add(handler);
    return () => {
      this.peerLeftHandlers.delete(handler);
    };
  }

  onPeerDisconnected(
    handler: (event: SignalingPeerDisconnectedEvent) => void,
  ): Unsubscribe {
    this.callOrder.push('onPeerDisconnected');
    this.peerDisconnectedHandlers.add(handler);
    return () => {
      this.peerDisconnectedHandlers.delete(handler);
    };
  }

  emitConnect(): void {
    for (const h of this.connectHandlers) h();
  }

  emitDisconnect(reason: string): void {
    for (const h of this.disconnectHandlers) h(reason);
  }

  emitPeerJoined(event: SignalingPeerJoinedEvent): void {
    for (const h of this.peerJoinedHandlers) h(event);
  }

  emitPeerLeft(event: SignalingPeerLeftEvent): void {
    for (const h of this.peerLeftHandlers) h(event);
  }

  emitPeerDisconnected(event: SignalingPeerDisconnectedEvent): void {
    for (const h of this.peerDisconnectedHandlers) h(event);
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

class MockPeerManager implements IPeerManager {
  readonly boundRooms: SessionId[] = [];
  readonly connectCalls: PeerDescriptor[] = [];
  readonly peers = new Map<PeerId, PeerStatus>();
  readonly estimates = new Map<PeerId, RttEstimate>();
  disposed = false;

  private readonly statusHandlers = new Set<(status: PeerStatus) => void>();
  private readonly messageHandlers = new Set<(msg: InboundMessage) => void>();
  private readonly sampleHandlers = new Set<(sample: RttSample) => void>();

  constructor(
    readonly localPeerId: PeerId,
    readonly sessionId: SessionId,
    readonly localGeneration: ConnectionGeneration,
  ) {}

  bindToRoom(roomId: SessionId): void {
    this.boundRooms.push(roomId);
  }

  async connect(peer: PeerDescriptor): Promise<void> {
    this.connectCalls.push(peer);
    const status: PeerStatus = {
      peerId: peer.peerId,
      state: 'SIGNALING',
      dataChannelState: null,
      generation: peer.generation,
      lastUpdatedAt: Date.now(),
    };
    this.peers.set(peer.peerId, status);
    this.emitStatus(status);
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

  getSctpMaxMessageSize(_peerId: PeerId): number | undefined {
    return 65536;
  }

  getRttService(): RttService {
    return {
      start: () => undefined,
      stop: () => undefined,
      getEstimate: (peerId: PeerId) => this.estimates.get(peerId),
      onSample: (handler: (sample: RttSample) => void) => {
        this.sampleHandlers.add(handler);
        return () => {
          this.sampleHandlers.delete(handler);
        };
      },
      dispose: () => {
        this.sampleHandlers.clear();
      },
    };
  }

  onMessage(handler: (message: InboundMessage) => void): Unsubscribe {
    this.messageHandlers.add(handler);
    return () => {
      this.messageHandlers.delete(handler);
    };
  }

  onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe {
    this.statusHandlers.add(handler);
    return () => {
      this.statusHandlers.delete(handler);
    };
  }

  emitStatus(status: PeerStatus): void {
    if (status.state === 'CLOSED') {
      this.peers.delete(status.peerId);
    } else {
      this.peers.set(status.peerId, status);
    }
    for (const h of this.statusHandlers) h(status);
  }

  emitRttSample(sample: RttSample, estimate: RttEstimate): void {
    this.estimates.set(sample.peerId, estimate);
    for (const h of this.sampleHandlers) h(sample);
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    this.peers.clear();
    this.statusHandlers.clear();
    this.messageHandlers.clear();
    this.sampleHandlers.clear();
  }
}

function makeRoomResponse(roomId: string, peerId: string) {
  return new Response(
    JSON.stringify({
      roomId,
      peerId,
      membershipToken: `tok-${peerId}`,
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

describe('SessionCoordinator (Milestone 1)', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('registers all Socket.IO handlers synchronously immediately after connect() and dials snapshot peers', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signaling = new MockSignalingClient();
    const managers: MockPeerManager[] = [];

    signaling.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-1',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));

    const coordinator = new SessionCoordinator({
      store,
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-1', 'peer-a')),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');

    expect(signaling.callOrder).toEqual([
      'connect',
      'onConnect',
      'onDisconnect',
      'onPeerJoined',
      'onPeerLeft',
      'onPeerDisconnected',
    ]);

    signaling.emitConnect();
    await flushMicrotasks();

    expect(managers).toHaveLength(1);
    expect(managers[0]?.localGeneration).toBe(1);
    expect(managers[0]?.boundRooms).toEqual(['room-1']);
    expect(managers[0]?.connectCalls).toEqual([
      { peerId: 'peer-b', sessionId: 'room-1', generation: 1 },
    ]);

    // Duplicate peer-joined at same generation must NOT tear down / redial PeerManager
    signaling.emitPeerJoined({
      roomId: 'room-1',
      peerId: 'peer-b',
      generation: 1,
      peers: [],
    });
    await flushMicrotasks();
    expect(managers[0]?.connectCalls).toHaveLength(1);

    await coordinator.dispose();
  });

  it('prevents teardown when a higher-gen PeerStatus arrives before session:peer-joined', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signaling = new MockSignalingClient();
    const managers: MockPeerManager[] = [];

    signaling.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-1',
        peers: [
          { peerId: 'peer-zzz', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-aaa', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));

    const coordinator = new SessionCoordinator({
      store,
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-1', 'peer-zzz')),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');
    signaling.emitConnect();
    await flushMicrotasks();

    const pm = managers[0]!;
    expect(pm.connectCalls).toHaveLength(1);

    pm.emitStatus({
      peerId: 'peer-aaa',
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: 1,
      lastUpdatedAt: Date.now(),
    });

    // Simulate incoming signal:offer (gen=2) updating PeerManager BEFORE session:peer-joined (gen=2)
    pm.emitStatus({
      peerId: 'peer-aaa',
      state: 'CLOSED',
      dataChannelState: null,
      generation: 1,
      lastUpdatedAt: Date.now(),
    });
    pm.emitStatus({
      peerId: 'peer-aaa',
      state: 'SIGNALING',
      dataChannelState: null,
      generation: 2,
      lastUpdatedAt: Date.now(),
    });

    // Now session:peer-joined (gen=2) arrives
    signaling.emitPeerJoined({
      roomId: 'room-1',
      peerId: 'peer-aaa',
      generation: 2,
      peers: [],
    });
    await flushMicrotasks();

    // connect() must NOT have been called again
    expect(pm.connectCalls).toHaveLength(1);
    expect(store.getSnapshot().peers[0]?.generation).toBe(2);

    // Stale gen=1 join notification must also be blocked
    signaling.emitPeerJoined({
      roomId: 'room-1',
      peerId: 'peer-aaa',
      generation: 1,
      peers: [],
    });
    await flushMicrotasks();
    expect(pm.connectCalls).toHaveLength(1);

    await coordinator.dispose();
  });

  it('disposes and replaces PeerManager on local Socket.IO reconnect with generation advance', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signaling = new MockSignalingClient();
    const managers: MockPeerManager[] = [];

    signaling.joinResponses.push(
      async () => ({
        ok: true,
        snapshot: {
          roomId: 'room-1',
          peers: [
            { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
            { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
          ],
        },
      } as unknown as JoinRoomAck),
      async () => ({
        ok: true,
        snapshot: {
          roomId: 'room-1',
          peers: [
            { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 2 },
            { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
          ],
        },
      } as unknown as JoinRoomAck),
    );

    const coordinator = new SessionCoordinator({
      store,
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-1', 'peer-a')),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');
    signaling.emitConnect();
    await flushMicrotasks();

    expect(managers).toHaveLength(1);
    expect(store.getSnapshot().localGeneration).toBe(1);

    // Socket.IO transient drop & automatic reconnect
    signaling.emitDisconnect('transport close');
    expect(store.getSnapshot().localSessionState).toBe('SIGNALING_DISCONNECTED');

    signaling.emitConnect();
    await flushMicrotasks();

    expect(managers).toHaveLength(2);
    expect(managers[0]?.disposed).toBe(true);
    expect(signaling.disposed).toBe(false);
    expect(managers[1]?.localGeneration).toBe(2);
    expect(managers[1]?.boundRooms).toEqual(['room-1']);
    expect(managers[1]?.connectCalls).toEqual([
      { peerId: 'peer-b', sessionId: 'room-1', generation: 1 },
    ]);
    expect(store.getSnapshot().localSessionState).toBe('ACTIVE');
    expect(store.getSnapshot().localGeneration).toBe(2);

    await coordinator.dispose();
    expect(managers[1]?.disposed).toBe(true);
    expect(signaling.disposed).toBe(true);
  });

  it('distinguishes GRACE_EXPIRED_UNCONFIRMED, transport CLOSED, restoration, and confirmed DEPARTED', async () => {
    let now = 1000;
    const store = new TelemetryStore(() => now);
    const signaling = new MockSignalingClient();
    const managers: MockPeerManager[] = [];

    signaling.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-1',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));

    const coordinator = new SessionCoordinator({
      store,
      graceWindowMs: 30_000,
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-1', 'peer-a')),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');
    signaling.emitConnect();
    await flushMicrotasks();

    const pm = managers[0]!;

    // 1. Transport-only DataChannel / WebRTC close must keep peer ACTIVE
    pm.emitStatus({
      peerId: 'peer-b',
      state: 'CLOSED',
      dataChannelState: null,
      generation: 1,
      lastUpdatedAt: now,
    });
    expect(store.getSnapshot().peers[0]?.membershipState).toBe('ACTIVE');

    // 2. peer-disconnected enters SIGNAL_DISCONNECTED_GRACE, then GRACE_EXPIRED_UNCONFIRMED at 30s
    signaling.emitPeerDisconnected({ roomId: 'room-1', peerId: 'peer-b' });
    expect(store.getSnapshot().peers[0]?.membershipState).toBe('SIGNAL_DISCONNECTED_GRACE');

    now += 30_000;
    await vi.advanceTimersByTimeAsync(30_000);
    expect(store.getSnapshot().peers[0]?.membershipState).toBe('GRACE_EXPIRED_UNCONFIRMED');
    expect(store.getSnapshot().peers[0]?.membershipState).not.toBe('DEPARTED');

    // 3. Subsequent peer-joined restores peer back to ACTIVE and redials new gen
    signaling.emitPeerJoined({
      roomId: 'room-1',
      peerId: 'peer-b',
      generation: 2,
      peers: [],
    });
    await flushMicrotasks();
    expect(store.getSnapshot().peers[0]?.membershipState).toBe('ACTIVE');
    expect(store.getSnapshot().peers[0]?.generation).toBe(2);
    expect(pm.connectCalls).toHaveLength(2);

    // 4. Authoritative session:peer-left moves membership to DEPARTED
    signaling.emitPeerLeft({ roomId: 'room-1', peerId: 'peer-b' });
    expect(store.getSnapshot().peers[0]?.membershipState).toBe('DEPARTED');

    await coordinator.dispose();
  });

  it('transitions to SESSION_EXPIRED when reconnect joinRoom fails with PEER_NOT_FOUND', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signaling = new MockSignalingClient();

    signaling.joinResponses.push(
      async () => ({
        ok: true,
        snapshot: {
          roomId: 'room-1',
          peers: [{ peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
        },
      } as unknown as JoinRoomAck),
      async () => ({
        ok: false,
        error: { code: 'PEER_NOT_FOUND', message: 'Peer grace expired' },
      }),
    );

    const coordinator = new SessionCoordinator({
      store,
      createSignalingClient: () => signaling,
      createPeerManager: (localPeerId, sessionId, gen) =>
        new MockPeerManager(localPeerId, sessionId, gen),
      fetchFn: vi.fn(async () => makeRoomResponse('room-1', 'peer-a')),
      storage: null,
    });

    await coordinator.createRoom('', 'lan-host');
    signaling.emitConnect();
    await flushMicrotasks();

    signaling.emitDisconnect('ping timeout');
    signaling.emitConnect();
    await flushMicrotasks();

    expect(store.getSnapshot().localSessionState).toBe('SESSION_EXPIRED');
    expect(store.getSnapshot().statusError).toContain('PEER_NOT_FOUND');

    await coordinator.dispose();
    expect(signaling.listenerCount()).toBe(0);
  });

  it('orders ACTIVE peers ahead of grace, GRACE_EXPIRED_UNCONFIRMED, and DEPARTED peers', () => {
    let now = 1000;
    const store = new TelemetryStore(() => now);
    store.applyAuthoritativeSnapshot({
      localPeerId: 'local-peer',
      localGeneration: 1,
      graceWindowMs: 30_000,
      members: [
        { peerId: '000-old-peer', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        { peerId: 'aaa-grace-peer', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        { peerId: 'zzz-active-peer', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        { peerId: 'bbb-left-peer', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
      ],
    });

    store.markPeerSignalDisconnectedGrace('000-old-peer', 30_000);
    now += 30_000;
    store.markPeerGraceExpiredUnconfirmed('000-old-peer');
    store.markPeerSignalDisconnectedGrace('aaa-grace-peer', 30_000);
    store.markPeerDeparted('bbb-left-peer');

    expect(store.getSnapshot().peers.map((p) => [p.peerId, p.membershipState])).toEqual([
      ['zzz-active-peer', 'ACTIVE'],
      ['aaa-grace-peer', 'SIGNAL_DISCONNECTED_GRACE'],
      ['000-old-peer', 'GRACE_EXPIRED_UNCONFIRMED'],
      ['bbb-left-peer', 'DEPARTED'],
    ]);
  });
});

class MockMemoryStorage implements Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> {
  private readonly items = new Map<string, string>();

  getItem(key: string): string | null {
    return this.items.get(key) ?? null;
  }

  setItem(key: string, value: string): void {
    this.items.set(key, value);
  }

  removeItem(key: string): void {
    this.items.delete(key);
  }
}

describe('SessionCoordinator Reconnect & Fail-Closed Hotfix (Stage 2B.1)', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('preserves live SyncSessionBridge through cleared activeCredentials across gen 1 -> 2 -> 3 and skewed expiresAt', async () => {
    let wallNow = 10_000;
    const storage = new MockMemoryStorage();
    const store = new TelemetryStore(() => wallNow);
    const signalings: MockSignalingClient[] = [];
    const managers: MockPeerManager[] = [];

    const coordinator = new SessionCoordinator({
      store,
      storage,
      nowFn: () => wallNow,
      createSignalingClient: () => {
        const s = new MockSignalingClient();
        signalings.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () =>
        new Response(
          JSON.stringify({
            roomId: 'room-1',
            peerId: 'IrYni2XVxs',
            membershipToken: 'tok-mobile',
            expiresAt: 50_000,
            maxPeers: 4,
          }),
          { status: 201, headers: { 'Content-Type': 'application/json' } },
        ),
      ),
    });

    await coordinator.createRoom('', 'lan-host');
    // Saved credentials are only committed after session:join succeeds
    expect(coordinator.getSavedSession()).toBeNull();

    signalings[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-1',
        peers: [{ peerId: 'IrYni2XVxs', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    signalings[0]!.emitConnect();
    await flushMicrotasks();

    const originalBridge = coordinator.getSyncBridge()!;
    expect(originalBridge).not.toBeNull();
    expect(coordinator.getSavedSession()?.peerId).toBe('IrYni2XVxs');
    await originalBridge.getControls().seek(12_000);
    expect(originalBridge.getDiagnosticSnapshot().localOriginSequence).toBe(1);

    // Even if client wall clock exceeds room expiresAt (clock skew), live bridge rejoins cleanly
    // when server accepts, and activeCredentials cleared during preserved teardown does not block
    // hasMatchingLiveBridge().
    wallNow = 90_000;
    const saved = coordinator.getSavedSession()!;
    await coordinator.rejoinWithCredentials(saved);
    expect(signalings[0]!.disposed).toBe(true);
    expect(managers[0]!.disposed).toBe(true);
    expect(coordinator.getSyncBridge()).toBe(originalBridge);

    signalings[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-1',
        peers: [{ peerId: 'IrYni2XVxs', role: 'OWNER', presence: 'CONNECTED', generation: 2 }],
      },
    } as unknown as JoinRoomAck));
    signalings[1]!.emitConnect();
    await flushMicrotasks();

    expect(coordinator.getSyncBridge()).toBe(originalBridge);
    expect(originalBridge.getLocalGeneration()).toBe(2);
    expect(originalBridge.getDiagnosticSnapshot().localOriginSequence).toBe(1);
    expect(coordinator.getSavedSession()?.peerId).toBe('IrYni2XVxs');

    await coordinator.rejoinWithCredentials(coordinator.getSavedSession()!);
    signalings[2]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-1',
        peers: [{ peerId: 'IrYni2XVxs', role: 'OWNER', presence: 'CONNECTED', generation: 3 }],
      },
    } as unknown as JoinRoomAck));
    signalings[2]!.emitConnect();
    await flushMicrotasks();

    expect(coordinator.getSyncBridge()).toBe(originalBridge);
    expect(originalBridge.getLocalGeneration()).toBe(3);
    expect(store.getSnapshot().localGeneration).toBe(3);
    expect(store.getSnapshot().localSessionState).toBe('ACTIVE');

    await coordinator.dispose();
  });

  it('Verification #1: fails closed after simulated page reload with saved credentials but no live bridge', async () => {
    const storage = new MockMemoryStorage();
    const store1 = new TelemetryStore(() => Date.now());
    const sig1 = new MockSignalingClient();
    sig1.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-reload',
        peers: [{ peerId: 'IrYni2XVxs', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));

    const coord1 = new SessionCoordinator({
      store: store1,
      storage,
      createSignalingClient: () => sig1,
      createPeerManager: (localPeerId, sessionId, gen) =>
        new MockPeerManager(localPeerId, sessionId, gen),
      fetchFn: vi.fn(async () => makeRoomResponse('room-reload', 'IrYni2XVxs')),
    });

    await coord1.createRoom('', 'lan-host');
    sig1.emitConnect();
    await flushMicrotasks();
    await coord1.getSyncBridge()!.getControls().play(5000);
    await coord1.dispose();

    // Simulated tab reload: saved credentials remain in storage, but no bridge exists in memory
    const store2 = new TelemetryStore(() => Date.now());
    let signalingCreatedForReload = 0;
    const sig2 = new MockSignalingClient();
    const coord2 = new SessionCoordinator({
      store: store2,
      storage,
      createSignalingClient: () => {
        signalingCreatedForReload += 1;
        return sig2;
      },
      createPeerManager: (localPeerId, sessionId, gen) =>
        new MockPeerManager(localPeerId, sessionId, gen),
      fetchFn: vi.fn(async () => makeRoomResponse('room-reload', 'fresh-peer-id')),
    });

    const savedAfterReload = coord2.getSavedSession();
    expect(savedAfterReload?.peerId).toBe('IrYni2XVxs');
    expect(coord2.getSyncBridge()).toBeNull();

    await coord2.rejoinWithCredentials(savedAfterReload!);

    // Old peerId must NEVER connect or spawn a fresh reset LeaderlessSyncEngine
    expect(signalingCreatedForReload).toBe(0);
    expect(coord2.getSyncBridge()).toBeNull();
    expect(coord2.getSavedSession()).toBeNull();
    expect(store2.getSnapshot().localSessionState).toBe('IDLE');
    expect(store2.getSnapshot().roomId).toBe('room-reload');
    expect(store2.getSnapshot().statusError).toContain('IrYni2XVxs');

    // Fresh Join Room mints a new peerId with a clean engine
    sig2.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-reload',
        peers: [{ peerId: 'fresh-peer-id', role: 'MEMBER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    await coord2.joinRoom('', 'room-reload', 'lan-host');
    sig2.emitConnect();
    await flushMicrotasks();

    expect(signalingCreatedForReload).toBe(1);
    const freshBridge = coord2.getSyncBridge()!;
    expect(freshBridge).not.toBeNull();
    expect(freshBridge.localPeerId).toBe('fresh-peer-id');
    expect(freshBridge.getDiagnosticSnapshot().localOriginSequence).toBe(0);

    await coord2.dispose();
  });

  it('Verification #2: transient manual rejoin failure disposes bridge and forbids retry from reusing destroyed peerId', async () => {
    const storage = new MockMemoryStorage();
    const store = new TelemetryStore(() => Date.now());
    const signalings: MockSignalingClient[] = [];
    const managers: MockPeerManager[] = [];

    const coordinator = new SessionCoordinator({
      store,
      storage,
      joinTimeoutMs: 500,
      createSignalingClient: () => {
        const s = new MockSignalingClient();
        signalings.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-transient', 'IrYni2XVxs')),
    });

    await coordinator.createRoom('', 'lan-host');
    signalings[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-transient',
        peers: [{ peerId: 'IrYni2XVxs', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    signalings[0]!.emitConnect();
    await flushMicrotasks();

    const bridge = coordinator.getSyncBridge()!;
    await bridge.getControls().seek(25_000);
    const savedCopy = coordinator.getSavedSession()!;
    expect(savedCopy.peerId).toBe('IrYni2XVxs');

    // Manual rejoin fails transiently via join timeout (pending promise never resolves)
    let resolveLateJoin!: (ack: JoinRoomAck) => void;
    await coordinator.rejoinWithCredentials(savedCopy);
    signalings[1]!.joinResponses.push(
      () =>
        new Promise<JoinRoomAck>((resolve) => {
          resolveLateJoin = resolve;
        }),
    );
    signalings[1]!.emitConnect();
    await flushMicrotasks();

    await vi.advanceTimersByTimeAsync(500);
    await flushMicrotasks();

    // Distinguished transient failure (not SESSION_EXPIRED), full cleanup, zero half-active bridge
    expect(bridge.isDisposed).toBe(true);
    expect(coordinator.getSyncBridge()).toBeNull();
    expect(coordinator.getSavedSession()).toBeNull();
    expect(signalings[1]!.disposed).toBe(true);
    expect(signalings[1]!.listenerCount()).toBe(0);
    expect(store.getSnapshot().localSessionState).toBe('IDLE');
    expect(store.getSnapshot().statusError).toContain('timed out');

    // Late server ack + late connect cannot resurrect destroyed session
    resolveLateJoin({
      ok: true,
      snapshot: {
        roomId: 'room-transient',
        peers: [{ peerId: 'IrYni2XVxs', role: 'OWNER', presence: 'CONNECTED', generation: 2 }],
      },
    } as unknown as JoinRoomAck);
    signalings[1]!.emitConnect();
    await flushMicrotasks();
    expect(coordinator.getSyncBridge()).toBeNull();

    // Retry with stale savedCopy even within Bootstrap grace MUST FAIL CLOSED
    const sigCountBeforeRetry = signalings.length;
    await coordinator.rejoinWithCredentials(savedCopy);
    expect(signalings).toHaveLength(sigCountBeforeRetry);
    expect(coordinator.getSyncBridge()).toBeNull();
    expect(store.getSnapshot().localSessionState).toBe('IDLE');
    expect(store.getSnapshot().statusError).toContain('IrYni2XVxs');

    await coordinator.dispose();
  });

  it('handles terminal and transient manual rejoin rejections cleanly (disconnect, timeout, INVALID_CREDENTIALS, PEER_NOT_FOUND)', async () => {
    const scenarios: Array<{
      label: string;
      kind: 'pre-connect-timeout' | 'disconnect-mid-join' | 'invalid-creds' | 'peer-not-found';
      expectedState: 'IDLE' | 'SESSION_EXPIRED';
    }> = [
      { label: 'pre-connect timeout', kind: 'pre-connect-timeout', expectedState: 'IDLE' },
      { label: 'disconnect mid-join', kind: 'disconnect-mid-join', expectedState: 'IDLE' },
      { label: 'INVALID_CREDENTIALS', kind: 'invalid-creds', expectedState: 'IDLE' },
      { label: 'PEER_NOT_FOUND', kind: 'peer-not-found', expectedState: 'SESSION_EXPIRED' },
    ];

    for (const s of scenarios) {
      const storage = new MockMemoryStorage();
      const store = new TelemetryStore(() => Date.now());
      const signalings: MockSignalingClient[] = [];
      const coordinator = new SessionCoordinator({
        store,
        storage,
        joinTimeoutMs: 400,
        createSignalingClient: () => {
          const sig = new MockSignalingClient();
          signalings.push(sig);
          return sig;
        },
        createPeerManager: (localPeerId, sessionId, gen) =>
          new MockPeerManager(localPeerId, sessionId, gen),
        fetchFn: vi.fn(async () => makeRoomResponse(`room-${s.kind}`, 'peer-x')),
      });

      await coordinator.createRoom('', 'lan-host');
      signalings[0]!.joinResponses.push(async () => ({
        ok: true,
        snapshot: {
          roomId: `room-${s.kind}`,
          peers: [{ peerId: 'peer-x', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
        },
      } as unknown as JoinRoomAck));
      signalings[0]!.emitConnect();
      await flushMicrotasks();

      const bridge = coordinator.getSyncBridge()!;
      const creds = coordinator.getSavedSession()!;
      await coordinator.rejoinWithCredentials(creds);
      const sig2 = signalings[1]!;

      if (s.kind === 'pre-connect-timeout') {
        await vi.advanceTimersByTimeAsync(400);
        await flushMicrotasks();
      } else if (s.kind === 'disconnect-mid-join') {
        sig2.joinResponses.push(() => new Promise<JoinRoomAck>(() => undefined));
        sig2.emitConnect();
        await flushMicrotasks();
        sig2.emitDisconnect('io server disconnect');
        await flushMicrotasks();
      } else if (s.kind === 'invalid-creds') {
        sig2.joinResponses.push(async () => ({
          ok: false,
          error: { code: 'INVALID_CREDENTIALS', message: 'Bad token' },
        }));
        sig2.emitConnect();
        await flushMicrotasks();
      } else {
        sig2.joinResponses.push(async () => ({
          ok: false,
          error: { code: 'PEER_NOT_FOUND', message: 'Grace expired' },
        }));
        sig2.emitConnect();
        await flushMicrotasks();
      }

      expect(bridge.isDisposed, s.label).toBe(true);
      expect(coordinator.getSyncBridge(), s.label).toBeNull();
      expect(coordinator.getSavedSession(), s.label).toBeNull();
      expect(sig2.disposed, s.label).toBe(true);
      expect(sig2.listenerCount(), s.label).toBe(0);
      expect(store.getSnapshot().localSessionState, s.label).toBe(s.expectedState);

      await coordinator.dispose();
    }
  });

  it('guards top-level async operations against overlapping leave/create/dispose races via sessionTransitionSeq', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signalings: MockSignalingClient[] = [];

    let releaseDisposePm!: () => void;
    let firstPm = true;

    const coordinator = new SessionCoordinator({
      store,
      storage: null,
      createSignalingClient: () => {
        const s = new MockSignalingClient();
        signalings.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        if (firstPm) {
          firstPm = false;
          const origDispose = pm.dispose.bind(pm);
          pm.dispose = () =>
            new Promise<void>((resolve) => {
              releaseDisposePm = async () => {
                await origDispose();
                resolve();
              };
            });
        }
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-race', 'peer-a')),
    });

    await coordinator.createRoom('', 'lan-host');
    signalings[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-race',
        peers: [{ peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 }],
      },
    } as unknown as JoinRoomAck));
    signalings[0]!.emitConnect();
    await flushMicrotasks();

    // Start rejoin (suspends at awaiting pm1.dispose()), then immediately invoke leave()
    const creds = {
      roomId: 'room-race',
      peerId: 'peer-a',
      membershipToken: 'tok-peer-a',
      serverUrl: '',
      icePreset: 'lan-host' as const,
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    };
    const rejoinPromise = coordinator.rejoinWithCredentials(creds);
    const leavePromise = coordinator.leave();
    releaseDisposePm();

    await rejoinPromise;
    await leavePromise;
    await flushMicrotasks();

    // Superseded rejoin must NOT start a new SignalingClient or clobber LEFT state
    expect(signalings).toHaveLength(1);
    expect(coordinator.getSyncBridge()).toBeNull();
    expect(store.getSnapshot().localSessionState).toBe('LEFT');

    await coordinator.dispose();
  });

  it('orders attachTransport and listeners BEFORE bindToRoom so synchronous bind events are never lost', async () => {
    const store = new TelemetryStore(() => Date.now());
    const signalings: MockSignalingClient[] = [];
    const callSeq: string[] = [];

    const coordinator = new SessionCoordinator({
      store,
      storage: null,
      createSignalingClient: () => {
        const s = new MockSignalingClient();
        signalings.push(s);
        return s;
      },
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new MockPeerManager(localPeerId, sessionId, gen);
        const origBind = pm.bindToRoom.bind(pm);
        const origOnMsg = pm.onMessage.bind(pm);
        pm.onMessage = (h) => {
          callSeq.push(`onMessage:gen=${gen}`);
          return origOnMsg(h);
        };
        pm.bindToRoom = (roomId) => {
          callSeq.push(`bindToRoom:gen=${gen}`);
          origBind(roomId);
          // Emit synchronous status immediately during bindToRoom on rejoin
          if (gen === 2) {
            pm.emitStatus({
              peerId: 'peer-b',
              state: 'SIGNALING',
              dataChannelState: null,
              generation: 1,
              lastUpdatedAt: Date.now(),
            });
          }
        };
        return pm;
      },
      fetchFn: vi.fn(async () => makeRoomResponse('room-order', 'peer-a')),
    });

    await coordinator.createRoom('', 'lan-host');
    signalings[0]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-order',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    signalings[0]!.emitConnect();
    await flushMicrotasks();

    await coordinator.rejoinWithCredentials({
      roomId: 'room-order',
      peerId: 'peer-a',
      membershipToken: 'tok-peer-a',
      serverUrl: '',
      icePreset: 'lan-host',
      expiresAt: Date.now() + 3_600_000,
      maxPeers: 4,
    });
    signalings[1]!.joinResponses.push(async () => ({
      ok: true,
      snapshot: {
        roomId: 'room-order',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 2 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck));
    signalings[1]!.emitConnect();
    await flushMicrotasks();

    const gen2AttachIdx = callSeq.indexOf('onMessage:gen=2');
    const gen2BindIdx = callSeq.indexOf('bindToRoom:gen=2');
    expect(gen2AttachIdx).toBeGreaterThan(-1);
    expect(gen2BindIdx).toBeGreaterThan(gen2AttachIdx);
    // Synchronous SIGNALING status emitted inside bindToRoom was captured immediately
    const peerB = store.getSnapshot().peers.find((p) => p.peerId === 'peer-b');
    expect(peerB).toBeDefined();

    await coordinator.dispose();
  });
});
