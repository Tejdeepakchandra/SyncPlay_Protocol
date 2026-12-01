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
import { createReadOnlyProtocolLabInspector } from '../main.js';
import { PlaybackPage } from '../ui/pages/playback-page.js';

class TestClassList {
  private readonly tokens = new Set<string>();

  add(...items: string[]): void {
    for (const item of items) {
      for (const part of item.split(/\s+/).filter(Boolean)) {
        this.tokens.add(part);
      }
    }
  }

  remove(...items: string[]): void {
    for (const item of items) {
      this.tokens.delete(item);
    }
  }

  toggle(token: string, force?: boolean): boolean {
    if (force === true) {
      this.tokens.add(token);
      return true;
    }
    if (force === false) {
      this.tokens.delete(token);
      return false;
    }
    if (this.tokens.has(token)) {
      this.tokens.delete(token);
      return false;
    }
    this.tokens.add(token);
    return true;
  }

  contains(token: string): boolean {
    return this.tokens.has(token);
  }

  sync(val: string): void {
    this.tokens.clear();
    this.add(val);
  }

  toString(): string {
    return [...this.tokens].join(' ');
  }
}

class TestTextNode {
  constructor(public textContent: string) {}
}

type TestNode = TestElement | TestTextNode;

class TestElement {
  id = '';
  title = '';
  hidden = false;
  disabled = false;
  type = '';
  min = '';
  step = '';
  value = '';
  colSpan = 1;
  style: Record<string, string> = {};
  dataset: Record<string, string> = {};
  readonly attributes = new Map<string, string>();
  readonly children: TestNode[] = [];
  readonly classList = new TestClassList();
  private _text = '';
  private readonly listeners = new Map<string, Set<(e: unknown) => void>>();

  constructor(readonly tagName: string) {}

  get className(): string {
    return this.classList.toString();
  }

  set className(val: string) {
    this.classList.sync(val);
  }

  get textContent(): string {
    if (this.children.length === 0) return this._text;
    return this._text + this.children.map((c) => c.textContent).join('');
  }

  set textContent(val: string) {
    this._text = String(val ?? '');
    this.children.length = 0;
  }

  setAttribute(name: string, value: string): void {
    this.attributes.set(name, value);
  }

  getAttribute(name: string): string | null {
    return this.attributes.get(name) ?? null;
  }

  addEventListener(type: string, cb: (e: unknown) => void): void {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(cb);
  }

  removeEventListener(type: string, cb: (e: unknown) => void): void {
    this.listeners.get(type)?.delete(cb);
  }

  click(): void {
    if (this.disabled) return;
    for (const cb of [...(this.listeners.get('click') ?? [])]) {
      cb({ preventDefault: () => {} });
    }
  }

  append(...nodes: Array<TestNode | string>): void {
    for (const node of nodes) {
      if (typeof node === 'string') {
        this.children.push(new TestTextNode(node));
      } else {
        this.children.push(node);
      }
    }
  }

  appendChild(node: TestNode): TestNode {
    this.children.push(node);
    return node;
  }

  replaceChildren(...nodes: TestNode[]): void {
    this.children.length = 0;
    this._text = '';
    for (const n of nodes) {
      this.children.push(n);
    }
  }

  findByTestId(testId: string): TestElement {
    const match = this.findAll((el) => el.dataset['testid'] === testId)[0];
    if (!match) {
      throw new Error(`Expected element with data-testid="${testId}"`);
    }
    return match;
  }

  findAll(predicate: (el: TestElement) => boolean): TestElement[] {
    const out: TestElement[] = [];
    const walk = (node: TestNode) => {
      if (node instanceof TestElement) {
        if (predicate(node)) out.push(node);
        for (const child of node.children) walk(child);
      }
    };
    walk(this);
    return out;
  }
}

function installTestDom(): () => void {
  const prevDoc = globalThis.document;
  const prevWin = globalThis.window;

  const docStub = {
    createElement: (tag: string) => new TestElement(tag.toLowerCase()),
    createTextNode: (text: string) => new TestTextNode(text),
  };

  const winStub = {
    addEventListener: () => {},
    removeEventListener: () => {},
  };

  (globalThis as unknown as { document: unknown }).document = docStub;
  (globalThis as unknown as { window: unknown }).window = winStub;

  return () => {
    (globalThis as unknown as { document: unknown }).document = prevDoc;
    (globalThis as unknown as { window: unknown }).window = prevWin;
  };
}

class LocalTestSignaling implements ISignalingClient {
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

  dispose(): void {
    this.connectHandlers.clear();
    this.disconnectHandlers.clear();
    this.peerJoinedHandlers.clear();
    this.peerLeftHandlers.clear();
    this.peerDisconnectedHandlers.clear();
  }
}

class LocalTestPeerManager implements IPeerManager {
  readonly peers = new Map<PeerId, PeerStatus>();
  readonly sentMessages: Array<{ targetPeerId: PeerId; message: ProtocolMessage }> = [];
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
    const status: PeerStatus = {
      peerId: peer.peerId,
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: peer.generation,
      lastUpdatedAt: Date.now(),
    };
    this.peers.set(peer.peerId, status);
    for (const h of [...this.statusHandlers]) h(status);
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
      getEstimate: (): RttEstimate | undefined => undefined,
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

  async dispose(): Promise<void> {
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

describe('Stage 2B.1 PlaybackPage, Composition Wiring & Causal Edge Scenarios', () => {
  let restoreDom: (() => void) | null = null;

  beforeEach(() => {
    vi.useFakeTimers();
    restoreDom = installTestDom();
  });

  afterEach(() => {
    restoreDom?.();
    restoreDom = null;
    vi.useRealTimers();
  });

  it('renders an honest disconnected surface with zero <video> elements until SyncSessionBridge binds', () => {
    const page = new PlaybackPage();
    const store = new TelemetryStore(() => 1000);
    page.render(store.getSnapshot());

    const root = page.element as unknown as TestElement;
    expect(root.findAll((el) => el.tagName === 'video')).toHaveLength(0);
    expect(root.findByTestId('engine-playback-status').textContent).toBe('BRIDGE DISCONNECTED');

    for (const id of [
      'ctrl-play',
      'ctrl-pause',
      'ctrl-seek-0',
      'ctrl-seek-15s',
      'ctrl-seek-30s',
      'ctrl-retry',
      'ctrl-seek-custom',
      'ctrl-rate-0.5',
      'ctrl-rate-1',
      'ctrl-rate-1.5',
      'ctrl-rate-2',
    ]) {
      expect(root.findByTestId(id).disabled).toBe(true);
    }
    expect(root.findByTestId('input-seek-ms').disabled).toBe(true);
    page.dispose();
  });

  it('wires SessionCoordinator.onSyncBridgeChange to PlaybackPage, dispatches controls, exposes read-only inspector, and resets cleanly on leave', async () => {
    let monoTime = 1000;
    const store = new TelemetryStore(() => monoTime);
    const sigA = new LocalTestSignaling();
    const sigB = new LocalTestSignaling();
    const pmByPeer = new Map<PeerId, LocalTestPeerManager>();

    const wirePair = (peerId: PeerId, pm: LocalTestPeerManager) => {
      pmByPeer.set(peerId, pm);
      pm.onSendHook = (targetPeerId, message) => {
        const target = pmByPeer.get(targetPeerId);
        if (!target) return { ok: false, error: 'Missing peer' };
        target.emitInbound({ fromPeerId: peerId, message });
        return { ok: true };
      };
    };

    const joinPayload = {
      ok: true,
      snapshot: {
        roomId: 'room-2b1',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck;
    sigA.joinResponses.push(async () => joinPayload);
    sigB.joinResponses.push(async () => joinPayload);

    const coordA = new SessionCoordinator({
      store,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigA,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new LocalTestPeerManager(localPeerId, sessionId, gen);
        wirePair(localPeerId, pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-2b1', 'peer-a')),
      storage: null,
    });

    const coordB = new SessionCoordinator({
      store: new TelemetryStore(() => monoTime),
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigB,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new LocalTestPeerManager(localPeerId, sessionId, gen);
        wirePair(localPeerId, pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-2b1', 'peer-b')),
      storage: null,
    });

    const pageA = new PlaybackPage();
    const unsubStore = store.subscribe((snap) => pageA.render(snap));
    const unsubBridge = coordA.onSyncBridgeChange((b) => pageA.setSyncBridge(b));
    const inspectorA = createReadOnlyProtocolLabInspector(store, coordA);

    expect(inspectorA.getBridgeSnapshot()).toBeNull();
    expect(inspectorA.getSyncTelemetrySnapshot()).toBeNull();

    await coordA.createRoom('', 'lan-host');
    await coordB.joinRoom('', 'room-2b1', 'lan-host');
    sigA.emitConnect();
    sigB.emitConnect();
    await flushMicrotasks();

    const rootA = pageA.element as unknown as TestElement;
    pageA.onActivate(store.getSnapshot());
    expect(rootA.findByTestId('ctrl-play').disabled).toBe(false);
    expect(rootA.findByTestId('ctrl-retry').disabled).toBe(true);

    // Trigger Seek 15s -> Play -> Rate 1.5x -> Retry Last through DOM clicks
    rootA.findByTestId('ctrl-seek-15s').click();
    await flushMicrotasks();
    expect(coordA.getSyncBridge()!.getPlaybackState().anchorPositionMs).toBe(15_000);
    expect(coordB.getSyncBridge()!.getPlaybackState().anchorPositionMs).toBe(15_000);
    expect(rootA.findByTestId('ctrl-retry').disabled).toBe(false);

    monoTime = 2000;
    rootA.findByTestId('ctrl-play').click();
    await flushMicrotasks();
    expect(rootA.findByTestId('engine-playback-status').textContent).toBe('PLAYING');

    // Advance monotonic clock by 2000ms and verify interval ticker reads extrapolated engine position
    monoTime = 4000;
    vi.advanceTimersByTime(150);
    expect(rootA.findByTestId('engine-current-ms').textContent).toBe('17000 ms');

    // Apply supported rate change 1.5x
    rootA.findByTestId('ctrl-rate-1.5').click();
    await flushMicrotasks();
    expect(rootA.findByTestId('ctrl-rate-1.5').classList.contains('sp-rate-active')).toBe(true);
    expect(coordB.getSyncBridge()!.getPlaybackState().playbackRate).toBe(1.5);

    // Retry Last resends with identical logicalEventId and Peer B deduplicates safely
    const pmA = pmByPeer.get('peer-a')!;
    const countBeforeRetry = pmA.sentMessages.length;
    rootA.findByTestId('ctrl-retry').click();
    await flushMicrotasks();
    expect(pmA.sentMessages.length).toBe(countBeforeRetry + 1);
    expect(pmA.sentMessages[pmA.sentMessages.length - 1]!.message.logicalEventId).toBe(
      pmA.sentMessages[pmA.sentMessages.length - 2]!.message.logicalEventId,
    );

    // Read-only inspector exposes cloned frozen state and NEVER exposes mutable controls/engine
    const inspSnap = inspectorA.getBridgeSnapshot()!;
    expect(Object.isFrozen(inspSnap)).toBe(true);
    expect('executeIntent' in inspSnap).toBe(false);
    expect('getEngine' in inspSnap).toBe(false);
    expect(inspSnap.playbackState.status).toBe('playing');
    expect(inspSnap.playbackState.playbackRate).toBe(1.5);
    expect(inspSnap.diagnostic.logicalClock).toBeGreaterThanOrEqual(3);
    expect(inspectorA.getSyncTelemetrySnapshot()!.entries.length).toBeGreaterThan(0);

    // Invalid custom seek shows real error without corrupting engine state
    const versionBeforeErr = coordA.getSyncBridge()!.getPlaybackState().stateVersion;
    rootA.findByTestId('input-seek-ms').value = '-250';
    rootA.findByTestId('ctrl-seek-custom').click();
    await flushMicrotasks();
    expect(rootA.findByTestId('command-result-box').textContent).toContain('Rejected');
    expect(coordA.getSyncBridge()!.getPlaybackState().stateVersion).toBe(versionBeforeErr);

    // Leave disposes bridge and clears Retry Last + UI state without stale leftovers
    await coordA.leave();
    expect(rootA.findByTestId('engine-playback-status').textContent).toBe('BRIDGE DISCONNECTED');
    expect(rootA.findByTestId('ctrl-play').disabled).toBe(true);
    expect(rootA.findByTestId('ctrl-retry').disabled).toBe(true);
    expect(inspectorA.getBridgeSnapshot()).toBeNull();

    unsubBridge();
    unsubStore();
    pageA.dispose();
    await coordB.dispose();
    await coordA.dispose();
  });

  it('Scenario 4 (Mocked Transport): buffers out-of-order causal messages until missing dependency arrives and rejects malformed envelopes safely', async () => {
    let monoTime = 500;
    const sigA = new LocalTestSignaling();
    const sigB = new LocalTestSignaling();
    const pmByPeer = new Map<PeerId, LocalTestPeerManager>();
    const heldMessages: Array<{ targetPeerId: PeerId; message: ProtocolMessage }> = [];
    let holdFirstSend = true;

    const joinPayload = {
      ok: true,
      snapshot: {
        roomId: 'room-ooo',
        peers: [
          { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
          { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
        ],
      },
    } as unknown as JoinRoomAck;
    sigA.joinResponses.push(async () => joinPayload);
    sigB.joinResponses.push(async () => joinPayload);

    const coordA = new SessionCoordinator({
      store: new TelemetryStore(() => monoTime),
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigA,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new LocalTestPeerManager(localPeerId, sessionId, gen);
        pmByPeer.set(localPeerId, pm);
        pm.onSendHook = (targetPeerId, message) => {
          if (holdFirstSend) {
            holdFirstSend = false;
            heldMessages.push({ targetPeerId, message });
            return { ok: true };
          }
          pmByPeer.get(targetPeerId)!.emitInbound({ fromPeerId: localPeerId, message });
          return { ok: true };
        };
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-ooo', 'peer-a')),
      storage: null,
    });

    const coordB = new SessionCoordinator({
      store: new TelemetryStore(() => monoTime),
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigB,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new LocalTestPeerManager(localPeerId, sessionId, gen);
        pmByPeer.set(localPeerId, pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-ooo', 'peer-b')),
      storage: null,
    });

    await coordA.createRoom('', 'lan-host');
    await coordB.joinRoom('', 'room-ooo', 'lan-host');
    sigA.emitConnect();
    sigB.emitConnect();
    await flushMicrotasks();

    const bridgeA = coordA.getSyncBridge()!;
    const bridgeB = coordB.getSyncBridge()!;

    // Peer A emits seq=1 SEEK(22000) (held back) and seq=2 PLAY(22000) (delivered immediately out-of-order)
    await bridgeA.getControls().seek(22_000);
    await bridgeA.getControls().play(22_000);

    expect(heldMessages).toHaveLength(1);
    expect(heldMessages[0]!.message.originSequenceNumber).toBe(1);
    expect(bridgeB.getPlaybackState().status).toBe('paused');
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(0);
    expect(bridgeB.getDiagnosticSnapshot().pendingQueueSize).toBe(1);
    expect(
      bridgeB
        .getTelemetryStore()
        .getSnapshot()
        .entries.some((e) => e.decisionCode === 'BUFFERED_PENDING_DEPENDENCY'),
    ).toBe(true);

    // Inject malformed control packet missing causal metadata -> rejected without crashing or mutating state
    pmByPeer.get('peer-b')!.emitInbound({
      fromPeerId: 'peer-a',
      message: {
        protocolVersion: PROTOCOL_VERSION,
        messageType: 'PAUSE',
        sessionId: 'room-ooo',
        senderPeerId: 'peer-a',
        messageId: 'msg-bad-no-causal',
        connectionGeneration: 1,
        payload: {},
      } as ProtocolMessage,
    });
    expect(bridgeB.getPlaybackState().status).toBe('paused');
    expect(bridgeB.getDiagnosticSnapshot().pendingQueueSize).toBe(1);

    // Deliver delayed dependency seq=1 -> drains buffered seq=2 and converges cleanly
    pmByPeer.get('peer-b')!.emitInbound({
      fromPeerId: 'peer-a',
      message: heldMessages[0]!.message,
    });

    expect(bridgeB.getPlaybackState().status).toBe('playing');
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(22_000);
    expect(bridgeB.getDiagnosticSnapshot().pendingQueueSize).toBe(0);
    expect(bridgeB.getDiagnosticSnapshot().replicationFrontier['peer-a']).toBe(2);

    await coordA.dispose();
    await coordB.dispose();
  });

  it('reflects reconnect generation bump 1 -> 2 on PlaybackPage and retries over the new PeerManager', async () => {
    let monoTime = 1000;
    const store = new TelemetryStore(() => monoTime);
    const sigA = new LocalTestSignaling();
    const managers: LocalTestPeerManager[] = [];

    sigA.joinResponses.push(
      async () =>
        ({
          ok: true,
          snapshot: {
            roomId: 'room-gen-ui',
            peers: [
              { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 1 },
              { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
            ],
          },
        }) as unknown as JoinRoomAck,
      async () =>
        ({
          ok: true,
          snapshot: {
            roomId: 'room-gen-ui',
            peers: [
              { peerId: 'peer-a', role: 'OWNER', presence: 'CONNECTED', generation: 2 },
              { peerId: 'peer-b', role: 'MEMBER', presence: 'CONNECTED', generation: 1 },
            ],
          },
        }) as unknown as JoinRoomAck,
    );

    const coord = new SessionCoordinator({
      store,
      syncClock: { now: () => monoTime },
      createSignalingClient: () => sigA,
      createPeerManager: (localPeerId, sessionId, gen) => {
        const pm = new LocalTestPeerManager(localPeerId, sessionId, gen);
        managers.push(pm);
        return pm;
      },
      fetchFn: vi.fn(async () => makeHttpRoomResponse('room-gen-ui', 'peer-a')),
      storage: null,
    });

    const page = new PlaybackPage();
    const unsubStore = store.subscribe((snap) => page.render(snap));
    const unsubBridge = coord.onSyncBridgeChange((b) => page.setSyncBridge(b));
    const root = page.element as unknown as TestElement;

    await coord.createRoom('', 'lan-host');
    sigA.emitConnect();
    await flushMicrotasks();

    expect(root.findByTestId('engine-bridge-id').textContent).toContain('(gen 1)');
    root.findByTestId('ctrl-seek-15s').click();
    await flushMicrotasks();
    expect(managers[0]!.sentMessages).toHaveLength(1);
    expect(managers[0]!.sentMessages[0]!.message.connectionGeneration).toBe(1);

    // Reconnect signaling advancing generation 1 -> 2
    monoTime = 2000;
    sigA.emitDisconnect('transport close');
    sigA.emitConnect();
    await flushMicrotasks();

    expect(managers).toHaveLength(2);
    expect(root.findByTestId('engine-bridge-id').textContent).toContain('(gen 2)');
    expect(root.findByTestId('ctrl-retry').disabled).toBe(false);

    // Retrying gen-1 command transmits over gen-2 PeerManager with connectionGeneration=2
    root.findByTestId('ctrl-retry').click();
    await flushMicrotasks();
    expect(managers[1]!.sentMessages).toHaveLength(1);
    expect(managers[1]!.sentMessages[0]!.message.connectionGeneration).toBe(2);
    expect(managers[1]!.sentMessages[0]!.message.logicalEventId).toBe(
      managers[0]!.sentMessages[0]!.message.logicalEventId,
    );

    unsubBridge();
    unsubStore();
    page.dispose();
    await coord.dispose();
  });
});
