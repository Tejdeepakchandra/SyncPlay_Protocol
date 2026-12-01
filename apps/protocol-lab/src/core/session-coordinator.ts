import type {
  ConnectionGeneration,
  PeerId,
  ProtocolMessage,
  SessionId,
} from '@syncplay/protocol';
import {
  PeerManager,
  SignalingClient,
  type InboundMessage,
  type PeerDescriptor,
  type PeerMesh,
  type PeerMeshConfig,
  type PeerStatus,
  type RttService,
  type SendResult,
  type Unsubscribe,
} from '@syncplay/peer-mesh';
import {
  SERVER_DISCONNECTED_GRACE_MS,
  type IcePreset,
  type SavedSessionCredentials,
} from '../types/telemetry.js';
import { StablePeerMeshFacade } from './stable-peer-mesh-facade.js';
import {
  SyncSessionBridge,
  type ControlReadinessResult,
} from './sync-session-bridge.js';
import {
  TelemetryStore,
  type SnapshotMemberRecord,
} from './telemetry-store.js';

export type SignalingPeerJoinedEvent = Parameters<
  Parameters<SignalingClient['onPeerJoined']>[0]
>[0];
export type SignalingPeerLeftEvent = Parameters<
  Parameters<SignalingClient['onPeerLeft']>[0]
>[0];
export type SignalingPeerDisconnectedEvent = Parameters<
  Parameters<SignalingClient['onPeerDisconnected']>[0]
>[0];
export type JoinRoomAck = Awaited<ReturnType<SignalingClient['joinRoom']>>;

export interface ISignalingClient {
  connect(serverUrl: string): void;
  joinRoom(
    roomId: SessionId,
    peerId: PeerId,
    membershipToken: string,
  ): Promise<JoinRoomAck>;
  onPeerJoined(handler: (event: SignalingPeerJoinedEvent) => void): Unsubscribe;
  onPeerLeft(handler: (event: SignalingPeerLeftEvent) => void): Unsubscribe;
  onPeerDisconnected(
    handler: (event: SignalingPeerDisconnectedEvent) => void,
  ): Unsubscribe;
  onConnect(handler: () => void): Unsubscribe;
  onDisconnect(handler: (reason: string) => void): Unsubscribe;
  dispose(): void;
}

export interface IPeerManager {
  bindToRoom(roomId: SessionId): void;
  connect(peer: PeerDescriptor): Promise<void>;
  disconnect?(peerId: PeerId, reason?: string): void;
  send?(peerId: PeerId, message: ProtocolMessage): SendResult;
  sendSerialized?(
    peerId: PeerId,
    serializedJson: string,
    expectedGeneration?: ConnectionGeneration,
  ): SendResult;
  getPeerStatus(peerId: PeerId): PeerStatus | undefined;
  listPeers(): PeerStatus[];
  getPeerGeneration(peerId: PeerId): ConnectionGeneration | undefined;
  getSctpMaxMessageSize(peerId: PeerId): number | undefined;
  getRttService(): RttService;
  onMessage(handler: (message: InboundMessage) => void): Unsubscribe;
  onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe;
  dispose(): Promise<void>;
}

export interface TimerAdapter {
  setTimeout(fn: () => void, ms: number): ReturnType<typeof setTimeout>;
  clearTimeout(id: ReturnType<typeof setTimeout>): void;
  setInterval(fn: () => void, ms: number): ReturnType<typeof setInterval>;
  clearInterval(id: ReturnType<typeof setInterval>): void;
}

export interface SessionCoordinatorDeps {
  readonly store: TelemetryStore;
  readonly createSignalingClient?: () => ISignalingClient;
  readonly createPeerManager?: (
    localPeerId: PeerId,
    sessionId: SessionId,
    localGeneration: ConnectionGeneration,
    signaling: ISignalingClient,
    config: Partial<PeerMeshConfig>,
  ) => IPeerManager;
  readonly fetchFn?: typeof fetch;
  readonly timers?: TimerAdapter;
  readonly storage?: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null;
  readonly nowFn?: () => number;
  readonly syncClock?: { now(): number };
  readonly graceWindowMs?: number;
  readonly joinTimeoutMs?: number;
  readonly rttPollIntervalMs?: number;
}

interface HttpRoomResponse {
  readonly roomId: string;
  readonly peerId: string;
  readonly membershipToken: string;
  readonly expiresAt: number;
  readonly maxPeers: number;
}

type BridgeCreationPolicy = 'ALLOW_FRESH_INITIAL_BRIDGE' | 'REQUIRE_EXISTING_BRIDGE';

interface TeardownOptions {
  readonly preserveSyncBridge?: boolean;
}

const TERMINAL_EXPIRED_ACK_CODES = new Set([
  'PEER_NOT_FOUND',
  'ROOM_NOT_FOUND',
  'ROOM_CLOSING',
]);

const SESSION_STORAGE_KEY = 'syncplay:protocol-lab:session:v1';

const LAN_STUN_SERVERS: readonly RTCIceServer[] = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
];

export function buildIceServers(preset: IcePreset): readonly RTCIceServer[] {
  return preset === 'lan-stun' ? LAN_STUN_SERVERS : [];
}

function getDefaultStorage(): Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null {
  try {
    return typeof window !== 'undefined' ? window.sessionStorage : null;
  } catch {
    return null;
  }
}

export class SessionCoordinator {
  private readonly store: TelemetryStore;
  private readonly createSignalingClientFn: () => ISignalingClient;
  private readonly createPeerManagerFn: (
    localPeerId: PeerId,
    sessionId: SessionId,
    localGeneration: ConnectionGeneration,
    signaling: ISignalingClient,
    config: Partial<PeerMeshConfig>,
  ) => IPeerManager;
  private readonly fetchFn: typeof fetch;
  private readonly timers: TimerAdapter;
  private readonly storage: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null;
  private readonly graceWindowMs: number;
  private readonly joinTimeoutMs: number;
  private readonly rttPollIntervalMs: number;

  private signaling: ISignalingClient | null = null;
  private peerManager: IPeerManager | null = null;
  private signalingUnsubs: Unsubscribe[] = [];
  private peerManagerUnsubs: Unsubscribe[] = [];

  private activeCredentials: SavedSessionCredentials | null = null;
  private activeLocalGeneration: ConnectionGeneration = 0;
  private hasCompletedInitialJoin = false;
  private connectionAttemptToken = 0;
  private sessionTransitionSeq = 0;
  private pendingManualRejoinAttemptToken: number | null = null;
  private pendingManualRejoinConnectTimer: ReturnType<typeof setTimeout> | null = null;

  private readonly knownGenerationByPeer = new Map<PeerId, ConnectionGeneration>();
  private readonly pendingConnectTarget = new Map<PeerId, ConnectionGeneration>();
  private readonly remoteGraceTimers = new Map<PeerId, ReturnType<typeof setTimeout>>();
  private rttPollTimer: ReturnType<typeof setInterval> | null = null;
  private joinWaitReject: ((err: Error) => void) | null = null;
  private disposed = false;

  private readonly nowFn: () => number;
  private readonly syncClock?: { now(): number };
  private readonly peerMeshFacade = new StablePeerMeshFacade();
  private readonly syncBridgeListeners = new Set<(bridge: SyncSessionBridge | null) => void>();
  private sessionEpochCounter = 0;
  private activeSessionEpoch: number | null = null;
  private syncBridge: SyncSessionBridge | null = null;

  constructor(deps: SessionCoordinatorDeps) {
    this.store = deps.store;
    this.createSignalingClientFn = deps.createSignalingClient ?? (() => new SignalingClient());
    this.createPeerManagerFn =
      deps.createPeerManager ??
      ((localPeerId, sessionId, localGeneration, signaling, config) =>
        new PeerManager(
          localPeerId,
          sessionId,
          localGeneration,
          signaling as unknown as SignalingClient,
          config,
        ));
    this.fetchFn = deps.fetchFn ?? ((...args) => fetch(...args));
    this.timers = deps.timers ?? {
      setTimeout: (fn, ms) => globalThis.setTimeout(fn, ms),
      clearTimeout: (id) => globalThis.clearTimeout(id),
      setInterval: (fn, ms) => globalThis.setInterval(fn, ms),
      clearInterval: (id) => globalThis.clearInterval(id),
    };
    this.storage = deps.storage !== undefined ? deps.storage : getDefaultStorage();
    this.nowFn = deps.nowFn ?? (() => Date.now());
    this.syncClock = deps.syncClock;
    this.graceWindowMs = deps.graceWindowMs ?? SERVER_DISCONNECTED_GRACE_MS;
    this.joinTimeoutMs = deps.joinTimeoutMs ?? 10_000;
    this.rttPollIntervalMs = deps.rttPollIntervalMs ?? 500;
  }

  getPeerMeshFacade(): PeerMesh {
    return this.peerMeshFacade;
  }

  getSyncBridge(): SyncSessionBridge | null {
    return this.syncBridge;
  }

  onSyncBridgeChange(listener: (bridge: SyncSessionBridge | null) => void): Unsubscribe {
    if (this.disposed) {
      listener(null);
      return () => {};
    }
    this.syncBridgeListeners.add(listener);
    listener(this.syncBridge);
    return () => {
      this.syncBridgeListeners.delete(listener);
    };
  }

  getSavedSession(): SavedSessionCredentials | null {
    if (!this.storage) return null;
    try {
      const raw = this.storage.getItem(SESSION_STORAGE_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw) as Partial<SavedSessionCredentials>;
      if (
        typeof parsed.roomId === 'string' &&
        typeof parsed.peerId === 'string' &&
        typeof parsed.membershipToken === 'string' &&
        typeof parsed.serverUrl === 'string' &&
        (parsed.icePreset === 'lan-host' || parsed.icePreset === 'lan-stun') &&
        typeof parsed.expiresAt === 'number' &&
        typeof parsed.maxPeers === 'number'
      ) {
        return parsed as SavedSessionCredentials;
      }
      return null;
    } catch {
      return null;
    }
  }

  clearSavedSession(): void {
    if (!this.storage) return;
    try {
      this.storage.removeItem(SESSION_STORAGE_KEY);
    } catch {
      // Ignore storage access restriction
    }
  }

  async createRoom(serverUrl: string, icePreset: IcePreset): Promise<void> {
    this.assertNotDisposed();
    const transitionSeq = ++this.sessionTransitionSeq;
    const baseUrl = normalizeBaseUrl(serverUrl);
    await this.teardownSessionState({ preserveSyncBridge: false });
    if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;

    this.store.beginRegistration(null);
    this.store.addLog('session', `Creating room via ${describeServer(baseUrl)}`);

    try {
      const res = await this.fetchFn(`${baseUrl}/api/v1/rooms`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
      });
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
      if (!res.ok) {
        const errBody = await safeReadErrorMessage(res);
        if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
        throw new Error(`HTTP ${res.status}: ${errBody}`);
      }
      const data = parseHttpRoomResponse(await res.json());
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
      await this.startWithCredentials(
        {
          roomId: data.roomId,
          peerId: data.peerId,
          membershipToken: data.membershipToken,
          serverUrl: baseUrl,
          icePreset,
          expiresAt: data.expiresAt,
          maxPeers: data.maxPeers,
        },
        'ALLOW_FRESH_INITIAL_BRIDGE',
        transitionSeq,
      );
    } catch (err) {
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
      const msg = err instanceof Error ? err.message : String(err);
      this.store.setError(msg);
      this.store.addLog('error', `Room creation failed: ${msg}`);
    }
  }

  async joinRoom(serverUrl: string, roomId: SessionId, icePreset: IcePreset): Promise<void> {
    this.assertNotDisposed();
    const trimmedRoomId = roomId.trim();
    if (!trimmedRoomId) {
      this.store.setError('Room ID is required');
      return;
    }
    const transitionSeq = ++this.sessionTransitionSeq;
    const baseUrl = normalizeBaseUrl(serverUrl);
    await this.teardownSessionState({ preserveSyncBridge: false });
    if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;

    this.store.beginRegistration(trimmedRoomId);
    this.store.addLog('session', `Joining room ${trimmedRoomId} via ${describeServer(baseUrl)}`);

    try {
      const res = await this.fetchFn(
        `${baseUrl}/api/v1/rooms/${encodeURIComponent(trimmedRoomId)}/join`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
        },
      );
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
      if (!res.ok) {
        const errBody = await safeReadErrorMessage(res);
        if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
        throw new Error(`HTTP ${res.status}: ${errBody}`);
      }
      const data = parseHttpRoomResponse(await res.json());
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
      await this.startWithCredentials(
        {
          roomId: data.roomId,
          peerId: data.peerId,
          membershipToken: data.membershipToken,
          serverUrl: baseUrl,
          icePreset,
          expiresAt: data.expiresAt,
          maxPeers: data.maxPeers,
        },
        'ALLOW_FRESH_INITIAL_BRIDGE',
        transitionSeq,
      );
    } catch (err) {
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;
      const msg = err instanceof Error ? err.message : String(err);
      this.store.setError(msg);
      this.store.addLog('error', `Join failed: ${msg}`);
    }
  }

  async rejoinWithCredentials(credentials: SavedSessionCredentials): Promise<void> {
    this.assertNotDisposed();
    const transitionSeq = ++this.sessionTransitionSeq;
    const normalizedCredentials: SavedSessionCredentials = {
      ...credentials,
      serverUrl: normalizeBaseUrl(credentials.serverUrl),
    };

    const canPreserve = this.canPreserveSyncBridgeForRejoin(normalizedCredentials);
    if (!canPreserve) {
      await this.teardownSessionState({ preserveSyncBridge: false });
      this.clearSavedSession();
      if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;

      const roomTarget = normalizedCredentials.roomId.trim() || null;
      const peerLabel = normalizedCredentials.peerId.trim() || 'unknown';
      const reason = `Cannot rejoin room ${roomTarget ?? '(unknown)'} with previous peerId ${peerLabel}: in-memory SyncSessionBridge / engine history is unavailable (page reloaded, session ended, or prior failure). Use Join Room for a new peerId.`;
      this.store.beginRegistration(roomTarget);
      this.store.setError(reason);
      this.store.addLog(
        'error',
        reason,
        'M2 fail-closed invariant prevents initializing a reset LeaderlessSyncEngine under a previously used peerId',
      );
      return;
    }

    await this.teardownSessionState({ preserveSyncBridge: true });
    if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;

    // Defense in depth: activeCredentials was intentionally cleared during teardown, so validate
    // strictly against live bridge, session epoch, and facade context.
    if (!this.hasMatchingLiveBridge(normalizedCredentials)) {
      this.clearSavedSession();
      const reason = `Cannot rejoin room ${normalizedCredentials.roomId} with peerId ${normalizedCredentials.peerId}: live bridge identity could not be verified after teardown`;
      this.store.beginRegistration(normalizedCredentials.roomId);
      this.store.setError(reason);
      this.store.addLog('error', reason);
      return;
    }

    this.store.beginRegistration(normalizedCredentials.roomId);
    this.store.addLog(
      'session',
      `Rejoining room ${normalizedCredentials.roomId} with peerId ${normalizedCredentials.peerId} (preserving SyncSessionBridge)`,
    );
    await this.startWithCredentials(
      normalizedCredentials,
      'REQUIRE_EXISTING_BRIDGE',
      transitionSeq,
    );
  }

  async retryPeerConnection(peerId: PeerId): Promise<void> {
    const pm = this.peerManager;
    const creds = this.activeCredentials;
    if (!pm || !creds || this.disposed) return;

    const status = pm.getPeerStatus(peerId);
    const generation = Math.max(
      this.knownGenerationByPeer.get(peerId) ?? 1,
      status?.generation ?? 1,
    );

    if (status && status.state !== 'FAILED' && status.state !== 'CLOSED') {
      this.store.addLog(
        'fencing',
        `Retry skipped for ${peerId}: transport state is ${status.state} (gen ${status.generation})`,
      );
      return;
    }

    await this.ensurePeerConnected(peerId, generation, true);
  }

  async leave(): Promise<void> {
    if (this.disposed) return;
    const transitionSeq = ++this.sessionTransitionSeq;
    const roomId = this.activeCredentials?.roomId ?? this.syncBridge?.sessionId;
    this.clearSavedSession();
    await this.teardownSessionState({ preserveSyncBridge: false });
    if (this.disposed || this.sessionTransitionSeq !== transitionSeq) return;

    this.store.setLeft();
    if (roomId) {
      this.store.addLog(
        'session',
        `Disconnected cleanly from room ${roomId} (server grace timer begins)`,
      );
    }
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    this.sessionTransitionSeq += 1;
    await this.teardownSessionState({ preserveSyncBridge: false });
    await this.peerMeshFacade.dispose();
    this.syncBridgeListeners.clear();
    this.store.dispose();
  }

  /**
   * Executes the verified listener ordering:
   * REST credentials are already resolved before calling this method.
   * Calls SignalingClient.connect(serverUrl) and attaches all Socket.IO handlers
   * synchronously on the immediately following lines with zero intervening await.
   */
  private async startWithCredentials(
    credentials: SavedSessionCredentials,
    policy: BridgeCreationPolicy,
    transitionSeq: number,
  ): Promise<void> {
    if (this.disposed || this.sessionTransitionSeq !== transitionSeq) {
      return;
    }

    if (policy === 'REQUIRE_EXISTING_BRIDGE' && !this.hasMatchingLiveBridge(credentials)) {
      await this.cleanupFailedJoinAttempt(
        {
          reason: `Cannot start rejoin for room ${credentials.roomId} peerId ${credentials.peerId}: matching live SyncSessionBridge is absent`,
          mode: 'missing-history',
          roomIdForIdle: credentials.roomId,
          clearSavedCredentials: true,
        },
        transitionSeq,
      );
      return;
    }

    const attemptToken = ++this.connectionAttemptToken;
    this.clearManualRejoinTracking();
    this.activeCredentials = credentials;
    this.hasCompletedInitialJoin = false;
    this.activeLocalGeneration = 0;

    this.store.setRoomCredentials({
      roomId: credentials.roomId,
      peerId: credentials.peerId,
      expiresAtMs: credentials.expiresAt,
      maxPeers: credentials.maxPeers,
    });

    const signaling = this.createSignalingClientFn();
    this.signaling = signaling;

    if (policy === 'REQUIRE_EXISTING_BRIDGE') {
      this.pendingManualRejoinAttemptToken = attemptToken;
      this.pendingManualRejoinConnectTimer = this.timers.setTimeout(() => {
        this.pendingManualRejoinConnectTimer = null;
        if (
          this.disposed ||
          this.signaling !== signaling ||
          attemptToken !== this.connectionAttemptToken ||
          this.pendingManualRejoinAttemptToken !== attemptToken ||
          this.sessionTransitionSeq !== transitionSeq
        ) {
          return;
        }
        void this.cleanupFailedJoinAttempt(
          {
            reason: `Manual rejoin timed out after ${this.joinTimeoutMs}ms waiting for signaling connect; previous engine history discarded — use Join Room for a new peerId`,
            logDetail: 'Bootstrap Socket.IO connection did not establish before timeout',
            mode: 'transient-error',
            roomIdForIdle: credentials.roomId,
            clearSavedCredentials: true,
          },
          transitionSeq,
        );
      }, this.joinTimeoutMs);
    }

    // 1. Initiate Socket.IO transport (WebSocket connects asynchronously)
    signaling.connect(credentials.serverUrl);

    // 2. Register ALL signaling handlers synchronously in the exact same turn (no await before this)
    this.signalingUnsubs.push(
      signaling.onConnect(() => {
        if (
          this.disposed ||
          this.signaling !== signaling ||
          attemptToken !== this.connectionAttemptToken ||
          this.sessionTransitionSeq !== transitionSeq
        ) {
          return;
        }
        void this.handleSocketConnected(signaling, credentials, attemptToken, policy, transitionSeq);
      }),
      signaling.onDisconnect((reason) => {
        if (
          this.disposed ||
          this.signaling !== signaling ||
          attemptToken !== this.connectionAttemptToken ||
          this.sessionTransitionSeq !== transitionSeq
        ) {
          return;
        }
        this.handleSocketDisconnected(reason);
      }),
      signaling.onPeerJoined((event) => {
        if (
          this.disposed ||
          this.signaling !== signaling ||
          attemptToken !== this.connectionAttemptToken ||
          this.sessionTransitionSeq !== transitionSeq
        ) {
          return;
        }
        void this.handleRemotePeerJoined(event);
      }),
      signaling.onPeerLeft((event) => {
        if (
          this.disposed ||
          this.signaling !== signaling ||
          attemptToken !== this.connectionAttemptToken ||
          this.sessionTransitionSeq !== transitionSeq
        ) {
          return;
        }
        this.handleRemotePeerLeft(event);
      }),
      signaling.onPeerDisconnected((event) => {
        if (
          this.disposed ||
          this.signaling !== signaling ||
          attemptToken !== this.connectionAttemptToken ||
          this.sessionTransitionSeq !== transitionSeq
        ) {
          return;
        }
        this.handleRemotePeerDisconnected(event);
      }),
    );
  }

  private async handleSocketConnected(
    signaling: ISignalingClient,
    credentials: SavedSessionCredentials,
    attemptToken: number,
    policy: BridgeCreationPolicy,
    transitionSeq: number,
  ): Promise<void> {
    const isStaleContext = (): boolean =>
      this.disposed ||
      this.signaling !== signaling ||
      attemptToken !== this.connectionAttemptToken ||
      this.sessionTransitionSeq !== transitionSeq;

    const isReconnect = this.hasCompletedInitialJoin;
    const isManualRejoin = this.pendingManualRejoinAttemptToken === attemptToken;
    this.clearManualRejoinConnectTimer();

    this.store.setSignalingConnected();
    this.store.addLog(
      'signaling',
      isReconnect
        ? `Socket.IO reconnected; re-submitting session:join for ${credentials.roomId}`
        : `Socket.IO connected; submitting session:join for ${credentials.roomId}`,
    );

    let ack: JoinRoomAck;
    try {
      ack = await this.joinRoomWithTimeout(
        signaling,
        credentials.roomId,
        credentials.peerId,
        credentials.membershipToken,
      );
    } catch (err) {
      if (isStaleContext()) {
        return;
      }
      const msg = err instanceof Error ? err.message : String(err);
      if (isManualRejoin || !this.hasCompletedInitialJoin) {
        await this.cleanupFailedJoinAttempt(
          {
            reason: isManualRejoin
              ? `Manual rejoin failed (${msg}); previous engine history torn down — use Join Room for a new peerId`
              : `session:join failed: ${msg}`,
            logDetail: isManualRejoin
              ? 'Transient manual rejoin failure triggers fail-closed cleanup so old peerId cannot restart with reset engine history'
              : undefined,
            mode: 'transient-error',
            roomIdForIdle: credentials.roomId,
            clearSavedCredentials: true,
          },
          transitionSeq,
        );
        return;
      }
      this.store.setError(msg);
      this.store.addLog('error', `session:join failed: ${msg}`);
      return;
    }

    if (isStaleContext()) {
      return;
    }

    if (!ack.ok) {
      const code = ack.error?.code ?? 'JOIN_REJECTED';
      const errMsg = ack.error?.message ?? 'session:join rejected by bootstrap server';
      if (TERMINAL_EXPIRED_ACK_CODES.has(code)) {
        await this.cleanupFailedJoinAttempt(
          {
            reason: `${code}: ${errMsg}`,
            logDetail: `Session expired on server (${code})`,
            mode: 'session-expired',
            clearSavedCredentials: true,
          },
          transitionSeq,
        );
        return;
      }
      if (code === 'INVALID_CREDENTIALS' || isManualRejoin || !this.hasCompletedInitialJoin) {
        await this.cleanupFailedJoinAttempt(
          {
            reason: `${code}: ${errMsg}`,
            logDetail: isManualRejoin
              ? `Manual rejoin rejected (${code}); previous engine history torn down`
              : `Join rejected (${code})`,
            mode: code === 'INVALID_CREDENTIALS' ? 'invalid-credentials' : 'transient-error',
            roomIdForIdle: credentials.roomId,
            clearSavedCredentials: true,
          },
          transitionSeq,
        );
        return;
      }
      this.store.setError(`${code}: ${errMsg}`);
      this.store.addLog('error', `Join rejected (${code}): ${errMsg}`);
      return;
    }

    const members = extractSnapshotMembers(ack);
    const localMember = members.find((m) => m.peerId === credentials.peerId);
    const nextLocalGeneration = localMember?.generation ?? 1;
    const isFreshIdentityInitialJoin =
      policy === 'ALLOW_FRESH_INITIAL_BRIDGE' && !isReconnect;

    const willNeedNewBridge =
      this.activeSessionEpoch === null ||
      this.syncBridge === null ||
      this.syncBridge.isDisposed ||
      this.syncBridge.sessionId !== credentials.roomId ||
      this.syncBridge.localPeerId !== credentials.peerId;

    if (willNeedNewBridge && !isFreshIdentityInitialJoin) {
      await this.cleanupFailedJoinAttempt(
        {
          reason: `Refused to create a fresh LeaderlessSyncEngine for existing peerId ${credentials.peerId}: prior SyncSessionBridge history is missing`,
          mode: 'missing-history',
          roomIdForIdle: credentials.roomId,
          clearSavedCredentials: true,
        },
        transitionSeq,
      );
      return;
    }

    const needsPeerManagerReplacement =
      this.peerManager === null || nextLocalGeneration !== this.activeLocalGeneration;

    if (needsPeerManagerReplacement && this.peerManager !== null) {
      this.store.addLog(
        'fencing',
        `Local generation advanced (${this.activeLocalGeneration} -> ${nextLocalGeneration}); replacing PeerManager`,
      );
      this.peerMeshFacade.detachTransport();
      await this.disposePeerManagerOnly();
      if (isStaleContext()) {
        return;
      }
    }

    const needsNewBridgeNow =
      this.activeSessionEpoch === null ||
      this.syncBridge === null ||
      this.syncBridge.isDisposed ||
      this.syncBridge.sessionId !== credentials.roomId ||
      this.syncBridge.localPeerId !== credentials.peerId;

    if (needsNewBridgeNow && !isFreshIdentityInitialJoin) {
      await this.cleanupFailedJoinAttempt(
        {
          reason: `Refused to create a fresh LeaderlessSyncEngine for existing peerId ${credentials.peerId} after transport disposal`,
          mode: 'missing-history',
          roomIdForIdle: credentials.roomId,
          clearSavedCredentials: true,
        },
        transitionSeq,
      );
      return;
    }

    if (this.peerManager === null) {
      const meshConfig: Partial<PeerMeshConfig> = {
        iceServers: buildIceServers(credentials.icePreset),
      };
      const pm = this.createPeerManagerFn(
        credentials.peerId,
        credentials.roomId,
        nextLocalGeneration,
        signaling,
        meshConfig,
      );
      this.peerManager = pm;
      this.activeLocalGeneration = nextLocalGeneration;

      let createdBridge: SyncSessionBridge | null = null;
      if (needsNewBridgeNow) {
        this.disposeActiveSyncBridge('session-replaced');
        const nextEpoch = ++this.sessionEpochCounter;
        this.activeSessionEpoch = nextEpoch;
        const scopedMesh = this.peerMeshFacade.createSessionScopedMesh(
          nextEpoch,
          credentials.roomId,
        );
        const bridge = new SyncSessionBridge({
          sessionId: credentials.roomId,
          localPeerId: credentials.peerId,
          localGeneration: nextLocalGeneration,
          mesh: scopedMesh,
          initialPeerGenerations: members
            .filter((m) => m.peerId !== credentials.peerId)
            .map((m) => ({ peerId: m.peerId, generation: m.generation ?? 1 })),
          clock: this.syncClock,
          wallClockNowFn: this.nowFn,
          isControlReady: () => this.checkControlReadiness(),
        });
        this.syncBridge = bridge;
        createdBridge = bridge;
      } else if (this.syncBridge && this.activeSessionEpoch !== null) {
        // Atomic ordering: update local & remote generations on engine while facade transport is
        // still detached so no command or inbound message can ever observe an old generation.
        this.syncBridge.updateLocalGeneration(nextLocalGeneration);
        for (const member of members) {
          if (member.peerId !== credentials.peerId) {
            this.syncBridge.updateRemotePeerGeneration(member.peerId, member.generation ?? 1);
          }
        }
      }

      // Attach facade & coordinator listeners BEFORE binding PeerManager to room signaling so
      // zero synchronous or immediate inbound statuses/messages can be lost.
      this.peerMeshFacade.attachTransport(pm, {
        sessionEpoch: this.activeSessionEpoch!,
        sessionId: credentials.roomId,
        localPeerId: credentials.peerId,
        localGeneration: nextLocalGeneration,
      });
      this.attachPeerManagerListeners(pm);
      this.startRttPolling(pm);
      if (createdBridge) {
        this.emitSyncBridgeChange(createdBridge);
      }

      pm.bindToRoom(credentials.roomId);
      this.clearManualRejoinTracking();
      this.hasCompletedInitialJoin = true;
      this.saveSessionCredentials(credentials);
    } else {
      if (this.syncBridge && !this.syncBridge.isDisposed) {
        for (const member of members) {
          if (member.peerId !== credentials.peerId) {
            this.syncBridge.updateRemotePeerGeneration(member.peerId, member.generation ?? 1);
          }
        }
      }
      this.clearManualRejoinTracking();
      this.hasCompletedInitialJoin = true;
      this.saveSessionCredentials(credentials);
    }

    // Cancel grace timers for peers confirmed active again by authoritative snapshot
    for (const member of members) {
      if (member.peerId !== credentials.peerId && member.presence !== 'DISCONNECTED') {
        this.clearRemoteGraceTimer(member.peerId);
      }
    }

    this.store.applyAuthoritativeSnapshot({
      localPeerId: credentials.peerId,
      localGeneration: nextLocalGeneration,
      members,
      graceWindowMs: this.graceWindowMs,
    });

    this.store.addLog(
      'session',
      `Joined snapshot received (${members.length} member(s), local gen=${nextLocalGeneration})`,
    );

    const activePm = this.peerManager;
    // Dial existing remote members with strict generation fencing
    for (const member of members) {
      if (isStaleContext() || this.peerManager !== activePm) {
        return;
      }
      if (member.peerId === credentials.peerId) continue;
      if (member.presence === 'DISCONNECTED') continue;
      await this.ensurePeerConnected(member.peerId, member.generation ?? 1, false);
    }
  }

  private handleSocketDisconnected(reason: string): void {
    if (this.joinWaitReject) {
      this.joinWaitReject(new Error(`Socket disconnected during join (${reason})`));
      this.joinWaitReject = null;
    }

    this.store.setLocalSignalingDisconnected(reason);
    const manualHint =
      reason === 'io server disconnect'
        ? 'Server closed socket explicitly (manual Rejoin required)'
        : 'Socket.IO will attempt automatic reconnection within 30s server grace';
    this.store.addLog('signaling', `Socket.IO disconnected: ${reason}`, manualHint);
  }

  private async handleRemotePeerJoined(event: SignalingPeerJoinedEvent): Promise<void> {
    const localPeerId = this.activeCredentials?.peerId;
    if (!localPeerId || event.peerId === localPeerId) return;

    const generation = event.generation ?? 1;
    const role = (event as { role?: string }).role ?? 'MEMBER';
    const currentKnown = this.knownGenerationByPeer.get(event.peerId);
    const liveStatus = this.peerManager?.getPeerStatus(event.peerId);
    const effectiveGen = Math.max(currentKnown ?? 0, liveStatus?.generation ?? 0);

    if (generation < effectiveGen) {
      this.store.addLog(
        'fencing',
        `Ignored stale peer-joined for ${event.peerId} (gen ${generation} < ${effectiveGen})`,
      );
      return;
    }

    this.clearRemoteGraceTimer(event.peerId);
    this.syncBridge?.updateRemotePeerGeneration(event.peerId, generation);
    this.store.upsertJoinedPeer({
      peerId: event.peerId,
      generation,
      role,
    });
    this.store.addLog(
      'signaling',
      `Peer ${event.peerId} joined/reclaimed room (gen=${generation})`,
    );

    await this.ensurePeerConnected(event.peerId, generation, false);
  }

  private handleRemotePeerDisconnected(event: SignalingPeerDisconnectedEvent): void {
    const localPeerId = this.activeCredentials?.peerId;
    if (!localPeerId || event.peerId === localPeerId) return;

    this.store.markPeerSignalDisconnectedGrace(event.peerId, this.graceWindowMs);
    this.store.addLog(
      'signaling',
      `Peer ${event.peerId} signaling disconnected (~${Math.round(this.graceWindowMs / 1000)}s server grace window)`,
    );

    this.clearRemoteGraceTimer(event.peerId);
    const timer = this.timers.setTimeout(() => {
      this.remoteGraceTimers.delete(event.peerId);
      if (this.disposed) return;

      this.store.markPeerGraceExpiredUnconfirmed(event.peerId);
      this.store.addLog(
        'session',
        `Peer ${event.peerId} entered GRACE_EXPIRED_UNCONFIRMED`,
        'Local 30s grace elapsed; bootstrap server expires timeouts silently without emitting session:peer-left',
      );
    }, this.graceWindowMs);
    this.remoteGraceTimers.set(event.peerId, timer);
  }

  private handleRemotePeerLeft(event: SignalingPeerLeftEvent): void {
    const localPeerId = this.activeCredentials?.peerId;
    if (!localPeerId || event.peerId === localPeerId) return;

    this.clearRemoteGraceTimer(event.peerId);
    this.knownGenerationByPeer.delete(event.peerId);
    this.pendingConnectTarget.delete(event.peerId);
    this.store.markPeerDeparted(event.peerId);
    this.store.addLog(
      'signaling',
      `Peer ${event.peerId} left room explicitly (confirmed session:peer-left)`,
    );
  }

  private async ensurePeerConnected(
    peerId: PeerId,
    incomingGeneration: ConnectionGeneration,
    allowRetrySameGenTerminal: boolean,
  ): Promise<void> {
    const pm = this.peerManager;
    const creds = this.activeCredentials;
    if (this.disposed || !pm || !creds || peerId === creds.peerId) {
      return;
    }

    const liveStatus = pm.getPeerStatus(peerId);
    const knownGen = this.knownGenerationByPeer.get(peerId) ?? 0;
    const liveGen = liveStatus?.generation ?? 0;
    const effectiveGen = Math.max(knownGen, liveGen);

    if (incomingGeneration < effectiveGen) {
      this.store.addLog(
        'fencing',
        `Blocked stale connect(${peerId}, gen=${incomingGeneration} < active=${effectiveGen})`,
      );
      return;
    }

    if (incomingGeneration === effectiveGen) {
      if (this.pendingConnectTarget.get(peerId) === incomingGeneration) {
        this.store.addLog(
          'fencing',
          `Suppressed duplicate in-flight dial to ${peerId} (gen=${incomingGeneration})`,
        );
        return;
      }

      const isHealthyOrDialing =
        liveStatus !== undefined &&
        liveStatus.generation === incomingGeneration &&
        liveStatus.state !== 'FAILED' &&
        liveStatus.state !== 'CLOSED';

      if (isHealthyOrDialing) {
        this.store.addLog(
          'fencing',
          `Preserved active gen=${incomingGeneration} transport for ${peerId} (state=${liveStatus.state}); skipped redundant connect()`,
        );
        return;
      }

      if (liveStatus !== undefined && !allowRetrySameGenTerminal) {
        return;
      }
    }

    this.knownGenerationByPeer.set(peerId, incomingGeneration);
    this.pendingConnectTarget.set(peerId, incomingGeneration);
    this.store.addLog('webrtc', `Dialing peer ${peerId} (gen=${incomingGeneration})`);

    try {
      await pm.connect({
        peerId,
        sessionId: creds.roomId,
        generation: incomingGeneration,
      });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.store.addLog('error', `WebRTC dial failed for ${peerId} (gen=${incomingGeneration}): ${msg}`);
    } finally {
      if (this.pendingConnectTarget.get(peerId) === incomingGeneration) {
        this.pendingConnectTarget.delete(peerId);
      }
    }
  }

  private attachPeerManagerListeners(pm: IPeerManager): void {
    const rttService = pm.getRttService();

    this.peerManagerUnsubs.push(
      pm.onPeerStatus((status) => {
        if (this.disposed || this.peerManager !== pm) return;

        // Synchronous high-water generation sync (catches incoming higher-gen signal:offer before peer-joined)
        if (status.state !== 'CLOSED') {
          const prevKnown = this.knownGenerationByPeer.get(status.peerId) ?? 0;
          if (status.generation > prevKnown) {
            this.knownGenerationByPeer.set(status.peerId, status.generation);
            const pendingTarget = this.pendingConnectTarget.get(status.peerId);
            if (pendingTarget !== undefined && pendingTarget < status.generation) {
              this.pendingConnectTarget.delete(status.peerId);
            }
            this.store.addLog(
              'fencing',
              `PeerManager accepted generation ${status.generation} for ${status.peerId} (${status.state})`,
            );
          }
        }

        const sctpLimit = pm.getSctpMaxMessageSize(status.peerId);
        this.store.updatePeerTransportStatus(status, sctpLimit);
        this.store.addLog(
          'webrtc',
          `Peer ${status.peerId} transport: ${status.state} | DC: ${status.dataChannelState ?? 'none'} (gen=${status.generation})`,
        );
      }),
      rttService.onSample((sample) => {
        if (this.disposed || this.peerManager !== pm) return;
        const estimate = rttService.getEstimate(sample.peerId);
        this.store.updatePeerRttSample(sample, estimate);
      }),
      pm.onMessage((inbound) => {
        if (this.disposed || this.peerManager !== pm) return;
        this.store.addLog(
          'signaling',
          `Inbound DataChannel message from ${inbound.fromPeerId}: ${inbound.message.messageType}`,
        );
      }),
    );

    // Seed any immediately created peers
    for (const status of pm.listPeers()) {
      this.store.updatePeerTransportStatus(status, pm.getSctpMaxMessageSize(status.peerId));
    }
  }

  private startRttPolling(pm: IPeerManager): void {
    this.stopRttPolling();
    const rttService = pm.getRttService();

    this.rttPollTimer = this.timers.setInterval(() => {
      if (this.disposed || this.peerManager !== pm) return;
      let changed = false;
      for (const peerStatus of pm.listPeers()) {
        const est = rttService.getEstimate(peerStatus.peerId);
        if (this.store.refreshPeerRttEstimate(peerStatus.peerId, est)) {
          changed = true;
        }
      }
      if (changed) {
        this.store.notifyPollRefresh();
      }
    }, this.rttPollIntervalMs);
  }

  private stopRttPolling(): void {
    if (this.rttPollTimer !== null) {
      this.timers.clearInterval(this.rttPollTimer);
      this.rttPollTimer = null;
    }
  }

  private joinRoomWithTimeout(
    signaling: ISignalingClient,
    roomId: SessionId,
    peerId: PeerId,
    membershipToken: string,
  ): Promise<JoinRoomAck> {
    return new Promise<JoinRoomAck>((resolve, reject) => {
      let settled = false;

      const finish = (fn: () => void) => {
        if (settled) return;
        settled = true;
        this.timers.clearTimeout(timerId);
        if (this.joinWaitReject) {
          this.joinWaitReject = null;
        }
        fn();
      };

      this.joinWaitReject = (err: Error) => {
        finish(() => reject(err));
      };

      const timerId = this.timers.setTimeout(() => {
        finish(() => reject(new Error(`session:join ack timed out after ${this.joinTimeoutMs}ms`)));
      }, this.joinTimeoutMs);

      signaling
        .joinRoom(roomId, peerId, membershipToken)
        .then((ack) => finish(() => resolve(ack)))
        .catch((err: unknown) =>
          finish(() => reject(err instanceof Error ? err : new Error(String(err)))),
        );
    });
  }

  private disposeActiveSyncBridge(reason: string): void {
    const epochToRevoke = this.activeSessionEpoch;
    this.activeSessionEpoch = null;
    if (epochToRevoke !== null) {
      this.peerMeshFacade.revokeSession(epochToRevoke);
    } else {
      this.peerMeshFacade.detachTransport();
    }

    const activeBridge = this.syncBridge;
    if (activeBridge) {
      this.syncBridge = null;
      activeBridge.dispose(reason);
      this.emitSyncBridgeChange(null);
    }
  }

  private emitSyncBridgeChange(bridge: SyncSessionBridge | null): void {
    for (const listener of [...this.syncBridgeListeners]) {
      listener(bridge);
    }
  }

  private async disposePeerManagerOnly(): Promise<void> {
    this.peerMeshFacade.detachTransport();
    this.stopRttPolling();
    this.pendingConnectTarget.clear();
    for (const unsub of this.peerManagerUnsubs) {
      unsub();
    }
    this.peerManagerUnsubs = [];

    const pm = this.peerManager;
    this.peerManager = null;
    if (pm) {
      await pm.dispose();
    }
  }

  private checkControlReadiness(): ControlReadinessResult {
    if (this.disposed) {
      return { ok: false, reason: 'SessionCoordinator is disposed' };
    }
    if (
      this.pendingManualRejoinAttemptToken !== null ||
      !this.peerMeshFacade.hasActiveTransport()
    ) {
      return {
        ok: false,
        reason:
          'Control commands are blocked while transport is detached or rejoining; wait until session becomes ACTIVE',
      };
    }
    return { ok: true };
  }

  private hasMatchingLiveBridge(credentials: SavedSessionCredentials): boolean {
    if (this.disposed || this.syncBridge === null || this.syncBridge.isDisposed) {
      return false;
    }
    if (
      this.syncBridge.sessionId !== credentials.roomId ||
      this.syncBridge.localPeerId !== credentials.peerId
    ) {
      return false;
    }
    const epoch = this.activeSessionEpoch;
    if (epoch === null || !this.peerMeshFacade.isSessionActive(epoch)) {
      return false;
    }
    const ctx = this.peerMeshFacade.getSessionContext();
    return (
      ctx !== null &&
      ctx.sessionEpoch === epoch &&
      ctx.sessionId === credentials.roomId &&
      ctx.localPeerId === credentials.peerId
    );
  }

  private canPreserveSyncBridgeForRejoin(credentials: SavedSessionCredentials): boolean {
    if (
      !credentials.roomId ||
      !credentials.peerId ||
      !credentials.membershipToken ||
      !Number.isFinite(credentials.expiresAt) ||
      credentials.expiresAt <= 0
    ) {
      return false;
    }
    const localState = this.store.getSnapshot().localSessionState;
    if (localState === 'LEFT' || localState === 'SESSION_EXPIRED') {
      return false;
    }
    if (
      this.activeCredentials !== null &&
      (this.activeCredentials.roomId !== credentials.roomId ||
        this.activeCredentials.peerId !== credentials.peerId)
    ) {
      return false;
    }
    return this.hasMatchingLiveBridge(credentials);
  }

  private clearManualRejoinConnectTimer(): void {
    if (this.pendingManualRejoinConnectTimer !== null) {
      this.timers.clearTimeout(this.pendingManualRejoinConnectTimer);
      this.pendingManualRejoinConnectTimer = null;
    }
  }

  private clearManualRejoinTracking(): void {
    this.clearManualRejoinConnectTimer();
    this.pendingManualRejoinAttemptToken = null;
  }

  private disposeSignalingOnly(): void {
    for (const unsub of this.signalingUnsubs) {
      unsub();
    }
    this.signalingUnsubs = [];

    const sig = this.signaling;
    this.signaling = null;
    if (sig) {
      sig.dispose();
    }
  }

  private resetSessionTrackingState(): void {
    this.knownGenerationByPeer.clear();
    this.pendingConnectTarget.clear();
    this.activeCredentials = null;
    this.activeLocalGeneration = 0;
    this.hasCompletedInitialJoin = false;
  }

  private async cleanupFailedJoinAttempt(
    params: {
      readonly reason: string;
      readonly logDetail?: string;
      readonly mode: 'session-expired' | 'transient-error' | 'invalid-credentials' | 'missing-history';
      readonly roomIdForIdle?: SessionId;
      readonly clearSavedCredentials: boolean;
    },
    transitionSeq: number,
  ): Promise<void> {
    this.connectionAttemptToken += 1;
    this.clearManualRejoinTracking();

    if (this.joinWaitReject) {
      this.joinWaitReject(new Error(params.reason));
      this.joinWaitReject = null;
    }

    for (const peerId of [...this.remoteGraceTimers.keys()]) {
      this.clearRemoteGraceTimer(peerId);
    }

    this.disposeActiveSyncBridge(params.mode);
    this.disposeSignalingOnly();
    this.resetSessionTrackingState();

    if (params.clearSavedCredentials) {
      this.clearSavedSession();
    }

    await this.disposePeerManagerOnly();

    if (this.disposed || this.sessionTransitionSeq !== transitionSeq) {
      return;
    }

    if (params.mode === 'session-expired') {
      this.store.setSessionExpired(params.reason);
    } else {
      if (
        params.roomIdForIdle !== undefined &&
        this.store.getSnapshot().localSessionState !== 'REGISTERING'
      ) {
        this.store.beginRegistration(params.roomIdForIdle);
      }
      this.store.setError(params.reason);
    }
    this.store.addLog('error', params.reason, params.logDetail);
  }

  private async teardownSessionState(options: TeardownOptions = {}): Promise<void> {
    const preserveSyncBridge = options.preserveSyncBridge === true;
    this.connectionAttemptToken += 1;
    this.clearManualRejoinTracking();

    if (this.joinWaitReject) {
      this.joinWaitReject(new Error('Session torn down'));
      this.joinWaitReject = null;
    }

    for (const peerId of [...this.remoteGraceTimers.keys()]) {
      this.clearRemoteGraceTimer(peerId);
    }

    if (preserveSyncBridge) {
      this.peerMeshFacade.detachTransport();
    } else {
      this.disposeActiveSyncBridge('session-teardown');
    }

    this.disposeSignalingOnly();
    this.resetSessionTrackingState();

    await this.disposePeerManagerOnly();
  }

  private clearRemoteGraceTimer(peerId: PeerId): void {
    const timer = this.remoteGraceTimers.get(peerId);
    if (timer !== undefined) {
      this.timers.clearTimeout(timer);
      this.remoteGraceTimers.delete(peerId);
    }
  }

  private saveSessionCredentials(credentials: SavedSessionCredentials): void {
    if (!this.storage) return;
    try {
      this.storage.setItem(SESSION_STORAGE_KEY, JSON.stringify(credentials));
    } catch {
      // Ignore storage quota or disabled sessionStorage
    }
  }

  private assertNotDisposed(): void {
    if (this.disposed) {
      throw new Error('SessionCoordinator is disposed');
    }
  }
}

function normalizeBaseUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim();
  if (!trimmed) return '';
  return trimmed.endsWith('/') ? trimmed.slice(0, -1) : trimmed;
}

function describeServer(baseUrl: string): string {
  return baseUrl || 'same-origin Vite proxy';
}

function parseHttpRoomResponse(raw: unknown): HttpRoomResponse {
  if (!raw || typeof raw !== 'object') {
    throw new Error('Invalid bootstrap server response payload');
  }
  const obj = raw as Record<string, unknown>;
  const roomId = obj['roomId'];
  const peerId = obj['peerId'];
  const membershipToken = obj['membershipToken'];
  const expiresAt = obj['expiresAt'];
  const maxPeers = obj['maxPeers'];

  if (
    typeof roomId !== 'string' ||
    typeof peerId !== 'string' ||
    typeof membershipToken !== 'string' ||
    typeof expiresAt !== 'number' ||
    typeof maxPeers !== 'number'
  ) {
    throw new Error('Malformed room credentials returned by bootstrap server');
  }

  return { roomId, peerId, membershipToken, expiresAt, maxPeers };
}

async function safeReadErrorMessage(res: Response): Promise<string> {
  try {
    const data = (await res.json()) as { error?: { message?: string }; message?: string };
    return data.error?.message ?? data.message ?? res.statusText;
  } catch {
    return res.statusText || 'Request failed';
  }
}

function extractSnapshotMembers(ack: JoinRoomAck): SnapshotMemberRecord[] {
  const rawAck = ack as {
    snapshot?: { peers?: unknown };
    data?: Record<string, unknown>;
  };
  const candidatePeers = rawAck.snapshot?.peers ?? rawAck.data?.['peers'];
  if (!Array.isArray(candidatePeers)) {
    return [];
  }

  const members: SnapshotMemberRecord[] = [];
  for (const item of candidatePeers) {
    if (!item || typeof item !== 'object') continue;
    const obj = item as Record<string, unknown>;
    const peerId = obj['peerId'];
    if (typeof peerId !== 'string' || !peerId) continue;

    members.push({
      peerId,
      role: typeof obj['role'] === 'string' ? obj['role'] : undefined,
      presence: typeof obj['presence'] === 'string' ? obj['presence'] : undefined,
      generation: typeof obj['generation'] === 'number' ? obj['generation'] : undefined,
    });
  }
  return members;
}
