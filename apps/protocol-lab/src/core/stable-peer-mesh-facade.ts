import type {
  ConnectionGeneration,
  PeerId,
  ProtocolMessage,
  SessionId,
} from '@syncplay/protocol';
import type {
  InboundMessage,
  PeerDescriptor,
  PeerMesh,
  PeerStatus,
  SendResult,
  Unsubscribe,
} from '@syncplay/peer-mesh';

export interface AttachablePeerTransport {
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
  getPeerGeneration?(peerId: PeerId): ConnectionGeneration | undefined;
  getSctpMaxMessageSize?(peerId: PeerId): number | undefined;
  onMessage(handler: (message: InboundMessage) => void): Unsubscribe;
  onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe;
}

export interface FacadeSessionContext {
  readonly sessionEpoch: number;
  readonly sessionId: SessionId;
  readonly localPeerId: PeerId;
  readonly localGeneration: ConnectionGeneration;
}

export interface TransportSendObservation {
  readonly targetPeerId: PeerId;
  readonly messageType: string;
  readonly messageId: string;
  readonly logicalEventId?: string;
  readonly connectionGeneration?: number;
  readonly result: SendResult;
}

export interface InboundDispatchObserver {
  beforeDispatch?(inbound: InboundMessage): void;
  afterDispatch?(inbound: InboundMessage): void;
}

export interface ScopedTransportObserver extends InboundDispatchObserver {
  onOutboundSend?(observation: TransportSendObservation): void;
}

/**
 * Session-pinned PeerMesh handle backed by StablePeerMeshFacade.
 * Survives underlying PeerManager replacements within the same active session
 * epoch, and permanently rejects sends/deliveries once its session is revoked.
 */
export class SessionScopedPeerMesh implements PeerMesh {
  private readonly messageHandlers = new Set<(message: InboundMessage) => void>();
  private readonly statusHandlers = new Set<(status: PeerStatus) => void>();
  private readonly observers = new Set<ScopedTransportObserver>();
  private revoked = false;

  constructor(
    private readonly facade: StablePeerMeshFacade,
    public readonly sessionEpoch: number,
    public readonly sessionId: SessionId,
  ) {}

  public get isRevoked(): boolean {
    return this.revoked || this.facade.isDisposed || !this.facade.isSessionActive(this.sessionEpoch);
  }

  public addObserver(observer: ScopedTransportObserver): Unsubscribe {
    if (this.revoked) return () => {};
    this.observers.add(observer);
    return () => {
      this.observers.delete(observer);
    };
  }

  public connect(peer: PeerDescriptor): Promise<void> {
    if (this.isRevoked) {
      return Promise.reject(new Error('Session transport revoked'));
    }
    if (peer.sessionId !== this.sessionId) {
      return Promise.reject(
        new Error(`Session mismatch in connect(): ${peer.sessionId} !== ${this.sessionId}`),
      );
    }
    return this.facade.connectForSession(this.sessionEpoch, peer);
  }

  public disconnect(peerId: PeerId, reason?: string): void {
    if (this.isRevoked) return;
    this.facade.disconnectForSession(this.sessionEpoch, peerId, reason);
  }

  public send(peerId: PeerId, message: ProtocolMessage): SendResult {
    let result: SendResult;
    if (this.revoked || this.facade.isDisposed) {
      result = {
        ok: false,
        error: this.facade.isDisposed ? 'Transport facade disposed' : 'Session transport revoked',
      };
    } else if (!this.facade.isSessionActive(this.sessionEpoch)) {
      result = { ok: false, error: 'Session transport revoked' };
    } else if (message.sessionId !== this.sessionId) {
      result = {
        ok: false,
        error: `Outbound sessionId mismatch: ${message.sessionId} !== ${this.sessionId}`,
      };
    } else {
      result = this.facade.sendForSession(this.sessionEpoch, peerId, message);
    }

    for (const observer of this.observers) {
      observer.onOutboundSend?.({
        targetPeerId: peerId,
        messageType: message.messageType,
        messageId: message.messageId,
        logicalEventId: message.logicalEventId,
        connectionGeneration: message.connectionGeneration,
        result,
      });
    }
    return result;
  }

  public sendSerialized(
    peerId: PeerId,
    serializedJson: string,
    expectedGeneration?: ConnectionGeneration,
  ): SendResult {
    if (this.isRevoked) {
      return {
        ok: false,
        error: this.facade.isDisposed ? 'Transport facade disposed' : 'Session transport revoked',
      };
    }
    return this.facade.sendSerializedForSession(
      this.sessionEpoch,
      peerId,
      serializedJson,
      expectedGeneration,
    );
  }

  public getPeerStatus(peerId: PeerId): PeerStatus | undefined {
    if (this.isRevoked) return undefined;
    return this.facade.getPeerStatusForSession(this.sessionEpoch, peerId);
  }

  public listPeers(): PeerStatus[] {
    if (this.isRevoked) return [];
    return this.facade.listPeersForSession(this.sessionEpoch);
  }

  public getPeerGeneration(peerId: PeerId): ConnectionGeneration | undefined {
    if (this.isRevoked) return undefined;
    return this.facade.getPeerGenerationForSession(this.sessionEpoch, peerId);
  }

  public getSctpMaxMessageSize(peerId: PeerId): number | undefined {
    if (this.isRevoked) return undefined;
    return this.facade.getSctpMaxMessageSizeForSession(this.sessionEpoch, peerId);
  }

  public onMessage(handler: (message: InboundMessage) => void): Unsubscribe {
    if (this.revoked) return () => {};
    this.messageHandlers.add(handler);
    return () => {
      this.messageHandlers.delete(handler);
    };
  }

  public onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe {
    if (this.revoked) return () => {};
    this.statusHandlers.add(handler);
    return () => {
      this.statusHandlers.delete(handler);
    };
  }

  public async dispose(): Promise<void> {
    this.revoke();
  }

  /** @internal Called exclusively by StablePeerMeshFacade. */
  public revoke(): void {
    if (this.revoked) return;
    this.revoked = true;
    this.messageHandlers.clear();
    this.statusHandlers.clear();
    this.observers.clear();
  }

  /** @internal Called exclusively by StablePeerMeshFacade. */
  public dispatchMessage(inbound: InboundMessage): void {
    if (this.isRevoked) return;

    for (const observer of this.observers) {
      observer.beforeDispatch?.(inbound);
    }

    for (const handler of [...this.messageHandlers]) {
      if (this.isRevoked) return;
      handler(inbound);
    }

    for (const observer of this.observers) {
      if (this.isRevoked) return;
      observer.afterDispatch?.(inbound);
    }
  }

  /** @internal Called exclusively by StablePeerMeshFacade. */
  public dispatchPeerStatus(status: PeerStatus): void {
    if (this.isRevoked) return;
    for (const handler of [...this.statusHandlers]) {
      if (this.isRevoked) return;
      handler(status);
    }
  }
}

/**
 * Long-lived PeerMesh facade delegating to the currently active PeerManager
 * without exposing raw transport instances or leaking listeners across
 * generation replacements and session boundaries.
 */
export class StablePeerMeshFacade implements PeerMesh {
  private activeTransport: AttachablePeerTransport | null = null;
  private activeContext: FacadeSessionContext | null = null;
  private transportUnsubs: Unsubscribe[] = [];

  private readonly messageHandlers = new Set<(message: InboundMessage) => void>();
  private readonly statusHandlers = new Set<(status: PeerStatus) => void>();
  private readonly scopedMeshes = new Map<number, SessionScopedPeerMesh>();
  private readonly revokedSessionEpochs = new Set<number>();
  private disposed = false;

  public get isDisposed(): boolean {
    return this.disposed;
  }

  public hasActiveTransport(): boolean {
    return !this.disposed && this.activeTransport !== null;
  }

  public getSessionContext(): FacadeSessionContext | null {
    return this.activeContext ? { ...this.activeContext } : null;
  }

  public getActiveLocalGeneration(): ConnectionGeneration | null {
    return this.activeContext?.localGeneration ?? null;
  }

  public isSessionActive(sessionEpoch: number): boolean {
    return (
      !this.disposed &&
      !this.revokedSessionEpochs.has(sessionEpoch) &&
      this.activeContext?.sessionEpoch === sessionEpoch
    );
  }

  public attachTransport(
    transport: AttachablePeerTransport,
    context: FacadeSessionContext,
  ): void {
    if (this.disposed) {
      throw new Error('StablePeerMeshFacade is disposed');
    }
    if (this.revokedSessionEpochs.has(context.sessionEpoch)) {
      throw new Error(`Session epoch ${context.sessionEpoch} has already been revoked`);
    }

    // Detach any prior PeerManager synchronously before wiring the new instance
    this.detachTransport();

    this.activeTransport = transport;
    this.activeContext = { ...context };

    const guardedMessageHandler = (inbound: InboundMessage) => {
      if (
        this.disposed ||
        this.activeTransport !== transport ||
        this.activeContext?.sessionEpoch !== context.sessionEpoch
      ) {
        return;
      }

      for (const handler of [...this.messageHandlers]) {
        if (this.disposed || this.activeTransport !== transport) return;
        handler(inbound);
      }

      const scoped = this.scopedMeshes.get(context.sessionEpoch);
      if (scoped && this.activeTransport === transport) {
        scoped.dispatchMessage(inbound);
      }
    };

    const guardedStatusHandler = (status: PeerStatus) => {
      if (
        this.disposed ||
        this.activeTransport !== transport ||
        this.activeContext?.sessionEpoch !== context.sessionEpoch
      ) {
        return;
      }

      for (const handler of [...this.statusHandlers]) {
        if (this.disposed || this.activeTransport !== transport) return;
        handler(status);
      }

      const scoped = this.scopedMeshes.get(context.sessionEpoch);
      if (scoped && this.activeTransport === transport) {
        scoped.dispatchPeerStatus(status);
      }
    };

    this.transportUnsubs.push(
      transport.onMessage(guardedMessageHandler),
      transport.onPeerStatus(guardedStatusHandler),
    );
  }

  public detachTransport(): void {
    for (const unsub of this.transportUnsubs) {
      unsub();
    }
    this.transportUnsubs = [];
    this.activeTransport = null;
  }

  public createSessionScopedMesh(
    sessionEpoch: number,
    sessionId: SessionId,
  ): SessionScopedPeerMesh {
    if (this.disposed) {
      throw new Error('StablePeerMeshFacade is disposed');
    }
    if (this.revokedSessionEpochs.has(sessionEpoch)) {
      throw new Error(`Cannot create scoped mesh for revoked session epoch ${sessionEpoch}`);
    }
    const existing = this.scopedMeshes.get(sessionEpoch);
    if (existing) {
      return existing;
    }
    const scoped = new SessionScopedPeerMesh(this, sessionEpoch, sessionId);
    this.scopedMeshes.set(sessionEpoch, scoped);
    return scoped;
  }

  public revokeSession(sessionEpoch: number): void {
    this.revokedSessionEpochs.add(sessionEpoch);
    if (this.revokedSessionEpochs.size > 256) {
      const oldest = this.revokedSessionEpochs.values().next().value;
      if (oldest !== undefined) {
        this.revokedSessionEpochs.delete(oldest);
      }
    }

    const scoped = this.scopedMeshes.get(sessionEpoch);
    if (scoped) {
      scoped.revoke();
      this.scopedMeshes.delete(sessionEpoch);
    }

    if (this.activeContext?.sessionEpoch === sessionEpoch) {
      this.detachTransport();
      this.activeContext = null;
    }
  }

  // ── PeerMesh Interface ────────────────────────────────────────

  public connect(peer: PeerDescriptor): Promise<void> {
    if (this.disposed) {
      return Promise.reject(new Error('Transport facade disposed'));
    }
    const transport = this.activeTransport;
    if (!transport) {
      return Promise.reject(new Error('No active PeerManager transport'));
    }
    return transport.connect(peer);
  }

  public disconnect(peerId: PeerId, reason?: string): void {
    if (this.disposed || !this.activeTransport) return;
    this.activeTransport.disconnect?.(peerId, reason);
  }

  public send(peerId: PeerId, message: ProtocolMessage): SendResult {
    if (this.disposed) {
      return { ok: false, error: 'Transport facade disposed' };
    }
    const transport = this.activeTransport;
    if (!transport) {
      return { ok: false, error: 'No active PeerManager transport' };
    }
    if (this.activeContext && message.sessionId !== this.activeContext.sessionId) {
      return {
        ok: false,
        error: `Outbound sessionId mismatch: ${message.sessionId} !== ${this.activeContext.sessionId}`,
      };
    }
    if (typeof transport.send !== 'function') {
      return { ok: false, error: 'Active transport does not support send()' };
    }
    return transport.send(peerId, message);
  }

  public sendSerialized(
    peerId: PeerId,
    serializedJson: string,
    expectedGeneration?: ConnectionGeneration,
  ): SendResult {
    if (this.disposed) {
      return { ok: false, error: 'Transport facade disposed' };
    }
    const transport = this.activeTransport;
    if (!transport) {
      return { ok: false, error: 'No active PeerManager transport' };
    }
    if (typeof transport.sendSerialized !== 'function') {
      return { ok: false, error: 'Active transport does not support sendSerialized()' };
    }
    return transport.sendSerialized(peerId, serializedJson, expectedGeneration);
  }

  public getPeerStatus(peerId: PeerId): PeerStatus | undefined {
    if (this.disposed || !this.activeTransport) return undefined;
    return this.activeTransport.getPeerStatus(peerId);
  }

  public listPeers(): PeerStatus[] {
    if (this.disposed || !this.activeTransport) return [];
    return this.activeTransport.listPeers();
  }

  public getPeerGeneration(peerId: PeerId): ConnectionGeneration | undefined {
    if (this.disposed || !this.activeTransport) return undefined;
    return (
      this.activeTransport.getPeerGeneration?.(peerId) ??
      this.activeTransport.getPeerStatus(peerId)?.generation
    );
  }

  public getSctpMaxMessageSize(peerId: PeerId): number | undefined {
    if (this.disposed || !this.activeTransport) return undefined;
    return this.activeTransport.getSctpMaxMessageSize?.(peerId);
  }

  public onMessage(handler: (message: InboundMessage) => void): Unsubscribe {
    if (this.disposed) return () => {};
    this.messageHandlers.add(handler);
    return () => {
      this.messageHandlers.delete(handler);
    };
  }

  public onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe {
    if (this.disposed) return () => {};
    this.statusHandlers.add(handler);
    return () => {
      this.statusHandlers.delete(handler);
    };
  }

  public async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    this.detachTransport();
    this.activeContext = null;
    for (const [epoch, scoped] of this.scopedMeshes.entries()) {
      this.revokedSessionEpochs.add(epoch);
      scoped.revoke();
    }
    this.scopedMeshes.clear();
    this.messageHandlers.clear();
    this.statusHandlers.clear();
  }

  // ── Session-Pinned Internal Delegation ────────────────────────

  /** @internal */
  public connectForSession(sessionEpoch: number, peer: PeerDescriptor): Promise<void> {
    if (!this.isSessionActive(sessionEpoch)) {
      return Promise.reject(new Error('Session transport revoked'));
    }
    return this.connect(peer);
  }

  /** @internal */
  public disconnectForSession(sessionEpoch: number, peerId: PeerId, reason?: string): void {
    if (!this.isSessionActive(sessionEpoch)) return;
    this.disconnect(peerId, reason);
  }

  /** @internal */
  public sendForSession(
    sessionEpoch: number,
    peerId: PeerId,
    message: ProtocolMessage,
  ): SendResult {
    if (!this.isSessionActive(sessionEpoch)) {
      return { ok: false, error: 'Session transport revoked' };
    }
    return this.send(peerId, message);
  }

  /** @internal */
  public sendSerializedForSession(
    sessionEpoch: number,
    peerId: PeerId,
    serializedJson: string,
    expectedGeneration?: ConnectionGeneration,
  ): SendResult {
    if (!this.isSessionActive(sessionEpoch)) {
      return { ok: false, error: 'Session transport revoked' };
    }
    return this.sendSerialized(peerId, serializedJson, expectedGeneration);
  }

  /** @internal */
  public getPeerStatusForSession(
    sessionEpoch: number,
    peerId: PeerId,
  ): PeerStatus | undefined {
    if (!this.isSessionActive(sessionEpoch)) return undefined;
    return this.getPeerStatus(peerId);
  }

  /** @internal */
  public listPeersForSession(sessionEpoch: number): PeerStatus[] {
    if (!this.isSessionActive(sessionEpoch)) return [];
    return this.listPeers();
  }

  /** @internal */
  public getPeerGenerationForSession(
    sessionEpoch: number,
    peerId: PeerId,
  ): ConnectionGeneration | undefined {
    if (!this.isSessionActive(sessionEpoch)) return undefined;
    return this.getPeerGeneration(peerId);
  }

  /** @internal */
  public getSctpMaxMessageSizeForSession(
    sessionEpoch: number,
    peerId: PeerId,
  ): number | undefined {
    if (!this.isSessionActive(sessionEpoch)) return undefined;
    return this.getSctpMaxMessageSize(peerId);
  }
}
