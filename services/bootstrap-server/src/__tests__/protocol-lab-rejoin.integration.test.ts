/**
 * Test-only integration fixture exercising real Bootstrap Server HTTP + Socket.IO +
 * RoomService.bindSocket() against real SessionCoordinator, SignalingClient,
 * SyncSessionBridge, and LeaderlessSyncEngine (Protocol Lab Stage 2B.1 hotfix).
 *
 * Strictly test-only: introduces zero modifications to Bootstrap production code.
 */
import { createServer, type Server as HttpServer } from 'node:http';
import { Server as SocketIOServer } from 'socket.io';
import { afterEach, describe, expect, it } from 'vitest';
import type {
  ConnectionGeneration,
  PeerId,
  ProtocolMessage,
  SessionId,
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
import type { Express } from 'express';

import { InMemoryRoomStore } from '../infrastructure/in-memory-room-store.js';
import { RoomError, RoomService } from '../services/room.service.js';
import { createApp } from '../app.js';
import { registerSignalingGateway } from '../gateway/signaling.gateway.js';
import type { ServerConfig } from '../config/env.js';

import {
  SessionCoordinator,
  type IPeerManager,
} from '../../../../apps/protocol-lab/src/core/session-coordinator.js';
import { TelemetryStore } from '../../../../apps/protocol-lab/src/core/telemetry-store.js';

class MemoryStorage implements Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> {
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

/**
 * Paired DataChannel relay implementing IPeerManager for Node tests (where browser
 * RTCPeerConnection does not exist) while SessionCoordinator + SignalingClient use
 * real Socket.IO WebSockets and real HTTP Bootstrap calls.
 */
class PairedDataChannelPeerManager implements IPeerManager {
  readonly peers = new Map<PeerId, PeerStatus>();
  disposed = false;

  private readonly messageHandlers = new Set<(m: InboundMessage) => void>();
  private readonly statusHandlers = new Set<(s: PeerStatus) => void>();
  private readonly sampleHandlers = new Set<(s: RttSample) => void>();

  constructor(
    readonly localPeerId: PeerId,
    readonly sessionId: SessionId,
    readonly localGeneration: ConnectionGeneration,
    private readonly registry: Map<PeerId, PairedDataChannelPeerManager>,
  ) {
    this.registry.set(localPeerId, this);
  }

  bindToRoom(_roomId: SessionId): void {}

  async connect(peer: PeerDescriptor): Promise<void> {
    if (this.disposed) return;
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
    const remote = this.registry.get(peerId);
    if (!remote || remote.disposed) {
      return { ok: false, error: 'Remote peer unavailable' };
    }
    const clone = JSON.parse(JSON.stringify(message)) as ProtocolMessage;
    for (const h of [...remote.messageHandlers]) {
      h({ fromPeerId: this.localPeerId, message: clone });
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

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    if (this.registry.get(this.localPeerId) === this) {
      this.registry.delete(this.localPeerId);
    }
    this.peers.clear();
    this.messageHandlers.clear();
    this.statusHandlers.clear();
    this.sampleHandlers.clear();
  }
}

interface BootstrapHarness {
  readonly store: InMemoryRoomStore;
  readonly service: RoomService;
  readonly app: Express;
  readonly httpServer: HttpServer;
  readonly io: SocketIOServer;
  readonly url: string;
}

async function startBootstrapHarness(
  overrides: Partial<ServerConfig> = {},
): Promise<BootstrapHarness> {
  const config: ServerConfig = {
    PORT: 0,
    HOST: '127.0.0.1',
    DEFAULT_MAX_PEERS: 4,
    ABSOLUTE_MAX_PEERS: 10,
    ROOM_TTL_MS: 3_600_000,
    EMPTY_ROOM_GRACE_MS: 60_000,
    DISCONNECTED_GRACE_MS: 30_000,
    MAX_SIGNALING_BYTES: 65_536,
    ALLOWED_ORIGINS: '*',
    NODE_ENV: 'test',
    ...overrides,
  };
  const store = new InMemoryRoomStore();
  const service = new RoomService(store, config);
  const app = createApp(service, { allowedOrigins: '*' });
  const httpServer = createServer(app);
  const io = new SocketIOServer(httpServer, {
    cors: { origin: '*' },
    maxHttpBufferSize: config.MAX_SIGNALING_BYTES,
  });
  registerSignalingGateway(io, service);

  await new Promise<void>((resolve) => {
    httpServer.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = httpServer.address();
  const port = typeof addr === 'object' && addr ? addr.port : 0;

  return {
    store,
    service,
    app,
    httpServer,
    io,
    url: `http://127.0.0.1:${port}`,
  };
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 5000,
  label = 'condition',
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
    }
    await new Promise((r) => setTimeout(r, 15));
  }
}

describe('Real Bootstrap + SessionCoordinator Rejoin Integration (Stage 2B.1)', () => {
  const harnesses: BootstrapHarness[] = [];
  const coordinators: SessionCoordinator[] = [];

  afterEach(async () => {
    for (const c of coordinators) {
      await c.dispose();
    }
    coordinators.length = 0;

    for (const h of harnesses) {
      h.service.dispose();
      h.io.close();
      await new Promise<void>((resolve) => h.httpServer.close(() => resolve()));
    }
    harnesses.length = 0;
  });

  it('produces real bindSocket generations 1 -> 2 -> 3, fences old sockets, and preserves SyncSessionBridge & state convergence', async () => {
    const server = await startBootstrapHarness();
    harnesses.push(server);

    const meshRegistry = new Map<PeerId, PairedDataChannelPeerManager>();
    const storeA = new TelemetryStore();
    const storeB = new TelemetryStore();
    const storageB = new MemoryStorage();

    const coordA = new SessionCoordinator({
      store: storeA,
      storage: null,
      createPeerManager: (localPeerId, sessionId, gen) =>
        new PairedDataChannelPeerManager(localPeerId, sessionId, gen, meshRegistry),
    });
    const coordB = new SessionCoordinator({
      store: storeB,
      storage: storageB,
      createPeerManager: (localPeerId, sessionId, gen) =>
        new PairedDataChannelPeerManager(localPeerId, sessionId, gen, meshRegistry),
    });
    coordinators.push(coordA, coordB);

    await coordA.createRoom(server.url, 'lan-host');
    await waitUntil(() => storeA.getSnapshot().localSessionState === 'ACTIVE', 5000, 'coordA ACTIVE');

    const roomId = storeA.getSnapshot().roomId!;
    const peerAId = storeA.getSnapshot().localPeerId!;

    await coordB.joinRoom(server.url, roomId, 'lan-host');
    await waitUntil(
      () =>
        storeB.getSnapshot().localSessionState === 'ACTIVE' &&
        storeA.getSnapshot().peers.some((p) => p.membershipState === 'ACTIVE'),
      5000,
      'coordB joined and ACTIVE on both',
    );

    const peerBId = storeB.getSnapshot().localPeerId!;
    const bridgeA = coordA.getSyncBridge()!;
    const bridgeB = coordB.getSyncBridge()!;
    const initialBridgeBId = bridgeB.bridgeId;
    expect(bridgeB.getLocalGeneration()).toBe(1);

    // Sync initial state before rejoin
    await bridgeA.getControls().seek(15_000);
    await bridgeB.getControls().play(15_000);
    await waitUntil(() => bridgeA.getPlaybackState().status === 'playing', 3000, 'initial play synced');

    const socketGen1 = server.store.getPeer(roomId, peerBId)!.socketId!;
    expect(socketGen1).toBeTruthy();

    // First manual rejoin using exact same (roomId, peerId, membershipToken) -> gen 1 -> 2
    const credsGen1 = coordB.getSavedSession()!;
    expect(credsGen1.peerId).toBe(peerBId);
    await coordB.rejoinWithCredentials(credsGen1);

    await waitUntil(
      () =>
        storeB.getSnapshot().localSessionState === 'ACTIVE' &&
        storeB.getSnapshot().localGeneration === 2 &&
        storeA.getSnapshot().peers.find((p) => p.peerId === peerBId)?.generation === 2,
      5000,
      'gen 2 active on server and both clients',
    );

    const socketGen2 = server.store.getPeer(roomId, peerBId)!.socketId!;
    expect(socketGen2).not.toBe(socketGen1);
    expect(server.store.findBySocketId(socketGen2)).toEqual({ roomId, peerId: peerBId });
    await waitUntil(
      () => server.io.sockets.sockets.get(socketGen1) === undefined,
      3000,
      'old gen-1 socket disconnected from Bootstrap server',
    );
    expect(() => server.service.authorizeSignaling(socketGen1, peerAId, 1)).toThrow(RoomError);
    expect(server.service.authorizeSignaling(socketGen2, peerAId, 2).senderGeneration).toBe(2);
    expect(coordB.getSyncBridge()?.bridgeId).toBe(initialBridgeBId);
    expect(bridgeB.getLocalGeneration()).toBe(2);
    expect(bridgeB.getPlaybackState().anchorPositionMs).toBe(15_000);

    await bridgeB.getControls().setPlaybackRate(1.5);
    await waitUntil(() => bridgeA.getPlaybackState().playbackRate === 1.5, 3000, 'rate 1.5 synced at gen 2');

    // Second manual rejoin -> gen 2 -> 3
    await coordB.rejoinWithCredentials(coordB.getSavedSession()!);
    await waitUntil(
      () =>
        storeB.getSnapshot().localSessionState === 'ACTIVE' &&
        storeB.getSnapshot().localGeneration === 3 &&
        storeA.getSnapshot().peers.find((p) => p.peerId === peerBId)?.generation === 3,
      5000,
      'gen 3 active on server and both clients',
    );

    const socketGen3 = server.store.getPeer(roomId, peerBId)!.socketId!;
    expect(socketGen3).not.toBe(socketGen2);
    expect(server.store.findBySocketId(socketGen3)).toEqual({ roomId, peerId: peerBId });
    await waitUntil(
      () => server.io.sockets.sockets.get(socketGen2) === undefined,
      3000,
      'old gen-2 socket disconnected from Bootstrap server',
    );
    expect(() => server.service.authorizeSignaling(socketGen2, peerAId, 2)).toThrow(RoomError);
    expect(server.service.authorizeSignaling(socketGen3, peerAId, 3).senderGeneration).toBe(3);
    expect(coordB.getSyncBridge()?.bridgeId).toBe(initialBridgeBId);
    expect(bridgeB.getLocalGeneration()).toBe(3);

    await bridgeA.getControls().seek(28_000);
    await waitUntil(() => bridgeB.getPlaybackState().anchorPositionMs === 28_000, 3000, 'seek 28s synced at gen 3');
    expect(bridgeA.getDiagnosticSnapshot().replicationFrontier).toEqual(
      bridgeB.getDiagnosticSnapshot().replicationFrontier,
    );
  });

  it('expires membership after DISCONNECTED_GRACE_MS, triggers real PEER_NOT_FOUND cleanup, and requires new peerId via joinRoom', async () => {
    const server = await startBootstrapHarness({ DISCONNECTED_GRACE_MS: 120 });
    harnesses.push(server);

    const meshRegistry = new Map<PeerId, PairedDataChannelPeerManager>();
    const storeA = new TelemetryStore();
    const storeB = new TelemetryStore();
    const storageB = new MemoryStorage();

    const coordA = new SessionCoordinator({
      store: storeA,
      storage: null,
      createPeerManager: (localPeerId, sessionId, gen) =>
        new PairedDataChannelPeerManager(localPeerId, sessionId, gen, meshRegistry),
    });
    const coordB = new SessionCoordinator({
      store: storeB,
      storage: storageB,
      createPeerManager: (localPeerId, sessionId, gen) =>
        new PairedDataChannelPeerManager(localPeerId, sessionId, gen, meshRegistry),
    });
    coordinators.push(coordA, coordB);

    await coordA.createRoom(server.url, 'lan-host');
    await waitUntil(() => storeA.getSnapshot().localSessionState === 'ACTIVE', 5000, 'coordA ACTIVE');
    const roomId = storeA.getSnapshot().roomId!;

    await coordB.joinRoom(server.url, roomId, 'lan-host');
    await waitUntil(() => storeB.getSnapshot().localSessionState === 'ACTIVE', 5000, 'coordB ACTIVE');

    const oldPeerId = storeB.getSnapshot().localPeerId!;
    const savedCredsB = coordB.getSavedSession()!;
    const bridgeB = coordB.getSyncBridge()!;

    // Trigger grace expiration on Bootstrap server while coordB's bridge is still preserved in memory:
    // disconnect Peer B's server socket directly so Bootstrap starts its 120ms DISCONNECTED_GRACE_MS timer.
    const socketBId = server.store.getPeer(roomId, oldPeerId)!.socketId!;
    server.io.sockets.sockets.get(socketBId)?.disconnect(true);

    // Wait past DISCONNECTED_GRACE_MS so RoomService silently removes oldPeerId
    await waitUntil(
      () => server.store.getPeer(roomId, oldPeerId) === undefined,
      3000,
      'Bootstrap grace timer expiration',
    );

    // Manual rejoin using savedCredsB hits real server PEER_NOT_FOUND -> terminal SESSION_EXPIRED cleanup
    await coordB.rejoinWithCredentials(savedCredsB);
    await waitUntil(
      () => storeB.getSnapshot().localSessionState === 'SESSION_EXPIRED',
      5000,
      'coordB SESSION_EXPIRED from real PEER_NOT_FOUND',
    );

    expect(bridgeB.isDisposed).toBe(true);
    expect(coordB.getSyncBridge()).toBeNull();
    expect(coordB.getSavedSession()).toBeNull();
    expect(storeB.getSnapshot().statusError).toContain('PEER_NOT_FOUND');

    // Retrying with old savedCredsB fails closed cleanly
    await coordB.rejoinWithCredentials(savedCredsB);
    expect(coordB.getSyncBridge()).toBeNull();

    // Fresh Join Room mints a brand-new peerId with a clean engine
    await coordB.joinRoom(server.url, roomId, 'lan-host');
    await waitUntil(() => storeB.getSnapshot().localSessionState === 'ACTIVE', 5000, 'coordB fresh join');
    const newPeerId = storeB.getSnapshot().localPeerId!;
    expect(newPeerId).not.toBe(oldPeerId);
    expect(coordB.getSyncBridge()!.localPeerId).toBe(newPeerId);
    expect(coordB.getSyncBridge()!.getDiagnosticSnapshot().localOriginSequence).toBe(0);
    expect(coordB.getSyncBridge()!.getLocalGeneration()).toBe(1);
  });
});
