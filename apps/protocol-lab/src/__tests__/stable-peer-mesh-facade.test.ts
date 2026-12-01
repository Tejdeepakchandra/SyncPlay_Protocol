import { describe, it, expect, vi } from 'vitest';
import { PROTOCOL_VERSION, type ProtocolMessage } from '@syncplay/protocol';
import type {
  InboundMessage,
  PeerDescriptor,
  PeerStatus,
  SendResult,
  Unsubscribe,
} from '@syncplay/peer-mesh';
import {
  StablePeerMeshFacade,
  type AttachablePeerTransport,
} from '../core/stable-peer-mesh-facade.js';

class MockAttachableTransport implements AttachablePeerTransport {
  public readonly connectCalls: PeerDescriptor[] = [];
  public readonly disconnectCalls: Array<{ peerId: string; reason?: string }> = [];
  public readonly sentMessages: Array<{ peerId: string; message: ProtocolMessage }> = [];
  public readonly sentSerialized: Array<{
    peerId: string;
    json: string;
    expectedGeneration?: number;
  }> = [];
  public readonly peers = new Map<string, PeerStatus>();
  public readonly messageHandlers = new Set<(m: InboundMessage) => void>();
  public readonly statusHandlers = new Set<(s: PeerStatus) => void>();
  public disposed = false;

  constructor(public readonly id: string) {}

  public async connect(peer: PeerDescriptor): Promise<void> {
    this.connectCalls.push(peer);
  }

  public disconnect(peerId: string, reason?: string): void {
    this.disconnectCalls.push({ peerId, reason });
  }

  public send(peerId: string, message: ProtocolMessage): SendResult {
    const peer = this.peers.get(peerId);
    if (!peer || peer.dataChannelState !== 'open') {
      return { ok: false, error: 'Peer not connected' };
    }
    this.sentMessages.push({ peerId, message });
    return { ok: true };
  }

  public sendSerialized(
    peerId: string,
    serializedJson: string,
    expectedGeneration?: number,
  ): SendResult {
    const peer = this.peers.get(peerId);
    if (!peer || peer.dataChannelState !== 'open') {
      return { ok: false, error: 'Peer not connected' };
    }
    if (expectedGeneration !== undefined && peer.generation !== expectedGeneration) {
      return { ok: false, error: 'Generation mismatch' };
    }
    this.sentSerialized.push({ peerId, json: serializedJson, expectedGeneration });
    return { ok: true };
  }

  public getPeerStatus(peerId: string): PeerStatus | undefined {
    return this.peers.get(peerId);
  }

  public listPeers(): PeerStatus[] {
    return [...this.peers.values()];
  }

  public getPeerGeneration(peerId: string): number | undefined {
    return this.peers.get(peerId)?.generation;
  }

  public getSctpMaxMessageSize(): number | undefined {
    return 65_536;
  }

  public onMessage(handler: (message: InboundMessage) => void): Unsubscribe {
    this.messageHandlers.add(handler);
    return () => {
      this.messageHandlers.delete(handler);
    };
  }

  public onPeerStatus(handler: (status: PeerStatus) => void): Unsubscribe {
    this.statusHandlers.add(handler);
    return () => {
      this.statusHandlers.delete(handler);
    };
  }

  public emitInbound(msg: InboundMessage): void {
    for (const h of [...this.messageHandlers]) {
      h(msg);
    }
  }

  public emitStatus(status: PeerStatus): void {
    this.peers.set(status.peerId, status);
    for (const h of [...this.statusHandlers]) {
      h(status);
    }
  }
}

function makeControlMsg(sessionId: string, messageId: string): ProtocolMessage {
  return {
    protocolVersion: PROTOCOL_VERSION,
    messageType: 'PLAY',
    sessionId,
    senderPeerId: 'peer-a',
    messageId,
    logicalEventId: `evt-${messageId}`,
    payload: { targetPositionMs: 1000 },
  };
}

describe('StablePeerMeshFacade', () => {
  it('fails explicitly when no active transport is attached or after detach', async () => {
    const facade = new StablePeerMeshFacade();
    expect(facade.hasActiveTransport()).toBe(false);
    expect(facade.listPeers()).toEqual([]);
    expect(facade.getPeerStatus('peer-b')).toBeUndefined();

    const sendBefore = facade.send('peer-b', makeControlMsg('room-1', 'msg-1'));
    expect(sendBefore).toEqual({ ok: false, error: 'No active PeerManager transport' });

    const sendRawBefore = facade.sendSerialized('peer-b', '{}', 1);
    expect(sendRawBefore).toEqual({ ok: false, error: 'No active PeerManager transport' });

    await expect(
      facade.connect({ peerId: 'peer-b', sessionId: 'room-1', generation: 1 }),
    ).rejects.toThrow('No active PeerManager transport');

    const transport = new MockAttachableTransport('pm-1');
    transport.peers.set('peer-b', {
      peerId: 'peer-b',
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: 1,
      lastUpdatedAt: 1000,
    });

    facade.attachTransport(transport, {
      sessionEpoch: 1,
      sessionId: 'room-1',
      localPeerId: 'peer-a',
      localGeneration: 1,
    });
    expect(facade.send('peer-b', makeControlMsg('room-1', 'msg-2'))).toEqual({ ok: true });

    facade.detachTransport();
    expect(facade.hasActiveTransport()).toBe(false);
    expect(facade.send('peer-b', makeControlMsg('room-1', 'msg-3'))).toEqual({
      ok: false,
      error: 'No active PeerManager transport',
    });
  });

  it('delegates to replacement PeerManager seamlessly and ignores stale transport callbacks', () => {
    const facade = new StablePeerMeshFacade();
    const pm1 = new MockAttachableTransport('pm-1');
    const pm2 = new MockAttachableTransport('pm-2');

    pm1.peers.set('peer-b', {
      peerId: 'peer-b',
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: 1,
      lastUpdatedAt: 1000,
    });
    pm2.peers.set('peer-b', {
      peerId: 'peer-b',
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: 2,
      lastUpdatedAt: 2000,
    });

    const receivedMsgs: InboundMessage[] = [];
    const receivedStatuses: PeerStatus[] = [];
    facade.onMessage((m) => receivedMsgs.push(m));
    facade.onPeerStatus((s) => receivedStatuses.push(s));

    const scoped = facade.createSessionScopedMesh(1, 'room-1');
    const scopedMsgs: InboundMessage[] = [];
    scoped.onMessage((m) => scopedMsgs.push(m));

    // Attach initial pm1 (gen 1)
    facade.attachTransport(pm1, {
      sessionEpoch: 1,
      sessionId: 'room-1',
      localPeerId: 'peer-a',
      localGeneration: 1,
    });
    expect(scoped.send('peer-b', makeControlMsg('room-1', 'msg-1'))).toEqual({ ok: true });
    expect(pm1.sentMessages).toHaveLength(1);
    expect(facade.getPeerGeneration('peer-b')).toBe(1);

    // Replace underlying transport with pm2 (gen 2) within the same active session
    facade.attachTransport(pm2, {
      sessionEpoch: 1,
      sessionId: 'room-1',
      localPeerId: 'peer-a',
      localGeneration: 2,
    });

    expect(pm1.messageHandlers.size).toBe(0);
    expect(pm1.statusHandlers.size).toBe(0);
    expect(facade.getActiveLocalGeneration()).toBe(2);
    expect(scoped.getPeerGeneration('peer-b')).toBe(2);

    // Outbound sends go exclusively to pm2, never pm1
    expect(scoped.send('peer-b', makeControlMsg('room-1', 'msg-2'))).toEqual({ ok: true });
    expect(scoped.sendSerialized('peer-b', '{"ok":true}', 2)).toEqual({ ok: true });
    expect(pm1.sentMessages).toHaveLength(1);
    expect(pm2.sentMessages).toHaveLength(1);
    expect(pm2.sentSerialized).toHaveLength(1);

    // Stale serialized generation mismatch preserved by pm2
    expect(scoped.sendSerialized('peer-b', '{"ok":true}', 1)).toEqual({
      ok: false,
      error: 'Generation mismatch',
    });

    // Late emissions on stale pm1 must be ignored completely
    pm1.emitInbound({
      fromPeerId: 'peer-b',
      message: makeControlMsg('room-1', 'stale-pm1-msg'),
    });
    pm1.emitStatus({
      peerId: 'peer-b',
      state: 'CLOSED',
      dataChannelState: null,
      generation: 1,
      lastUpdatedAt: 2500,
    });
    expect(receivedMsgs).toHaveLength(0);
    expect(scopedMsgs).toHaveLength(0);
    expect(receivedStatuses).toHaveLength(0);

    // Inbound on pm2 reaches both facade subscribers and scoped subscribers
    pm2.emitInbound({
      fromPeerId: 'peer-b',
      message: makeControlMsg('room-1', 'fresh-pm2-msg'),
    });
    expect(receivedMsgs).toHaveLength(1);
    expect(scopedMsgs).toHaveLength(1);
    expect(scopedMsgs[0]!.message.messageId).toBe('fresh-pm2-msg');
  });

  it('prevents cross-session leakage when an old session is revoked and a new session attaches', async () => {
    const facade = new StablePeerMeshFacade();
    const pmSession1 = new MockAttachableTransport('pm-s1');
    const pmSession2 = new MockAttachableTransport('pm-s2');

    const status = (roomPeer: string, gen: number): PeerStatus => ({
      peerId: roomPeer,
      state: 'CONNECTED',
      dataChannelState: 'open',
      generation: gen,
      lastUpdatedAt: 1000,
    });
    pmSession1.peers.set('peer-b', status('peer-b', 1));
    pmSession2.peers.set('peer-c', status('peer-c', 1));

    facade.attachTransport(pmSession1, {
      sessionEpoch: 1,
      sessionId: 'room-1',
      localPeerId: 'peer-a',
      localGeneration: 1,
    });
    const scoped1 = facade.createSessionScopedMesh(1, 'room-1');
    const s1Inbound = vi.fn();
    scoped1.onMessage(s1Inbound);

    // Session 1 ends -> revokeSession(1)
    facade.revokeSession(1);
    expect(scoped1.isRevoked).toBe(true);
    expect(scoped1.listPeers()).toEqual([]);

    // Start Session 2 on pmSession2
    facade.attachTransport(pmSession2, {
      sessionEpoch: 2,
      sessionId: 'room-2',
      localPeerId: 'peer-a',
      localGeneration: 1,
    });
    const scoped2 = facade.createSessionScopedMesh(2, 'room-2');
    const s2Inbound = vi.fn();
    scoped2.onMessage(s2Inbound);

    // Old scoped1 handle CANNOT send into Session 2
    const leakedSend = scoped1.send('peer-c', makeControlMsg('room-2', 'leak-attempt'));
    expect(leakedSend).toEqual({ ok: false, error: 'Session transport revoked' });
    expect(pmSession2.sentMessages).toHaveLength(0);

    // Session 2 inbound delivers ONLY to scoped2, never to old scoped1
    pmSession2.emitInbound({
      fromPeerId: 'peer-c',
      message: makeControlMsg('room-2', 's2-ok'),
    });
    expect(s1Inbound).not.toHaveBeenCalled();
    expect(s2Inbound).toHaveBeenCalledTimes(1);

    // Session mismatch on scoped2 is also rejected explicitly
    const wrongRoomSend = scoped2.send('peer-c', makeControlMsg('room-1', 'wrong-room'));
    expect(wrongRoomSend.ok).toBe(false);
    expect(wrongRoomSend.error).toContain('sessionId mismatch');

    await facade.dispose();
    expect(facade.isDisposed).toBe(true);
    expect(scoped2.send('peer-c', makeControlMsg('room-2', 'after-dispose'))).toEqual({
      ok: false,
      error: 'Transport facade disposed',
    });
  });
});
