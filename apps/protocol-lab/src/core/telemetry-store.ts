import type {
  ConnectionGeneration,
  PeerId,
  SessionId,
} from '@syncplay/protocol';
import type {
  PeerStatus,
  RttEstimate,
  RttSample,
  Unsubscribe,
} from '@syncplay/peer-mesh';
import {
  MAX_LOG_ENTRIES,
  type LocalSessionState,
  type PeerMembershipState,
  type RemotePeerTelemetry,
  type TelemetryLogCategory,
  type TelemetryLogEntry,
  type TelemetrySnapshot,
} from '../types/telemetry.js';

export interface SnapshotMemberRecord {
  readonly peerId: PeerId;
  readonly role?: string;
  readonly presence?: string;
  readonly generation?: ConnectionGeneration;
}

export class TelemetryStore {
  private localSessionState: LocalSessionState = 'IDLE';
  private localPeerId: PeerId | null = null;
  private localRole: string | null = null;
  private localGeneration: ConnectionGeneration = 1;
  private roomId: SessionId | null = null;
  private expiresAtMs: number | null = null;
  private maxPeers: number | null = null;
  private signalingConnected = false;
  private disconnectReason: string | null = null;
  private statusError: string | null = null;

  private readonly peers = new Map<PeerId, RemotePeerTelemetry>();
  private readonly logs: TelemetryLogEntry[] = [];
  private readonly listeners = new Set<(snapshot: TelemetrySnapshot) => void>();
  private logSequence = 0;
  private disposed = false;

  constructor(private readonly nowFn: () => number = () => Date.now()) {}

  subscribe(listener: (snapshot: TelemetrySnapshot) => void): Unsubscribe {
    this.listeners.add(listener);
    listener(this.getSnapshot());
    return () => {
      this.listeners.delete(listener);
    };
  }

  getSnapshot(): TelemetrySnapshot {
    const peerList = [...this.peers.values()].sort((a, b) => {
      const rankDiff = membershipSortRank(a.membershipState) - membershipSortRank(b.membershipState);
      if (rankDiff !== 0) return rankDiff;
      return a.peerId.localeCompare(b.peerId);
    });
    return {
      localSessionState: this.localSessionState,
      localPeerId: this.localPeerId,
      localRole: this.localRole,
      localGeneration: this.localGeneration,
      roomId: this.roomId,
      expiresAtMs: this.expiresAtMs,
      maxPeers: this.maxPeers,
      signalingConnected: this.signalingConnected,
      disconnectReason: this.disconnectReason,
      statusError: this.statusError,
      peers: peerList,
      logs: [...this.logs],
      updatedAtMs: this.nowFn(),
    };
  }

  beginRegistration(roomId: SessionId | null = null): void {
    this.peers.clear();
    this.localSessionState = 'REGISTERING';
    this.localPeerId = null;
    this.localRole = null;
    this.localGeneration = 1;
    this.roomId = roomId;
    this.expiresAtMs = null;
    this.maxPeers = null;
    this.signalingConnected = false;
    this.disconnectReason = null;
    this.statusError = null;
    this.emit();
  }

  setRoomCredentials(params: {
    readonly roomId: SessionId;
    readonly peerId: PeerId;
    readonly expiresAtMs: number;
    readonly maxPeers: number;
  }): void {
    this.roomId = params.roomId;
    this.localPeerId = params.peerId;
    this.expiresAtMs = params.expiresAtMs;
    this.maxPeers = params.maxPeers;
    this.statusError = null;
    this.emit();
  }

  setSignalingConnected(): void {
    this.signalingConnected = true;
    this.disconnectReason = null;
    this.statusError = null;
    this.emit();
  }

  setLocalSignalingDisconnected(reason: string): void {
    this.signalingConnected = false;
    this.disconnectReason = reason;
    if (
      this.localSessionState !== 'LEFT' &&
      this.localSessionState !== 'SESSION_EXPIRED' &&
      this.localSessionState !== 'IDLE'
    ) {
      this.localSessionState = 'SIGNALING_DISCONNECTED';
    }
    this.emit();
  }

  applyAuthoritativeSnapshot(params: {
    readonly localPeerId: PeerId;
    readonly localGeneration: ConnectionGeneration;
    readonly members: ReadonlyArray<SnapshotMemberRecord>;
    readonly graceWindowMs: number;
  }): void {
    const now = this.nowFn();
    const localMember = params.members.find((m) => m.peerId === params.localPeerId);

    this.localSessionState = 'ACTIVE';
    this.localPeerId = params.localPeerId;
    this.localRole = localMember?.role ?? this.localRole ?? 'MEMBER';
    this.localGeneration = params.localGeneration;
    this.signalingConnected = true;
    this.disconnectReason = null;
    this.statusError = null;

    const seenRemoteIds = new Set<PeerId>();

    for (const member of params.members) {
      if (member.peerId === params.localPeerId) continue;
      seenRemoteIds.add(member.peerId);

      const existing = this.peers.get(member.peerId);
      const isDisconnected = member.presence === 'DISCONNECTED';
      const nextMembership: PeerMembershipState = isDisconnected
        ? 'SIGNAL_DISCONNECTED_GRACE'
        : 'ACTIVE';
      const generation = Math.max(existing?.generation ?? 0, member.generation ?? 1);

      this.peers.set(member.peerId, {
        peerId: member.peerId,
        role: member.role ?? existing?.role ?? 'MEMBER',
        generation,
        membershipState: nextMembership,
        graceStartedAtMs: isDisconnected ? existing?.graceStartedAtMs ?? now : undefined,
        graceDeadlineMs: isDisconnected
          ? existing?.graceDeadlineMs ?? now + params.graceWindowMs
          : undefined,
        transportState: existing?.transportState ?? null,
        dataChannelState: existing?.dataChannelState ?? null,
        sctpMaxMessageSize: existing?.sctpMaxMessageSize,
        lastTransportUpdatedAt: existing?.lastTransportUpdatedAt,
        rttEstimate: existing?.rttEstimate,
        lastRttSample: existing?.lastRttSample,
      });
    }

    // Remove peers explicitly absent from authoritative snapshot when re-joining
    for (const [peerId, existing] of this.peers.entries()) {
      if (!seenRemoteIds.has(peerId) && existing.membershipState !== 'DEPARTED') {
        this.peers.set(peerId, {
          ...existing,
          membershipState: 'DEPARTED',
          graceStartedAtMs: undefined,
          graceDeadlineMs: undefined,
          transportState: 'CLOSED',
          dataChannelState: null,
        });
      }
    }

    this.emit();
  }

  upsertJoinedPeer(params: {
    readonly peerId: PeerId;
    readonly generation: ConnectionGeneration;
    readonly role?: string;
  }): void {
    const existing = this.peers.get(params.peerId);
    const generation = Math.max(existing?.generation ?? 0, params.generation);

    this.peers.set(params.peerId, {
      peerId: params.peerId,
      role: params.role ?? existing?.role ?? 'MEMBER',
      generation,
      membershipState: 'ACTIVE',
      graceStartedAtMs: undefined,
      graceDeadlineMs: undefined,
      transportState: existing?.transportState ?? null,
      dataChannelState: existing?.dataChannelState ?? null,
      sctpMaxMessageSize: existing?.sctpMaxMessageSize,
      lastTransportUpdatedAt: existing?.lastTransportUpdatedAt,
      rttEstimate: existing?.rttEstimate,
      lastRttSample: existing?.lastRttSample,
    });

    this.emit();
  }

  markPeerSignalDisconnectedGrace(peerId: PeerId, graceWindowMs: number): void {
    const existing = this.peers.get(peerId);
    if (!existing || existing.membershipState === 'DEPARTED') return;

    const now = this.nowFn();
    this.peers.set(peerId, {
      ...existing,
      membershipState: 'SIGNAL_DISCONNECTED_GRACE',
      graceStartedAtMs: now,
      graceDeadlineMs: now + graceWindowMs,
    });
    this.emit();
  }

  markPeerGraceExpiredUnconfirmed(peerId: PeerId): void {
    const existing = this.peers.get(peerId);
    if (!existing || existing.membershipState !== 'SIGNAL_DISCONNECTED_GRACE') return;

    this.peers.set(peerId, {
      ...existing,
      membershipState: 'GRACE_EXPIRED_UNCONFIRMED',
      graceStartedAtMs: undefined,
      graceDeadlineMs: undefined,
      transportState:
        existing.transportState === 'CONNECTED' ||
        existing.transportState === 'SIGNALING' ||
        existing.transportState === 'CONNECTING'
          ? 'CLOSED'
          : existing.transportState,
      dataChannelState: existing.dataChannelState === 'open' ? 'closed' : existing.dataChannelState,
    });
    this.emit();
  }

  markPeerDeparted(peerId: PeerId): void {
    const existing = this.peers.get(peerId);
    if (!existing) return;

    this.peers.set(peerId, {
      ...existing,
      membershipState: 'DEPARTED',
      graceStartedAtMs: undefined,
      graceDeadlineMs: undefined,
      transportState: 'CLOSED',
      dataChannelState: null,
    });
    this.emit();
  }

  updatePeerTransportStatus(status: PeerStatus, sctpMaxMessageSize?: number): void {
    const existing = this.peers.get(status.peerId);
    const prevGen = existing?.generation ?? 0;

    // Never allow stale transport status to regress peer generation telemetry
    if (existing && status.generation < prevGen && status.state === 'CLOSED') {
      return;
    }

    const effectiveGeneration = Math.max(prevGen, status.generation);
    this.peers.set(status.peerId, {
      peerId: status.peerId,
      role: existing?.role ?? 'MEMBER',
      generation: effectiveGeneration,
      membershipState: existing?.membershipState ?? 'ACTIVE',
      graceStartedAtMs: existing?.graceStartedAtMs,
      graceDeadlineMs: existing?.graceDeadlineMs,
      transportState: status.state,
      dataChannelState: status.dataChannelState,
      sctpMaxMessageSize: sctpMaxMessageSize ?? existing?.sctpMaxMessageSize,
      lastTransportUpdatedAt: status.lastUpdatedAt,
      rttEstimate: existing?.rttEstimate,
      lastRttSample: existing?.lastRttSample,
    });
    this.emit();
  }

  updatePeerRttSample(sample: RttSample, estimate?: RttEstimate): void {
    const existing = this.peers.get(sample.peerId);
    if (!existing) return;

    this.peers.set(sample.peerId, {
      ...existing,
      lastRttSample: sample,
      rttEstimate: estimate ?? existing.rttEstimate,
    });
    this.emit();
  }

  refreshPeerRttEstimate(peerId: PeerId, estimate?: RttEstimate): boolean {
    const existing = this.peers.get(peerId);
    if (!existing) return false;
    if (existing.rttEstimate === estimate) return false;
    if (
      existing.rttEstimate &&
      estimate &&
      existing.rttEstimate.sampleCount === estimate.sampleCount &&
      existing.rttEstimate.isStale === estimate.isStale &&
      existing.rttEstimate.totalProbesSent === estimate.totalProbesSent &&
      existing.rttEstimate.totalProbesTimedOut === estimate.totalProbesTimedOut &&
      existing.rttEstimate.latestRttMs === estimate.latestRttMs &&
      existing.rttEstimate.generation === estimate.generation
    ) {
      return false;
    }

    this.peers.set(peerId, {
      ...existing,
      rttEstimate: estimate,
    });
    return true;
  }

  notifyPollRefresh(): void {
    this.emit();
  }

  setSessionExpired(reason: string): void {
    this.localSessionState = 'SESSION_EXPIRED';
    this.signalingConnected = false;
    this.statusError = reason;
    this.emit();
  }

  setLeft(): void {
    this.localSessionState = 'LEFT';
    this.signalingConnected = false;
    this.disconnectReason = null;
    this.statusError = null;
    this.peers.clear();
    this.emit();
  }

  setError(message: string): void {
    this.statusError = message;
    if (this.localSessionState === 'REGISTERING') {
      this.localSessionState = 'IDLE';
    }
    this.emit();
  }

  addLog(category: TelemetryLogCategory, message: string, detail?: string): void {
    this.logSequence += 1;
    const entry: TelemetryLogEntry = {
      id: this.logSequence,
      timestampMs: this.nowFn(),
      category,
      message,
      ...(detail !== undefined ? { detail } : {}),
    };
    this.logs.push(entry);
    while (this.logs.length > MAX_LOG_ENTRIES) {
      this.logs.shift();
    }
    this.emit();
  }

  clearLogs(): void {
    this.logs.length = 0;
    this.emit();
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.listeners.clear();
  }

  private emit(): void {
    if (this.disposed) return;
    const snapshot = this.getSnapshot();
    for (const listener of this.listeners) {
      listener(snapshot);
    }
  }
}

function membershipSortRank(state: PeerMembershipState): number {
  switch (state) {
    case 'ACTIVE':
      return 0;
    case 'SIGNAL_DISCONNECTED_GRACE':
      return 1;
    case 'GRACE_EXPIRED_UNCONFIRMED':
      return 2;
    case 'DEPARTED':
      return 3;
  }
}
