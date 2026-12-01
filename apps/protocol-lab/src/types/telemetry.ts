import type {
  ConnectionGeneration,
  PeerId,
  SessionId,
} from '@syncplay/protocol';
import type {
  PeerConnectionState,
  PeerStatus,
  RttEstimate,
  RttSample,
} from '@syncplay/peer-mesh';

export const SERVER_DISCONNECTED_GRACE_MS = 30_000;
export const MAX_LOG_ENTRIES = 200;

export type LocalSessionState =
  | 'IDLE'
  | 'REGISTERING'
  | 'ACTIVE'
  | 'SIGNALING_DISCONNECTED'
  | 'LEFT'
  | 'SESSION_EXPIRED';

export type PeerMembershipState =
  | 'ACTIVE'
  | 'SIGNAL_DISCONNECTED_GRACE'
  | 'GRACE_EXPIRED_UNCONFIRMED'
  | 'DEPARTED';

export type BootstrapMode = 'proxy' | 'custom';
export type IcePreset = 'lan-host' | 'lan-stun';

export type TelemetryLogCategory =
  | 'session'
  | 'signaling'
  | 'webrtc'
  | 'rtt'
  | 'fencing'
  | 'error';

export interface TelemetryLogEntry {
  readonly id: number;
  readonly timestampMs: number;
  readonly category: TelemetryLogCategory;
  readonly message: string;
  readonly detail?: string;
}

export interface RemotePeerTelemetry {
  readonly peerId: PeerId;
  readonly role: string;
  readonly generation: ConnectionGeneration;
  readonly membershipState: PeerMembershipState;
  readonly graceStartedAtMs?: number;
  readonly graceDeadlineMs?: number;
  readonly transportState: PeerConnectionState | null;
  readonly dataChannelState: PeerStatus['dataChannelState'];
  readonly sctpMaxMessageSize?: number;
  readonly lastTransportUpdatedAt?: number;
  readonly rttEstimate?: RttEstimate;
  readonly lastRttSample?: RttSample;
}

export interface TelemetrySnapshot {
  readonly localSessionState: LocalSessionState;
  readonly localPeerId: PeerId | null;
  readonly localRole: string | null;
  readonly localGeneration: ConnectionGeneration;
  readonly roomId: SessionId | null;
  readonly expiresAtMs: number | null;
  readonly maxPeers: number | null;
  readonly signalingConnected: boolean;
  readonly disconnectReason: string | null;
  readonly statusError: string | null;
  readonly peers: ReadonlyArray<RemotePeerTelemetry>;
  readonly logs: ReadonlyArray<TelemetryLogEntry>;
  readonly updatedAtMs: number;
}

export interface SavedSessionCredentials {
  readonly roomId: SessionId;
  readonly peerId: PeerId;
  readonly membershipToken: string;
  readonly serverUrl: string;
  readonly icePreset: IcePreset;
  readonly expiresAt: number;
  readonly maxPeers: number;
}
