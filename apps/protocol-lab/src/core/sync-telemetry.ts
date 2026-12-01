import type { ConnectionGeneration, PeerId, SessionId } from '@syncplay/protocol';
import type { Unsubscribe } from '@syncplay/peer-mesh';
import type { EngineDecisionCode } from '@syncplay/sync-engine';

export const MAX_SYNC_TELEMETRY_ENTRIES = 200;

export type SyncTelemetryKind =
  | 'bridge_created'
  | 'generation_changed'
  | 'local_intent_rejected'
  | 'outbound_stamped'
  | 'outbound_retry'
  | 'transport_send'
  | 'inbound_control_received'
  | 'inbound_control_dropped'
  | 'engine_decision'
  | 'bridge_disposed';

export interface SyncTelemetryEntry {
  readonly id: number;
  readonly timestampMs: number;
  readonly bridgeId: string;
  readonly sessionId: SessionId;
  readonly localPeerId: PeerId;
  readonly localGeneration: ConnectionGeneration;
  readonly kind: SyncTelemetryKind;
  readonly summary: string;
  readonly logicalEventId?: string;
  readonly messageId?: string;
  readonly messageType?: string;
  readonly origin?: 'local' | 'remote';
  readonly senderPeerId?: PeerId;
  readonly originPeerId?: PeerId;
  readonly targetPeerId?: PeerId;
  readonly membershipEpoch?: number;
  readonly connectionGeneration?: number;
  readonly logicalTimestamp?: number;
  readonly originSequenceNumber?: number;
  readonly causalContext?: Readonly<Record<string, number>>;
  readonly payload?: unknown;
  readonly decisionCode?: EngineDecisionCode;
  readonly accepted?: boolean;
  readonly stateVersion?: number;
  readonly ok?: boolean;
  readonly reason?: string;
}

export interface SyncTelemetrySnapshot {
  readonly bridgeId: string;
  readonly sessionId: SessionId;
  readonly localPeerId: PeerId;
  readonly localGeneration: ConnectionGeneration;
  readonly active: boolean;
  readonly disposed: boolean;
  readonly totalRecorded: number;
  readonly entries: ReadonlyArray<SyncTelemetryEntry>;
  readonly updatedAtMs: number;
}

/**
 * Purely observational, bounded telemetry log for a single SyncSessionBridge lifecycle.
 * Stores observed events only; never acts as an alternate source of playback truth.
 */
export class SyncTelemetryStore {
  private readonly entries: SyncTelemetryEntry[] = [];
  private readonly listeners = new Set<(snapshot: SyncTelemetrySnapshot) => void>();
  private nextSequence = 0;
  private localGeneration: ConnectionGeneration;
  private active = true;
  private disposed = false;

  constructor(
    private readonly bridgeId: string,
    private readonly sessionId: SessionId,
    private readonly localPeerId: PeerId,
    initialLocalGeneration: ConnectionGeneration,
    private readonly nowFn: () => number = () => Date.now(),
    private readonly maxEntries: number = MAX_SYNC_TELEMETRY_ENTRIES,
  ) {
    this.localGeneration = initialLocalGeneration;
  }

  public subscribe(listener: (snapshot: SyncTelemetrySnapshot) => void): Unsubscribe {
    if (this.disposed) {
      listener(this.getSnapshot());
      return () => {};
    }
    this.listeners.add(listener);
    listener(this.getSnapshot());
    return () => {
      this.listeners.delete(listener);
    };
  }

  public getSnapshot(): SyncTelemetrySnapshot {
    return Object.freeze({
      bridgeId: this.bridgeId,
      sessionId: this.sessionId,
      localPeerId: this.localPeerId,
      localGeneration: this.localGeneration,
      active: this.active,
      disposed: this.disposed,
      totalRecorded: this.nextSequence,
      entries: Object.freeze([...this.entries]),
      updatedAtMs: this.nowFn(),
    });
  }

  public updateLocalGeneration(newGeneration: ConnectionGeneration): void {
    if (this.disposed) return;
    this.localGeneration = newGeneration;
  }

  public record(
    event: Omit<
      SyncTelemetryEntry,
      'id' | 'timestampMs' | 'bridgeId' | 'sessionId' | 'localPeerId' | 'localGeneration'
    >,
  ): void {
    if (this.disposed) return;

    this.nextSequence += 1;
    const entry: SyncTelemetryEntry = Object.freeze({
      id: this.nextSequence,
      timestampMs: this.nowFn(),
      bridgeId: this.bridgeId,
      sessionId: this.sessionId,
      localPeerId: this.localPeerId,
      localGeneration: this.localGeneration,
      ...event,
    });

    this.entries.push(entry);
    while (this.entries.length > this.maxEntries) {
      this.entries.shift();
    }

    this.emit();
  }

  public markDisposed(reason: string = 'session-disposed'): void {
    if (this.disposed) return;
    this.active = false;
    this.record({
      kind: 'bridge_disposed',
      summary: `SyncSessionBridge disposed (${reason})`,
      reason,
    });
    this.disposed = true;
    this.listeners.clear();
  }

  private emit(): void {
    if (this.disposed) return;
    const snapshot = this.getSnapshot();
    for (const listener of [...this.listeners]) {
      listener(snapshot);
    }
  }
}
