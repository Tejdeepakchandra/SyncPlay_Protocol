import type { ConnectionGeneration, PeerId, SessionId } from '@syncplay/protocol';
import type { InboundMessage, PeerMesh, Unsubscribe } from '@syncplay/peer-mesh';
import {
  ControlEventServiceImpl,
  type AnyControlSyncEvent,
  type CommandResult,
  type ControlIntent,
  type ServiceStats,
  type SyncPlayControls,
} from '@syncplay/control-events';
import {
  createEpochTransitionCapability,
  createTransportRegistrationCapability,
  LeaderlessSyncEngine,
  type DecisionListener,
  type EngineCoreDiagnosticSnapshot,
  type EngineDecision,
  type EpochTransitionCapability,
  type PlaybackState,
  type StateChangeListener,
  type TransportRegistrationCapability,
} from '@syncplay/sync-engine';
import { SessionScopedPeerMesh } from './stable-peer-mesh-facade.js';
import { SyncTelemetryStore } from './sync-telemetry.js';

export type ControlReadinessResult =
  | { readonly ok: true }
  | { readonly ok: false; readonly reason: string };

export interface SyncSessionBridgeConfig {
  readonly sessionId: SessionId;
  readonly localPeerId: PeerId;
  readonly localGeneration: ConnectionGeneration;
  readonly mesh: PeerMesh;
  readonly initialPeerGenerations?: ReadonlyArray<{
    readonly peerId: PeerId;
    readonly generation: ConnectionGeneration;
  }>;
  readonly clock?: { now(): number };
  readonly minPlaybackRate?: number;
  readonly maxPlaybackRate?: number;
  readonly positionEpsilonMs?: number;
  readonly logCapacity?: number;
  readonly wallClockNowFn?: () => number;
  /**
   * Optional pre-commit readiness gate evaluated synchronously before any local
   * control command or retry enters ControlEventService / LeaderlessSyncEngine.
   */
  readonly isControlReady?: () => ControlReadinessResult;
}

const CONTROL_MESSAGE_TYPES = new Set(['PLAY', 'PAUSE', 'SEEK', 'RATE_CHANGE']);

let nextBridgeCounter = 0;

function cloneCausalContext(
  ctx: Readonly<Record<string, number>> | undefined,
): Readonly<Record<string, number>> | undefined {
  if (!ctx) return undefined;
  return Object.freeze({ ...ctx });
}

/**
 * Session-scoped coordinator binding ControlEventServiceImpl to LeaderlessSyncEngine
 * through CausalControlEventReceiver over a stable session PeerMesh facade.
 */
export class SyncSessionBridge {
  public readonly bridgeId: string;
  public readonly sessionId: SessionId;
  public readonly localPeerId: PeerId;

  private readonly mesh: PeerMesh;
  private readonly engine: LeaderlessSyncEngine;
  private readonly controlService: ControlEventServiceImpl;
  private readonly telemetry: SyncTelemetryStore;
  private readonly controlsWrapper: SyncPlayControls;
  private readonly isControlReadyFn?: () => ControlReadinessResult;
  private readonly unsubs: Unsubscribe[] = [];
  readonly #epochCapability: EpochTransitionCapability;
  readonly #transportCapability: TransportRegistrationCapability;

  private pendingInboundStatsBefore: ServiceStats | null = null;
  private disposed = false;

  constructor(config: SyncSessionBridgeConfig) {
    if (!Number.isSafeInteger(config.localGeneration) || config.localGeneration < 1) {
      throw new Error(`Invalid localGeneration ${config.localGeneration}: expected integer >= 1`);
    }

    nextBridgeCounter += 1;
    this.bridgeId = `bridge-${nextBridgeCounter}`;
    this.sessionId = config.sessionId;
    this.localPeerId = config.localPeerId;
    this.mesh = config.mesh;
    this.isControlReadyFn = config.isControlReady;

    this.#epochCapability = createEpochTransitionCapability(
      `sync-session-bridge:${this.bridgeId}`,
      this.sessionId,
    );
    this.#transportCapability = createTransportRegistrationCapability(
      `sync-session-bridge:${this.bridgeId}`,
      this.sessionId,
    );

    const monoClock = config.clock ?? {
      now: () => (typeof performance !== 'undefined' ? performance.now() : Date.now()),
    };

    this.telemetry = new SyncTelemetryStore(
      this.bridgeId,
      this.sessionId,
      this.localPeerId,
      config.localGeneration,
      config.wallClockNowFn,
    );

    this.engine = new LeaderlessSyncEngine({
      sessionId: this.sessionId,
      localPeerId: this.localPeerId,
      clock: monoClock,
      localConnectionGeneration: config.localGeneration,
      epochCapability: this.#epochCapability,
      transportCapability: this.#transportCapability,
      minPlaybackRate: config.minPlaybackRate,
      maxPlaybackRate: config.maxPlaybackRate,
      positionEpsilonMs: config.positionEpsilonMs,
      logCapacity: config.logCapacity,
    });

    if (config.initialPeerGenerations) {
      for (const peer of config.initialPeerGenerations) {
        if (peer.peerId !== this.localPeerId && peer.generation >= 1) {
          this.updateRemotePeerGeneration(peer.peerId, peer.generation);
        }
      }
    }

    // Seed any already-known remote peers from the mesh
    for (const peerStatus of this.mesh.listPeers()) {
      if (peerStatus.peerId !== this.localPeerId && peerStatus.generation >= 1) {
        this.updateRemotePeerGeneration(peerStatus.peerId, peerStatus.generation);
      }
    }

    this.controlService = new ControlEventServiceImpl(this.mesh, {
      sessionId: this.sessionId,
      localPeerId: this.localPeerId,
      clock: monoClock,
    });

    // Attach engine via typed CausalControlEventReceiver contract
    this.controlService.setReceiver(this.engine);

    this.controlsWrapper = this.createObservedControls(this.controlService.getControls());

    this.attachObservers();

    this.telemetry.record({
      kind: 'bridge_created',
      summary: `SyncSessionBridge created for room ${this.sessionId} (gen=${config.localGeneration})`,
      connectionGeneration: config.localGeneration,
    });
  }

  public get isDisposed(): boolean {
    return this.disposed;
  }

  public getLocalGeneration(): ConnectionGeneration {
    return this.engine.getLocalConnectionGeneration();
  }

  public getEngine(): LeaderlessSyncEngine {
    return this.engine;
  }

  public getControls(): SyncPlayControls {
    return this.controlsWrapper;
  }

  public getControlServiceStats(): ServiceStats {
    return this.controlService.getStats();
  }

  public getTelemetryStore(): SyncTelemetryStore {
    return this.telemetry;
  }

  public getPlaybackState(): Readonly<PlaybackState> {
    return this.engine.getState();
  }

  public getCurrentPositionMs(atTimestamp?: number): number {
    return this.engine.getCurrentPositionMs(atTimestamp);
  }

  public getDiagnosticSnapshot(): EngineCoreDiagnosticSnapshot {
    return this.engine.getDiagnosticCoreSnapshot();
  }

  public onStateChange(listener: StateChangeListener): Unsubscribe {
    if (this.disposed) return () => {};
    return this.engine.onStateChange(listener);
  }

  public onDecision(listener: DecisionListener): Unsubscribe {
    if (this.disposed) return () => {};
    return this.engine.onDecision(listener);
  }

  public async executeIntent(intent: ControlIntent): Promise<CommandResult> {
    if (this.disposed) {
      return {
        accepted: false,
        peerCount: 0,
        deliveredCount: 0,
        partialDelivery: false,
        error: { code: 'DISPOSED', message: 'SyncSessionBridge is disposed' },
      };
    }

    switch (intent.type) {
      case 'PLAY':
        return this.controlsWrapper.play(intent.targetPositionMs);
      case 'PAUSE':
        return this.controlsWrapper.pause(intent.observedPositionMs);
      case 'SEEK':
        return this.controlsWrapper.seek(intent.targetPositionMs);
      case 'RATE_CHANGE':
        return this.controlsWrapper.setPlaybackRate(intent.playbackRate);
    }
  }

  public updateLocalGeneration(nextGeneration: ConnectionGeneration): void {
    if (this.disposed) return;
    if (!Number.isSafeInteger(nextGeneration) || nextGeneration < 1) {
      throw new Error(`Invalid localGeneration ${nextGeneration}: expected integer >= 1`);
    }
    const previousGeneration = this.engine.getLocalConnectionGeneration();
    this.engine.authorizePeerGeneration(this.localPeerId, nextGeneration);
    if (previousGeneration !== nextGeneration) {
      this.telemetry.updateLocalGeneration(nextGeneration);
      this.telemetry.record({
        kind: 'generation_changed',
        summary: `Local generation updated ${previousGeneration} -> ${nextGeneration}`,
        originPeerId: this.localPeerId,
        connectionGeneration: nextGeneration,
      });
    }
  }

  public updateRemotePeerGeneration(peerId: PeerId, generation: ConnectionGeneration): void {
    if (this.disposed || peerId === this.localPeerId) return;
    if (!Number.isSafeInteger(generation) || generation < 1) return;

    const current = this.engine.getPeerGeneration(peerId) ?? 0;
    if (generation > current) {
      this.engine.authorizePeerGeneration(peerId, generation);
    }
  }

  public dispose(reason: string = 'session-teardown'): void {
    if (this.disposed) return;
    this.disposed = true;

    for (const unsub of this.unsubs) {
      unsub();
    }
    this.unsubs.length = 0;

    this.controlService.dispose();
    this.engine.dispose();

    if (this.mesh instanceof SessionScopedPeerMesh) {
      this.mesh.revoke();
    }

    this.telemetry.markDisposed(reason);
  }

  // ── Internal Observational Hooks ──────────────────────────────

  private attachObservers(): void {
    this.unsubs.push(
      this.engine.onDecision((event, decision) => {
        if (this.disposed) return;
        this.recordEngineDecision(event, decision);
      }),
      this.mesh.onPeerStatus((status) => {
        if (this.disposed) return;
        if (status.peerId !== this.localPeerId && status.state !== 'CLOSED' && status.generation >= 1) {
          this.updateRemotePeerGeneration(status.peerId, status.generation);
        }
      }),
    );

    if (this.mesh instanceof SessionScopedPeerMesh) {
      this.unsubs.push(
        this.mesh.addObserver({
          onOutboundSend: (obs) => {
            if (this.disposed) return;
            this.telemetry.record({
              kind: 'transport_send',
              summary: obs.result.ok
                ? `Sent ${obs.messageType} to ${obs.targetPeerId} (gen=${obs.connectionGeneration ?? '?'})`
                : `Send ${obs.messageType} to ${obs.targetPeerId} failed: ${obs.result.error ?? 'unknown'}`,
              targetPeerId: obs.targetPeerId,
              messageType: obs.messageType,
              messageId: obs.messageId,
              logicalEventId: obs.logicalEventId,
              connectionGeneration: obs.connectionGeneration,
              ok: obs.result.ok,
              reason: obs.result.error,
            });
          },
          beforeDispatch: (inbound) => {
            if (this.disposed) return;
            if (CONTROL_MESSAGE_TYPES.has(inbound.message.messageType)) {
              this.pendingInboundStatsBefore = this.controlService.getStats();
            } else {
              this.pendingInboundStatsBefore = null;
            }
          },
          afterDispatch: (inbound) => {
            if (this.disposed) return;
            const before = this.pendingInboundStatsBefore;
            this.pendingInboundStatsBefore = null;
            if (!before || !CONTROL_MESSAGE_TYPES.has(inbound.message.messageType)) {
              return;
            }

            const after = this.controlService.getStats();
            const msg = inbound.message;
            const forwarded =
              after.inboundDispatchedCount > before.inboundDispatchedCount ||
              after.preReceiverQueuedCount > before.preReceiverQueuedCount;
            const dropped = after.inboundDroppedCount > before.inboundDroppedCount;
            const duplicate =
              after.deduplication.duplicateCount > before.deduplication.duplicateCount;

            if (forwarded) {
              this.telemetry.record({
                kind: 'inbound_control_received',
                summary: `Validated inbound ${msg.messageType} from ${inbound.fromPeerId}`,
                origin: 'remote',
                senderPeerId: inbound.fromPeerId,
                originPeerId: msg.originPeerId,
                messageType: msg.messageType,
                messageId: msg.messageId,
                logicalEventId: msg.logicalEventId,
                membershipEpoch: msg.membershipEpoch,
                connectionGeneration: msg.connectionGeneration,
                logicalTimestamp: msg.logicalTimestamp,
                originSequenceNumber: msg.originSequenceNumber,
                causalContext: cloneCausalContext(msg.causalContext),
                payload: msg.payload,
              });
            } else if (dropped) {
              this.telemetry.record({
                kind: 'inbound_control_dropped',
                summary: duplicate
                  ? `Dropped duplicate ${msg.messageType} from ${inbound.fromPeerId}`
                  : `Dropped invalid/stale ${msg.messageType} from ${inbound.fromPeerId}`,
                origin: 'remote',
                senderPeerId: inbound.fromPeerId,
                messageType: msg.messageType,
                messageId: msg.messageId,
                logicalEventId: msg.logicalEventId,
                connectionGeneration: msg.connectionGeneration,
                reason: duplicate ? 'duplicate' : 'control_service_rejected',
              });
            }
          },
        }),
      );
    }
  }

  private recordEngineDecision(event: AnyControlSyncEvent, decision: EngineDecision): void {
    const msg = event.message;
    if (event.origin === 'local' && decision.accepted) {
      this.telemetry.record({
        kind: 'outbound_stamped',
        summary: `Stamped outbound ${msg.messageType} (L=${msg.logicalTimestamp ?? '?'}, seq=${msg.originSequenceNumber ?? '?'}, gen=${msg.connectionGeneration ?? '?'})`,
        origin: 'local',
        messageType: msg.messageType,
        messageId: msg.messageId,
        logicalEventId: msg.logicalEventId,
        senderPeerId: msg.senderPeerId,
        originPeerId: msg.originPeerId,
        membershipEpoch: msg.membershipEpoch,
        connectionGeneration: msg.connectionGeneration,
        logicalTimestamp: msg.logicalTimestamp,
        originSequenceNumber: msg.originSequenceNumber,
        causalContext: cloneCausalContext(msg.causalContext),
        payload: msg.payload,
        stateVersion: decision.stateVersion,
      });
    }

    this.telemetry.record({
      kind: 'engine_decision',
      summary: `Engine ${decision.code} on ${msg.messageType} (${event.origin}, v${decision.stateVersion})`,
      origin: event.origin,
      messageType: msg.messageType,
      messageId: msg.messageId,
      logicalEventId: msg.logicalEventId,
      senderPeerId: msg.senderPeerId,
      originPeerId: msg.originPeerId,
      membershipEpoch: msg.membershipEpoch,
      connectionGeneration: msg.connectionGeneration,
      logicalTimestamp: msg.logicalTimestamp,
      originSequenceNumber: msg.originSequenceNumber,
      causalContext: cloneCausalContext(msg.causalContext),
      decisionCode: decision.code,
      accepted: decision.accepted,
      stateVersion: decision.stateVersion,
      reason: decision.message,
    });
  }

  private createObservedControls(inner: SyncPlayControls): SyncPlayControls {
    const checkControlReady = (
      actionName: string,
      event?: AnyControlSyncEvent,
    ): CommandResult | null => {
      if (this.disposed) {
        return {
          accepted: false,
          peerCount: 0,
          deliveredCount: 0,
          partialDelivery: false,
          error: { code: 'DISPOSED', message: 'SyncSessionBridge is disposed' },
        };
      }
      const readiness = this.isControlReadyFn?.();
      if (readiness && !readiness.ok) {
        this.telemetry.record({
          kind: 'local_intent_rejected',
          summary: `Local ${actionName} blocked (${readiness.reason})`,
          origin: 'local',
          messageType: event?.message.messageType ?? actionName,
          logicalEventId: event?.message.logicalEventId,
          accepted: false,
          reason: readiness.reason,
        });
        return {
          accepted: false,
          peerCount: 0,
          deliveredCount: 0,
          partialDelivery: false,
          error: { code: 'ENGINE_ERROR', message: readiness.reason },
        };
      }
      return null;
    };

    const recordIntentResult = (
      actionName: string,
      result: CommandResult,
    ): CommandResult => {
      if (!this.disposed && !result.accepted) {
        this.telemetry.record({
          kind: 'local_intent_rejected',
          summary: `Local ${actionName} rejected (${result.error?.code ?? 'UNKNOWN'})`,
          origin: 'local',
          messageType: actionName,
          logicalEventId: result.logicalEventId,
          accepted: false,
          reason: result.error?.message,
        });
      }
      return result;
    };

    const runGuardedIntent = async (
      actionName: string,
      exec: () => Promise<CommandResult>,
    ): Promise<CommandResult> => {
      const blocked = checkControlReady(actionName);
      if (blocked) return blocked;
      return recordIntentResult(actionName, await exec());
    };

    return {
      play: (targetPositionMs?: number) =>
        runGuardedIntent('PLAY', () => inner.play(targetPositionMs)),
      pause: (observedPositionMs?: number) =>
        runGuardedIntent('PAUSE', () => inner.pause(observedPositionMs)),
      seek: (targetPositionMs: number) =>
        runGuardedIntent('SEEK', () => inner.seek(targetPositionMs)),
      setPlaybackRate: (playbackRate: number) =>
        runGuardedIntent('RATE_CHANGE', () => inner.setPlaybackRate(playbackRate)),
      retry: async (event: AnyControlSyncEvent) => {
        const blocked = checkControlReady('RETRY', event);
        if (blocked) return blocked;
        const res = await inner.retry(event);
        if (!this.disposed) {
          if (res.accepted) {
            this.telemetry.record({
              kind: 'outbound_retry',
              summary: `Retried ${event.message.messageType} (evt=${event.message.logicalEventId ?? '?'}, gen=${this.getLocalGeneration()})`,
              origin: 'local',
              messageType: event.message.messageType,
              logicalEventId: res.logicalEventId,
              originPeerId: event.message.originPeerId,
              membershipEpoch: event.message.membershipEpoch,
              connectionGeneration: this.getLocalGeneration(),
              logicalTimestamp: event.message.logicalTimestamp,
              originSequenceNumber: event.message.originSequenceNumber,
              causalContext: cloneCausalContext(event.message.causalContext),
              accepted: true,
            });
          } else {
            recordIntentResult('RETRY', res);
          }
        }
        return res;
      },
    };
  }
}
