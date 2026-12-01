/**
 * Requester-Side Repair Request Pipeline (Phase 7.4 Milestone M3).
 *
 * Implements:
 * - PHASE7_4_ARCHITECTURE.md §4 (Missing-Range Detection & Repair Protocol)
 * - PHASE7_4_ARCHITECTURE.md §5 (Repair Validation and Ingestion Pipeline)
 * - PHASE7_4_ARCHITECTURE.md §6 (Anti-Entropy Scheduling & Flow Control)
 * - PHASE7_4_INTERFACE_SPECIFICATION.md §2.1 & §2.2
 * - PHASE7_4_ACCEPTANCE_CRITERIA.md AC-2, AC-4, AC-5, AC-6, AC-7, AC-8, AC-10
 *
 * Responsibilities:
 * 1. Translating comparison results and pending dependency gaps into exact missing sequence ranges.
 * 2. Slicing missing ranges into contiguous chunks of at most 32 operations (MAX_OPERATIONS_PER_BATCH).
 * 3. Generating unique RFC 4122 UUID v4 repair request identifiers.
 * 4. Tracking outstanding requests with 1500ms timeouts and bounded concurrency (max 2/peer, max 16 room-wide).
 * 5. Bounded retries (<= 3) with exponential backoff (1s, 2s, 4s) and automatic supplier failover.
 * 6. Deduplication and overlapping request suppression against local replication frontier.
 * 7. Immediate cancellation of in-flight requests and timers upon membership epoch transition.
 * 8. Handling all 5 REPAIR_REJECTED reasons (OUTSIDE_HORIZON, ORIGIN_UNKNOWN, RATE_LIMITED, EPOCH_MISMATCH, BUSY).
 * 9. Preserving the Phase 7.3-R5-H capability-gated supplier authorization boundary.
 * 10. Ingesting repaired batches through the Phase 7.3 admission pipeline, detecting conflicts, advancing vectors,
 *     and handling partial batch remainder re-dispatch.
 * 11. Preserving the historical completeness invariant: repairing missing ranges never falsely claims
 *     unconditional complete historical identity across unverified intermediate history.
 */

import {
  type RepairRequestPayload,
  type OperationBatchPayload,
  type RepairRejectedPayload,
  type StateDigestPayload,
  MAX_OPERATIONS_PER_BATCH,
} from '@syncplay/protocol';
import type {
  InFlightRepairRequest,
  PeerReplicationKnowledge,
  RepairPipelineOptions,
  RepairPipelineStatus,
  AntiEntropyCallbacks,
  SchedulerClock,
  MissingSequenceRange,
} from './types.js';
import type { LeaderlessSyncEngine, AuthenticatedSupplierContext } from '../engine/leaderless-sync-engine.js';
import type { EngineDecision } from '../types.js';
import { SyncEngineError } from '../errors.js';

export const DEFAULT_REPAIR_REQUEST_TIMEOUT_MS = 1500;
export const MAX_REPAIR_RETRIES = 3;
export const DEFAULT_BACKOFF_BASE_MS = 1000;
export const MAX_CONCURRENT_REQUESTS_PER_PEER = 2;
export const MAX_CONCURRENT_REQUESTS_TOTAL = 16;
export const MAX_OPERATIONS_PER_REPAIR_BATCH = MAX_OPERATIONS_PER_BATCH; // 32
export const DEFAULT_SUPPLIER_DISCOVERY_GRACE_MS = 5000;
export const DEFAULT_MAX_PENDING_GAPS = 256;

type ExhaustedReason =
  | 'NO_ELIGIBLE_REPAIR_SUPPLIER'
  | 'HISTORY_HORIZON_EXCEEDED'
  | 'MAX_RETRIES_EXCEEDED'
  | 'REPAIR_QUEUE_CAPACITY_EXCEEDED';

/**
 * Canonical RFC 4122 UUID v4 generator with cryptographic security and fallback.
 */
export function generateUUIDv4(): string {
  if (typeof globalThis !== 'undefined' && globalThis.crypto?.randomUUID) {
    return globalThis.crypto.randomUUID();
  }
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

/**
 * Internal pending gap task representation.
 */
interface PendingGapTask {
  readonly originPeerId: string;
  fromSequence: number;
  toSequence: number;
  preferredSupplier?: string;
  retryCount: number;
  readonly attemptedSuppliers: Set<string>;
  backoffTimerId?: unknown;
  awaitingDiscovery?: boolean;
  discoveryAttempted?: boolean;
  discoveryDeadlineAt?: number;
  discoveryFailureReason?: 'NO_ELIGIBLE_REPAIR_SUPPLIER' | 'HISTORY_HORIZON_EXCEEDED';
  discoveryHighestRetainedSequence?: number;
  isRecoveryTask?: boolean;
}

interface ExhaustedRangeEntry {
  fromSequence: number;
  toSequence: number;
  readonly attemptedSuppliers: Set<string>;
  reason: ExhaustedReason;
  highestRetainedSequence: number;
}

interface SequenceInterval {
  fromSequence: number;
  toSequence: number;
}

function mergeSortedIntervals(intervals: SequenceInterval[]): SequenceInterval[] {
  if (intervals.length <= 1) return intervals;
  const sorted = [...intervals].sort((a, b) => a.fromSequence - b.fromSequence);
  const merged: SequenceInterval[] = [{ ...sorted[0]! }];
  for (let i = 1; i < sorted.length; i++) {
    const curr = sorted[i]!;
    const last = merged[merged.length - 1]!;
    if (curr.fromSequence <= last.toSequence + 1) {
      last.toSequence = Math.max(last.toSequence, curr.toSequence);
    } else {
      merged.push({ ...curr });
    }
  }
  return merged;
}

function subtractIntervals(
  baseFrom: number,
  baseTo: number,
  excluded: ReadonlyArray<SequenceInterval>,
): SequenceInterval[] {
  if (baseFrom > baseTo) return [];
  const mergedExcluded = mergeSortedIntervals(
    excluded
      .filter((e) => e.fromSequence <= baseTo && e.toSequence >= baseFrom)
      .map((e) => ({
        fromSequence: Math.max(baseFrom, e.fromSequence),
        toSequence: Math.min(baseTo, e.toSequence),
      })),
  );
  const result: SequenceInterval[] = [];
  let cursor = baseFrom;
  for (const ex of mergedExcluded) {
    if (cursor < ex.fromSequence) {
      result.push({ fromSequence: cursor, toSequence: ex.fromSequence - 1 });
    }
    cursor = Math.max(cursor, ex.toSequence + 1);
  }
  if (cursor <= baseTo) {
    result.push({ fromSequence: cursor, toSequence: baseTo });
  }
  return result;
}

export class RepairRequestPipeline {
  private readonly engine: LeaderlessSyncEngine;
  private readonly callbacks: AntiEntropyCallbacks;
  private readonly clock: SchedulerClock;

  private readonly timeoutMs: number;
  private readonly maxRetries: number;
  private readonly backoffBaseMs: number;
  private readonly maxConcurrentPerPeer: number;
  private readonly maxConcurrentTotal: number;
  private readonly supplierDiscoveryGraceMs: number;
  private readonly maxPendingGaps: number;
  private readonly rttProvider?: (peerId: string) => number | undefined;

  private readonly inFlightRequests = new Map<string, InFlightRepairRequest>();
  private readonly pendingGaps: PendingGapTask[] = [];
  private readonly peerKnowledge = new Map<string, PeerReplicationKnowledge>();
  private readonly connectedPeers = new Set<string>();
  private readonly disconnectedPeers = new Set<string>();
  private readonly lastKnownPeerGenerations = new Map<string, number>();
  private readonly exhaustedGaps = new Map<string, ExhaustedRangeEntry[]>();
  private readonly recoveryTargets = new Map<string, SequenceInterval[]>();

  private discoveryTimerId?: unknown;
  private totalRepairsCompleted = 0;
  private totalRepairsFailed = 0;
  private degraded = false;
  private permanentDegraded = false;
  private degradedReason?: string;
  private disposed = false;
  private readonly unregisterGenListener?: () => void;
  private readonly unregisterOutcomeListener?: () => void;

  constructor(
    engine: LeaderlessSyncEngine,
    callbacks: AntiEntropyCallbacks,
    options?: RepairPipelineOptions,
    clock?: SchedulerClock,
  ) {
    this.engine = engine;
    this.callbacks = callbacks;
    this.clock = clock ?? {
      now: () => (typeof performance !== 'undefined' ? performance.now() : Date.now()),
      setTimeout: (cb: () => void, ms: number) => setTimeout(cb, ms),
      clearTimeout: (id: unknown) => clearTimeout(id as any),
    };

    this.timeoutMs = options?.repairRequestTimeoutMs ?? DEFAULT_REPAIR_REQUEST_TIMEOUT_MS;
    this.maxRetries = options?.maxRetries ?? MAX_REPAIR_RETRIES;
    this.backoffBaseMs = options?.backoffBaseMs ?? DEFAULT_BACKOFF_BASE_MS;
    this.maxConcurrentPerPeer =
      options?.maxConcurrentRequestsPerPeer ?? MAX_CONCURRENT_REQUESTS_PER_PEER;
    this.maxConcurrentTotal =
      options?.maxConcurrentRequestsTotal ?? MAX_CONCURRENT_REQUESTS_TOTAL;
    this.supplierDiscoveryGraceMs =
      options?.supplierDiscoveryGraceMs ?? DEFAULT_SUPPLIER_DISCOVERY_GRACE_MS;
    this.maxPendingGaps = options?.maxPendingGaps ?? DEFAULT_MAX_PENDING_GAPS;
    this.rttProvider = options?.rttProvider;

    const activeGens = this.engine.getActivePeerGenerations?.();
    if (activeGens) {
      for (const [peerId, gen] of activeGens.entries()) {
        if (peerId !== this.engine.localPeerId && gen >= 1) {
          this.lastKnownPeerGenerations.set(peerId, gen);
        }
      }
    }

    this.unregisterGenListener = this.engine.onPeerGenerationChange?.((peerId, newGen, oldGen) => {
      this.onPeerGenerationChanged(peerId, newGen, oldGen);
    });
    this.unregisterOutcomeListener = this.engine.onOperationOutcome?.((obs) => {
      this.notifyOperationOutcome({
        source: obs.source,
        code: obs.decision.code,
      });
    });
  }

  public get isDisposed(): boolean {
    return this.disposed;
  }

  public get isDegraded(): boolean {
    return this.degraded;
  }

  /**
   * Records replication knowledge advertised in an incoming StateDigestPayload.
   */
  public recordPeerDigestKnowledge(digest: StateDigestPayload): void {
    if (this.disposed) return;
    if (!digest.senderPeerId || digest.senderPeerId === this.engine.localPeerId) {
      return;
    }

    const activeGen = this.engine.getPeerGeneration?.(digest.senderPeerId);
    if (digest.membershipEpoch !== this.engine.epoch) {
      return;
    }
    if (activeGen !== undefined && digest.connectionGeneration !== activeGen) {
      return;
    }

    this.disconnectedPeers.delete(digest.senderPeerId);
    this.connectedPeers.add(digest.senderPeerId);
    if (Number.isInteger(digest.connectionGeneration) && digest.connectionGeneration >= 1) {
      this.lastKnownPeerGenerations.set(digest.senderPeerId, digest.connectionGeneration);
    }

    this.peerKnowledge.set(digest.senderPeerId, {
      peerId: digest.senderPeerId,
      generation: digest.connectionGeneration,
      epoch: digest.membershipEpoch,
      replicationVector: { ...digest.replicationVector },
      snapshotFrontier: { ...(digest.snapshotFrontier ?? {}) },
      lastObservedAt: this.clock.now(),
    });

    this.pruneSatisfiedState();
    this.requeueCoveredExhaustedGapsForDigest(digest);

    // Reactive drain: an eligible supplier might have just advertised needed history
    this.drainQueue();
    this.tryConfirmTransientRecovery();
  }

  /**
   * Enqueues missing sequence ranges for targeted repair.
   * - Deduplicates against local replication frontier.
   * - Trims already satisfied prefixes.
   * - Slices large ranges into contiguous sub-ranges of at most 32 operations.
   * - Suppresses duplicate requests already in flight or already pending.
   */
  public addGaps(
    ranges: ReadonlyArray<MissingSequenceRange>,
    preferredSupplier?: string,
  ): void {
    this.addGapsInternal(ranges, preferredSupplier, false);
  }

  private addGapsInternal(
    ranges: ReadonlyArray<MissingSequenceRange>,
    preferredSupplier: string | undefined,
    markAsRecovery: boolean,
  ): void {
    if (this.disposed) {
      throw new SyncEngineError('DISPOSED', 'Cannot add gaps to disposed repair pipeline');
    }

    const localVector = this.engine.replicationFrontier;

    for (const range of ranges) {
      const currentApplied = localVector[range.originPeerId] ?? 0;

      // 1. Skip if already locally satisfied
      if (range.toSequence <= currentApplied) {
        continue;
      }

      // 2. Trim prefix if partially satisfied
      const effectiveFrom = Math.max(range.fromSequence, currentApplied + 1);
      const effectiveTo = range.toSequence;
      if (effectiveFrom > effectiveTo) {
        continue;
      }

      // 3. Slice into chunks of at most MAX_OPERATIONS_PER_REPAIR_BATCH (32 ops)
      let chunkFrom = effectiveFrom;
      while (chunkFrom <= effectiveTo) {
        const chunkTo = Math.min(
          effectiveTo,
          chunkFrom + MAX_OPERATIONS_PER_REPAIR_BATCH - 1,
        );

        const inserted = this.enqueueGapSlice(
          range.originPeerId,
          chunkFrom,
          chunkTo,
          preferredSupplier,
          markAsRecovery,
        );
        if (!inserted) {
          this.spillCapacityOverflowToExhausted(
            range.originPeerId,
            chunkFrom,
            chunkTo,
            new Set<string>(),
          );
        }

        chunkFrom = chunkTo + 1;
      }
    }

    this.drainQueue();
    this.tryConfirmTransientRecovery();
  }

  /**
   * Internal helper to enqueue a single sliced gap if not already in-flight or pending.
   * Returns true if already represented or inserted cleanly; false if rejected by queue capacity.
   */
  private enqueueGapSlice(
    originPeerId: string,
    fromSequence: number,
    toSequence: number,
    preferredSupplier?: string,
    markAsRecovery = false,
    discoveryDeadlineAt?: number,
  ): boolean {
    // Check if an identical range is already in-flight
    for (const inFlight of this.inFlightRequests.values()) {
      if (
        inFlight.originPeerId === originPeerId &&
        inFlight.fromSequence <= fromSequence &&
        inFlight.toSequence >= toSequence
      ) {
        if (markAsRecovery) {
          inFlight.isRecoveryTask = true;
        }
        return true; // Already actively requested
      }
    }

    // Check if an identical or enclosing range is already pending
    for (const pending of this.pendingGaps) {
      if (
        pending.originPeerId === originPeerId &&
        pending.fromSequence <= fromSequence &&
        pending.toSequence >= toSequence
      ) {
        if (markAsRecovery) {
          pending.isRecoveryTask = true;
        }
        return true; // Already pending
      }
    }

    if (this.pendingGaps.length >= this.maxPendingGaps) {
      return false;
    }

    this.pushPendingGapTask({
      originPeerId,
      fromSequence,
      toSequence,
      preferredSupplier,
      retryCount: 0,
      attemptedSuppliers: new Set<string>(),
      discoveryAttempted: discoveryDeadlineAt !== undefined ? true : undefined,
      discoveryDeadlineAt,
      isRecoveryTask: markAsRecovery || undefined,
    });
    return true;
  }

  private pushPendingGapTask(task: PendingGapTask): void {
    this.pendingGaps.push(task);
  }

  /**
   * Processes inbound OPERATION_BATCH fulfilling an active repair request.
   * - Correlates by batch.requestId.
   * - Clears timeout timer.
   * - Passes batch and genuine AuthenticatedSupplierContext to engine.ingestRepairBatch().
   * - Advances progress and triggers partial-batch slicing if necessary.
   */
  /**
   * Processes inbound OPERATION_BATCH fulfilling an active repair request.
   *
   * STRICT CORRELATION & MANDATORY AUTHENTICATED TRANSPORT CONTEXT:
   * 1. Requires a genuine, unforgeable AuthenticatedSupplierContext registered by trusted transport.
   * 2. Request ID must correlate to an active in-flight request.
   * 3. Session ID must match the active room session and the original request.
   * 4. Membership epoch must match current engine epoch and the original request epoch.
   * 5. Supplier identity in payload must match the requested supplier.
   * 6. Context supplier identity must match the requested supplier.
   * 7. Context connection generation must match the request's dispatch generation AND engine's active generation.
   * 8. Target origin must match the requested origin.
   * 9. Sequence range must be within the requested [fromSequence, toSequence] bounds.
   *
   * Any violation is rejected with REJECTED_INVALID before engine ingestion can occur,
   * guaranteeing that stale, cancelled, duplicate, rogue, or unauthenticated responses cannot mutate engine state.
   */
  public handleRepairBatch(
    batch: OperationBatchPayload,
    context: AuthenticatedSupplierContext,
  ): EngineDecision[] {
    if (this.disposed) {
      throw new SyncEngineError('DISPOSED', 'Cannot handle repair batch on disposed pipeline');
    }

    const now = this.clock.now();

    // 1. Mandatory authenticated supplier transport context check
    if (
      !context ||
      typeof context !== 'object' ||
      !this.engine.isValidSupplierContext(context)
    ) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message:
          'Repair batch rejected: missing or invalid authenticated supplier transport context',
      };
      return [decision];
    }

    // 2. Request correlation check
    if (!batch.requestId || !this.inFlightRequests.has(batch.requestId)) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: request correlation ID '${batch.requestId ?? 'undefined'}' is not an active in-flight request (unknown, expired, cancelled, duplicate, or obsolete)`,
      };
      return [decision];
    }

    const inFlight = this.inFlightRequests.get(batch.requestId)!;

    // 3. Session ID match
    if (batch.sessionId !== this.engine.sessionId || batch.sessionId !== inFlight.sessionId) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: session ID '${batch.sessionId}' does not match expected active session '${this.engine.sessionId}'`,
      };
      return [decision];
    }

    // 4. Membership epoch match
    if (
      batch.membershipEpoch !== this.engine.epoch ||
      batch.membershipEpoch !== inFlight.membershipEpoch
    ) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: membership epoch ${batch.membershipEpoch} does not match active engine epoch ${this.engine.epoch}`,
      };
      return [decision];
    }

    // 5. Supplier identity match
    if (batch.supplierPeerId !== inFlight.supplierPeerId) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: supplierPeerId '${batch.supplierPeerId}' does not match requested supplier '${inFlight.supplierPeerId}'`,
      };
      return [decision];
    }

    // 6. Context supplier consistency check
    if (context.supplierPeerId !== inFlight.supplierPeerId) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: transport context supplier '${context.supplierPeerId}' does not match requested supplier '${inFlight.supplierPeerId}'`,
      };
      return [decision];
    }

    // 7. Context connection generation check (must match dispatch generation AND engine active generation)
    const activeGen = this.engine.getPeerGeneration(inFlight.supplierPeerId);
    if (
      activeGen === undefined ||
      context.connectionGeneration !== inFlight.supplierConnectionGeneration ||
      context.connectionGeneration !== activeGen
    ) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: transport context generation ${context.connectionGeneration} does not match dispatch generation ${inFlight.supplierConnectionGeneration} or active peer generation ${activeGen ?? 'undefined'}`,
      };
      return [decision];
    }

    // 8. Target origin match
    if (batch.originPeerId !== inFlight.originPeerId) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: originPeerId '${batch.originPeerId}' does not match requested origin '${inFlight.originPeerId}'`,
      };
      return [decision];
    }

    // 9. Sequence boundaries check
    if (batch.fromSequence < inFlight.fromSequence || batch.toSequence > inFlight.toSequence) {
      const decision: EngineDecision = {
        accepted: false,
        code: 'REJECTED_INVALID',
        stateVersion: this.engine.getState().stateVersion,
        decidedAt: now,
        message: `Repair batch rejected: sequence range [${batch.fromSequence}, ${batch.toSequence}] extends outside requested range [${inFlight.fromSequence}, ${inFlight.toSequence}]`,
      };
      return [decision];
    }

    // Clear timer and remove from inFlight tracking (synchronous in-process retirement)
    this.clock.clearTimeout(inFlight.timerId);
    this.inFlightRequests.delete(batch.requestId);

    let decisions: EngineDecision[] = [];
    let ingestionError: unknown;

    try {
      // Pass repaired operations directly into the Phase 7.3 capability-gated admission pipeline
      decisions = this.engine.ingestRepairBatch(batch, context);
    } catch (err) {
      ingestionError = err;
      decisions = [
        {
          accepted: false,
          code: 'REJECTED_INVALID',
          stateVersion: this.engine.getState().stateVersion,
          decidedAt: now,
          message: `Ingestion failed: ${err instanceof Error ? err.message : String(err)}`,
        },
      ];
    }

    // Check for sequence collisions or identity conflicts (locks permanent degradation)
    for (const d of decisions) {
      if (
        d.code === 'REJECTED_IDENTITY_CONFLICT' ||
        d.code === 'REJECTED_SEQUENCE_CONFLICT'
      ) {
        this.markPermanentDegradation(d.code);
        return decisions;
      }
    }

    // Evaluate progress against local replication frontier
    const currentSeq = this.engine.replicationFrontier[inFlight.originPeerId] ?? 0;
    const targetEnd = inFlight.toSequence;

    if (currentSeq >= targetEnd) {
      // Completed this range
      this.totalRepairsCompleted++;
    } else {
      // Range is unfulfilled or partially fulfilled (or ingestion failed):
      // Calculate remaining needed range strictly from the actual engine replication frontier
      const neededStart = Math.max(inFlight.fromSequence, currentSeq + 1);
      const neededEnd = inFlight.toSequence;

      if (neededStart <= neededEnd) {
        if (ingestionError !== undefined) {
          // Ingestion threw an unhandled runtime error:
          // Record supplier attempt, consume retry budget, and failover/retry with backoff
          inFlight.attemptedSuppliers.add(inFlight.supplierPeerId);
          this.reEnqueueGapForFailover(
            inFlight.originPeerId,
            neededStart,
            neededEnd,
            inFlight.retryCount,
            inFlight.attemptedSuppliers,
            true,
            inFlight.isRecoveryTask,
            inFlight.discoveryDeadlineAt,
          );
        } else {
          // Legitimate partial progress or buffered forward operations:
          // Unfulfilled range is enqueued for immediate continuation
          const inserted = this.enqueueGapSlice(
            inFlight.originPeerId,
            neededStart,
            neededEnd,
            inFlight.supplierPeerId,
            Boolean(inFlight.isRecoveryTask),
            inFlight.discoveryDeadlineAt,
          );
          if (!inserted) {
            this.spillCapacityOverflowToExhausted(
              inFlight.originPeerId,
              neededStart,
              neededEnd,
              new Set(inFlight.attemptedSuppliers),
            );
          }
        }
      }
    }

    // If repair batch operations buffered due to missing causal dependencies, surface & track them
    if (decisions.some((d) => d.code === 'BUFFERED_PENDING_DEPENDENCY')) {
      const pendingDeps = this.engine.getPendingGaps?.() ?? [];
      for (const dep of pendingDeps) {
        if (inFlight.isRecoveryTask) {
          this.addRecoveryTarget(dep.originPeerId, dep.fromSequence, dep.toSequence);
        }
        let chunkFrom = dep.fromSequence;
        while (chunkFrom <= dep.toSequence) {
          const chunkTo = Math.min(dep.toSequence, chunkFrom + MAX_OPERATIONS_PER_REPAIR_BATCH - 1);
          const inserted = this.enqueueGapSlice(
            dep.originPeerId,
            chunkFrom,
            chunkTo,
            undefined,
            Boolean(inFlight.isRecoveryTask),
          );
          if (!inserted) {
            this.spillCapacityOverflowToExhausted(
              dep.originPeerId,
              chunkFrom,
              chunkTo,
              new Set<string>(),
            );
          }
          chunkFrom = chunkTo + 1;
        }
      }
    }

    this.pruneSatisfiedState();
    this.drainQueue();
    this.tryConfirmTransientRecovery();
    return decisions;
  }

  /**
   * Handles an explicit REPAIR_REJECTED response from a supplier.
   *
   * STRICT CORRELATION & MANDATORY AUTHENTICATED TRANSPORT CONTEXT:
   * 1. Requires a genuine, unforgeable AuthenticatedSupplierContext registered by trusted transport.
   * 2. Rejection request ID must correlate to an active in-flight request.
   * 3. Session ID must match the active room session and the original request.
   * 4. Supplier identity in payload must match the requested supplier.
   * 5. Context supplier identity must match the requested supplier.
   * 6. Context connection generation must match the request's dispatch generation AND engine's active generation.
   * 7. Target origin and sequence range must exactly match the requested bounds.
   *
   * Drops uncoordinated, unauthenticated, mismatched, or obsolete rejections without
   * triggering retries, failovers, backoff, or mutating peer knowledge.
   */
  public handleRepairRejected(
    rejection: RepairRejectedPayload,
    context: AuthenticatedSupplierContext,
  ): void {
    if (this.disposed) return;

    // 1. Mandatory authenticated supplier transport context check
    if (
      !context ||
      typeof context !== 'object' ||
      !this.engine.isValidSupplierContext(context)
    ) {
      return; // Dropped: unauthenticated, missing, or fabricated supplier transport context
    }

    // 2. Request correlation check
    if (!rejection.requestId || !this.inFlightRequests.has(rejection.requestId)) {
      return; // Unknown, expired, cancelled, duplicate, or obsolete request; drop immediately
    }

    const inFlight = this.inFlightRequests.get(rejection.requestId)!;

    // 3. Validate correlation invariants, peer identity, and active connection generation
    const activeGen = this.engine.getPeerGeneration(inFlight.supplierPeerId);
    if (
      rejection.sessionId !== this.engine.sessionId ||
      rejection.sessionId !== inFlight.sessionId ||
      rejection.supplierPeerId !== inFlight.supplierPeerId ||
      context.supplierPeerId !== inFlight.supplierPeerId ||
      context.connectionGeneration !== inFlight.supplierConnectionGeneration ||
      context.connectionGeneration !== activeGen ||
      activeGen === undefined ||
      rejection.targetOriginPeerId !== inFlight.originPeerId ||
      rejection.fromSequence !== inFlight.fromSequence ||
      rejection.toSequence !== inFlight.toSequence
    ) {
      return; // Dropped: response does not correlate, peer mismatch, or stale/obsolete generation
    }

    this.clock.clearTimeout(inFlight.timerId);
    this.inFlightRequests.delete(rejection.requestId);

    inFlight.attemptedSuppliers.add(rejection.supplierPeerId);

    switch (rejection.reason) {
      case 'OUTSIDE_HORIZON': {
        // Supplier has compacted this history into base snapshot.
        // Update snapshot frontier knowledge for this supplier.
        const supplierKnow = this.peerKnowledge.get(rejection.supplierPeerId);
        if (supplierKnow) {
          const retained = rejection.retainedHorizonSequence ?? rejection.fromSequence;
          supplierKnow.snapshotFrontier[rejection.targetOriginPeerId] = Math.max(
            supplierKnow.snapshotFrontier[rejection.targetOriginPeerId] ?? 0,
            retained,
          );
        }

        // Check if other eligible suppliers exist now
        const hasAlternative = this.hasEligibleSupplier(inFlight);
        if (!hasAlternative) {
          const retainedHorizon = rejection.retainedHorizonSequence ?? 0;
          // If connected unobserved peers exist and discovery hasn't been exhausted, wait bounded grace period
          if (this.hasUnobservedActivePeer(inFlight)) {
            const deadline =
              inFlight.discoveryDeadlineAt ?? this.clock.now() + this.supplierDiscoveryGraceMs;
            const discoveryTask: PendingGapTask = {
              originPeerId: inFlight.originPeerId,
              fromSequence: inFlight.fromSequence,
              toSequence: inFlight.toSequence,
              retryCount: inFlight.retryCount,
              attemptedSuppliers: new Set(inFlight.attemptedSuppliers),
              awaitingDiscovery: true,
              discoveryAttempted: true,
              discoveryDeadlineAt: deadline,
              discoveryFailureReason: 'HISTORY_HORIZON_EXCEEDED',
              discoveryHighestRetainedSequence: retainedHorizon,
              isRecoveryTask: inFlight.isRecoveryTask,
            };
            if (this.pendingGaps.length >= this.maxPendingGaps) {
              this.exhaustGapRange(
                discoveryTask.originPeerId,
                discoveryTask.fromSequence,
                discoveryTask.toSequence,
                discoveryTask.attemptedSuppliers,
                'HISTORY_HORIZON_EXCEEDED',
                retainedHorizon,
              );
              this.tryConfirmTransientRecovery();
              return;
            }
            this.pushPendingGapTask(discoveryTask);
            this.rescheduleDiscoveryTimer();
            return;
          }

          this.exhaustGapRange(
            inFlight.originPeerId,
            inFlight.fromSequence,
            inFlight.toSequence,
            inFlight.attemptedSuppliers,
            'HISTORY_HORIZON_EXCEEDED',
            retainedHorizon,
          );
          this.tryConfirmTransientRecovery();
          return;
        }

        // Failover to next eligible supplier
        this.reEnqueueForFailover(inFlight, false);
        break;
      }

      case 'ORIGIN_UNKNOWN': {
        // Supplier has never observed this origin peer
        this.reEnqueueForFailover(inFlight, false);
        break;
      }

      case 'RATE_LIMITED':
      case 'BUSY': {
        // Supplier is congested; back off before retrying or prefer another supplier
        this.reEnqueueForFailover(inFlight, true);
        break;
      }

      case 'EPOCH_MISMATCH': {
        // Supplier on different epoch; failover
        this.reEnqueueForFailover(inFlight, false);
        break;
      }
    }

    this.drainQueue();
  }

  /**
   * Cleans up tracking when a peer disconnects.
   * Cancels in-flight requests to that peer and immediately fails over.
   */
  public onPeerDisconnected(peerId: string): void {
    if (this.disposed) return;

    this.connectedPeers.delete(peerId);
    this.disconnectedPeers.add(peerId);
    const engineGen = this.engine.getPeerGeneration?.(peerId);
    if (engineGen !== undefined && engineGen >= 1) {
      this.lastKnownPeerGenerations.set(peerId, engineGen);
    }
    this.peerKnowledge.delete(peerId);

    // Failover all in-flight requests that were directed to this departing peer
    for (const [reqId, inFlight] of Array.from(this.inFlightRequests.entries())) {
      if (inFlight.supplierPeerId === peerId) {
        this.clock.clearTimeout(inFlight.timerId);
        this.inFlightRequests.delete(reqId);
        inFlight.attemptedSuppliers.add(peerId);
        this.reEnqueueForFailover(inFlight, false);
      }
    }

    this.drainQueue();
    this.tryConfirmTransientRecovery();
  }

  /**
   * Records peer readiness when transport reaches CONNECTED.
   * Only genuine disconnect->reconnect transitions clear stale attemptedSuppliers history;
   * duplicate CONNECTED notifications while already connected preserve retry/attempt state.
   */
  public onPeerConnected(peerId: string, generation: number): void {
    if (this.disposed || peerId === this.engine.localPeerId) return;
    if (!Number.isInteger(generation) || generation < 1) return;

    const wasDisconnected = this.disconnectedPeers.delete(peerId);
    this.connectedPeers.add(peerId);
    const know = this.peerKnowledge.get(peerId);
    if (know && know.generation !== generation) {
      this.peerKnowledge.delete(peerId);
    }

    this.lastKnownPeerGenerations.set(peerId, generation);

    if (wasDisconnected) {
      this.clearPeerFromAttemptedSuppliers(peerId);
    }

    this.drainQueue();
    this.tryConfirmTransientRecovery();
  }

  /**
   * Invalidates and fails over in-flight requests bound to an obsolete supplier connection generation.
   */
  public onPeerGenerationChanged(
    peerId: string,
    newGeneration: number,
    previousGeneration?: number,
  ): void {
    if (this.disposed || peerId === this.engine.localPeerId) return;
    if (!Number.isInteger(newGeneration) || newGeneration < 1) return;

    const prevTrackedGen = this.lastKnownPeerGenerations.get(peerId);
    const know = this.peerKnowledge.get(peerId);
    let hasObsoleteInFlight = false;
    for (const req of this.inFlightRequests.values()) {
      if (req.supplierPeerId === peerId && req.supplierConnectionGeneration !== newGeneration) {
        hasObsoleteInFlight = true;
        break;
      }
    }

    // 1. Idempotent guard: already observed and committed to `newGeneration`
    if (
      prevTrackedGen === newGeneration &&
      (know === undefined || know.generation === newGeneration) &&
      !hasObsoleteInFlight
    ) {
      return;
    }

    // 2. Explicit same-generation guard: upstream adapter/engine confirms no transition occurred
    if (
      previousGeneration !== undefined &&
      previousGeneration === newGeneration &&
      !hasObsoleteInFlight &&
      (know === undefined || know.generation === newGeneration)
    ) {
      if (prevTrackedGen === undefined) {
        this.lastKnownPeerGenerations.set(peerId, newGeneration);
      }
      return;
    }

    const actualChange =
      (previousGeneration !== undefined && previousGeneration !== newGeneration) ||
      (prevTrackedGen !== undefined && prevTrackedGen !== newGeneration) ||
      (know !== undefined && know.generation !== newGeneration) ||
      hasObsoleteInFlight;

    this.lastKnownPeerGenerations.set(peerId, newGeneration);

    if (!actualChange) {
      return;
    }

    if (know && know.generation !== newGeneration) {
      this.peerKnowledge.delete(peerId);
    }

    // Invalidate and failover any in-flight requests that were dispatched to this peer under an older generation
    for (const [reqId, inFlight] of Array.from(this.inFlightRequests.entries())) {
      if (
        inFlight.supplierPeerId === peerId &&
        inFlight.supplierConnectionGeneration !== newGeneration
      ) {
        this.clock.clearTimeout(inFlight.timerId);
        this.inFlightRequests.delete(reqId);
        inFlight.attemptedSuppliers.add(peerId);
        this.reEnqueueForFailover(inFlight, false);
      }
    }

    // New generation allows retrying peer once it provides a fresh new-generation digest
    this.clearPeerFromAttemptedSuppliers(peerId);

    this.drainQueue();
    this.tryConfirmTransientRecovery();
  }

  /**
   * Cancels all active in-flight requests and timers upon membership epoch transition.
   */
  public onEpochTransition(_newEpoch: number): void {
    if (this.disposed) return;

    if (this.discoveryTimerId !== undefined) {
      this.clock.clearTimeout(this.discoveryTimerId);
      this.discoveryTimerId = undefined;
    }

    // 1. Cancel all active in-flight timers and purge requests
    for (const inFlight of this.inFlightRequests.values()) {
      this.clock.clearTimeout(inFlight.timerId);
    }
    this.inFlightRequests.clear();

    // 2. Clear all backoff timers and cancel queued pending gaps from old epoch
    for (const pending of this.pendingGaps) {
      if (pending.backoffTimerId !== undefined) {
        this.clock.clearTimeout(pending.backoffTimerId);
        pending.backoffTimerId = undefined;
      }
    }
    this.pendingGaps.length = 0;
    this.recoveryTargets.clear();
  }

  /**
   * Hooks engine-owned operation outcomes (M3-R3) so integrity conflicts lock permanent
   * degradation and out-of-band pending-dependency drains can confirm recovery immediately.
   */
  public notifyOperationOutcome(outcome: {
    readonly source: 'REPAIR_BATCH' | 'PENDING_DRAIN';
    readonly code: EngineDecision['code'];
  }): void {
    if (this.disposed) return;

    if (
      outcome.code === 'REJECTED_IDENTITY_CONFLICT' ||
      outcome.code === 'REJECTED_SEQUENCE_CONFLICT'
    ) {
      this.markPermanentDegradation(outcome.code);
      return;
    }

    if (
      outcome.source === 'PENDING_DRAIN' &&
      (outcome.code === 'APPLIED' || outcome.code === 'NO_OP' || outcome.code === 'SUPERSEDED')
    ) {
      this.pruneSatisfiedState();
      this.tryConfirmTransientRecovery();
    }
  }

  /**
   * Diagnostic telemetry status.
   */
  public getStatus(): RepairPipelineStatus {
    return {
      activeRequestsCount: this.inFlightRequests.size,
      pendingGapsCount: this.pendingGaps.length,
      totalRepairsCompleted: this.totalRepairsCompleted,
      totalRepairsFailed: this.totalRepairsFailed,
      degraded: this.degraded,
      degradedReason: this.degradedReason,
      recoveryInProgress: this.degraded && !this.permanentDegraded && this.hasActiveRecoveryWork(),
    };
  }

  /**
   * Disposes the pipeline and clears all active timers.
   */
  public dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.unregisterGenListener?.();
    this.unregisterOutcomeListener?.();

    if (this.discoveryTimerId !== undefined) {
      this.clock.clearTimeout(this.discoveryTimerId);
      this.discoveryTimerId = undefined;
    }

    for (const inFlight of this.inFlightRequests.values()) {
      this.clock.clearTimeout(inFlight.timerId);
    }
    this.inFlightRequests.clear();

    for (const pending of this.pendingGaps) {
      if (pending.backoffTimerId !== undefined) {
        this.clock.clearTimeout(pending.backoffTimerId);
        pending.backoffTimerId = undefined;
      }
    }
    this.pendingGaps.length = 0;
    this.peerKnowledge.clear();
    this.connectedPeers.clear();
    this.disconnectedPeers.clear();
    this.exhaustedGaps.clear();
    this.recoveryTargets.clear();
  }

  /**
   * Re-enqueues an unfulfilled sequence range for failover or retry with bounded retries.
   */
  private reEnqueueGapForFailover(
    originPeerId: string,
    fromSequence: number,
    toSequence: number,
    currentRetryCount: number,
    attemptedSuppliers: Set<string>,
    withBackoff: boolean,
    isRecoveryTask?: boolean,
    discoveryDeadlineAt?: number,
  ): void {
    const currentApplied = this.engine.replicationFrontier[originPeerId] ?? 0;
    if (toSequence <= currentApplied) {
      return; // Already locally satisfied
    }
    fromSequence = Math.max(fromSequence, currentApplied + 1);

    const nextRetryCount = currentRetryCount + 1;

    if (nextRetryCount > this.maxRetries) {
      this.exhaustGapRange(
        originPeerId,
        fromSequence,
        toSequence,
        attemptedSuppliers,
        'MAX_RETRIES_EXCEEDED',
        0,
      );
      this.tryConfirmTransientRecovery();
      return;
    }

    // Check if an identical or enclosing range is already pending
    for (const pending of this.pendingGaps) {
      if (
        pending.originPeerId === originPeerId &&
        pending.fromSequence <= fromSequence &&
        pending.toSequence >= toSequence
      ) {
        if (isRecoveryTask) {
          pending.isRecoveryTask = true;
        }
        return; // Already pending
      }
    }

    if (this.pendingGaps.length >= this.maxPendingGaps) {
      this.spillCapacityOverflowToExhausted(
        originPeerId,
        fromSequence,
        toSequence,
        attemptedSuppliers,
      );
      return;
    }

    const task: PendingGapTask = {
      originPeerId,
      fromSequence,
      toSequence,
      retryCount: nextRetryCount,
      attemptedSuppliers,
      discoveryAttempted: discoveryDeadlineAt !== undefined ? true : undefined,
      discoveryDeadlineAt,
      isRecoveryTask,
    };

    if (withBackoff) {
      const delayMs = this.backoffBaseMs * Math.pow(2, nextRetryCount - 1);
      task.backoffTimerId = this.clock.setTimeout(() => {
        task.backoffTimerId = undefined;
        this.drainQueue();
        this.tryConfirmTransientRecovery();
      }, delayMs);
    }

    this.pendingGaps.unshift(task); // Re-queue at head for priority failover
  }

  /**
   * Re-enqueues an in-flight request for failover or retry.
   */
  private reEnqueueForFailover(
    inFlight: InFlightRepairRequest,
    withBackoff: boolean,
  ): void {
    this.reEnqueueGapForFailover(
      inFlight.originPeerId,
      inFlight.fromSequence,
      inFlight.toSequence,
      inFlight.retryCount,
      inFlight.attemptedSuppliers,
      withBackoff,
      inFlight.isRecoveryTask,
      inFlight.discoveryDeadlineAt,
    );
  }

  /**
   * Handles timeout of an in-flight repair request (1500ms).
   */
  private handleRequestTimeout(requestId: string): void {
    if (this.disposed) return;

    const inFlight = this.inFlightRequests.get(requestId);
    if (!inFlight) return;

    this.inFlightRequests.delete(requestId);
    inFlight.attemptedSuppliers.add(inFlight.supplierPeerId);

    // Timeout triggers failover to next eligible supplier with backoff
    this.reEnqueueForFailover(inFlight, true);
    this.drainQueue();
    this.tryConfirmTransientRecovery();
  }

  /**
   * Checks whether at least one connected, active peer exists without valid
   * current-epoch and current-generation digest knowledge for this task.
   */
  private hasUnobservedActivePeer(task: {
    retryCount: number;
    attemptedSuppliers: Set<string>;
  }): boolean {
    const activePeers = this.engine.getActivePeerGenerations();
    for (const [peerId, gen] of activePeers.entries()) {
      if (peerId === this.engine.localPeerId) continue;
      if (gen < 1) continue;
      if (this.disconnectedPeers.has(peerId)) continue;
      if (task.attemptedSuppliers.has(peerId)) continue;
      if (task.retryCount > 0 && !this.connectedPeers.has(peerId)) continue;

      const know = this.peerKnowledge.get(peerId);
      if (!know || know.epoch !== this.engine.epoch || know.generation !== gen) {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks whether at least one eligible supplier exists for the given task.
   */
  private hasEligibleSupplier(task: {
    originPeerId: string;
    fromSequence: number;
    toSequence: number;
    attemptedSuppliers: Set<string>;
  }): boolean {
    const activePeers = this.engine.getActivePeerGenerations();

    for (const [peerId, gen] of activePeers.entries()) {
      if (peerId === this.engine.localPeerId) continue;
      if (gen < 1) continue;
      if (this.disconnectedPeers.has(peerId)) continue;
      if (task.attemptedSuppliers.has(peerId)) continue;

      const know = this.peerKnowledge.get(peerId);
      if (!know || know.epoch !== this.engine.epoch || know.generation !== gen) continue;

      const peerFrontier = know.replicationVector[task.originPeerId] ?? 0;
      if (peerFrontier < task.toSequence) continue;

      const snapFrontier = know.snapshotFrontier[task.originPeerId] ?? 0;
      if (task.fromSequence <= snapFrontier) continue;

      return true;
    }

    return false;
  }

  /**
   * Selects the best eligible supplier conforming strictly to Architecture §4.2:
   * 1. Active authorized connection (generation in peerGenerations, not disconnected).
   * 2. Valid current-epoch, current-generation digest knowledge.
   * 3. Sufficient replication frontier (V_S[origin] >= toSeq).
   * 4. Uncompacted range (fromSeq > snapshotFrontier[origin]).
   * 5. Concurrency limit (active in-flight requests < 2).
   * 6. Ranking: Author preference first, then minimum SRTT.
   */
  private selectSupplier(task: PendingGapTask): string | undefined {
    const activePeers = this.engine.getActivePeerGenerations();
    const eligible: string[] = [];

    // Count in-flight requests per peer
    const inFlightPerPeer = new Map<string, number>();
    for (const req of this.inFlightRequests.values()) {
      inFlightPerPeer.set(
        req.supplierPeerId,
        (inFlightPerPeer.get(req.supplierPeerId) ?? 0) + 1,
      );
    }

    for (const [peerId, gen] of activePeers.entries()) {
      if (peerId === this.engine.localPeerId) continue;
      if (gen < 1) continue;
      if (this.disconnectedPeers.has(peerId)) continue;
      if (task.attemptedSuppliers.has(peerId)) continue;

      const currentActive = inFlightPerPeer.get(peerId) ?? 0;
      if (currentActive >= this.maxConcurrentPerPeer) continue;

      const know = this.peerKnowledge.get(peerId);
      if (!know || know.epoch !== this.engine.epoch || know.generation !== gen) continue;

      // 1. Sufficient replication frontier
      const peerFrontier = know.replicationVector[task.originPeerId] ?? 0;
      if (peerFrontier < task.toSequence) continue;

      // 2. Uncompacted range
      const snapFrontier = know.snapshotFrontier[task.originPeerId] ?? 0;
      if (task.fromSequence <= snapFrontier) continue;

      eligible.push(peerId);
    }

    if (eligible.length === 0) {
      return undefined;
    }

    // Author preference: if author is eligible, select author
    if (eligible.includes(task.originPeerId)) {
      return task.originPeerId;
    }

    // Preferred supplier if set and eligible
    if (task.preferredSupplier && eligible.includes(task.preferredSupplier)) {
      return task.preferredSupplier;
    }

    // RTT-weighted ranking: select candidate with minimum SRTT
    if (this.rttProvider && eligible.length > 1) {
      eligible.sort((a, b) => {
        const rttA = this.rttProvider!(a) ?? Number.MAX_SAFE_INTEGER;
        const rttB = this.rttProvider!(b) ?? Number.MAX_SAFE_INTEGER;
        return rttA - rttB;
      });
    }

    return eligible[0];
  }

  /**
   * Drains the pending gap queue, dispatching requests up to concurrency limits.
   */
  private drainQueue(): void {
    if (this.disposed) return;

    const localVector = this.engine.replicationFrontier;
    const deferredInThisPass = new Set<PendingGapTask>();
    const now = this.clock.now();

    while (
      this.pendingGaps.length > 0 &&
      this.inFlightRequests.size < this.maxConcurrentTotal
    ) {
      const taskIndex = this.pendingGaps.findIndex(
        (t) => t.backoffTimerId === undefined && !deferredInThisPass.has(t),
      );
      if (taskIndex === -1) break;

      const task = this.pendingGaps[taskIndex]!;

      // 1. Verify if already satisfied while waiting in queue
      const currentApplied = localVector[task.originPeerId] ?? 0;
      if (task.toSequence <= currentApplied) {
        this.pendingGaps.splice(taskIndex, 1);
        continue;
      }
      if (task.fromSequence <= currentApplied) {
        task.fromSequence = currentApplied + 1;
      }

      // 2. Select eligible supplier
      const supplierPeerId = this.selectSupplier(task);
      if (!supplierPeerId) {
        const hasAlternative = this.hasEligibleSupplier(task);
        if (!hasAlternative) {
          const canAwaitDiscovery =
            !task.discoveryAttempted ||
            (task.awaitingDiscovery === true &&
              task.discoveryDeadlineAt !== undefined &&
              task.discoveryDeadlineAt > now);

          if (canAwaitDiscovery && this.hasUnobservedActivePeer(task)) {
            if (!task.discoveryAttempted) {
              task.discoveryAttempted = true;
              task.awaitingDiscovery = true;
              task.discoveryDeadlineAt =
                task.discoveryDeadlineAt ?? now + this.supplierDiscoveryGraceMs;
              task.discoveryFailureReason =
                task.discoveryFailureReason ?? 'NO_ELIGIBLE_REPAIR_SUPPLIER';
              task.discoveryHighestRetainedSequence =
                task.discoveryHighestRetainedSequence ?? 0;
            }
            deferredInThisPass.add(task);
            continue;
          }

          // Exhaust this pending task (no eligible or unobserved supplier remaining)
          this.pendingGaps.splice(taskIndex, 1);
          task.awaitingDiscovery = false;
          this.exhaustGapRange(
            task.originPeerId,
            task.fromSequence,
            task.toSequence,
            task.attemptedSuppliers,
            task.discoveryFailureReason ?? 'NO_ELIGIBLE_REPAIR_SUPPLIER',
            task.discoveryHighestRetainedSequence ?? 0,
          );
          continue;
        }

        // Eligible supplier exists but is busy at concurrency limit
        deferredInThisPass.add(task);
        continue;
      }

      task.awaitingDiscovery = false;

      // Remove task from pending queue
      this.pendingGaps.splice(taskIndex, 1);

      // Generate UUID v4 request identifier
      const requestId = generateUUIDv4();

      const supplierGen = this.engine.getPeerGeneration(supplierPeerId);
      if (supplierGen === undefined || supplierGen < 1) {
        this.pendingGaps.splice(taskIndex, 0, task);
        break;
      }

      this.lastKnownPeerGenerations.set(supplierPeerId, supplierGen);

      const requestPayload: RepairRequestPayload = {
        requestId,
        sessionId: this.engine.sessionId,
        requesterPeerId: this.engine.localPeerId,
        targetOriginPeerId: task.originPeerId,
        originPeerId: task.originPeerId,
        fromSequence: task.fromSequence,
        toSequence: task.toSequence,
        membershipEpoch: this.engine.epoch,
      };

      // Set timeout timer
      const timerId = this.clock.setTimeout(() => {
        this.handleRequestTimeout(requestId);
      }, this.timeoutMs);

      task.attemptedSuppliers.add(supplierPeerId);

      const inFlight: InFlightRepairRequest = {
        requestId,
        sessionId: this.engine.sessionId,
        supplierPeerId,
        supplierConnectionGeneration: supplierGen,
        originPeerId: task.originPeerId,
        fromSequence: task.fromSequence,
        toSequence: task.toSequence,
        membershipEpoch: this.engine.epoch,
        sentAtMonotonic: now,
        timerId,
        retryCount: task.retryCount,
        attemptedSuppliers: task.attemptedSuppliers,
        discoveryDeadlineAt: task.discoveryDeadlineAt,
        isRecoveryTask: task.isRecoveryTask,
      };

      this.inFlightRequests.set(requestId, inFlight);

      // Transmit unicast request via transport callback
      try {
        this.callbacks.onSendRepairRequest?.(supplierPeerId, requestPayload);
      } catch {
        // Transport failure handled on next tick or timeout
      }
    }

    this.rescheduleDiscoveryTimer();
  }

  private rescheduleDiscoveryTimer(): void {
    if (this.disposed) return;

    if (this.discoveryTimerId !== undefined) {
      this.clock.clearTimeout(this.discoveryTimerId);
      this.discoveryTimerId = undefined;
    }

    let minDeadline: number | undefined;
    for (const task of this.pendingGaps) {
      if (task.awaitingDiscovery && task.discoveryDeadlineAt !== undefined) {
        if (minDeadline === undefined || task.discoveryDeadlineAt < minDeadline) {
          minDeadline = task.discoveryDeadlineAt;
        }
      }
    }

    if (minDeadline === undefined) return;

    const delayMs = Math.max(0, minDeadline - this.clock.now());
    this.discoveryTimerId = this.clock.setTimeout(() => {
      this.discoveryTimerId = undefined;
      this.handleDiscoveryTimeout();
    }, delayMs);
  }

  private handleDiscoveryTimeout(): void {
    if (this.disposed) return;

    this.pruneSatisfiedState();
    const now = this.clock.now();

    for (let i = this.pendingGaps.length - 1; i >= 0; i--) {
      const task = this.pendingGaps[i]!;
      if (
        task.awaitingDiscovery &&
        task.discoveryDeadlineAt !== undefined &&
        task.discoveryDeadlineAt <= now
      ) {
        task.awaitingDiscovery = false;
        if (!this.selectSupplier(task) && !this.hasEligibleSupplier(task)) {
          this.pendingGaps.splice(i, 1);
          if (task.backoffTimerId !== undefined) {
            this.clock.clearTimeout(task.backoffTimerId);
            task.backoffTimerId = undefined;
          }
          this.exhaustGapRange(
            task.originPeerId,
            task.fromSequence,
            task.toSequence,
            task.attemptedSuppliers,
            task.discoveryFailureReason ?? 'NO_ELIGIBLE_REPAIR_SUPPLIER',
            task.discoveryHighestRetainedSequence ?? 0,
          );
        }
      }
    }

    this.drainQueue();
    this.rescheduleDiscoveryTimer();
    this.tryConfirmTransientRecovery();
  }

  private markPermanentDegradation(code: string): void {
    this.permanentDegraded = true;
    this.degraded = true;
    this.degradedReason = code;
  }

  private exhaustGapRange(
    originPeerId: string,
    fromSequence: number,
    toSequence: number,
    attemptedSuppliers: Set<string>,
    reason: ExhaustedReason,
    highestRetainedSequence: number,
  ): void {
    const currentApplied = this.engine.replicationFrontier[originPeerId] ?? 0;
    if (toSequence <= currentApplied) {
      return;
    }
    const effectiveFrom = Math.max(fromSequence, currentApplied + 1);
    this.recordExhaustedRange(
      originPeerId,
      effectiveFrom,
      toSequence,
      attemptedSuppliers,
      reason,
      highestRetainedSequence,
    );
    this.subtractRangeFromRecoveryTargets(originPeerId, effectiveFrom, toSequence);
    this.totalRepairsFailed++;
    if (!this.permanentDegraded) {
      this.degraded = true;
      this.degradedReason = reason;
    }
    this.callbacks.onHistoryExhausted?.({
      originPeerId,
      missingSequence: effectiveFrom,
      highestRetainedSequence,
    });
  }

  private spillCapacityOverflowToExhausted(
    originPeerId: string,
    fromSequence: number,
    toSequence: number,
    attemptedSuppliers: Set<string>,
  ): void {
    const currentApplied = this.engine.replicationFrontier[originPeerId] ?? 0;
    if (toSequence <= currentApplied) return;
    const effectiveFrom = Math.max(fromSequence, currentApplied + 1);
    this.recordExhaustedRange(
      originPeerId,
      effectiveFrom,
      toSequence,
      attemptedSuppliers,
      'REPAIR_QUEUE_CAPACITY_EXCEEDED',
      0,
    );
    this.subtractRangeFromRecoveryTargets(originPeerId, effectiveFrom, toSequence);
    if (!this.permanentDegraded) {
      this.degraded = true;
      this.degradedReason = 'REPAIR_QUEUE_CAPACITY_EXCEEDED';
    }
  }

  private recordExhaustedRange(
    originPeerId: string,
    fromSequence: number,
    toSequence: number,
    attemptedSuppliers: Set<string>,
    reason: ExhaustedReason,
    highestRetainedSequence: number,
  ): void {
    if (fromSequence > toSequence) return;
    const existing = this.exhaustedGaps.get(originPeerId) ?? [];
    const combined: ExhaustedRangeEntry[] = [
      ...existing,
      {
        fromSequence,
        toSequence,
        attemptedSuppliers: new Set(attemptedSuppliers),
        reason,
        highestRetainedSequence,
      },
    ].sort((a, b) => a.fromSequence - b.fromSequence);

    const merged: ExhaustedRangeEntry[] = [];
    for (const item of combined) {
      const prev = merged[merged.length - 1];
      if (prev && item.fromSequence <= prev.toSequence + 1) {
        prev.toSequence = Math.max(prev.toSequence, item.toSequence);
        for (const s of item.attemptedSuppliers) {
          prev.attemptedSuppliers.add(s);
        }
        prev.reason = item.reason;
        prev.highestRetainedSequence = Math.max(
          prev.highestRetainedSequence,
          item.highestRetainedSequence,
        );
      } else {
        merged.push(item);
      }
    }
    this.exhaustedGaps.set(originPeerId, merged);
  }

  private addRecoveryTarget(originPeerId: string, fromSequence: number, toSequence: number): void {
    if (fromSequence > toSequence) return;
    const existing = this.recoveryTargets.get(originPeerId) ?? [];
    this.recoveryTargets.set(
      originPeerId,
      mergeSortedIntervals([...existing, { fromSequence, toSequence }]),
    );
  }

  private subtractRangeFromRecoveryTargets(
    originPeerId: string,
    fromSequence: number,
    toSequence: number,
  ): void {
    const existing = this.recoveryTargets.get(originPeerId);
    if (!existing) return;
    const next: SequenceInterval[] = [];
    for (const interval of existing) {
      next.push(
        ...subtractIntervals(interval.fromSequence, interval.toSequence, [
          { fromSequence, toSequence },
        ]),
      );
    }
    if (next.length === 0) {
      this.recoveryTargets.delete(originPeerId);
    } else {
      this.recoveryTargets.set(originPeerId, next);
    }
  }

  private clearPeerFromAttemptedSuppliers(peerId: string): void {
    for (const pending of this.pendingGaps) {
      pending.attemptedSuppliers.delete(peerId);
    }
    for (const inFlight of this.inFlightRequests.values()) {
      inFlight.attemptedSuppliers.delete(peerId);
    }
    for (const entries of this.exhaustedGaps.values()) {
      for (const entry of entries) {
        entry.attemptedSuppliers.delete(peerId);
      }
    }
  }

  private requeueCoveredExhaustedGapsForDigest(digest: StateDigestPayload): void {
    if (this.exhaustedGaps.size === 0) return;

    for (const originPeerId of Array.from(this.exhaustedGaps.keys())) {
      const entries = this.exhaustedGaps.get(originPeerId);
      if (!entries || entries.length === 0) {
        this.exhaustedGaps.delete(originPeerId);
        continue;
      }

      const peerFrontier = digest.replicationVector[originPeerId] ?? 0;
      const snapFrontier = digest.snapshotFrontier?.[originPeerId] ?? 0;
      const currentApplied = this.engine.replicationFrontier[originPeerId] ?? 0;

      for (const entry of [...entries]) {
        const currentList = this.exhaustedGaps.get(originPeerId) ?? [];
        const entryIdx = currentList.indexOf(entry);
        if (entryIdx === -1) continue;

        if (entry.toSequence <= currentApplied) {
          currentList.splice(entryIdx, 1);
          if (currentList.length === 0) this.exhaustedGaps.delete(originPeerId);
          continue;
        }
        if (entry.fromSequence <= currentApplied) {
          entry.fromSequence = currentApplied + 1;
        }

        if (entry.attemptedSuppliers.has(digest.senderPeerId)) {
          continue;
        }
        if (peerFrontier < entry.fromSequence || entry.fromSequence <= snapFrontier) {
          continue;
        }

        const coveredFrom = entry.fromSequence;
        const coveredTo = Math.min(entry.toSequence, peerFrontier);
        const entryFrom = entry.fromSequence;
        const entryTo = entry.toSequence;

        const newlyPushedTasks: PendingGapTask[] = [];
        const modifiedRecoveryFlags: Array<{
          target: PendingGapTask | InFlightRepairRequest;
          previousValue: boolean | undefined;
        }> = [];
        const representedIntervals: SequenceInterval[] = [];

        try {
          let chunkFrom = coveredFrom;
          let capacityReached = false;

          while (chunkFrom <= coveredTo && !capacityReached) {
            const chunkTo = Math.min(
              coveredTo,
              chunkFrom + MAX_OPERATIONS_PER_REPAIR_BATCH - 1,
            );

            const existingOverlaps: SequenceInterval[] = [];
            for (const inFlight of this.inFlightRequests.values()) {
              if (
                inFlight.originPeerId === originPeerId &&
                inFlight.fromSequence <= chunkTo &&
                inFlight.toSequence >= chunkFrom
              ) {
                if (!inFlight.isRecoveryTask) {
                  modifiedRecoveryFlags.push({
                    target: inFlight,
                    previousValue: inFlight.isRecoveryTask,
                  });
                  inFlight.isRecoveryTask = true;
                }
                existingOverlaps.push({
                  fromSequence: Math.max(chunkFrom, inFlight.fromSequence),
                  toSequence: Math.min(chunkTo, inFlight.toSequence),
                });
              }
            }
            for (const pending of this.pendingGaps) {
              if (
                pending.originPeerId === originPeerId &&
                pending.fromSequence <= chunkTo &&
                pending.toSequence >= chunkFrom
              ) {
                if (!pending.isRecoveryTask) {
                  modifiedRecoveryFlags.push({
                    target: pending,
                    previousValue: pending.isRecoveryTask,
                  });
                  pending.isRecoveryTask = true;
                }
                existingOverlaps.push({
                  fromSequence: Math.max(chunkFrom, pending.fromSequence),
                  toSequence: Math.min(chunkTo, pending.toSequence),
                });
              }
            }

            const uncoveredSlices = subtractIntervals(chunkFrom, chunkTo, existingOverlaps);
            if (uncoveredSlices.length === 0) {
              representedIntervals.push({ fromSequence: chunkFrom, toSequence: chunkTo });
            } else {
              for (const overlap of existingOverlaps) {
                representedIntervals.push(overlap);
              }
              for (const slice of uncoveredSlices) {
                if (this.pendingGaps.length >= this.maxPendingGaps) {
                  capacityReached = true;
                  break;
                }
                const task: PendingGapTask = {
                  originPeerId,
                  fromSequence: slice.fromSequence,
                  toSequence: slice.toSequence,
                  preferredSupplier: digest.senderPeerId,
                  retryCount: 0,
                  attemptedSuppliers: new Set(entry.attemptedSuppliers),
                  isRecoveryTask: true,
                };
                this.pushPendingGapTask(task);
                newlyPushedTasks.push(task);
                representedIntervals.push({
                  fromSequence: slice.fromSequence,
                  toSequence: slice.toSequence,
                });
              }
            }

            chunkFrom = chunkTo + 1;
          }

          const mergedRepresented = mergeSortedIntervals(representedIntervals);
          for (const rep of mergedRepresented) {
            this.addRecoveryTarget(originPeerId, rep.fromSequence, rep.toSequence);
          }

          const remaining = subtractIntervals(entryFrom, entryTo, mergedRepresented);
          const replacementEntries: ExhaustedRangeEntry[] = remaining.map((rem) => ({
            fromSequence: rem.fromSequence,
            toSequence: rem.toSequence,
            attemptedSuppliers: new Set(entry.attemptedSuppliers),
            reason: entry.reason,
            highestRetainedSequence: entry.highestRetainedSequence,
          }));

          const activeList = this.exhaustedGaps.get(originPeerId);
          if (activeList) {
            const idx = activeList.indexOf(entry);
            if (idx !== -1) {
              activeList.splice(idx, 1, ...replacementEntries);
            }
            if (activeList.length === 0) {
              this.exhaustedGaps.delete(originPeerId);
            }
          }
        } catch (err) {
          for (const pushed of newlyPushedTasks) {
            const idx = this.pendingGaps.indexOf(pushed);
            if (idx !== -1) {
              if (pushed.backoffTimerId !== undefined) {
                this.clock.clearTimeout(pushed.backoffTimerId);
                pushed.backoffTimerId = undefined;
              }
              this.pendingGaps.splice(idx, 1);
            }
          }
          for (const mod of modifiedRecoveryFlags) {
            mod.target.isRecoveryTask = mod.previousValue;
          }
          this.degraded = true;
          throw err;
        }
      }
    }
  }

  private pruneSatisfiedState(): void {
    const localVector = this.engine.replicationFrontier;

    for (let i = this.pendingGaps.length - 1; i >= 0; i--) {
      const task = this.pendingGaps[i]!;
      const currentApplied = localVector[task.originPeerId] ?? 0;
      if (task.toSequence <= currentApplied) {
        if (task.backoffTimerId !== undefined) {
          this.clock.clearTimeout(task.backoffTimerId);
          task.backoffTimerId = undefined;
        }
        this.pendingGaps.splice(i, 1);
      } else if (task.fromSequence <= currentApplied) {
        task.fromSequence = currentApplied + 1;
      }
    }

    for (const [originPeerId, entries] of Array.from(this.exhaustedGaps.entries())) {
      const currentApplied = localVector[originPeerId] ?? 0;
      const kept: ExhaustedRangeEntry[] = [];
      for (const entry of entries) {
        if (entry.toSequence > currentApplied) {
          entry.fromSequence = Math.max(entry.fromSequence, currentApplied + 1);
          kept.push(entry);
        }
      }
      if (kept.length === 0) {
        this.exhaustedGaps.delete(originPeerId);
      } else {
        this.exhaustedGaps.set(originPeerId, kept);
      }
    }

    for (const [originPeerId, intervals] of Array.from(this.recoveryTargets.entries())) {
      const currentApplied = localVector[originPeerId] ?? 0;
      const kept: SequenceInterval[] = [];
      for (const interval of intervals) {
        if (interval.toSequence > currentApplied) {
          kept.push({
            fromSequence: Math.max(interval.fromSequence, currentApplied + 1),
            toSequence: interval.toSequence,
          });
        }
      }
      if (kept.length === 0) {
        this.recoveryTargets.delete(originPeerId);
      } else {
        this.recoveryTargets.set(originPeerId, kept);
      }
    }
  }

  private hasActiveRecoveryWork(): boolean {
    const localVector = this.engine.replicationFrontier;
    for (const task of this.pendingGaps) {
      if (task.isRecoveryTask && task.toSequence > (localVector[task.originPeerId] ?? 0)) {
        return true;
      }
    }
    for (const req of this.inFlightRequests.values()) {
      if (req.isRecoveryTask && req.toSequence > (localVector[req.originPeerId] ?? 0)) {
        return true;
      }
    }
    return false;
  }

  private tryConfirmTransientRecovery(): void {
    if (!this.degraded || this.permanentDegraded) return;
    if (this.exhaustedGaps.size > 0) return;

    this.pruneSatisfiedState();
    if (this.exhaustedGaps.size > 0) return;
    if (this.hasActiveRecoveryWork()) return;
    if (this.recoveryTargets.size > 0) return;

    const remainingCausalGaps = this.engine.getPendingGaps?.() ?? [];
    if (remainingCausalGaps.length > 0) return;

    this.degraded = false;
    this.degradedReason = undefined;
  }
}
