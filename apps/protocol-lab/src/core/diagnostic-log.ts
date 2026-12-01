import type {
  TelemetryLogCategory,
  TelemetrySnapshot,
} from '../types/telemetry.js';

export const DIAGNOSTIC_STORAGE_KEY = 'syncplay:protocol-lab:diag:v1';
export const MAX_DIAGNOSTIC_ENTRIES = 120;
export const MAX_DIAGNOSTIC_STORAGE_BYTES = 32_768;

export type DiagnosticCategory =
  | 'lifecycle'
  | 'route'
  | 'navigation'
  | 'input'
  | 'network'
  | 'signaling'
  | 'webrtc'
  | 'membership'
  | 'fencing'
  | 'webgl'
  | 'error'
  | 'session';

export interface DiagnosticRecord {
  readonly seq: number;
  readonly boot: number;
  readonly wallIso: string;
  readonly monotonicMs: number;
  readonly category: DiagnosticCategory;
  readonly event: string;
  readonly data?: Record<string, unknown>;
}

interface PersistedDiagnosticState {
  readonly version: 1;
  readonly bootCounter: number;
  readonly nextSeq: number;
  readonly entries: DiagnosticRecord[];
}

interface ObservedPeerState {
  readonly membershipState: string;
  readonly generation: number;
  readonly transportState: string | null;
  readonly dataChannelState: string | null;
}

export interface DiagnosticStoreOptions {
  readonly storage?: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null;
  readonly monotonicNow?: () => number;
  readonly wallNow?: () => number;
  readonly maxEntries?: number;
  readonly maxStorageBytes?: number;
}

const SENSITIVE_KEY_PATTERN =
  /(token|secret|password|credential|authorization|auth|cookie|formvalue)/i;

export function redactSensitiveText(input: string): string {
  return input
    .replace(/Bearer\s+[A-Za-z0-9\-._~+/]+=*/gi, 'Bearer [REDACTED]')
    .replace(/([?&](?:membershipToken|token|auth|secret|key|credential)=)[^&#\s]+/gi, '$1[REDACTED]')
    .replace(/("(?:membershipToken|token|secret|password|credential|authorization)"\s*:\s*")[^"]*"/gi, '$1[REDACTED]"')
    .replace(/\btok-[A-Za-z0-9_-]{4,}/gi, 'tok-[REDACTED]')
    .replace(/a=ice-(?:pwd|ufrag):[^\r\n]+/gi, 'a=ice-[REDACTED]')
    .replace(/a=fingerprint:[^\r\n]+/gi, 'a=fingerprint:[REDACTED]');
}

/**
 * Redacts query-string values, embedded URL credentials, and token-shaped fragments
 * before persisting or exporting navigation diagnostics.
 */
export function redactUrlForDiagnostics(rawUrl: string): string {
  if (!rawUrl) return '';
  const hasExplicitScheme = /^[a-zA-Z][a-zA-Z\d+\-.]*:\/\//.test(rawUrl);
  try {
    const parsed = new URL(rawUrl, 'http://localhost');
    const redactedKeys = [...parsed.searchParams.keys()].map(
      (key) => `${encodeURIComponent(key)}=[REDACTED]`,
    );
    const searchPart = redactedKeys.length > 0 ? `?${redactedKeys.join('&')}` : '';
    const hashPart = redactSensitiveText(parsed.hash);
    if (hasExplicitScheme) {
      return `${parsed.protocol}//${parsed.host}${parsed.pathname}${searchPart}${hashPart}`;
    }
    return `${parsed.pathname}${searchPart}${hashPart}`;
  } catch {
    const strippedQuery = rawUrl.replace(/([?&][^=&#\s]+=)[^&#\s]*/g, '$1[REDACTED]');
    return redactSensitiveText(strippedQuery);
  }
}

export function captureBoundedStack(skipFrames = 1, maxFrames = 6): string | undefined {
  try {
    const rawStack = new Error().stack;
    if (!rawStack) return undefined;
    const lines = rawStack
      .split('\n')
      .map((line) => line.trim())
      .filter((line) => line.length > 0 && line !== 'Error')
      .slice(skipFrames, skipFrames + maxFrames)
      .map((line) =>
        redactSensitiveText(
          line.replace(/https?:\/\/[^\s)]+/g, (urlMatch) => redactUrlForDiagnostics(urlMatch)),
        ),
      );
    return lines.length > 0 ? lines.join(' | ') : undefined;
  } catch {
    return undefined;
  }
}

export function summarizeDomTarget(target: unknown): string {
  if (!target || typeof target !== 'object') {
    return String(target ?? 'null');
  }
  if (typeof window !== 'undefined' && target === (window as unknown)) {
    return 'window';
  }
  if (typeof document !== 'undefined' && target === (document as unknown)) {
    return 'document';
  }
  const el = target as {
    tagName?: unknown;
    id?: unknown;
    className?: unknown;
    type?: unknown;
    dataset?: Record<string, unknown>;
  };
  if (typeof el.tagName !== 'string') {
    return 'node';
  }
  let desc = el.tagName.toLowerCase();
  if (typeof el.id === 'string' && el.id.length > 0) {
    desc += `#${el.id.slice(0, 40)}`;
  }
  if (typeof el.className === 'string' && el.className.trim().length > 0) {
    const classes = el.className.trim().split(/\s+/).slice(0, 3).join('.');
    if (classes) {
      desc += `.${classes.slice(0, 60)}`;
    }
  }
  if (
    (desc.startsWith('button') || desc.startsWith('input')) &&
    typeof el.type === 'string' &&
    el.type.length > 0
  ) {
    desc += `[type=${el.type.slice(0, 20)}]`;
  }
  const routeId = el.dataset?.['routeId'];
  if (typeof routeId === 'string' && routeId.length > 0) {
    desc += `[route=${routeId.slice(0, 24)}]`;
  }
  return desc;
}

export function summarizeComposedPath(event: unknown, maxNodes = 6): string[] {
  try {
    if (
      event &&
      typeof event === 'object' &&
      'composedPath' in event &&
      typeof (event as { composedPath?: unknown }).composedPath === 'function'
    ) {
      const path = (event as { composedPath: () => unknown[] }).composedPath();
      if (Array.isArray(path)) {
        return path.slice(0, maxNodes).map((node) => summarizeDomTarget(node));
      }
    }
  } catch {
    // Ignore composedPath inspection failures
  }
  return [];
}

function sanitizeDataValue(value: unknown, depth = 0): unknown {
  if (depth > 4) return '[TRUNCATED]';
  if (value === null || value === undefined) return value;
  if (typeof value === 'string') {
    const trimmed = value.length > 400 ? `${value.slice(0, 400)}…` : value;
    return redactSensitiveText(trimmed);
  }
  if (typeof value === 'number' || typeof value === 'boolean') {
    return Number.isFinite(value) || typeof value === 'boolean' ? value : String(value);
  }
  if (Array.isArray(value)) {
    return value.slice(0, 20).map((item) => sanitizeDataValue(item, depth + 1));
  }
  if (typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const [key, v] of Object.entries(value as Record<string, unknown>)) {
      if (SENSITIVE_KEY_PATTERN.test(key)) {
        out[key] = '[REDACTED]';
      } else {
        out[key] = sanitizeDataValue(v, depth + 1);
      }
    }
    return out;
  }
  return String(value);
}

function sanitizeRecordData(data?: Record<string, unknown>): Record<string, unknown> | undefined {
  if (!data) return undefined;
  return sanitizeDataValue(data, 0) as Record<string, unknown>;
}

function safeSessionStorage(): Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null {
  try {
    return typeof window !== 'undefined' ? window.sessionStorage : null;
  } catch {
    return null;
  }
}

function defaultMonotonicNow(): number {
  try {
    if (typeof performance !== 'undefined' && typeof performance.now === 'function') {
      return Number(performance.now().toFixed(2));
    }
  } catch {
    // Fallback below
  }
  return Date.now();
}

function measureUtf8Bytes(text: string): number {
  if (typeof TextEncoder !== 'undefined') {
    return new TextEncoder().encode(text).byteLength;
  }
  return text.length * 2;
}

export class DiagnosticLogStore {
  private readonly storage: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> | null;
  private readonly monotonicNow: () => number;
  private readonly wallNow: () => number;
  private readonly maxEntries: number;
  private readonly maxStorageBytes: number;
  private readonly listeners = new Set<() => void>();

  private readonly entries: DiagnosticRecord[] = [];
  private bootCounter = 1;
  private nextSeq = 1;
  private recoveredPriorCount = 0;
  private storageHealthy = false;
  private disposed = false;

  // Snapshot delta baselines to avoid recording noisy 500ms RTT polling churn
  private hasBaselineSnapshot = false;
  private lastSessionState = 'IDLE';
  private lastSignalingConnected = false;
  private lastDisconnectReason: string | null = null;
  private lastLocalPeerId: string | null = null;
  private lastLocalGen = 1;
  private lastRoomId: string | null = null;
  private lastStatusError: string | null = null;
  private readonly lastPeers = new Map<string, ObservedPeerState>();
  private lastSeenLogId = 0;

  constructor(options: DiagnosticStoreOptions = {}) {
    this.storage = options.storage !== undefined ? options.storage : safeSessionStorage();
    this.monotonicNow = options.monotonicNow ?? defaultMonotonicNow;
    this.wallNow = options.wallNow ?? (() => Date.now());
    this.maxEntries = Math.max(1, options.maxEntries ?? MAX_DIAGNOSTIC_ENTRIES);
    this.maxStorageBytes = Math.max(512, options.maxStorageBytes ?? MAX_DIAGNOSTIC_STORAGE_BYTES);

    this.loadExisting();
  }

  getBootNumber(): number {
    return this.bootCounter;
  }

  getRecoveredPriorCount(): number {
    return this.recoveredPriorCount;
  }

  isStorageHealthy(): boolean {
    return this.storageHealthy;
  }

  getEntries(): ReadonlyArray<DiagnosticRecord> {
    return [...this.entries];
  }

  record(
    category: DiagnosticCategory,
    event: string,
    data?: Record<string, unknown>,
  ): void {
    if (this.disposed) return;

    const entry: DiagnosticRecord = {
      seq: this.nextSeq++,
      boot: this.bootCounter,
      wallIso: new Date(this.wallNow()).toISOString(),
      monotonicMs: this.monotonicNow(),
      category,
      event: redactSensitiveText(event),
      ...(data !== undefined ? { data: sanitizeRecordData(data) } : {}),
    };

    this.entries.push(entry);
    while (this.entries.length > this.maxEntries) {
      this.entries.shift();
    }

    this.persistSafe();
    this.notify();
  }

  observeTelemetrySnapshot(snapshot: TelemetrySnapshot): void {
    if (this.disposed) return;

    if (!this.hasBaselineSnapshot) {
      this.hasBaselineSnapshot = true;
      this.lastSessionState = snapshot.localSessionState;
      this.lastSignalingConnected = snapshot.signalingConnected;
      this.lastDisconnectReason = snapshot.disconnectReason;
      this.lastLocalPeerId = snapshot.localPeerId;
      this.lastLocalGen = snapshot.localGeneration;
      this.lastRoomId = snapshot.roomId;
      this.lastStatusError = snapshot.statusError;
      for (const peer of snapshot.peers) {
        this.lastPeers.set(peer.peerId, {
          membershipState: peer.membershipState,
          generation: peer.generation,
          transportState: peer.transportState,
          dataChannelState: peer.dataChannelState,
        });
      }
      const lastEntry = snapshot.logs[snapshot.logs.length - 1];
      if (lastEntry) {
        this.lastSeenLogId = lastEntry.id;
      }
      return;
    }

    // 1. Local session, signaling, generation & room transitions
    if (
      snapshot.localSessionState !== this.lastSessionState ||
      snapshot.signalingConnected !== this.lastSignalingConnected ||
      snapshot.disconnectReason !== this.lastDisconnectReason ||
      snapshot.localPeerId !== this.lastLocalPeerId ||
      snapshot.localGeneration !== this.lastLocalGen ||
      snapshot.roomId !== this.lastRoomId
    ) {
      this.record(
        snapshot.signalingConnected !== this.lastSignalingConnected ||
          snapshot.disconnectReason !== this.lastDisconnectReason
          ? 'signaling'
          : 'session',
        'local_state_delta',
        {
          localSessionState: snapshot.localSessionState,
          signalingConnected: snapshot.signalingConnected,
          disconnectReason: snapshot.disconnectReason,
          roomId: snapshot.roomId,
          localPeerId: snapshot.localPeerId,
          localGeneration: snapshot.localGeneration,
        },
      );
      this.lastSessionState = snapshot.localSessionState;
      this.lastSignalingConnected = snapshot.signalingConnected;
      this.lastDisconnectReason = snapshot.disconnectReason;
      this.lastLocalPeerId = snapshot.localPeerId;
      this.lastLocalGen = snapshot.localGeneration;
      this.lastRoomId = snapshot.roomId;
    }

    if (snapshot.statusError && snapshot.statusError !== this.lastStatusError) {
      this.record('error', 'session_status_error', { message: snapshot.statusError });
    }
    this.lastStatusError = snapshot.statusError;

    // 2. Remote peer membership / generation / WebRTC / DataChannel deltas (ignores pure RTT changes)
    const seenPeers = new Set<string>();
    for (const peer of snapshot.peers) {
      seenPeers.add(peer.peerId);
      const prev = this.lastPeers.get(peer.peerId);
      const next: ObservedPeerState = {
        membershipState: peer.membershipState,
        generation: peer.generation,
        transportState: peer.transportState,
        dataChannelState: peer.dataChannelState,
      };

      if (
        !prev ||
        prev.membershipState !== next.membershipState ||
        prev.generation !== next.generation ||
        prev.transportState !== next.transportState ||
        prev.dataChannelState !== next.dataChannelState
      ) {
        const category: DiagnosticCategory =
          !prev || prev.membershipState !== next.membershipState
            ? 'membership'
            : prev.generation !== next.generation
              ? 'fencing'
              : 'webrtc';
        this.record(category, 'peer_delta', {
          peerId: peer.peerId,
          membershipState: next.membershipState,
          generation: next.generation,
          transportState: next.transportState,
          dataChannelState: next.dataChannelState,
        });
        this.lastPeers.set(peer.peerId, next);
      }
    }

    for (const oldPeerId of [...this.lastPeers.keys()]) {
      if (!seenPeers.has(oldPeerId)) {
        this.lastPeers.delete(oldPeerId);
        this.record('membership', 'peer_removed_from_view', { peerId: oldPeerId });
      }
    }

    // 3. New structured TelemetryStore logs (skip noisy 'rtt' entries)
    for (const log of snapshot.logs) {
      if (log.id <= this.lastSeenLogId) continue;
      this.lastSeenLogId = log.id;
      if (log.category === 'rtt') continue;
      this.record(mapLogCategory(log.category), 'store_log', {
        message: log.message,
        ...(log.detail ? { detail: log.detail } : {}),
      });
    }
  }

  clear(): void {
    this.entries.length = 0;
    this.recoveredPriorCount = 0;
    if (this.storage) {
      try {
        this.storage.removeItem(DIAGNOSTIC_STORAGE_KEY);
        this.storageHealthy = true;
      } catch {
        this.storageHealthy = false;
      }
    }
    this.notify();
  }

  exportReportJson(): string {
    const safeReport = {
      schemaVersion: 1,
      storageKey: DIAGNOSTIC_STORAGE_KEY,
      bootCounter: this.bootCounter,
      recoveredPriorEntries: this.recoveredPriorCount,
      storageHealthy: this.storageHealthy,
      entryCount: this.entries.length,
      maxEntries: this.maxEntries,
      environment: sanitizeRecordData({
        userAgent: typeof navigator !== 'undefined' ? navigator.userAgent : 'unknown',
        onLine: typeof navigator !== 'undefined' ? navigator.onLine : null,
        viewport:
          typeof window !== 'undefined'
            ? `${window.innerWidth}x${window.innerHeight}`
            : 'unknown',
      }),
      entries: this.entries,
    };
    return JSON.stringify(safeReport, null, 2);
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.listeners.clear();
  }

  private loadExisting(): void {
    if (!this.storage) {
      this.storageHealthy = false;
      return;
    }

    try {
      const raw = this.storage.getItem(DIAGNOSTIC_STORAGE_KEY);
      this.storageHealthy = true;
      if (!raw) return;

      const parsed = JSON.parse(raw) as Partial<PersistedDiagnosticState>;
      if (parsed && parsed.version === 1 && Array.isArray(parsed.entries)) {
        const valid = parsed.entries
          .filter(
            (e): e is DiagnosticRecord =>
              Boolean(e) &&
              typeof e.seq === 'number' &&
              typeof e.boot === 'number' &&
              typeof e.wallIso === 'string' &&
              typeof e.monotonicMs === 'number' &&
              typeof e.category === 'string' &&
              typeof e.event === 'string',
          )
          .slice(-this.maxEntries);

        this.entries.push(...valid);
        this.recoveredPriorCount = valid.length;
        this.bootCounter =
          typeof parsed.bootCounter === 'number' && parsed.bootCounter >= 1
            ? Math.floor(parsed.bootCounter) + 1
            : 2;
        const maxRecoveredSeq = valid.reduce((m, r) => Math.max(m, r.seq), 0);
        this.nextSeq = Math.max(
          typeof parsed.nextSeq === 'number' ? Math.floor(parsed.nextSeq) : 1,
          maxRecoveredSeq + 1,
        );
      }
    } catch {
      // Malformed JSON or inaccessible storage must never break app startup
      this.storageHealthy = false;
    }
  }

  private persistSafe(): void {
    if (!this.storage) {
      this.storageHealthy = false;
      return;
    }

    try {
      while (this.entries.length > 0) {
        const payload: PersistedDiagnosticState = {
          version: 1,
          bootCounter: this.bootCounter,
          nextSeq: this.nextSeq,
          entries: this.entries,
        };
        const serialized = JSON.stringify(payload);
        if (measureUtf8Bytes(serialized) <= this.maxStorageBytes || this.entries.length === 1) {
          this.storage.setItem(DIAGNOSTIC_STORAGE_KEY, serialized);
          this.storageHealthy = true;
          return;
        }
        this.entries.shift();
      }
      const emptyPayload: PersistedDiagnosticState = {
        version: 1,
        bootCounter: this.bootCounter,
        nextSeq: this.nextSeq,
        entries: [],
      };
      this.storage.setItem(DIAGNOSTIC_STORAGE_KEY, JSON.stringify(emptyPayload));
      this.storageHealthy = true;
    } catch {
      this.storageHealthy = false;
    }
  }

  private notify(): void {
    for (const listener of this.listeners) {
      try {
        listener();
      } catch {
        // Isolate subscriber errors so diagnostic UI cannot interfere with app runtime
      }
    }
  }
}

function mapLogCategory(cat: TelemetryLogCategory): DiagnosticCategory {
  switch (cat) {
    case 'session':
      return 'session';
    case 'signaling':
      return 'signaling';
    case 'webrtc':
      return 'webrtc';
    case 'fencing':
      return 'fencing';
    case 'error':
      return 'error';
    case 'rtt':
      return 'webrtc';
  }
}
