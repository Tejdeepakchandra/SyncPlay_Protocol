import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  DIAGNOSTIC_STORAGE_KEY,
  DiagnosticLogStore,
  MAX_DIAGNOSTIC_ENTRIES,
  captureBoundedStack,
  redactSensitiveText,
  redactUrlForDiagnostics,
  summarizeComposedPath,
  summarizeDomTarget,
} from '../core/diagnostic-log.js';
import { HashRouter, type RouteId } from '../core/router.js';
import { TelemetryStore } from '../core/telemetry-store.js';
import { attachDiagnosticObservers } from '../main.js';
import type { TelemetrySnapshot } from '../types/telemetry.js';
import { EventsPage } from '../ui/pages/events-page.js';

class MockStorage implements Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> {
  private readonly map = new Map<string, string>();
  public throwOnGet = false;
  public throwOnSet = false;
  public throwOnRemove = false;

  getItem(key: string): string | null {
    if (this.throwOnGet) {
      throw new Error('SecurityError: blocked getItem');
    }
    return this.map.get(key) ?? null;
  }

  setItem(key: string, value: string): void {
    if (this.throwOnSet) {
      throw new Error('QuotaExceededError: blocked setItem');
    }
    this.map.set(key, value);
  }

  removeItem(key: string): void {
    if (this.throwOnRemove) {
      throw new Error('SecurityError: blocked removeItem');
    }
    this.map.delete(key);
  }

  setRaw(key: string, value: string): void {
    this.map.set(key, value);
  }

  getRaw(key: string): string | undefined {
    return this.map.get(key);
  }
}

interface ListenerRecord {
  readonly target: 'window' | 'document';
  readonly type: string;
  readonly listener: EventListenerOrEventListenerObject;
}

class MockEventTarget {
  private readonly handlers = new Map<string, Set<EventListenerOrEventListenerObject>>();
  public readonly registeredHistory: Array<{ type: string; options?: unknown }> = [];
  public readonly removedHistory: Array<{ type: string; options?: unknown }> = [];

  addEventListener(
    type: string,
    listener: EventListenerOrEventListenerObject,
    options?: unknown,
  ): void {
    this.registeredHistory.push({ type, options });
    let set = this.handlers.get(type);
    if (!set) {
      set = new Set();
      this.handlers.set(type, set);
    }
    set.add(listener);
  }

  removeEventListener(
    type: string,
    listener: EventListenerOrEventListenerObject,
    options?: unknown,
  ): void {
    this.removedHistory.push({ type, options });
    this.handlers.get(type)?.delete(listener);
  }

  dispatch(type: string, event: Record<string, unknown> = {}): void {
    const listeners = [...(this.handlers.get(type) ?? [])];
    for (const listener of listeners) {
      if (typeof listener === 'function') {
        listener({ type, ...event } as unknown as Event);
      } else {
        listener.handleEvent({ type, ...event } as unknown as Event);
      }
    }
  }

  listenerCount(type: string): number {
    return this.handlers.get(type)?.size ?? 0;
  }
}

class MockDomElement {
  public className = '';
  public textContent: string | null = '';
  private _innerHTML = '';
  public readonly dataset: Record<string, string> = {};
  public readonly style: Record<string, string> = {};
  public readonly attributes = new Map<string, string>();
  public readonly children: MockDomElement[] = [];
  public readonly listeners = new Map<string, Array<(e: unknown) => void>>();
  public disabled = false;

  constructor(public readonly tagName: string) {}

  get innerHTML(): string {
    return this._innerHTML;
  }

  set innerHTML(val: string) {
    this._innerHTML = val;
    if (val === '') {
      this.children.length = 0;
    }
  }

  append(...nodes: Array<MockDomElement | string>): void {
    for (const n of nodes) {
      if (typeof n === 'string') {
        const span = new MockDomElement('TEXT');
        span.textContent = n;
        this.children.push(span);
      } else {
        this.children.push(n);
      }
    }
  }

  appendChild(child: MockDomElement): MockDomElement {
    this.children.push(child);
    return child;
  }

  replaceChildren(...nodes: Array<MockDomElement | string>): void {
    this.children.length = 0;
    this.append(...nodes);
  }

  setAttribute(name: string, value: string): void {
    this.attributes.set(name, value);
  }

  getAttribute(name: string): string | null {
    return this.attributes.get(name) ?? null;
  }

  addEventListener(type: string, handler: (e: unknown) => void): void {
    const list = this.listeners.get(type) ?? [];
    list.push(handler);
    this.listeners.set(type, list);
  }

  removeEventListener(type: string, handler: (e: unknown) => void): void {
    const list = this.listeners.get(type) ?? [];
    this.listeners.set(
      type,
      list.filter((fn) => fn !== handler),
    );
  }

  collectText(): string {
    const parts: string[] = [];
    if (this.textContent) parts.push(this.textContent);
    for (const child of this.children) {
      parts.push(child.collectText());
    }
    return parts.join(' ');
  }

  findButtonsByText(needle: string): MockDomElement[] {
    const matches: MockDomElement[] = [];
    if (
      this.tagName.toUpperCase() === 'BUTTON' &&
      (this.textContent ?? '').includes(needle)
    ) {
      matches.push(this);
    }
    for (const child of this.children) {
      matches.push(...child.findButtonsByText(needle));
    }
    return matches;
  }

  triggerClick(): void {
    for (const handler of this.listeners.get('click') ?? []) {
      handler({ type: 'click', preventDefault() {}, stopPropagation() {} });
    }
  }
}

const originalWindow = globalThis.window;
const originalDocument = globalThis.document;
const originalNavigator = globalThis.navigator;

function restoreGlobals(): void {
  Object.defineProperty(globalThis, 'window', {
    value: originalWindow,
    configurable: true,
    writable: true,
  });
  Object.defineProperty(globalThis, 'document', {
    value: originalDocument,
    configurable: true,
    writable: true,
  });
  Object.defineProperty(globalThis, 'navigator', {
    value: originalNavigator,
    configurable: true,
    writable: true,
  });
}

afterEach(() => {
  restoreGlobals();
  vi.restoreAllMocks();
});

describe('DiagnosticLogStore', () => {
  it('enforces bounded entry ring and UTF-8 storage ceiling with monotonic timestamps', () => {
    const storage = new MockStorage();
    let mono = 1000;
    let wall = 1_760_000_000_000;

    const store = new DiagnosticLogStore({
      storage,
      monotonicNow: () => {
        mono += 25;
        return mono;
      },
      wallNow: () => {
        wall += 25;
        return wall;
      },
      maxEntries: 5,
      maxStorageBytes: 4096,
    });

    for (let i = 1; i <= 7; i++) {
      store.record('route', `step-${i}`, { index: i });
    }

    const entries = store.getEntries();
    expect(entries).toHaveLength(5);
    expect(entries.map((e) => e.seq)).toEqual([3, 4, 5, 6, 7]);
    expect(entries.map((e) => e.event)).toEqual([
      'step-3',
      'step-4',
      'step-5',
      'step-6',
      'step-7',
    ]);
    for (let i = 1; i < entries.length; i++) {
      expect(entries[i]!.monotonicMs).toBeGreaterThan(entries[i - 1]!.monotonicMs);
    }
    expect(store.isStorageHealthy()).toBe(true);

    // Byte ceiling enforcement under strict 512-byte floor
    const tightStorage = new MockStorage();
    const tightStore = new DiagnosticLogStore({
      storage: tightStorage,
      monotonicNow: () => ++mono,
      wallNow: () => ++wall,
      maxEntries: MAX_DIAGNOSTIC_ENTRIES,
      maxStorageBytes: 512,
    });

    for (let i = 1; i <= 10; i++) {
      tightStore.record('lifecycle', `evt-${i}`, { padding: 'x'.repeat(80) });
    }

    const persisted = tightStorage.getRaw(DIAGNOSTIC_STORAGE_KEY);
    expect(persisted).toBeDefined();
    expect(new TextEncoder().encode(persisted!).byteLength).toBeLessThanOrEqual(512);
    expect(tightStore.getEntries().length).toBeLessThan(10);
  });

  it('recovers prior traces across same-tab reloads and increments bootCounter', () => {
    const storage = new MockStorage();
    let mono = 100;

    const boot1 = new DiagnosticLogStore({
      storage,
      monotonicNow: () => (mono += 10),
      wallNow: () => 1_760_000_001_000,
    });
    expect(boot1.getBootNumber()).toBe(1);
    expect(boot1.getRecoveredPriorCount()).toBe(0);

    boot1.record('route', 'transition', { from: 'topology', to: 'events' });
    boot1.record('lifecycle', 'pagehide', { persisted: false, route: 'events' });
    boot1.dispose();

    const boot2 = new DiagnosticLogStore({
      storage,
      monotonicNow: () => (mono += 10),
      wallNow: () => 1_760_000_002_000,
    });
    expect(boot2.getBootNumber()).toBe(2);
    expect(boot2.getRecoveredPriorCount()).toBe(2);

    boot2.record('lifecycle', 'boot', { bootNumber: 2 });
    const all = boot2.getEntries();
    expect(all).toHaveLength(3);
    expect(all[0]?.boot).toBe(1);
    expect(all[1]?.event).toBe('pagehide');
    expect(all[2]?.boot).toBe(2);
    expect(all[2]?.seq).toBe(3);
  });

  it('redacts membership tokens, bearer headers, query tokens, and SDP secrets across entries and JSON export', () => {
    const storage = new MockStorage();
    const store = new DiagnosticLogStore({
      storage,
      monotonicNow: () => 500,
      wallNow: () => 1_760_000_010_000,
    });

    const rawUrl =
      'http://192.168.137.1:5173/?room=ROOM42&membershipToken=tok-secret_9911&auth=xyz789';
    expect(redactSensitiveText(rawUrl)).toBe(
      'http://192.168.137.1:5173/?room=ROOM42&membershipToken=[REDACTED]&auth=[REDACTED]',
    );

    store.record('session', 'join_attempt Bearer super_secret_token_abc', {
      roomId: 'ROOM42',
      peerId: 'PeerAlpha1',
      membershipToken: 'tok-do-not-leak',
      nested: {
        authorization: 'Bearer another_secret',
        credential: 'pw-hidden',
        iceSdp: 'a=ice-pwd:supersecretpwd\r\na=ice-ufrag:ufrag99\r\na=fingerprint:sha-256 AA:BB',
      },
      shareUrl: rawUrl,
      tokenFragment: 'tok-abcdef_1234',
    });

    const exported = store.exportReportJson();
    expect(exported).toContain('ROOM42');
    expect(exported).toContain('PeerAlpha1');
    expect(exported).not.toContain('tok-do-not-leak');
    expect(exported).not.toContain('tok-secret_9911');
    expect(exported).not.toContain('super_secret_token_abc');
    expect(exported).not.toContain('another_secret');
    expect(exported).not.toContain('pw-hidden');
    expect(exported).not.toContain('supersecretpwd');
    expect(exported).not.toContain('ufrag99');
    expect(exported).not.toContain('AA:BB');
    expect(exported).not.toContain('tok-abcdef_1234');
    expect(exported).not.toContain('xyz789');
  });

  it('survives storage quota, security errors, and corrupted JSON without throwing', () => {
    const failingStorage = new MockStorage();
    failingStorage.throwOnGet = true;
    failingStorage.throwOnSet = true;
    failingStorage.throwOnRemove = true;

    const store = new DiagnosticLogStore({
      storage: failingStorage,
      monotonicNow: () => 10,
      wallNow: () => 1_760_000_020_000,
    });

    expect(store.getBootNumber()).toBe(1);
    expect(store.isStorageHealthy()).toBe(false);

    expect(() => {
      store.record('network', 'offline', { onLine: false });
      store.clear();
      store.record('lifecycle', 'visibilitychange', { visibilityState: 'hidden' });
    }).not.toThrow();

    expect(store.isStorageHealthy()).toBe(false);
    expect(store.getEntries()).toHaveLength(1);
    expect(() => JSON.parse(store.exportReportJson())).not.toThrow();

    // Corrupted persisted JSON also fails cleanly without breaking startup
    const corruptStorage = new MockStorage();
    corruptStorage.setRaw(DIAGNOSTIC_STORAGE_KEY, '{corrupt-not-json');
    const recoveredStore = new DiagnosticLogStore({
      storage: corruptStorage,
      monotonicNow: () => 20,
      wallNow: () => 1_760_000_030_000,
    });

    expect(recoveredStore.getRecoveredPriorCount()).toBe(0);
    expect(recoveredStore.isStorageHealthy()).toBe(false);
    recoveredStore.record('lifecycle', 'boot', { ok: true });
    expect(recoveredStore.isStorageHealthy()).toBe(true);
    expect(() => JSON.parse(corruptStorage.getRaw(DIAGNOSTIC_STORAGE_KEY)!)).not.toThrow();
  });

  it('captures signaling/webrtc/membership/fencing deltas while ignoring noisy RTT updates', () => {
    const telemetry = new TelemetryStore();
    const diag = new DiagnosticLogStore({
      storage: new MockStorage(),
      monotonicNow: () => 400,
      wallNow: () => 1_760_000_040_000,
    });

    const base = telemetry.getSnapshot();
    diag.observeTelemetrySnapshot(base);
    expect(diag.getEntries()).toHaveLength(0);

    // Simulate a remote peer existing with RTT updates + an 'rtt' log entry
    const peerBase = {
      peerId: 'peer-1',
      membershipState: 'ACTIVE',
      generation: 1,
      isLocal: false,
      isOwner: false,
      transportState: 'CONNECTED',
      dataChannelState: 'open',
      sctpMaxMessageSize: 262144,
      rtt: {
        latestMs: 12,
        avgMs: 12,
        medianMs: 12,
        p90Ms: 12,
        minMs: 12,
        maxMs: 12,
        sampleCount: 1,
        probesSent: 1,
        probesLost: 0,
      },
      lastSeenAt: 1000,
      graceStartedAt: null,
      graceRemainingMs: null,
    } as unknown as TelemetrySnapshot['peers'][number];

    const withPeer: TelemetrySnapshot = {
      ...base,
      roomId: 'ROOM-1',
      localPeerId: 'local-1',
      localSessionState: 'ACTIVE',
      signalingConnected: true,
      peers: [peerBase],
    };
    diag.observeTelemetrySnapshot(withPeer);
    const countAfterJoin = diag.getEntries().length;
    expect(countAfterJoin).toBeGreaterThanOrEqual(2);

    // Pure RTT sample replacement & 'rtt' category log MUST NOT append diagnostic breadcrumbs
    const rttOnlyUpdate: TelemetrySnapshot = {
      ...withPeer,
      peers: [{ ...peerBase }],
      logs: [
        ...withPeer.logs,
        {
          id: 901,
          timestampMs: 1500,
          category: 'rtt',
          message: 'RTT sample 42ms',
        },
      ],
    };
    diag.observeTelemetrySnapshot(rttOnlyUpdate);
    expect(diag.getEntries()).toHaveLength(countAfterJoin);

    // Signaling disconnect + non-RTT log + generation fencing change SHOULD record deltas
    const deltaUpdate: TelemetrySnapshot = {
      ...rttOnlyUpdate,
      signalingConnected: false,
      disconnectReason: 'transport close',
      peers: [
        {
          ...peerBase,
          generation: 2,
          transportState: 'DISCONNECTED',
          dataChannelState: 'closed',
        },
      ],
      logs: [
        ...rttOnlyUpdate.logs,
        {
          id: 902,
          timestampMs: 1600,
          category: 'signaling',
          message: 'Socket disconnected: transport close',
        },
      ],
    };
    diag.observeTelemetrySnapshot(deltaUpdate);

    const events = diag.getEntries().map((e) => `${e.category}:${e.event}`);
    expect(events).toContain('signaling:local_state_delta');
    expect(events).toContain('fencing:peer_delta');
    expect(events).toContain('signaling:store_log');
  });
});

describe('attachDiagnosticObservers & navigation preservation', () => {
  it('registers expected observers, NEVER registers beforeunload, and detaches cleanly', () => {
    const winTarget = new MockEventTarget();
    const docTarget = new MockEventTarget();
    const history: ListenerRecord[] = [];

    const origWinAdd = winTarget.addEventListener.bind(winTarget);
    const origDocAdd = docTarget.addEventListener.bind(docTarget);
    winTarget.addEventListener = (type, listener, options) => {
      history.push({ target: 'window', type, listener });
      origWinAdd(type, listener, options);
    };
    docTarget.addEventListener = (type, listener, options) => {
      history.push({ target: 'document', type, listener });
      origDocAdd(type, listener, options);
    };

    const mockDocument = {
      visibilityState: 'visible',
      addEventListener: docTarget.addEventListener,
      removeEventListener: docTarget.removeEventListener.bind(docTarget),
      getElementById: () => null,
    };

    const mockWindow = {
      location: { hash: '#/topology', search: '?room=R1&membershipToken=tok-hidden_1' },
      innerWidth: 390,
      innerHeight: 844,
      addEventListener: winTarget.addEventListener,
      removeEventListener: winTarget.removeEventListener.bind(winTarget),
    };

    Object.defineProperty(globalThis, 'window', {
      value: mockWindow,
      configurable: true,
      writable: true,
    });
    Object.defineProperty(globalThis, 'document', {
      value: mockDocument,
      configurable: true,
      writable: true,
    });
    Object.defineProperty(globalThis, 'navigator', {
      value: { onLine: true, userAgent: 'MockMobileAndroid/1.0' },
      configurable: true,
      writable: true,
    });

    const diag = new DiagnosticLogStore({
      storage: new MockStorage(),
      monotonicNow: () => 250,
      wallNow: () => 1_760_000_050_000,
    });

    const handles = attachDiagnosticObservers(diag);

    // Explicitly assert NO beforeunload listener was registered anywhere
    const allRegisteredTypes = history.map((h) => `${h.target}:${h.type}`);
    expect(allRegisteredTypes.some((entry) => entry.includes('beforeunload'))).toBe(false);
    expect(allRegisteredTypes).toContain('document:visibilitychange');
    expect(allRegisteredTypes).toContain('window:pageshow');
    expect(allRegisteredTypes).toContain('window:online');
    expect(allRegisteredTypes).toContain('window:offline');
    expect(allRegisteredTypes).toContain('window:error');
    expect(allRegisteredTypes).toContain('window:unhandledrejection');

    // Trigger lifecycle, route, network, and error signals
    handles.recordRouteTransition('topology');
    handles.recordRouteTransition('events');

    mockDocument.visibilityState = 'hidden';
    docTarget.dispatch('visibilitychange');
    winTarget.dispatch('offline');
    winTarget.dispatch('online');
    winTarget.dispatch('pageshow', { persisted: true });
    winTarget.dispatch('error', {
      message: 'Boom with Bearer supersecret_header',
      filename: 'app.js',
      lineno: 42,
      colno: 7,
    });
    winTarget.dispatch('unhandledrejection', {
      reason: new Error('Failed tok-leak_999'),
    });
    handles.recordPageHide(false, 'events');

    const traceJson = diag.exportReportJson();
    expect(traceJson).toContain('"event": "visibilitychange"');
    expect(traceJson).toContain('"event": "offline"');
    expect(traceJson).toContain('"event": "online"');
    expect(traceJson).toContain('"event": "pageshow"');
    expect(traceJson).toContain('"event": "window_error"');
    expect(traceJson).toContain('"event": "unhandledrejection"');
    expect(traceJson).toContain('"event": "pagehide"');
    expect(traceJson).not.toContain('supersecret_header');
    expect(traceJson).not.toContain('tok-leak_999');
    expect(traceJson).not.toContain('tok-hidden_1');

    handles.dispose();
    expect(docTarget.listenerCount('visibilitychange')).toBe(0);
    expect(docTarget.listenerCount('pointerdown')).toBe(0);
    expect(docTarget.listenerCount('pointerup')).toBe(0);
    expect(docTarget.listenerCount('click')).toBe(0);
    expect(docTarget.listenerCount('submit')).toBe(0);
    expect(winTarget.listenerCount('pageshow')).toBe(0);
    expect(winTarget.listenerCount('online')).toBe(0);
    expect(winTarget.listenerCount('offline')).toBe(0);
    expect(winTarget.listenerCount('error')).toBe(0);
    expect(winTarget.listenerCount('unhandledrejection')).toBe(0);
    expect(winTarget.listenerCount('hashchange')).toBe(0);

    const entriesBeforeExtraRoute = diag.getEntries().length;
    handles.recordRouteTransition('playback');
    expect(diag.getEntries()).toHaveLength(entriesBeforeExtraRoute);
  });

  it('navigates across all 7 routes via HashRouter without mutating active telemetry or rendering secrets in EventsPage', () => {
    const winTarget = new MockEventTarget();
    let currentHash = '#/topology';

    const mockWindow = {
      location: {
        get hash() {
          return currentHash;
        },
        set hash(val: string) {
          currentHash = val;
        },
        search: '',
      },
      innerWidth: 1280,
      innerHeight: 720,
      addEventListener: winTarget.addEventListener.bind(winTarget),
      removeEventListener: winTarget.removeEventListener.bind(winTarget),
    };

    const mockDocument = {
      visibilityState: 'visible',
      createElement: (tag: string) => new MockDomElement(tag),
      addEventListener: () => {},
      removeEventListener: () => {},
      getElementById: () => null,
    };

    Object.defineProperty(globalThis, 'window', {
      value: mockWindow,
      configurable: true,
      writable: true,
    });
    Object.defineProperty(globalThis, 'document', {
      value: mockDocument,
      configurable: true,
      writable: true,
    });
    Object.defineProperty(globalThis, 'navigator', {
      value: { onLine: true, userAgent: 'NodeVitest' },
      configurable: true,
      writable: true,
    });

    const diag = new DiagnosticLogStore({
      storage: new MockStorage(),
      monotonicNow: () => 900,
      wallNow: () => 1_760_000_060_000,
    });
    const observers = attachDiagnosticObservers(diag);
    const router = new HashRouter();
    const unsubRouter = router.subscribe((route) => {
      observers.recordRouteTransition(route.id);
    });

    const telemetry = new TelemetryStore();
    const routes: RouteId[] = [
      'topology',
      'playback',
      'events',
      'replication',
      'failures',
      'recovery',
      'roadmap',
    ];
    for (const r of routes) {
      router.navigate(r);
    }

    // TelemetryStore was never reset or disconnected by hash route changes
    expect(telemetry.getSnapshot().disconnectReason).toBeNull();
    expect(telemetry.getSnapshot().logs).toHaveLength(0);

    // Verify route breadcrumbs recorded in order
    const routeEvents = diag
      .getEntries()
      .filter((e) => e.category === 'route')
      .map((e) => e.data?.['to']);
    expect(routeEvents).toEqual(routes);

    // EventsPage renders with optional diagLog, redacts secrets, and cleans up cleanly
    diag.record('session', 'leak_check', { membershipToken: 'tok-ui-hidden' });
    const eventsPage = new EventsPage(diag);
    eventsPage.render(telemetry.getSnapshot());

    const renderedText = (eventsPage.element as unknown as MockDomElement).collectText();
    expect(renderedText).toContain('BOOT #1');
    expect(renderedText).toContain('SESSION STORAGE OK');
    expect(renderedText).not.toContain('tok-ui-hidden');

    // Also verify M1.5 zero-arg EventsPage() compatibility
    const fallbackEventsPage = new EventsPage();
    expect(() => {
      fallbackEventsPage.render(telemetry.getSnapshot());
      fallbackEventsPage.dispose();
    }).not.toThrow();

    eventsPage.dispose();
    unsubRouter();
    router.dispose();
    observers.dispose();
    diag.dispose();
  });
});

describe('Stage 1.8 Android navigation diagnostics', () => {
  it('redacts query-string values, credentials, form inputs, and stack URLs strictly', () => {
    expect(
      redactUrlForDiagnostics(
        'http://alice:hunter2@172.20.10.8:4173/app/?room=SECRET_ROOM&membershipToken=tok-xyz99&custom=val123#/playback?token=tok-hash1',
      ),
    ).toBe(
      'http://172.20.10.8:4173/app/?room=[REDACTED]&membershipToken=[REDACTED]&custom=[REDACTED]#/playback?token=[REDACTED]',
    );

    expect(redactUrlForDiagnostics('/?room=R99&secret=abc#/events')).toBe(
      '/?room=[REDACTED]&secret=[REDACTED]#/events',
    );

    // Input values and textContent must never be read or emitted by summarizeDomTarget
    const fakeInput = {
      tagName: 'INPUT',
      id: 'input-room-id',
      className: 'room-input secret-cls',
      type: 'text',
      get value(): string {
        throw new Error('must not read input.value');
      },
      textContent: 'DO_NOT_LOG_VALUE',
    };
    expect(summarizeDomTarget(fakeInput)).toBe('input#input-room-id.room-input.secret-cls[type=text]');

    const navBtn = {
      tagName: 'BUTTON',
      id: '',
      className: 'nav-item nav-item-active',
      type: 'button',
      dataset: { routeId: 'playback' },
    };
    expect(summarizeDomTarget(navBtn)).toBe(
      'button.nav-item.nav-item-active[type=button][route=playback]',
    );

    const pathSummary = summarizeComposedPath({
      composedPath: () => [{ tagName: 'SPAN', className: 'nav-item-label' }, navBtn],
    });
    expect(pathSummary).toEqual([
      'span.nav-item-label',
      'button.nav-item.nav-item-active[type=button][route=playback]',
    ]);

    const boundedStack = captureBoundedStack(0, 3);
    expect(boundedStack).toBeDefined();
    expect(boundedStack!.split(' | ').length).toBeLessThanOrEqual(3);
  });

  it('captures PerformanceNavigationTiming, Navigation API, capture-phase input, submit, hashchange, and bounded stacks passively', () => {
    const winTarget = new MockEventTarget();
    const docTarget = new MockEventTarget();
    const navApiTarget = new MockEventTarget();

    const mockDocument = {
      visibilityState: 'visible',
      referrer: 'http://172.20.10.8:4173/?room=REF_ROOM&token=tok-ref1#/topology',
      addEventListener: docTarget.addEventListener.bind(docTarget),
      removeEventListener: docTarget.removeEventListener.bind(docTarget),
      getElementById: () => null,
    };

    const mockWindow = {
      location: {
        href: 'http://172.20.10.8:4173/?room=SECRET42&membershipToken=tok-boot77#/topology',
        pathname: '/',
        search: '?room=SECRET42&membershipToken=tok-boot77',
        hash: '#/topology',
      },
      innerWidth: 390,
      innerHeight: 844,
      matchMedia: (q: string) => ({ matches: q.includes('960px') }),
      navigation: {
        addEventListener: navApiTarget.addEventListener.bind(navApiTarget),
        removeEventListener: navApiTarget.removeEventListener.bind(navApiTarget),
      },
      addEventListener: winTarget.addEventListener.bind(winTarget),
      removeEventListener: winTarget.removeEventListener.bind(winTarget),
    };

    Object.defineProperty(globalThis, 'window', {
      value: mockWindow,
      configurable: true,
      writable: true,
    });
    Object.defineProperty(globalThis, 'document', {
      value: mockDocument,
      configurable: true,
      writable: true,
    });
    Object.defineProperty(globalThis, 'navigator', {
      value: { onLine: true, userAgent: 'MockAndroidChrome/131.0' },
      configurable: true,
      writable: true,
    });

    vi.spyOn(performance, 'getEntriesByType').mockImplementation((kind: string) => {
      if (kind !== 'navigation') return [] as unknown as PerformanceEntryList;
      return [
        {
          type: 'reload',
          redirectCount: 0,
          transferSize: 1024,
          domInteractive: 142.34,
          name: 'http://172.20.10.8:4173/?room=SECRET42&membershipToken=tok-boot77#/playback',
        },
      ] as unknown as PerformanceEntryList;
    });

    let mono = 1000;
    const storage = new MockStorage();
    const diag = new DiagnosticLogStore({
      storage,
      monotonicNow: () => (mono += 5),
      wallNow: () => 1_760_000_070_000,
    });

    const handles = attachDiagnosticObservers(diag);

    // 1. Verify zero beforeunload listeners and capture options registered on document
    const regTypes = docTarget.registeredHistory.map((h) => h.type);
    expect(regTypes).toEqual(
      expect.arrayContaining(['visibilitychange', 'pointerdown', 'pointerup', 'click', 'submit']),
    );
    expect(docTarget.registeredHistory.some((h) => h.type.includes('beforeunload'))).toBe(false);
    expect(winTarget.registeredHistory.some((h) => h.type.includes('beforeunload'))).toBe(false);

    // 2. Verify boot captured PerformanceNavigationTiming without leaking query values
    const bootEntry = diag.getEntries().find((e) => e.event === 'boot');
    expect(bootEntry?.data?.['mobileViewport']).toBe(true);
    expect(bootEntry?.data?.['hasNavigationApi']).toBe(true);
    expect(bootEntry?.data?.['referrer']).toBe(
      'http://172.20.10.8:4173/?room=[REDACTED]&token=[REDACTED]#/topology',
    );
    expect(bootEntry?.data?.['navTiming']).toMatchObject({
      type: 'reload',
      redirectCount: 0,
      transferSize: 1024,
      domInteractiveMs: 142.3,
      name: 'http://172.20.10.8:4173/?room=[REDACTED]&membershipToken=[REDACTED]#/playback',
    });

    // 3. Ordinary <canvas> drags outside nav window must NOT flood the bounded buffer
    const canvasEl = { tagName: 'CANVAS', id: 'scene-canvas', className: '' };
    const entriesBeforeCanvasFlood = diag.getEntries().length;
    for (let i = 0; i < 40; i++) {
      docTarget.dispatch('pointerdown', {
        target: canvasEl,
        isTrusted: true,
        pointerType: 'touch',
        composedPath: () => [canvasEl],
      });
      docTarget.dispatch('pointerup', {
        target: canvasEl,
        isTrusted: true,
        pointerType: 'touch',
        composedPath: () => [canvasEl],
      });
    }
    expect(diag.getEntries()).toHaveLength(entriesBeforeCanvasFlood);

    // 4. Mobile drawer tap (inner span inside button.nav-item) triggers passive capture logs without preventDefault
    let navPrevented = 0;
    const spanLabel = { tagName: 'SPAN', className: 'nav-item-label' };
    const playBtn = {
      tagName: 'BUTTON',
      className: 'nav-item',
      type: 'button',
      dataset: { routeId: 'playback' },
    };
    const path = [spanLabel, playBtn, { tagName: 'ASIDE', className: 'lab-sidebar' }];

    docTarget.dispatch('pointerdown', {
      target: spanLabel,
      isTrusted: true,
      pointerType: 'touch',
      button: 0,
      composedPath: () => path,
      preventDefault: () => {
        navPrevented += 1;
      },
    });
    docTarget.dispatch('click', {
      target: spanLabel,
      isTrusted: true,
      button: 0,
      composedPath: () => path,
      preventDefault: () => {
        navPrevented += 1;
      },
    });
    expect(navPrevented).toBe(0);

    // Navigate call + transition captures callerStack and hashchange passively
    handles.recordNavigateCall('playback', false);
    mockWindow.location.hash = '#/playback';
    mockWindow.location.href =
      'http://172.20.10.8:4173/?room=SECRET42&membershipToken=tok-boot77#/playback';
    handles.recordRouteTransition('playback');
    winTarget.dispatch('hashchange', {
      oldURL: 'http://172.20.10.8:4173/?room=SECRET42#/topology',
      newURL: 'http://172.20.10.8:4173/?room=SECRET42#/playback',
    });

    // 5. History API push with sameDocument === true emits NO unexpected stack,
    // while unknown/false sameDocument or reload DOES capture a bounded stack passively
    navApiTarget.dispatch('navigate', {
      navigationType: 'push',
      hashChange: false,
      userInitiated: true,
      canIntercept: true,
      destination: {
        url: 'http://172.20.10.8:4173/?room=SECRET42&membershipToken=tok-push#/events',
        sameDocument: true,
      },
    });
    navApiTarget.dispatch('navigate', {
      navigationType: 'push',
      hashChange: false,
      userInitiated: true,
      canIntercept: true,
      destination: {
        url: 'http://172.20.10.8:4173/?room=SECRET42&membershipToken=tok-unknown#/replication',
      },
    });

    let apiPrevented = 0;
    let apiIntercepted = 0;
    navApiTarget.dispatch('navigate', {
      navigationType: 'reload',
      hashChange: false,
      userInitiated: true,
      canIntercept: true,
      downloadRequest: null,
      formData: { get: () => 'secret-field-value' },
      destination: {
        url: 'http://172.20.10.8:4173/?room=SECRET42&membershipToken=tok-reload#/playback',
        sameDocument: false,
      },
      preventDefault: () => {
        apiPrevented += 1;
      },
      intercept: () => {
        apiIntercepted += 1;
      },
    });
    expect(apiPrevented).toBe(0);
    expect(apiIntercepted).toBe(0);

    winTarget.dispatch('popstate', {
      state: { hostState: 'SECRET42' },
    });

    // 6. Submit capture logs target + submitter safely without preventDefault
    let submitPrevented = 0;
    const formEl = { tagName: 'FORM', id: 'session-form', className: 'session-controls' };
    const submitBtn = { tagName: 'BUTTON', id: 'btn-join-room', type: 'submit', className: 'btn' };
    docTarget.dispatch('submit', {
      target: formEl,
      submitter: submitBtn,
      defaultPrevented: true,
      isTrusted: true,
      composedPath: () => [formEl],
      preventDefault: () => {
        submitPrevented += 1;
      },
    });
    expect(submitPrevented).toBe(0);

    // 7. pagehide records redacted current URL & route
    handles.recordPageHide(false, 'playback');

    const exported = diag.exportReportJson();
    expect(exported).not.toContain('SECRET42');
    expect(exported).not.toContain('SECRET_ROOM');
    expect(exported).not.toContain('REF_ROOM');
    expect(exported).not.toContain('tok-boot77');
    expect(exported).not.toContain('tok-push');
    expect(exported).not.toContain('tok-unknown');
    expect(exported).not.toContain('tok-reload');
    expect(exported).not.toContain('tok-ref1');
    expect(exported).not.toContain('secret-field-value');

    const events = diag.getEntries();
    const clickEntry = events.find((e) => e.category === 'input' && e.event === 'click');
    expect(clickEntry?.data?.['target']).toBe('span.nav-item-label');
    expect(clickEntry?.data?.['composedPath']).toEqual([
      'span.nav-item-label',
      'button.nav-item[type=button][route=playback]',
      'aside.lab-sidebar',
    ]);

    const routeEntry = events.find((e) => e.category === 'route' && e.event === 'transition');
    expect(typeof routeEntry?.data?.['callerStack']).toBe('string');

    const navApiEntries = events.filter((e) => e.category === 'navigation' && e.event === 'navigate_api');
    expect(navApiEntries).toHaveLength(3);
    expect(navApiEntries[0]?.data?.['sameDocument']).toBe(true);
    expect(navApiEntries[0]?.data?.['stack']).toBeUndefined();
    expect(navApiEntries[1]?.data?.['sameDocument']).toBeUndefined();
    expect(typeof navApiEntries[1]?.data?.['stack']).toBe('string');

    const navApiEntry = navApiEntries[2];
    expect(navApiEntry?.data).toMatchObject({
      navigationType: 'reload',
      hashChange: false,
      userInitiated: true,
      canIntercept: true,
      hasDownloadRequest: false,
      hasFormData: true,
      sameDocument: false,
      destinationUrl:
        'http://172.20.10.8:4173/?room=[REDACTED]&membershipToken=[REDACTED]#/playback',
    });
    expect(typeof navApiEntry?.data?.['stack']).toBe('string');

    const popStateEntry = events.find((e) => e.category === 'navigation' && e.event === 'popstate');
    expect(popStateEntry?.data).toMatchObject({
      hasState: true,
      currentHash: '#/playback',
      url: 'http://172.20.10.8:4173/?room=[REDACTED]&membershipToken=[REDACTED]#/playback',
    });

    const submitEntry = events.find((e) => e.category === 'input' && e.event === 'submit_capture');
    expect(submitEntry?.data).toMatchObject({
      target: 'form#session-form.session-controls',
      submitter: 'button#btn-join-room.btn[type=submit]',
      defaultPrevented: true,
      isTrusted: true,
    });

    const pageHideEntry = events.find((e) => e.category === 'lifecycle' && e.event === 'pagehide');
    expect(pageHideEntry?.data?.['url']).toBe(
      'http://172.20.10.8:4173/?room=[REDACTED]&membershipToken=[REDACTED]#/playback',
    );

    handles.dispose();
    expect(winTarget.listenerCount('popstate')).toBe(0);
    expect(winTarget.listenerCount('hashchange')).toBe(0);
    expect(
      docTarget.removedHistory.filter((r) => (r.options as { capture?: boolean })?.capture === true)
        .length,
    ).toBe(4);
  });
});
