import './styles.css';
import {
  DiagnosticLogStore,
  captureBoundedStack,
  redactSensitiveText,
  redactUrlForDiagnostics,
  summarizeComposedPath,
  summarizeDomTarget,
} from './core/diagnostic-log.js';
import { HashRouter, type RouteId } from './core/router.js';
import { SessionCoordinator } from './core/session-coordinator.js';
import type { SyncTelemetrySnapshot } from './core/sync-telemetry.js';
import { TelemetryStore } from './core/telemetry-store.js';
import type { TelemetrySnapshot } from './types/telemetry.js';
import type { ServiceStats } from '@syncplay/control-events';
import type { EngineCoreDiagnosticSnapshot, PlaybackState } from '@syncplay/sync-engine';
import { AppShell } from './ui/shell/app-shell.js';
import { EventsPage } from './ui/pages/events-page.js';
import { FailuresPage } from './ui/pages/failures-page.js';
import { PlaybackPage } from './ui/pages/playback-page.js';
import { RecoveryPage } from './ui/pages/recovery-page.js';
import { ReplicationPage } from './ui/pages/replication-page.js';
import { RoadmapPage } from './ui/pages/roadmap-page.js';
import { TopologyPage } from './ui/pages/topology-page.js';

export interface DiagnosticWiringHandles {
  dispose(): void;
}

interface NavigationEventTargetLike {
  addEventListener(type: string, listener: EventListenerOrEventListenerObject): void;
  removeEventListener(type: string, listener: EventListenerOrEventListenerObject): void;
}

const POST_NAV_CAPTURE_WINDOW_MS = 2000;

function readMonoNow(): number {
  try {
    if (typeof performance !== 'undefined' && typeof performance.now === 'function') {
      return performance.now();
    }
  } catch {
    // Fallback below
  }
  return Date.now();
}

function getRedactedCurrentUrl(): string | null {
  if (typeof window === 'undefined' || !window.location) return null;
  const loc = window.location;
  const raw =
    typeof loc.href === 'string' && loc.href.length > 0
      ? loc.href
      : `${loc.pathname ?? ''}${loc.search ?? ''}${loc.hash ?? ''}`;
  return redactUrlForDiagnostics(raw);
}

function readNavigationTimingSummary(): Record<string, unknown> | undefined {
  try {
    if (typeof performance === 'undefined' || typeof performance.getEntriesByType !== 'function') {
      return undefined;
    }
    const entries = performance.getEntriesByType('navigation');
    const first = entries[0] as unknown as Record<string, unknown> | undefined;
    if (!first || typeof first !== 'object') {
      return undefined;
    }
    const summary: Record<string, unknown> = {};
    if (typeof first['type'] === 'string') summary['type'] = first['type'];
    if (typeof first['redirectCount'] === 'number') summary['redirectCount'] = first['redirectCount'];
    if (typeof first['transferSize'] === 'number') summary['transferSize'] = first['transferSize'];
    if (typeof first['domInteractive'] === 'number') {
      summary['domInteractiveMs'] = Number(first['domInteractive'].toFixed(1));
    }
    if (typeof first['name'] === 'string') {
      summary['name'] = redactUrlForDiagnostics(first['name']);
    }
    return Object.keys(summary).length > 0 ? summary : undefined;
  } catch {
    return undefined;
  }
}

function getNavigationApi(): NavigationEventTargetLike | null {
  try {
    if (typeof window === 'undefined' || !('navigation' in window)) return null;
    const candidate = (window as unknown as { navigation?: unknown }).navigation;
    if (
      candidate &&
      typeof candidate === 'object' &&
      typeof (candidate as NavigationEventTargetLike).addEventListener === 'function' &&
      typeof (candidate as NavigationEventTargetLike).removeEventListener === 'function'
    ) {
      return candidate as NavigationEventTargetLike;
    }
  } catch {
    // Ignore feature-detection access failures
  }
  return null;
}

function isNavOrDrawerSummary(target: string, path: ReadonlyArray<string>): boolean {
  const haystacks = [target, ...path];
  return haystacks.some(
    (entry) =>
      entry.includes('.nav-item') ||
      entry.includes('.mobile-nav-btn') ||
      entry.includes('.sidebar-close-btn') ||
      entry.includes('.sidebar-backdrop') ||
      entry.includes('.lab-sidebar') ||
      entry.includes('[route='),
  );
}

/**
 * Attaches read-only browser lifecycle, route transition, network, navigation,
 * capture-phase input, and error observers.
 * Explicitly excludes `beforeunload` so browser Back-Forward Cache (bfcache) stays unaffected.
 */
export function attachDiagnosticObservers(diagLog: DiagnosticLogStore): {
  recordNavigateCall: (routeId: RouteId, sameRoute?: boolean) => void;
  recordRouteTransition: (routeId: RouteId) => void;
  recordPageHide: (persisted: boolean, routeId: RouteId) => void;
  dispose: () => void;
} {
  let previousRouteId: RouteId | null = null;
  let disposed = false;
  let postNavWindowUntilMono = -Infinity;
  let pendingNavigateCall: { routeId: RouteId; callerStack?: string } | null = null;

  const safeRecord = (
    category: Parameters<DiagnosticLogStore['record']>[0],
    event: string,
    data?: Record<string, unknown>,
  ) => {
    try {
      diagLog.record(category, event, data);
    } catch {
      // Never allow diagnostic capture errors to interrupt application execution
    }
  };

  const navApi = getNavigationApi();
  const navTiming = readNavigationTimingSummary();

  safeRecord('lifecycle', 'boot', {
    bootNumber: diagLog.getBootNumber(),
    recoveredPriorEntries: diagLog.getRecoveredPriorCount(),
    storageHealthy: diagLog.isStorageHealthy(),
    onLine: typeof navigator !== 'undefined' ? navigator.onLine : null,
    visibilityState: typeof document !== 'undefined' ? document.visibilityState : 'unknown',
    initialHash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : '',
    currentUrl: getRedactedCurrentUrl(),
    referrer:
      typeof document !== 'undefined' && typeof document.referrer === 'string' && document.referrer
        ? redactUrlForDiagnostics(document.referrer)
        : null,
    hasRoomQuery:
      typeof window !== 'undefined'
        ? new URLSearchParams(window.location.search).has('room')
        : false,
    mobileViewport:
      typeof window !== 'undefined' && typeof window.matchMedia === 'function'
        ? window.matchMedia('(max-width: 960px)').matches
        : null,
    hasNavigationApi: Boolean(navApi),
    userAgent: typeof navigator !== 'undefined' ? navigator.userAgent : null,
    ...(navTiming ? { navTiming } : {}),
  });

  const onVisibilityChange = () => {
    safeRecord('lifecycle', 'visibilitychange', {
      visibilityState: document.visibilityState,
      route: previousRouteId,
      hash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : '',
      url: getRedactedCurrentUrl(),
    });
  };

  const onPageShow = (event: PageTransitionEvent) => {
    safeRecord('lifecycle', 'pageshow', {
      persisted: event.persisted,
      visibilityState: document.visibilityState,
      route: previousRouteId,
      hash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : '',
      url: getRedactedCurrentUrl(),
    });
  };

  const onOnline = () => {
    safeRecord('network', 'online', {
      onLine: true,
      route: previousRouteId,
    });
  };

  const onOffline = () => {
    safeRecord('network', 'offline', {
      onLine: false,
      route: previousRouteId,
    });
  };

  const onError = (event: ErrorEvent) => {
    safeRecord('error', 'window_error', {
      message: event.message || 'Unknown script error',
      filename: event.filename ? redactUrlForDiagnostics(event.filename) : undefined,
      lineno: event.lineno || undefined,
      colno: event.colno || undefined,
      route: previousRouteId,
    });
  };

  const onUnhandledRejection = (event: PromiseRejectionEvent) => {
    const reasonText =
      event.reason instanceof Error
        ? `${event.reason.name}: ${event.reason.message}`
        : String(event.reason ?? 'Unknown rejection');
    safeRecord('error', 'unhandledrejection', {
      reason: reasonText,
      route: previousRouteId,
    });
  };

  const onHashChange = (event: HashChangeEvent) => {
    const e = event as Partial<HashChangeEvent>;
    safeRecord('navigation', 'hashchange', {
      route: previousRouteId,
      currentHash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : '',
      ...(typeof e.oldURL === 'string' && e.oldURL ? { oldUrl: redactUrlForDiagnostics(e.oldURL) } : {}),
      ...(typeof e.newURL === 'string' && e.newURL ? { newUrl: redactUrlForDiagnostics(e.newURL) } : {}),
    });
  };

  const onPopState = (event: PopStateEvent) => {
    const e = event as Partial<PopStateEvent>;
    safeRecord('navigation', 'popstate', {
      route: previousRouteId,
      hasState: e.state !== null && e.state !== undefined,
      currentHash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : '',
      url: getRedactedCurrentUrl(),
    });
  };

  const onNavigateEvent = (rawEvent: Event) => {
    const e = rawEvent as unknown as Record<string, unknown>;
    const payload: Record<string, unknown> = { route: previousRouteId };
    if (typeof e['navigationType'] === 'string') payload['navigationType'] = e['navigationType'];
    if (typeof e['hashChange'] === 'boolean') payload['hashChange'] = e['hashChange'];
    if (typeof e['userInitiated'] === 'boolean') payload['userInitiated'] = e['userInitiated'];
    if (typeof e['canIntercept'] === 'boolean') payload['canIntercept'] = e['canIntercept'];
    if ('downloadRequest' in e) payload['hasDownloadRequest'] = Boolean(e['downloadRequest']);
    if ('formData' in e) payload['hasFormData'] = Boolean(e['formData']);

    const dest = e['destination'];
    if (dest && typeof dest === 'object') {
      const destObj = dest as Record<string, unknown>;
      if (typeof destObj['url'] === 'string') {
        payload['destinationUrl'] = redactUrlForDiagnostics(destObj['url']);
      }
      if (typeof destObj['sameDocument'] === 'boolean') {
        payload['sameDocument'] = destObj['sameDocument'];
      }
    }

    const navType = payload['navigationType'];
    const expectedSameDocNav =
      payload['sameDocument'] === true &&
      (navType === 'push' || navType === 'replace' || navType === 'traverse');
    if (!expectedSameDocNav) {
      const stack = captureBoundedStack(1, 6);
      if (stack) payload['stack'] = stack;
    }

    safeRecord('navigation', 'navigate_api', payload);
  };

  const recordPointerOrClick = (kind: 'pointerdown' | 'pointerup' | 'click', event: Event) => {
    const now = readMonoNow();
    const target = summarizeDomTarget(event.target);
    const composedPath = summarizeComposedPath(event, 6);
    const navControl = isNavOrDrawerSummary(target, composedPath);

    if (navControl) {
      postNavWindowUntilMono = now + POST_NAV_CAPTURE_WINDOW_MS;
    }

    const inPostNavWindow = now <= postNavWindowUntilMono;
    const isCanvas = target.startsWith('canvas');
    if (kind === 'click') {
      if (isCanvas && !inPostNavWindow && !navControl) return;
    } else if (!navControl && !inPostNavWindow) {
      return;
    }

    const evRecord = event as unknown as Record<string, unknown>;
    const data: Record<string, unknown> = {
      target,
      isTrusted: typeof event.isTrusted === 'boolean' ? event.isTrusted : null,
      route: previousRouteId,
      composedPath,
    };
    if (typeof evRecord['pointerType'] === 'string') {
      data['pointerType'] = evRecord['pointerType'];
    }
    if (typeof evRecord['button'] === 'number') {
      data['button'] = evRecord['button'];
    }
    safeRecord('input', kind, data);
  };

  const onPointerDownCapture = (event: Event) => recordPointerOrClick('pointerdown', event);
  const onPointerUpCapture = (event: Event) => recordPointerOrClick('pointerup', event);
  const onClickCapture = (event: Event) => recordPointerOrClick('click', event);

  const onSubmitCapture = (event: Event) => {
    const e = event as unknown as Record<string, unknown>;
    const submitter =
      'submitter' in e && e['submitter'] ? summarizeDomTarget(e['submitter']) : null;
    safeRecord('input', 'submit_capture', {
      target: summarizeDomTarget(event.target),
      submitter,
      defaultPrevented: typeof event.defaultPrevented === 'boolean' ? event.defaultPrevented : null,
      isTrusted: typeof event.isTrusted === 'boolean' ? event.isTrusted : null,
      route: previousRouteId,
      composedPath: summarizeComposedPath(event, 6),
    });
  };

  if (typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', onVisibilityChange);
    document.addEventListener('pointerdown', onPointerDownCapture, { capture: true, passive: true });
    document.addEventListener('pointerup', onPointerUpCapture, { capture: true, passive: true });
    document.addEventListener('click', onClickCapture, { capture: true, passive: true });
    document.addEventListener('submit', onSubmitCapture, { capture: true, passive: true });
  }
  if (typeof window !== 'undefined') {
    window.addEventListener('pageshow', onPageShow);
    window.addEventListener('online', onOnline);
    window.addEventListener('offline', onOffline);
    window.addEventListener('error', onError);
    window.addEventListener('unhandledrejection', onUnhandledRejection);
    window.addEventListener('hashchange', onHashChange);
    window.addEventListener('popstate', onPopState);
  }
  navApi?.addEventListener('navigate', onNavigateEvent);

  return {
    recordNavigateCall(routeId: RouteId, sameRoute = false) {
      if (disposed) return;
      postNavWindowUntilMono = readMonoNow() + POST_NAV_CAPTURE_WINDOW_MS;
      const callerStack = captureBoundedStack(1, 6);
      if (sameRoute || previousRouteId === routeId) {
        safeRecord('navigation', 'navigate_same_route', {
          route: routeId,
          ...(callerStack ? { callerStack } : {}),
        });
      } else {
        pendingNavigateCall = { routeId, ...(callerStack ? { callerStack } : {}) };
      }
    },
    recordRouteTransition(routeId: RouteId) {
      if (disposed || previousRouteId === routeId) return;
      postNavWindowUntilMono = readMonoNow() + POST_NAV_CAPTURE_WINDOW_MS;
      const pending =
        pendingNavigateCall && pendingNavigateCall.routeId === routeId ? pendingNavigateCall : null;
      pendingNavigateCall = null;
      safeRecord('route', 'transition', {
        from: previousRouteId ?? 'INITIAL',
        to: routeId,
        hash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : `#/${routeId}`,
        url: getRedactedCurrentUrl(),
        ...(pending?.callerStack ? { callerStack: pending.callerStack } : {}),
      });
      previousRouteId = routeId;
    },
    recordPageHide(persisted: boolean, routeId: RouteId) {
      safeRecord('lifecycle', 'pagehide', {
        persisted,
        visibilityState: typeof document !== 'undefined' ? document.visibilityState : 'unknown',
        route: routeId,
        hash: typeof window !== 'undefined' ? redactSensitiveText(window.location.hash) : '',
        url: getRedactedCurrentUrl(),
      });
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      if (typeof document !== 'undefined') {
        document.removeEventListener('visibilitychange', onVisibilityChange);
        document.removeEventListener('pointerdown', onPointerDownCapture, { capture: true });
        document.removeEventListener('pointerup', onPointerUpCapture, { capture: true });
        document.removeEventListener('click', onClickCapture, { capture: true });
        document.removeEventListener('submit', onSubmitCapture, { capture: true });
      }
      if (typeof window !== 'undefined') {
        window.removeEventListener('pageshow', onPageShow);
        window.removeEventListener('online', onOnline);
        window.removeEventListener('offline', onOffline);
        window.removeEventListener('error', onError);
        window.removeEventListener('unhandledrejection', onUnhandledRejection);
        window.removeEventListener('hashchange', onHashChange);
        window.removeEventListener('popstate', onPopState);
      }
      navApi?.removeEventListener('navigate', onNavigateEvent);
    },
  };
}

export interface ProtocolLabBridgeInspectorSnapshot {
  readonly bridgeId: string;
  readonly sessionId: string;
  readonly localPeerId: string;
  readonly localGeneration: number;
  readonly disposed: boolean;
  readonly playbackState: Readonly<PlaybackState>;
  readonly currentPositionMs: number;
  readonly diagnostic: EngineCoreDiagnosticSnapshot;
  readonly controlServiceStats: ServiceStats;
}

export interface ProtocolLabInspectorHandle {
  getTelemetrySnapshot(): TelemetrySnapshot;
  getBridgeSnapshot(): ProtocolLabBridgeInspectorSnapshot | null;
  getSyncTelemetrySnapshot(): SyncTelemetrySnapshot | null;
}

declare global {
  interface Window {
    __SYNCPLAY_PROTOCOL_LAB_INSPECT__?: ProtocolLabInspectorHandle;
  }
}

export function createReadOnlyProtocolLabInspector(
  store: TelemetryStore,
  coordinator: SessionCoordinator,
): ProtocolLabInspectorHandle {
  return Object.freeze({
    getTelemetrySnapshot: (): TelemetrySnapshot => store.getSnapshot(),
    getBridgeSnapshot: (): ProtocolLabBridgeInspectorSnapshot | null => {
      const bridge = coordinator.getSyncBridge();
      if (!bridge || bridge.isDisposed) return null;
      const state = bridge.getPlaybackState();
      const diag = bridge.getDiagnosticSnapshot();
      const stats = bridge.getControlServiceStats();
      return Object.freeze({
        bridgeId: bridge.bridgeId,
        sessionId: bridge.sessionId,
        localPeerId: bridge.localPeerId,
        localGeneration: bridge.getLocalGeneration(),
        disposed: bridge.isDisposed,
        playbackState: Object.freeze({
          ...state,
          lastAppliedEvent: state.lastAppliedEvent
            ? Object.freeze({ ...state.lastAppliedEvent })
            : undefined,
        }),
        currentPositionMs: bridge.getCurrentPositionMs(),
        diagnostic: Object.freeze({
          ...diag,
          replicationFrontier: Object.freeze({ ...diag.replicationFrontier }),
          localFrontier: Object.freeze({ ...diag.localFrontier }),
          baseSnapshotFrontier: Object.freeze({ ...diag.baseSnapshotFrontier }),
        }),
        controlServiceStats: Object.freeze({
          ...stats,
          deduplication: Object.freeze({ ...stats.deduplication }),
        }),
      });
    },
    getSyncTelemetrySnapshot: (): SyncTelemetrySnapshot | null => {
      const bridge = coordinator.getSyncBridge();
      if (!bridge || bridge.isDisposed) return null;
      const snap = bridge.getTelemetryStore().getSnapshot();
      return Object.freeze({
        ...snap,
        entries: Object.freeze(
          snap.entries.map((entry) =>
            Object.freeze({
              ...entry,
              causalContext: entry.causalContext
                ? Object.freeze({ ...entry.causalContext })
                : undefined,
            }),
          ),
        ),
      });
    },
  });
}

function bootstrap(): void {
  const appHost = document.getElementById('app');
  if (!appHost) {
    throw new Error('Root #app mount element missing');
  }

  const diagLog = new DiagnosticLogStore();
  const diagObservers = attachDiagnosticObservers(diagLog);

  const store = new TelemetryStore();
  const coordinator = new SessionCoordinator({ store });
  const router = new HashRouter();

  const shell = new AppShell({
    hostEl: appHost,
    onNavigate: (routeId) => {
      diagObservers.recordNavigateCall(routeId, router.getCurrentRoute().id === routeId);
      router.navigate(routeId);
    },
  });

  const getSavedSession = () => coordinator.getSavedSession();

  const topologyPage = new TopologyPage({
    callbacks: {
      onCreateRoom: (serverUrl, icePreset) => {
        void coordinator.createRoom(serverUrl, icePreset);
      },
      onJoinRoom: (serverUrl, roomId, icePreset) => {
        void coordinator.joinRoom(serverUrl, roomId, icePreset);
      },
      onRejoinSaved: () => {
        const saved = coordinator.getSavedSession();
        if (saved) {
          void coordinator.rejoinWithCredentials(saved);
        }
      },
      onLeave: () => {
        void coordinator.leave();
      },
      onRetryPeer: (peerId) => {
        void coordinator.retryPeerConnection(peerId);
      },
      onClearLogs: () => {
        store.clearLogs();
      },
    },
    getSavedSession,
    onWebglContextEvent: (kind, detail) => {
      diagLog.record('webgl', kind === 'lost' ? 'webglcontextlost' : 'webglcontextrestored', {
        detail,
        route: router.getCurrentRoute().id,
      });
    },
  });

  const playbackPage = new PlaybackPage();
  const unsubSyncBridge = coordinator.onSyncBridgeChange((bridge) => {
    playbackPage.setSyncBridge(bridge);
  });
  if (typeof window !== 'undefined') {
    window.__SYNCPLAY_PROTOCOL_LAB_INSPECT__ = createReadOnlyProtocolLabInspector(
      store,
      coordinator,
    );
  }
  const eventsPage = new EventsPage(diagLog);
  const replicationPage = new ReplicationPage();
  const failuresPage = new FailuresPage(
    {
      onLeaveSession: () => {
        void coordinator.leave();
      },
      onRejoinSaved: () => {
        const saved = coordinator.getSavedSession();
        if (saved) {
          void coordinator.rejoinWithCredentials(saved);
        }
      },
      onRetryPeer: (peerId) => {
        void coordinator.retryPeerConnection(peerId);
      },
    },
    getSavedSession,
  );
  const recoveryPage = new RecoveryPage();
  const roadmapPage = new RoadmapPage();

  shell.registerPage(topologyPage);
  shell.registerPage(playbackPage);
  shell.registerPage(eventsPage);
  shell.registerPage(replicationPage);
  shell.registerPage(failuresPage);
  shell.registerPage(recoveryPage);
  shell.registerPage(roadmapPage);

  const unsubStore = store.subscribe((snapshot) => {
    diagLog.observeTelemetrySnapshot(snapshot);
    shell.renderSnapshot(snapshot);
  });

  const unsubRouter = router.subscribe((route) => {
    diagObservers.recordRouteTransition(route.id);
    shell.setRoute(route);
  });

  const onPageHide = (event: PageTransitionEvent) => {
    // Record lifecycle termination synchronously BEFORE releasing session/transport resources
    diagObservers.recordPageHide(event.persisted, router.getCurrentRoute().id);
    diagLog.record('lifecycle', 'teardown_begin', { reason: 'pagehide' });
    unsubSyncBridge();
    playbackPage.setSyncBridge(null);
    if (typeof window !== 'undefined') {
      delete window.__SYNCPLAY_PROTOCOL_LAB_INSPECT__;
    }
    diagObservers.dispose();
    unsubStore();
    unsubRouter();
    router.dispose();
    shell.dispose();
    diagLog.dispose();
    void coordinator.dispose();
  };
  window.addEventListener('pagehide', onPageHide, { once: true });
}

// Guard test imports running in environments without a DOM host cleanly
if (typeof document !== 'undefined' && document.getElementById('app')) {
  bootstrap();
}
