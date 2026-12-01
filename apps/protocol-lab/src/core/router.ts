import type { Unsubscribe } from '@syncplay/peer-mesh';

export type RouteId =
  | 'topology'
  | 'playback'
  | 'events'
  | 'replication'
  | 'failures'
  | 'recovery'
  | 'roadmap';

export type RouteGroupId = 'observe' | 'test-recover' | 'architecture';

export type FeatureAvailability =
  | 'LIVE'
  | 'PREVIEW_M2'
  | 'PARTIAL'
  | 'IMPLEMENTED_NOT_INTEGRATED'
  | 'DESIGN_ONLY';

export interface RouteDefinition {
  readonly id: RouteId;
  readonly index: string;
  readonly hash: `#/${RouteId}`;
  readonly group: RouteGroupId;
  readonly title: string;
  readonly navLabel: string;
  readonly subtitle: string;
  readonly availability: FeatureAvailability;
  readonly availabilityLabel: string;
}

export const ROUTE_GROUPS: ReadonlyArray<{
  readonly id: RouteGroupId;
  readonly label: string;
}> = [
  { id: 'observe', label: 'Observe' },
  { id: 'test-recover', label: 'Test & Recover' },
  { id: 'architecture', label: 'Architecture' },
];

export const ROUTES: ReadonlyArray<RouteDefinition> = [
  {
    id: 'topology',
    index: '01',
    hash: '#/topology',
    group: 'observe',
    title: 'Network Topology',
    navLabel: 'Network Topology',
    subtitle: 'Equal-peer local WebRTC perspective, room membership, and real RTT measurements',
    availability: 'LIVE',
    availabilityLabel: 'LIVE · M1',
  },
  {
    id: 'playback',
    index: '02',
    hash: '#/playback',
    group: 'observe',
    title: 'Synchronized Playback',
    navLabel: 'Synchronized Playback',
    subtitle: 'Leaderless media synchronization via ControlEventServiceImpl and LeaderlessSyncEngine',
    availability: 'PREVIEW_M2',
    availabilityLabel: 'PREVIEW · M2',
  },
  {
    id: 'events',
    index: '03',
    hash: '#/events',
    group: 'observe',
    title: 'Protocol Event Inspector',
    navLabel: 'Protocol Event Inspector',
    subtitle: 'Transport logs live now; causal envelope inspection activates in Milestone 2',
    availability: 'PREVIEW_M2',
    availabilityLabel: 'PREVIEW · M2',
  },
  {
    id: 'replication',
    index: '04',
    hash: '#/replication',
    group: 'observe',
    title: 'Leaderless Replication',
    navLabel: 'Leaderless Replication',
    subtitle: 'Replication vectors, dependency gaps, digests, and bounded anti-entropy repair',
    availability: 'IMPLEMENTED_NOT_INTEGRATED',
    availabilityLabel: 'PKG ONLY · M3',
  },
  {
    id: 'failures',
    index: '05',
    hash: '#/failures',
    group: 'test-recover',
    title: 'Failure Simulation',
    navLabel: 'Failure Simulation',
    subtitle: 'Safe live session fault actions vs. upcoming synthetic network fault harness',
    availability: 'PARTIAL',
    availabilityLabel: 'PARTIAL · M1.5',
  },
  {
    id: 'recovery',
    index: '06',
    hash: '#/recovery',
    group: 'test-recover',
    title: 'Recovery Dashboard',
    navLabel: 'Recovery Dashboard',
    subtitle: 'M4 snapshot recovery integration readiness and M5.0 design-only governance status',
    availability: 'DESIGN_ONLY',
    availabilityLabel: 'M4 UNWIRED · M5.0 DESIGN-ONLY',
  },
  {
    id: 'roadmap',
    index: '07',
    hash: '#/roadmap',
    group: 'architecture',
    title: 'Development Roadmap',
    navLabel: 'Development Roadmap',
    subtitle: 'Repository-backed engineering evidence from Phase 0 through Phase 7.5',
    availability: 'LIVE',
    availabilityLabel: 'EVIDENCE · STATIC',
  },
];

const ROUTE_BY_ID = new Map<RouteId, RouteDefinition>(
  ROUTES.map((route) => [route.id, route]),
);

export const DEFAULT_ROUTE_ID: RouteId = 'topology';

export interface HashWriteOptions {
  readonly replace?: boolean;
}

export interface HashTarget {
  getHash(): string;
  setHash(nextHash: string, options?: HashWriteOptions): void;
  subscribe(listener: () => void): Unsubscribe;
}

function normalizeRouteHash(rawHash: string): string {
  const trimmed = rawHash.trim();
  if (!trimmed) return '';
  return trimmed.startsWith('#') ? trimmed : `#${trimmed}`;
}

function readPreservedHistoryState(historyObj: History): unknown {
  try {
    return historyObj.state ?? null;
  } catch {
    return null;
  }
}

export function createBrowserHashTarget(): HashTarget {
  return {
    getHash: () => (typeof window !== 'undefined' ? window.location.hash : ''),
    setHash: (nextHash: string, options?: HashWriteOptions) => {
      if (typeof window === 'undefined' || !window.location) return;
      const normalizedHash = normalizeRouteHash(nextHash);
      if (window.location.hash === normalizedHash) return;

      const historyObj = typeof window.history !== 'undefined' ? window.history : undefined;
      const methodName = options?.replace ? 'replaceState' : 'pushState';
      const historyWrite = historyObj?.[methodName];

      if (historyObj && typeof historyWrite === 'function') {
        // Preserve pathname, ?room=<ID> query parameters, and any host history.state without assigning location.hash.
        const pathname =
          typeof window.location.pathname === 'string' && window.location.pathname.length > 0
            ? window.location.pathname
            : '/';
        const search = typeof window.location.search === 'string' ? window.location.search : '';
        historyWrite.call(
          historyObj,
          readPreservedHistoryState(historyObj),
          '',
          `${pathname}${search}${normalizedHash}`,
        );
        return;
      }

      // Defensive fallback only for environments lacking History API methods (e.g. minimal test stubs).
      window.location.hash = normalizedHash;
    },
    subscribe: (listener: () => void) => {
      if (typeof window === 'undefined') {
        return () => {};
      }
      // Observe both Back/Forward traversal (popstate) and external/manual fragment edits (hashchange).
      window.addEventListener('popstate', listener);
      window.addEventListener('hashchange', listener);
      return () => {
        window.removeEventListener('popstate', listener);
        window.removeEventListener('hashchange', listener);
      };
    },
  };
}

export function parseRouteHash(rawHash: string): RouteId {
  const normalized = rawHash.trim().toLowerCase();
  const withoutPrefix = normalized.replace(/^#\/?/, '').replace(/\/+$/, '');
  if (!withoutPrefix) {
    return DEFAULT_ROUTE_ID;
  }
  const candidate = withoutPrefix as RouteId;
  return ROUTE_BY_ID.has(candidate) ? candidate : DEFAULT_ROUTE_ID;
}

export function getRouteDefinition(id: RouteId): RouteDefinition {
  return ROUTE_BY_ID.get(id) ?? ROUTE_BY_ID.get(DEFAULT_ROUTE_ID)!;
}

export class HashRouter {
  private readonly target: HashTarget;
  private readonly listeners = new Set<(route: RouteDefinition) => void>();
  private currentRouteId: RouteId;
  private readonly unsubscribeHash: Unsubscribe;
  private disposed = false;

  constructor(target: HashTarget = createBrowserHashTarget()) {
    this.target = target;
    this.currentRouteId = parseRouteHash(target.getHash());

    const expectedHash = getRouteDefinition(this.currentRouteId).hash;
    if (this.target.getHash() !== expectedHash) {
      // Canonicalize startup URL in place (replaceState) to avoid adding an extra Back history entry.
      this.target.setHash(expectedHash, { replace: true });
    }

    this.unsubscribeHash = this.target.subscribe(() => {
      if (this.disposed) return;
      const nextId = parseRouteHash(this.target.getHash());
      const canonicalHash = getRouteDefinition(nextId).hash;
      if (this.target.getHash() !== canonicalHash) {
        this.target.setHash(canonicalHash, { replace: true });
      }
      if (nextId !== this.currentRouteId) {
        this.currentRouteId = nextId;
        this.emit();
      }
    });
  }

  getCurrentRoute(): RouteDefinition {
    return getRouteDefinition(this.currentRouteId);
  }

  navigate(routeId: RouteId): void {
    if (this.disposed) return;
    const def = getRouteDefinition(routeId);
    const changed = def.id !== this.currentRouteId;
    this.currentRouteId = def.id;
    if (changed) {
      this.target.setHash(def.hash);
      this.emit();
      return;
    }
    if (this.target.getHash() !== def.hash) {
      this.target.setHash(def.hash, { replace: true });
    }
  }

  subscribe(listener: (route: RouteDefinition) => void): Unsubscribe {
    this.listeners.add(listener);
    listener(this.getCurrentRoute());
    return () => {
      this.listeners.delete(listener);
    };
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.unsubscribeHash();
    this.listeners.clear();
  }

  private emit(): void {
    const route = this.getCurrentRoute();
    for (const listener of this.listeners) {
      listener(route);
    }
  }
}
