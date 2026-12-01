import { afterEach, describe, expect, it } from 'vitest';
import {
  DEFAULT_ROUTE_ID,
  HashRouter,
  ROUTES,
  createBrowserHashTarget,
  parseRouteHash,
  type HashTarget,
  type HashWriteOptions,
} from '../core/router.js';
import {
  M5_0_GOVERNANCE_SUMMARY,
  PROTOCOL_ROADMAP_EVIDENCE,
} from '../data/roadmap-evidence.js';
import { TelemetryStore } from '../core/telemetry-store.js';
import { EventsPage } from '../ui/pages/events-page.js';
import { FailuresPage } from '../ui/pages/failures-page.js';
import { PlaybackPage } from '../ui/pages/playback-page.js';
import { RecoveryPage } from '../ui/pages/recovery-page.js';
import { ReplicationPage } from '../ui/pages/replication-page.js';
import { RoadmapPage } from '../ui/pages/roadmap-page.js';
import { AppShell, type LabPageController } from '../ui/shell/app-shell.js';

class MockHashTarget implements HashTarget {
  hash: string;
  setCalls: string[] = [];
  setModes: Array<'push' | 'replace'> = [];
  private listeners = new Set<() => void>();

  constructor(initialHash = '') {
    this.hash = initialHash;
  }

  getHash(): string {
    return this.hash;
  }

  setHash(nextHash: string, options?: HashWriteOptions): void {
    this.hash = nextHash;
    this.setCalls.push(nextHash);
    this.setModes.push(options?.replace ? 'replace' : 'push');
  }

  subscribe(listener: () => void) {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  simulateExternalHashChange(nextHash: string): void {
    this.hash = nextHash;
    for (const l of this.listeners) {
      l();
    }
  }
}

class MockClassList {
  private readonly tokens = new Set<string>();

  constructor(private readonly owner: MockElement) {}

  add(...items: string[]): void {
    for (const item of items) {
      for (const part of item.split(/\s+/).filter(Boolean)) {
        this.tokens.add(part);
      }
    }
  }

  remove(...items: string[]): void {
    for (const item of items) {
      this.tokens.delete(item);
    }
  }

  toggle(token: string, force?: boolean): boolean {
    if (force === true) {
      this.tokens.add(token);
      return true;
    }
    if (force === false) {
      this.tokens.delete(token);
      return false;
    }
    if (this.tokens.has(token)) {
      this.tokens.delete(token);
      return false;
    }
    this.tokens.add(token);
    return true;
  }

  contains(token: string): boolean {
    return this.tokens.has(token);
  }

  syncFromString(value: string): void {
    this.tokens.clear();
    this.add(value);
  }

  toString(): string {
    return [...this.tokens].join(' ');
  }
}

class MockElement {
  id = '';
  title = '';
  hidden = false;
  disabled = false;
  type = '';
  value = '';
  colSpan = 1;
  style: Record<string, string> = {};
  dataset: Record<string, string> = {};
  readonly attributes = new Map<string, string>();
  readonly children: MockNode[] = [];
  readonly classList: MockClassList;
  private _text = '';
  private readonly listeners = new Map<string, Set<(e: unknown) => void>>();

  constructor(readonly tagName: string) {
    this.classList = new MockClassList(this);
  }

  get className(): string {
    return this.classList.toString();
  }

  set className(val: string) {
    this.classList.syncFromString(val);
  }

  get textContent(): string {
    if (this.children.length === 0) return this._text;
    return this._text + this.children.map((c) => c.textContent).join('');
  }

  set textContent(val: string) {
    this._text = String(val ?? '');
    this.children.length = 0;
  }

  setAttribute(name: string, value: string): void {
    this.attributes.set(name, value);
  }

  getAttribute(name: string): string | null {
    return this.attributes.get(name) ?? null;
  }

  removeAttribute(name: string): void {
    this.attributes.delete(name);
  }

  addEventListener(type: string, cb: (e: unknown) => void): void {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(cb);
  }

  removeEventListener(type: string, cb: (e: unknown) => void): void {
    this.listeners.get(type)?.delete(cb);
  }

  click(): void {
    for (const cb of this.listeners.get('click') ?? []) {
      cb({ preventDefault: () => {} });
    }
  }

  append(...nodes: Array<MockNode | string>): void {
    for (const node of nodes) {
      if (typeof node === 'string') {
        this.children.push(new MockTextNode(node));
      } else {
        this.children.push(node);
      }
    }
  }

  appendChild(node: MockNode): MockNode {
    this.children.push(node);
    return node;
  }

  replaceChildren(...nodes: MockNode[]): void {
    this.children.length = 0;
    this._text = '';
    for (const n of nodes) {
      this.children.push(n);
    }
  }

  findAll(predicate: (el: MockElement) => boolean): MockElement[] {
    const out: MockElement[] = [];
    const walk = (node: MockNode) => {
      if (node instanceof MockElement) {
        if (predicate(node)) out.push(node);
        for (const child of node.children) walk(child);
      }
    };
    walk(this);
    return out;
  }
}

class MockTextNode {
  constructor(public textContent: string) {}
}

type MockNode = MockElement | MockTextNode;

function installMinimalDomStub(): () => void {
  const prevDoc = globalThis.document;
  const prevWin = globalThis.window;

  const docStub = {
    createElement: (tag: string) => new MockElement(tag.toLowerCase()),
    createTextNode: (text: string) => new MockTextNode(text),
  };

  const winListeners = new Map<string, Set<(e: unknown) => void>>();
  const winStub = {
    addEventListener: (type: string, cb: (e: unknown) => void) => {
      let set = winListeners.get(type);
      if (!set) {
        set = new Set();
        winListeners.set(type, set);
      }
      set.add(cb);
    },
    removeEventListener: (type: string, cb: (e: unknown) => void) => {
      winListeners.get(type)?.delete(cb);
    },
  };

  (globalThis as unknown as { document: unknown }).document = docStub;
  (globalThis as unknown as { window: unknown }).window = winStub;

  return () => {
    (globalThis as unknown as { document: unknown }).document = prevDoc;
    (globalThis as unknown as { window: unknown }).window = prevWin;
  };
}

describe('HashRouter & Route Registry (Milestone 1.5)', () => {
  it('defines all 7 required destinations and falls back unknown hashes to topology', () => {
    expect(ROUTES).toHaveLength(7);
    expect(ROUTES.map((r) => r.id)).toEqual([
      'topology',
      'playback',
      'events',
      'replication',
      'failures',
      'recovery',
      'roadmap',
    ]);

    expect(parseRouteHash('')).toBe(DEFAULT_ROUTE_ID);
    expect(parseRouteHash('#/')).toBe('topology');
    expect(parseRouteHash('#/Playback/')).toBe('playback');
    expect(parseRouteHash('#/RECOVERY')).toBe('recovery');
    expect(parseRouteHash('#/nonexistent-page')).toBe('topology');
  });

  it('synchronizes external hashchange navigation cleanly and cleans up on dispose', () => {
    const target = new MockHashTarget('#/invalid');
    const router = new HashRouter(target);
    expect(router.getCurrentRoute().id).toBe('topology');
    expect(target.getHash()).toBe('#/topology');

    const observed: string[] = [];
    const unsub = router.subscribe((route) => observed.push(route.id));

    router.navigate('events');
    expect(target.getHash()).toBe('#/events');

    target.simulateExternalHashChange('#/roadmap');
    expect(router.getCurrentRoute().id).toBe('roadmap');

    target.simulateExternalHashChange('#/bogus');
    expect(router.getCurrentRoute().id).toBe('topology');
    expect(target.getHash()).toBe('#/topology');

    unsub();
    router.dispose();
    target.simulateExternalHashChange('#/playback');
    expect(observed).toEqual(['topology', 'events', 'roadmap', 'topology']);
  });

  it('distinguishes startup/external replace canonicalization from normal navigate push and skips same-route writes', () => {
    const target = new MockHashTarget('');
    const router = new HashRouter(target);

    expect(target.setCalls).toEqual(['#/topology']);
    expect(target.setModes).toEqual(['replace']);

    const observed: string[] = [];
    const unsub = router.subscribe((route) => observed.push(route.id));

    // Normal navigation pushes
    router.navigate('playback');
    expect(target.setCalls).toEqual(['#/topology', '#/playback']);
    expect(target.setModes).toEqual(['replace', 'push']);

    // Same-route click emits nothing and creates no extra entry
    router.navigate('playback');
    expect(target.setCalls).toEqual(['#/topology', '#/playback']);
    expect(target.setModes).toEqual(['replace', 'push']);

    // External non-canonical hash canonicalizes via replace rather than push
    target.simulateExternalHashChange('#/Failures/');
    expect(target.setCalls).toEqual(['#/topology', '#/playback', '#/failures']);
    expect(target.setModes).toEqual(['replace', 'push', 'replace']);

    // Repeated same-route external notification emits once total
    target.simulateExternalHashChange('#/failures');
    expect(observed).toEqual(['topology', 'playback', 'failures']);

    unsub();
    router.dispose();
  });

  it('uses History API cleanly in createBrowserHashTarget, preserves ?room query & history.state, and deduplicates popstate+hashchange', () => {
    const prevWindow = globalThis.window;
    const listeners = new Map<string, Set<() => void>>();
    const historyCalls: Array<{
      method: 'pushState' | 'replaceState';
      state: unknown;
      url: string | URL | null | undefined;
    }> = [];
    const existingHostState = { hostContext: 'preserved', step: 9 };
    let locationHashWriteCount = 0;
    let rawHash = '';
    const rawPathname = '/lab/';
    const rawSearch = '?room=SYNC_42';

    const mockHistory = {
      state: existingHostState as unknown,
      pushState(data: unknown, _unused: string, url?: string | URL | null) {
        historyCalls.push({ method: 'pushState', state: data, url });
        if (typeof url === 'string') {
          const hashIndex = url.indexOf('#');
          rawHash = hashIndex >= 0 ? url.slice(hashIndex) : '';
        }
        mockHistory.state = data;
      },
      replaceState(data: unknown, _unused: string, url?: string | URL | null) {
        historyCalls.push({ method: 'replaceState', state: data, url });
        if (typeof url === 'string') {
          const hashIndex = url.indexOf('#');
          rawHash = hashIndex >= 0 ? url.slice(hashIndex) : '';
        }
        mockHistory.state = data;
      },
    };

    const mockLocation = {
      pathname: rawPathname,
      search: rawSearch,
      get hash() {
        return rawHash;
      },
      set hash(next: string) {
        locationHashWriteCount += 1;
        rawHash = next;
      },
    };

    (globalThis as unknown as { window: unknown }).window = {
      location: mockLocation,
      history: mockHistory,
      addEventListener: (type: string, cb: () => void) => {
        let set = listeners.get(type);
        if (!set) {
          set = new Set();
          listeners.set(type, set);
        }
        set.add(cb);
      },
      removeEventListener: (type: string, cb: () => void) => {
        listeners.get(type)?.delete(cb);
      },
    };

    const dispatchWin = (type: 'popstate' | 'hashchange', nextHash: string) => {
      rawHash = nextHash;
      for (const cb of [...(listeners.get(type) ?? [])]) {
        cb();
      }
    };

    try {
      const router = new HashRouter(createBrowserHashTarget());
      const emitted: string[] = [];
      const unsub = router.subscribe((route) => emitted.push(route.id));

      // Startup normalized '' -> '#/topology' via replaceState, preserving pathname, ?room=, and existing state
      expect(locationHashWriteCount).toBe(0);
      expect(historyCalls).toEqual([
        {
          method: 'replaceState',
          state: existingHostState,
          url: '/lab/?room=SYNC_42#/topology',
        },
      ]);

      // Normal navigation uses pushState and emits synchronously
      router.navigate('playback');
      expect(router.getCurrentRoute().id).toBe('playback');
      expect(emitted).toEqual(['topology', 'playback']);
      expect(historyCalls[1]).toEqual({
        method: 'pushState',
        state: existingHostState,
        url: '/lab/?room=SYNC_42#/playback',
      });

      // Same-route navigate does not call pushState again
      router.navigate('playback');
      expect(historyCalls).toHaveLength(2);

      // Safari Back fires paired popstate + hashchange -> must emit ONLY ONCE
      dispatchWin('popstate', '#/topology');
      dispatchWin('hashchange', '#/topology');
      expect(router.getCurrentRoute().id).toBe('topology');
      expect(emitted).toEqual(['topology', 'playback', 'topology']);

      // Browser Forward with popstate only (no hashchange) works too
      dispatchWin('popstate', '#/playback');
      expect(router.getCurrentRoute().id).toBe('playback');
      expect(emitted).toEqual(['topology', 'playback', 'topology', 'playback']);

      // External/manual fragment edit with hashchange only & bogus hash -> replaceState canonicalizes
      dispatchWin('hashchange', '#/nonexistent');
      expect(router.getCurrentRoute().id).toBe('topology');
      expect(historyCalls[2]).toEqual({
        method: 'replaceState',
        state: existingHostState,
        url: '/lab/?room=SYNC_42#/topology',
      });
      expect(locationHashWriteCount).toBe(0);

      expect(listeners.get('popstate')?.size).toBe(1);
      expect(listeners.get('hashchange')?.size).toBe(1);

      unsub();
      router.dispose();
      expect(listeners.get('popstate')?.size).toBe(0);
      expect(listeners.get('hashchange')?.size).toBe(0);
    } finally {
      (globalThis as unknown as { window: unknown }).window = prevWindow;
    }
  });
});

describe('Roadmap & Recovery Governance Boundaries (Milestone 1.5)', () => {
  it('enforces M5.0 as DESIGN-ONLY / NOT ACCEPTED and M5.1/M5.1a as unauthorized', () => {
    expect(M5_0_GOVERNANCE_SUMMARY.acceptanceStatus).toContain('NOT ACCEPTED');
    expect(M5_0_GOVERNANCE_SUMMARY.acceptanceStatus).toContain('NOT FROZEN');
    expect(M5_0_GOVERNANCE_SUMMARY.trackBAuthorization).toContain('UNAUTHORIZED');

    const m5 = PROTOCOL_ROADMAP_EVIDENCE.find((e) => e.id === 'phase-7-5-m5');
    expect(m5?.status).toBe('DESIGN-ONLY · NOT ACCEPTED');
    expect(m5?.tone).toBe('design-only');

    const m4 = PROTOCOL_ROADMAP_EVIDENCE.find((e) => e.id === 'phase-7-5-m4');
    expect(m4?.status).toBe('IMPLEMENTED (REOPENED)');
  });
});

describe('AppShell & Page Boundary Integration (Milestone 1.5)', () => {
  let restoreDom: (() => void) | null = null;

  afterEach(() => {
    restoreDom?.();
    restoreDom = null;
  });

  it('keeps Page 1 mounted while switching routes and invokes onActivate/onDeactivate', () => {
    restoreDom = installMinimalDomStub();

    const host = new MockElement('div');
    const store = new TelemetryStore(() => 1000);
    const navCalls: string[] = [];
    const shell = new AppShell({
      hostEl: host as unknown as HTMLElement,
      onNavigate: (id) => navCalls.push(id),
    });

    const page1El = new MockElement('div');
    let activates = 0;
    let deactivates = 0;
    const mockTopologyPage: LabPageController = {
      routeId: 'topology',
      element: page1El as unknown as HTMLElement,
      render: () => {},
      onActivate: () => {
        activates += 1;
      },
      onDeactivate: () => {
        deactivates += 1;
      },
    };

    const playbackPage = new PlaybackPage();
    const eventsPage = new EventsPage();
    const replicationPage = new ReplicationPage();
    let leaveTriggered = 0;
    const failuresPage = new FailuresPage(
      {
        onLeaveSession: () => {
          leaveTriggered += 1;
        },
        onRejoinSaved: () => {},
        onRetryPeer: () => {},
      },
      () => null,
    );
    const recoveryPage = new RecoveryPage();
    const roadmapPage = new RoadmapPage();

    shell.registerPage(mockTopologyPage);
    shell.registerPage(playbackPage);
    shell.registerPage(eventsPage);
    shell.registerPage(replicationPage);
    shell.registerPage(failuresPage);
    shell.registerPage(recoveryPage);
    shell.registerPage(roadmapPage);

    shell.renderSnapshot(store.getSnapshot());
    shell.setRoute(ROUTES[0]!);
    expect(page1El.hidden).toBe(false);
    expect(activates).toBe(1);

    // Navigate to Recovery Dashboard and verify Page 1 stays mounted (still inside stage) yet hidden + deactivated
    shell.setRoute(ROUTES[5]!);
    expect(page1El.hidden).toBe(true);
    expect(page1El.getAttribute('aria-hidden')).toBe('true');
    expect(deactivates).toBe(1);

    // Page 1 DOM node remains registered inside #page-stage without destruction
    const stageEl = host.findAll((el) => el.id === 'page-stage')[0]!;
    expect(stageEl.children).toHaveLength(7);
    expect(stageEl.children[0]).toBe(page1El);

    // Navigate back to Topology triggers onActivate without recreating element
    shell.setRoute(ROUTES[0]!);
    expect(page1El.hidden).toBe(false);
    expect(activates).toBe(2);

    // PlaybackPage keeps disabled preview transport buttons; FailuresPage keeps synthetic buttons disabled
    const playbackButtons = (playbackPage.element as unknown as MockElement).findAll(
      (el) => el.tagName === 'button',
    );
    expect(playbackButtons.length).toBeGreaterThanOrEqual(5);
    expect(playbackButtons.every((b) => b.disabled)).toBe(true);

    const failureButtons = (failuresPage.element as unknown as MockElement).findAll(
      (el) => el.tagName === 'button',
    );
    const syntheticBtns = failureButtons.filter((b) => b.textContent.includes('(Sim)') || b.textContent.includes('(M2B)'));
    expect(syntheticBtns.length).toBe(4);
    expect(syntheticBtns.every((b) => b.disabled)).toBe(true);

    // Sidebar click triggers navigation callback
    const navRecoveryBtn = host.findAll((el) => el.dataset['routeId'] === 'recovery')[0]!;
    navRecoveryBtn.click();
    expect(navCalls).toEqual(['recovery']);

    // Verify RecoveryPage explicitly shows M5.0 NOT ACCEPTED & UNAUTHORIZED
    const recText = (recoveryPage.element as unknown as MockElement).textContent;
    expect(recText).toContain('NOT ACCEPTED / NOT FROZEN');
    expect(recText).toContain('M5.1 / M5.1a UNAUTHORIZED');

    expect(leaveTriggered).toBe(0);
    shell.dispose();
  });
});
