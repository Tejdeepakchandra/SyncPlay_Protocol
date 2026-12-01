import {
  ROUTES,
  ROUTE_GROUPS,
  type FeatureAvailability,
  type RouteDefinition,
  type RouteId,
} from '../../core/router.js';
import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { createStatusBadge, toneForAvailability } from '../components/status-badge.js';

export interface LabPageController {
  readonly routeId: RouteId;
  readonly element: HTMLElement;
  render(snapshot: TelemetrySnapshot): void;
  onActivate?(snapshot: TelemetrySnapshot): void;
  onDeactivate?(): void;
  renderHeaderActions?(slotEl: HTMLElement, snapshot: TelemetrySnapshot): void;
  dispose?(): void;
}

export interface AppShellOptions {
  readonly hostEl: HTMLElement;
  readonly onNavigate: (routeId: RouteId) => void;
}

function navDotClass(availability: FeatureAvailability): string {
  switch (availability) {
    case 'LIVE':
      return 'nav-dot-live';
    case 'PREVIEW_M2':
      return 'nav-dot-preview';
    case 'PARTIAL':
      return 'nav-dot-partial';
    case 'IMPLEMENTED_NOT_INTEGRATED':
      return 'nav-dot-planned';
    case 'DESIGN_ONLY':
      return 'nav-dot-blocked';
  }
}

export class AppShell {
  private readonly hostEl: HTMLElement;
  private readonly shellEl: HTMLDivElement;
  private readonly navButtons = new Map<RouteId, HTMLButtonElement>();
  private readonly pages = new Map<RouteId, LabPageController>();

  private readonly headerTitleEl: HTMLHeadingElement;
  private readonly headerSubtitleEl: HTMLParagraphElement;
  private readonly headerBadgeSlotEl: HTMLSpanElement;
  private readonly headerSessionPillEl: HTMLDivElement;
  private readonly headerActionsSlotEl: HTMLDivElement;
  private readonly pageStageEl: HTMLElement;

  private readonly footerPeerValueEl: HTMLSpanElement;
  private readonly footerGenValueEl: HTMLSpanElement;
  private readonly footerSigValueEl: HTMLSpanElement;
  private readonly footerPeersValueEl: HTMLSpanElement;

  private activeRoute: RouteDefinition = ROUTES[0]!;
  private lastSnapshot: TelemetrySnapshot | null = null;
  private sidebarCollapsed = false;
  private mobileNavOpen = false;
  private disposed = false;

  private readonly cleanupFns: Array<() => void> = [];

  constructor(options: AppShellOptions) {
    this.hostEl = options.hostEl;

    this.shellEl = document.createElement('div');
    this.shellEl.className = 'lab-shell';
    this.shellEl.dataset['sidebarCollapsed'] = 'false';
    this.shellEl.dataset['mobileNavOpen'] = 'false';

    // Backdrop for mobile navigation drawer
    const backdropEl = document.createElement('div');
    backdropEl.className = 'sidebar-backdrop';
    const onBackdropClick = () => this.setMobileNavOpen(false);
    backdropEl.addEventListener('click', onBackdropClick);
    this.cleanupFns.push(() => backdropEl.removeEventListener('click', onBackdropClick));

    // Sidebar
    const sidebarEl = document.createElement('aside');
    sidebarEl.className = 'lab-sidebar';
    sidebarEl.setAttribute('aria-label', 'Primary Navigation');

    const brandBar = document.createElement('div');
    brandBar.className = 'sidebar-brand';

    const brandMark = document.createElement('div');
    brandMark.className = 'sidebar-brand-mark';
    const monogram = document.createElement('div');
    monogram.className = 'brand-monogram';
    monogram.textContent = 'SP';
    const brandCopy = document.createElement('div');
    brandCopy.className = 'brand-copy';
    const brandName = document.createElement('div');
    brandName.className = 'brand-name';
    brandName.textContent = 'SyncPlay Lab';
    const brandMeta = document.createElement('div');
    brandMeta.className = 'brand-meta';
    brandMeta.textContent = 'M1.5 Foundation · M1 Mesh Live';
    brandCopy.append(brandName, brandMeta);
    brandMark.append(monogram, brandCopy);

    const collapseBtn = document.createElement('button');
    collapseBtn.type = 'button';
    collapseBtn.className = 'sidebar-collapse-btn';
    collapseBtn.title = 'Collapse or expand navigation rail';
    collapseBtn.setAttribute('aria-label', 'Toggle navigation rail');
    collapseBtn.textContent = '«';
    const onCollapseClick = () => {
      this.sidebarCollapsed = !this.sidebarCollapsed;
      this.shellEl.dataset['sidebarCollapsed'] = String(this.sidebarCollapsed);
      collapseBtn.textContent = this.sidebarCollapsed ? '»' : '«';
    };
    collapseBtn.addEventListener('click', onCollapseClick);
    this.cleanupFns.push(() => collapseBtn.removeEventListener('click', onCollapseClick));

    const closeDrawerBtn = document.createElement('button');
    closeDrawerBtn.type = 'button';
    closeDrawerBtn.className = 'sidebar-close-btn';
    closeDrawerBtn.setAttribute('aria-label', 'Close navigation menu');
    closeDrawerBtn.textContent = '×';
    const onCloseDrawer = () => this.setMobileNavOpen(false);
    closeDrawerBtn.addEventListener('click', onCloseDrawer);
    this.cleanupFns.push(() => closeDrawerBtn.removeEventListener('click', onCloseDrawer));

    brandBar.append(brandMark, collapseBtn, closeDrawerBtn);

    const navEl = document.createElement('nav');
    navEl.className = 'sidebar-nav';

    for (const group of ROUTE_GROUPS) {
      const groupWrap = document.createElement('div');
      groupWrap.className = 'nav-group';

      const groupTitle = document.createElement('div');
      groupTitle.className = 'nav-group-title';
      groupTitle.textContent = group.label;
      groupWrap.appendChild(groupTitle);

      for (const route of ROUTES.filter((r) => r.group === group.id)) {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'nav-item';
        btn.dataset['routeId'] = route.id;
        btn.title = `${route.title} (${route.availabilityLabel})`;

        const idxEl = document.createElement('span');
        idxEl.className = 'nav-item-index';
        idxEl.textContent = route.index;

        const labelEl = document.createElement('span');
        labelEl.className = 'nav-item-label';
        labelEl.textContent = route.navLabel;

        const dotEl = document.createElement('span');
        dotEl.className = `nav-item-dot ${navDotClass(route.availability)}`;
        dotEl.title = route.availabilityLabel;

        btn.append(idxEl, labelEl, dotEl);

        const onClick = () => {
          this.setMobileNavOpen(false);
          options.onNavigate(route.id);
        };
        btn.addEventListener('click', onClick);
        this.cleanupFns.push(() => btn.removeEventListener('click', onClick));

        this.navButtons.set(route.id, btn);
        groupWrap.appendChild(btn);
      }

      navEl.appendChild(groupWrap);
    }

    // Sidebar footer showing always-on local node telemetry
    const footerEl = document.createElement('div');
    footerEl.className = 'sidebar-footer';

    this.footerPeerValueEl = document.createElement('span');
    this.footerPeerValueEl.className = 'sidebar-footer-value';
    this.footerPeerValueEl.textContent = '--';

    this.footerGenValueEl = document.createElement('span');
    this.footerGenValueEl.className = 'sidebar-footer-value';
    this.footerGenValueEl.textContent = '--';

    this.footerSigValueEl = document.createElement('span');
    this.footerSigValueEl.className = 'sidebar-footer-value';
    this.footerSigValueEl.textContent = 'OFFLINE';

    this.footerPeersValueEl = document.createElement('span');
    this.footerPeersValueEl.className = 'sidebar-footer-value';
    this.footerPeersValueEl.textContent = '0';

    footerEl.append(
      footerRow('Peer', this.footerPeerValueEl),
      footerRow('Local Gen', this.footerGenValueEl),
      footerRow('Signaling', this.footerSigValueEl),
      footerRow('Active Remotes', this.footerPeersValueEl),
    );

    sidebarEl.append(brandBar, navEl, footerEl);

    // Main column: sticky contextual header + 7-page stage
    const mainColEl = document.createElement('div');
    mainColEl.className = 'lab-main-column';

    const headerEl = document.createElement('header');
    headerEl.className = 'lab-header';

    const headerLeftEl = document.createElement('div');
    headerLeftEl.className = 'lab-header-left';

    const mobileBtn = document.createElement('button');
    mobileBtn.type = 'button';
    mobileBtn.className = 'mobile-nav-btn';
    mobileBtn.setAttribute('aria-label', 'Open navigation menu');
    mobileBtn.textContent = '☰';
    const onMobileOpen = () => this.setMobileNavOpen(true);
    mobileBtn.addEventListener('click', onMobileOpen);
    this.cleanupFns.push(() => mobileBtn.removeEventListener('click', onMobileOpen));

    const headerTitlesEl = document.createElement('div');
    headerTitlesEl.className = 'lab-header-titles';

    const titleRowEl = document.createElement('div');
    titleRowEl.className = 'lab-header-title-row';

    this.headerTitleEl = document.createElement('h1');
    this.headerTitleEl.className = 'lab-page-title';

    this.headerBadgeSlotEl = document.createElement('span');
    titleRowEl.append(this.headerTitleEl, this.headerBadgeSlotEl);

    this.headerSubtitleEl = document.createElement('p');
    this.headerSubtitleEl.className = 'lab-page-subtitle';

    headerTitlesEl.append(titleRowEl, this.headerSubtitleEl);
    headerLeftEl.append(mobileBtn, headerTitlesEl);

    const headerRightEl = document.createElement('div');
    headerRightEl.className = 'lab-header-right';

    this.headerSessionPillEl = document.createElement('div');
    this.headerSessionPillEl.className = 'header-session-pill';
    this.headerSessionPillEl.title =
      'Bootstrap room membership & signaling status only. Bootstrap OWNER is NOT a playback synchronization leader.';
    this.headerSessionPillEl.textContent = 'No active room';

    this.headerActionsSlotEl = document.createElement('div');
    this.headerActionsSlotEl.className = 'header-actions-slot';

    headerRightEl.append(this.headerSessionPillEl, this.headerActionsSlotEl);
    headerEl.append(headerLeftEl, headerRightEl);

    this.pageStageEl = document.createElement('main');
    this.pageStageEl.id = 'page-stage';
    this.pageStageEl.className = 'lab-page-stage';

    mainColEl.append(headerEl, this.pageStageEl);
    this.shellEl.append(backdropEl, sidebarEl, mainColEl);
    this.hostEl.replaceChildren(this.shellEl);

    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && this.mobileNavOpen) {
        this.setMobileNavOpen(false);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    this.cleanupFns.push(() => window.removeEventListener('keydown', onKeyDown));
  }

  registerPage(page: LabPageController): void {
    this.pages.set(page.routeId, page);
    page.element.classList.add('lab-page-root');
    if (page.routeId === 'topology') {
      page.element.classList.add('lab-page-topology');
    }
    const isActive = page.routeId === this.activeRoute.id;
    page.element.hidden = !isActive;
    page.element.setAttribute('aria-hidden', String(!isActive));
    this.pageStageEl.appendChild(page.element);
  }

  setRoute(route: RouteDefinition): void {
    if (this.disposed) return;
    const prevRouteId = this.activeRoute.id;
    this.activeRoute = route;

    this.headerTitleEl.textContent = route.title;
    this.headerSubtitleEl.textContent = route.subtitle;
    this.headerBadgeSlotEl.replaceChildren(
      createStatusBadge(route.availabilityLabel, toneForAvailability(route.availability)),
    );

    for (const [routeId, btn] of this.navButtons.entries()) {
      const active = routeId === route.id;
      btn.classList.toggle('nav-item-active', active);
      if (active) {
        btn.setAttribute('aria-current', 'page');
      } else {
        btn.removeAttribute('aria-current');
      }
    }

    if (prevRouteId !== route.id) {
      this.pages.get(prevRouteId)?.onDeactivate?.();
    }

    for (const [routeId, page] of this.pages.entries()) {
      const active = routeId === route.id;
      page.element.hidden = !active;
      page.element.setAttribute('aria-hidden', String(!active));
    }

    const activePage = this.pages.get(route.id);
    if (activePage && this.lastSnapshot) {
      activePage.onActivate?.(this.lastSnapshot);
      activePage.render(this.lastSnapshot);
      this.syncHeaderActions(activePage, this.lastSnapshot);
    }
  }

  renderSnapshot(snapshot: TelemetrySnapshot): void {
    if (this.disposed) return;
    this.lastSnapshot = snapshot;

    // Sidebar footer telemetry
    this.footerPeerValueEl.textContent = snapshot.localPeerId ?? '--';
    this.footerGenValueEl.textContent = snapshot.localPeerId ? String(snapshot.localGeneration) : '--';
    this.footerSigValueEl.textContent = snapshot.signalingConnected ? 'CONNECTED' : 'OFFLINE';
    const activeRemotes = snapshot.peers.filter((p) => p.membershipState === 'ACTIVE').length;
    this.footerPeersValueEl.textContent = String(activeRemotes);

    // Header global context pill (never claims owner === sync leader)
    this.headerSessionPillEl.replaceChildren();
    if (snapshot.roomId) {
      const roomStrong = document.createElement('strong');
      roomStrong.textContent = `Room ${snapshot.roomId}`;
      const roleSpan = document.createElement('span');
      const roleText = snapshot.localRole ? `${snapshot.localRole} (Signaling)` : 'MEMBER';
      roleSpan.textContent = `· ${roleText} · gen ${snapshot.localGeneration} · ${snapshot.localSessionState}`;
      this.headerSessionPillEl.append(roomStrong, roleSpan);
    } else {
      const idleSpan = document.createElement('span');
      idleSpan.textContent = `Session: ${snapshot.localSessionState} · No active room`;
      this.headerSessionPillEl.appendChild(idleSpan);
    }

    // Update all registered pages so state stays synced without recreating Page 1 Three.js scene
    for (const page of this.pages.values()) {
      page.render(snapshot);
    }

    const activePage = this.pages.get(this.activeRoute.id);
    if (activePage) {
      this.syncHeaderActions(activePage, snapshot);
    }
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const page of this.pages.values()) {
      page.dispose?.();
    }
    this.pages.clear();
    for (const unsub of this.cleanupFns) {
      unsub();
    }
    this.cleanupFns.length = 0;
  }

  private syncHeaderActions(page: LabPageController, snapshot: TelemetrySnapshot): void {
    this.headerActionsSlotEl.replaceChildren();
    page.renderHeaderActions?.(this.headerActionsSlotEl, snapshot);
  }

  private setMobileNavOpen(open: boolean): void {
    this.mobileNavOpen = open;
    this.shellEl.dataset['mobileNavOpen'] = String(open);
  }
}

function footerRow(label: string, valueEl: HTMLSpanElement): HTMLDivElement {
  const row = document.createElement('div');
  row.className = 'sidebar-footer-row';
  const labelEl = document.createElement('span');
  labelEl.textContent = label;
  row.append(labelEl, valueEl);
  return row;
}
