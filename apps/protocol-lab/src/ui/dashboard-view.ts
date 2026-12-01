import type { Unsubscribe } from '@syncplay/peer-mesh';
import type {
  BootstrapMode,
  IcePreset,
  PeerMembershipState,
  RemotePeerTelemetry,
  TelemetrySnapshot,
} from '../types/telemetry.js';

export interface DashboardActions {
  readonly onCreateRoom: (serverUrl: string, icePreset: IcePreset) => void;
  readonly onJoinRoom: (serverUrl: string, roomId: string, icePreset: IcePreset) => void;
  readonly onRejoinSaved: () => void;
  readonly onLeave: () => void;
  readonly onRetryPeer: (peerId: string) => void;
  readonly onResetCamera: () => void;
  readonly onClearLogs: () => void;
}

export class DashboardView {
  private readonly formEl: HTMLFormElement;
  private readonly bootstrapModeEl: HTMLSelectElement;
  private readonly customUrlWrapEl: HTMLElement;
  private readonly serverUrlEl: HTMLInputElement;
  private readonly icePresetEl: HTMLSelectElement;
  private readonly roomIdEl: HTMLInputElement;
  private readonly createBtn: HTMLButtonElement;
  private readonly joinBtn: HTMLButtonElement;
  private readonly rejoinBtn: HTMLButtonElement;
  private readonly copyLinkBtn: HTMLButtonElement;
  private readonly leaveBtn: HTMLButtonElement;
  private readonly resetCamBtn: HTMLButtonElement;
  private readonly clearLogsBtn: HTMLButtonElement;

  private readonly alertBannerEl: HTMLElement;
  private readonly localStateBadgeEl: HTMLElement;
  private readonly signalingLinkBadgeEl: HTMLElement;
  private readonly hudRoomMetaEl: HTMLElement;
  private readonly localSummaryEl: HTMLElement;
  private readonly remotePeersEl: HTMLElement;
  private readonly logListEl: HTMLElement;
  private readonly logCountEl: HTMLElement;
  private readonly tabPeersBtn: HTMLButtonElement;
  private readonly tabLogsBtn: HTMLButtonElement;
  private readonly panelPeersEl: HTMLElement;
  private readonly panelLogsEl: HTMLElement;

  private readonly actions: DashboardActions;
  private readonly cleanupFns: Unsubscribe[] = [];
  private readonly graceBadgeEls = new Map<string, { badge: HTMLElement; peer: RemotePeerTelemetry }>();
  private graceCountdownTimer: ReturnType<typeof setInterval> | null = null;
  private lastSnapshot: TelemetrySnapshot | null = null;
  private hasSavedSession = false;

  constructor(actions: DashboardActions, rootEl: ParentNode = document) {
    this.actions = actions;

    this.formEl = requireInRoot<HTMLFormElement>(rootEl, 'session-form');
    this.bootstrapModeEl = requireInRoot<HTMLSelectElement>(rootEl, 'select-bootstrap-mode');
    this.customUrlWrapEl = requireInRoot<HTMLElement>(rootEl, 'wrap-custom-url');
    this.serverUrlEl = requireInRoot<HTMLInputElement>(rootEl, 'input-server-url');
    this.icePresetEl = requireInRoot<HTMLSelectElement>(rootEl, 'select-ice-preset');
    this.roomIdEl = requireInRoot<HTMLInputElement>(rootEl, 'input-room-id');
    this.createBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-create-room');
    this.joinBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-join-room');
    this.rejoinBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-rejoin-room');
    this.copyLinkBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-copy-link');
    this.leaveBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-leave-room');
    this.resetCamBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-reset-camera');
    this.clearLogsBtn = requireInRoot<HTMLButtonElement>(rootEl, 'btn-clear-logs');

    this.alertBannerEl = requireInRoot<HTMLElement>(rootEl, 'banner-alert');
    this.localStateBadgeEl = requireInRoot<HTMLElement>(rootEl, 'badge-local-state');
    this.signalingLinkBadgeEl = requireInRoot<HTMLElement>(rootEl, 'badge-signaling-link');
    this.hudRoomMetaEl = requireInRoot<HTMLElement>(rootEl, 'hud-room-meta');
    this.localSummaryEl = requireInRoot<HTMLElement>(rootEl, 'local-peer-summary');
    this.remotePeersEl = requireInRoot<HTMLElement>(rootEl, 'remote-peers-list');
    this.logListEl = requireInRoot<HTMLElement>(rootEl, 'event-log-list');
    this.logCountEl = requireInRoot<HTMLElement>(rootEl, 'log-count');
    this.tabPeersBtn = requireInRoot<HTMLButtonElement>(rootEl, 'tab-btn-peers');
    this.tabLogsBtn = requireInRoot<HTMLButtonElement>(rootEl, 'tab-btn-logs');
    this.panelPeersEl = requireInRoot<HTMLElement>(rootEl, 'tab-panel-peers');
    this.panelLogsEl = requireInRoot<HTMLElement>(rootEl, 'tab-panel-logs');

    this.bindEvents();
    this.applyInitialUrlQuery();
  }

  setSavedSessionAvailable(available: boolean, roomId?: string): void {
    this.hasSavedSession = available;
    this.rejoinBtn.disabled = !available;
    if (available && roomId && !this.roomIdEl.value.trim()) {
      this.roomIdEl.value = roomId;
    }
  }

  render(snapshot: TelemetrySnapshot): void {
    this.lastSnapshot = snapshot;
    this.syncGraceCountdownTicker(snapshot);
    this.renderHeaderAndHud(snapshot);
    this.renderLocalCard(snapshot);
    this.renderRemoteCards(snapshot);
    this.renderLogs(snapshot);
  }

  dispose(): void {
    if (this.graceCountdownTimer !== null) {
      clearInterval(this.graceCountdownTimer);
      this.graceCountdownTimer = null;
    }
    for (const unsub of this.cleanupFns) {
      unsub();
    }
    this.cleanupFns.length = 0;
  }

  private bindEvents(): void {
    const onBootstrapChange = () => {
      const mode = this.bootstrapModeEl.value as BootstrapMode;
      if (mode === 'custom') {
        this.customUrlWrapEl.classList.remove('field-hidden');
        if (!this.serverUrlEl.value.trim()) {
          this.serverUrlEl.value = `http://${window.location.hostname || 'localhost'}:3001`;
        }
      } else {
        this.customUrlWrapEl.classList.add('field-hidden');
      }
    };
    this.bootstrapModeEl.addEventListener('change', onBootstrapChange);
    this.cleanupFns.push(() => this.bootstrapModeEl.removeEventListener('change', onBootstrapChange));

    const onCreateClick = () => {
      this.actions.onCreateRoom(this.resolveServerUrl(), this.resolveIcePreset());
    };
    this.createBtn.addEventListener('click', onCreateClick);
    this.cleanupFns.push(() => this.createBtn.removeEventListener('click', onCreateClick));

    const onFormSubmit = (event: SubmitEvent) => {
      event.preventDefault();
      this.actions.onJoinRoom(
        this.resolveServerUrl(),
        this.roomIdEl.value,
        this.resolveIcePreset(),
      );
    };
    this.formEl.addEventListener('submit', onFormSubmit);
    this.cleanupFns.push(() => this.formEl.removeEventListener('submit', onFormSubmit));

    const onRejoinClick = () => this.actions.onRejoinSaved();
    this.rejoinBtn.addEventListener('click', onRejoinClick);
    this.cleanupFns.push(() => this.rejoinBtn.removeEventListener('click', onRejoinClick));

    const onCopyClick = () => {
      void this.copyShareUrl();
    };
    this.copyLinkBtn.addEventListener('click', onCopyClick);
    this.cleanupFns.push(() => this.copyLinkBtn.removeEventListener('click', onCopyClick));

    const onLeaveClick = () => this.actions.onLeave();
    this.leaveBtn.addEventListener('click', onLeaveClick);
    this.cleanupFns.push(() => this.leaveBtn.removeEventListener('click', onLeaveClick));

    const onResetCamClick = () => this.actions.onResetCamera();
    this.resetCamBtn.addEventListener('click', onResetCamClick);
    this.cleanupFns.push(() => this.resetCamBtn.removeEventListener('click', onResetCamClick));

    const onClearLogsClick = () => this.actions.onClearLogs();
    this.clearLogsBtn.addEventListener('click', onClearLogsClick);
    this.cleanupFns.push(() => this.clearLogsBtn.removeEventListener('click', onClearLogsClick));

    const onTabPeers = () => this.switchTab('peers');
    const onTabLogs = () => this.switchTab('logs');
    this.tabPeersBtn.addEventListener('click', onTabPeers);
    this.tabLogsBtn.addEventListener('click', onTabLogs);
    this.cleanupFns.push(() => {
      this.tabPeersBtn.removeEventListener('click', onTabPeers);
      this.tabLogsBtn.removeEventListener('click', onTabLogs);
    });
  }

  private applyInitialUrlQuery(): void {
    const params = new URLSearchParams(window.location.search);
    const roomParam = params.get('room');
    if (roomParam) {
      this.roomIdEl.value = roomParam;
    }
  }

  private resolveServerUrl(): string {
    const mode = this.bootstrapModeEl.value as BootstrapMode;
    return mode === 'custom' ? this.serverUrlEl.value.trim() : '';
  }

  private resolveIcePreset(): IcePreset {
    return (this.icePresetEl.value as IcePreset) || 'lan-stun';
  }

  private switchTab(tab: 'peers' | 'logs'): void {
    const showPeers = tab === 'peers';
    this.tabPeersBtn.classList.toggle('tab-btn-active', showPeers);
    this.tabLogsBtn.classList.toggle('tab-btn-active', !showPeers);
    this.panelPeersEl.classList.toggle('tab-panel-active', showPeers);
    this.panelLogsEl.classList.toggle('tab-panel-active', !showPeers);
  }

  private async copyShareUrl(): Promise<void> {
    const roomId = this.lastSnapshot?.roomId ?? this.roomIdEl.value.trim();
    if (!roomId) return;
    const shareUrl = `${window.location.origin}${window.location.pathname}?room=${encodeURIComponent(roomId)}`;
    const isLoopback =
      window.location.hostname === 'localhost' || window.location.hostname === '127.0.0.1';
    if (isLoopback) {
      this.alertBannerEl.hidden = false;
      this.alertBannerEl.textContent =
        'LAN Tip: Copied link uses localhost. Open Protocol Lab via your Wi-Fi IP (e.g. http://<LAN-IP>:5173) before copying, or replace localhost with Laptop 1’s LAN IP on remote devices.';
    }
    try {
      await navigator.clipboard.writeText(shareUrl);
      this.copyLinkBtn.textContent = isLoopback ? 'Copied (localhost!)' : 'Copied!';
      setTimeout(() => {
        this.copyLinkBtn.textContent = 'Copy LAN Link';
      }, 1800);
    } catch {
      window.prompt('Copy this LAN Share URL:', shareUrl);
    }
  }

  private renderHeaderAndHud(snapshot: TelemetrySnapshot): void {
    const isActiveSession =
      snapshot.localSessionState === 'ACTIVE' ||
      snapshot.localSessionState === 'REGISTERING' ||
      snapshot.localSessionState === 'SIGNALING_DISCONNECTED';

    this.createBtn.disabled = snapshot.localSessionState === 'REGISTERING';
    this.joinBtn.disabled = snapshot.localSessionState === 'REGISTERING';
    this.leaveBtn.disabled = !isActiveSession;
    this.copyLinkBtn.disabled = !snapshot.roomId;
    this.rejoinBtn.disabled = !this.hasSavedSession || snapshot.localSessionState === 'REGISTERING';

    if (snapshot.roomId && !this.roomIdEl.matches(':focus')) {
      this.roomIdEl.value = snapshot.roomId;
    }

    this.localStateBadgeEl.textContent = snapshot.localSessionState;
    this.localStateBadgeEl.className = `pill ${badgeClassForLocalState(snapshot.localSessionState)}`;

    this.signalingLinkBadgeEl.textContent = snapshot.signalingConnected
      ? 'Signaling: Connected'
      : `Signaling: ${snapshot.disconnectReason ? `Disconnected (${snapshot.disconnectReason})` : 'Offline'}`;
    this.signalingLinkBadgeEl.className = `pill ${
      snapshot.signalingConnected ? 'pill-active' : 'pill-muted'
    }`;

    const activeCount = snapshot.peers.filter((p) => p.membershipState === 'ACTIVE').length;
    this.hudRoomMetaEl.textContent = snapshot.roomId
      ? `Room ${snapshot.roomId} · Active Peers: ${1 + activeCount}${snapshot.maxPeers ? `/${snapshot.maxPeers}` : ''}`
      : 'No active room';

    if (snapshot.statusError) {
      this.alertBannerEl.hidden = false;
      this.alertBannerEl.textContent = `Session Alert: ${snapshot.statusError}`;
    } else if (
      this.alertBannerEl.textContent?.startsWith('Session Alert:')
    ) {
      this.alertBannerEl.hidden = true;
      this.alertBannerEl.textContent = '';
    }
  }

  private renderLocalCard(snapshot: TelemetrySnapshot): void {
    this.localSummaryEl.replaceChildren();

    const header = el('div', 'card-header');
    const title = el('div', 'card-title');
    title.textContent = snapshot.localPeerId
      ? `This Device · ${snapshot.localPeerId}`
      : 'This Device (Not Joined)';
    const badge = el('span', `pill ${badgeClassForLocalState(snapshot.localSessionState)}`);
    badge.textContent = snapshot.localSessionState;
    header.append(title, badge);

    const roleDisplay = snapshot.localRole
      ? `${snapshot.localRole} (Bootstrap Only)`
      : '--';

    const grid = el('div', 'kv-grid');
    grid.append(
      kv('Role', roleDisplay),
      kv('Local Gen', snapshot.localPeerId ? String(snapshot.localGeneration) : '--'),
      kv('Room ID', snapshot.roomId ?? '--'),
      kv('Bootstrap Sig', snapshot.signalingConnected ? 'CONNECTED' : 'DISCONNECTED'),
    );

    this.localSummaryEl.append(header, grid);
  }

  private renderRemoteCards(snapshot: TelemetrySnapshot): void {
    this.remotePeersEl.replaceChildren();
    this.graceBadgeEls.clear();

    if (snapshot.peers.length === 0) {
      const empty = el('div', 'empty-state');
      empty.textContent = snapshot.roomId
        ? 'Waiting for other peers to join this room. Share the LAN link on Laptop 2 and Android Chrome.'
        : 'Create a room on Laptop 1 or enter an existing Room ID to inspect live WebRTC connections and RTT.';
      this.remotePeersEl.appendChild(empty);
      return;
    }

    const nowMs = Date.now();

    for (const peer of snapshot.peers) {
      const card = el('div', 'peer-card');
      const header = el('div', 'card-header');

      const title = el('div', 'card-title');
      title.textContent = peer.peerId;
      title.title = peer.peerId;

      const badge = el('span', `pill ${badgeClassForMembership(peer.membershipState)}`);
      badge.textContent = formatMembershipLabel(peer, nowMs);
      if (peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE') {
        this.graceBadgeEls.set(peer.peerId, { badge, peer });
      }

      header.append(title, badge);
      card.appendChild(header);

      const est = peer.rttEstimate;
      const latestRtt = est ? `${est.latestRttMs.toFixed(1)} ms${est.isStale ? ' (stale)' : ''}` : '--';
      const statsRtt = est
        ? `avg ${est.avgRttMs.toFixed(1)} · med ${est.medianRttMs.toFixed(1)} · p90 ${est.p90RttMs.toFixed(1)}`
        : '--';
      const boundsRtt = est ? `${est.minRttMs.toFixed(1)} / ${est.maxRttMs.toFixed(1)} ms` : '--';
      const probeStats = est
        ? `n=${est.sampleCount} · sent=${est.totalProbesSent} · lost=${est.totalProbesTimedOut}`
        : '--';

      const grid = el('div', 'kv-grid');
      grid.append(
        kv('Membership', peer.membershipState),
        kv('Generation', `gen ${peer.generation} (${peer.role})`),
        kv('WebRTC State', peer.transportState ?? 'NOT_INITIALIZED'),
        kv('DataChannel', peer.dataChannelState ?? 'none'),
        kv('SCTP Max Bytes', peer.sctpMaxMessageSize ? `${peer.sctpMaxMessageSize} B` : '--'),
        kv('Latest RTT', latestRtt),
        kv('RTT Avg/Med/P90', statsRtt),
        kv('RTT Min/Max', boundsRtt),
        kv('Probes', probeStats),
      );
      card.appendChild(grid);

      const noteText = describeEpistemicNote(peer);
      if (noteText) {
        const note = el('div', 'peer-note');
        note.textContent = noteText;
        card.appendChild(note);
      }

      if (
        peer.membershipState === 'ACTIVE' &&
        (peer.transportState === 'FAILED' || peer.transportState === 'CLOSED')
      ) {
        const retryWrap = el('div', 'btn-row');
        retryWrap.style.marginTop = '8px';
        const retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'btn btn-secondary btn-sm';
        retryBtn.textContent = `Retry WebRTC (gen ${peer.generation})`;
        retryBtn.addEventListener('click', () => {
          this.actions.onRetryPeer(peer.peerId);
        });
        retryWrap.appendChild(retryBtn);
        card.appendChild(retryWrap);
      }

      this.remotePeersEl.appendChild(card);
    }
  }

  private renderLogs(snapshot: TelemetrySnapshot): void {
    this.logCountEl.textContent = String(snapshot.logs.length);
    this.logListEl.replaceChildren();

    const reversed = [...snapshot.logs].reverse();
    for (const entry of reversed) {
      const row = el('div', `log-entry log-entry-${entry.category}`);
      const meta = el('div', 'log-meta');
      meta.textContent = `${new Date(entry.timestampMs).toLocaleTimeString()} · ${entry.category.toUpperCase()}`;
      const msg = el('div');
      msg.textContent = entry.message;
      row.append(meta, msg);

      if (entry.detail) {
        const detail = el('div', 'log-detail');
        detail.textContent = entry.detail;
        row.appendChild(detail);
      }
      this.logListEl.appendChild(row);
    }
  }

  private syncGraceCountdownTicker(snapshot: TelemetrySnapshot): void {
    const hasActiveGrace = snapshot.peers.some(
      (p) => p.membershipState === 'SIGNAL_DISCONNECTED_GRACE',
    );
    if (hasActiveGrace && this.graceCountdownTimer === null) {
      this.graceCountdownTimer = setInterval(() => {
        const nowMs = Date.now();
        for (const entry of this.graceBadgeEls.values()) {
          entry.badge.textContent = formatMembershipLabel(entry.peer, nowMs);
        }
      }, 1000);
    } else if (!hasActiveGrace && this.graceCountdownTimer !== null) {
      clearInterval(this.graceCountdownTimer);
      this.graceCountdownTimer = null;
    }
  }
}

function requireInRoot<T extends HTMLElement>(rootEl: ParentNode, id: string): T {
  const escaped = typeof CSS !== 'undefined' && typeof CSS.escape === 'function' ? CSS.escape(id) : id;
  const elNode = rootEl.querySelector(`#${escaped}`);
  if (!elNode) {
    throw new Error(`Required element #${id} not found in container`);
  }
  return elNode as T;
}

function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  className?: string,
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (className) {
    node.className = className;
  }
  return node;
}

function kv(label: string, value: string): HTMLDivElement {
  const item = el('div', 'kv-item');
  const labelEl = el('span', 'kv-label');
  labelEl.textContent = label;
  const valEl = el('span', 'kv-value');
  valEl.textContent = value;
  item.append(labelEl, valEl);
  return item;
}

function badgeClassForLocalState(state: TelemetrySnapshot['localSessionState']): string {
  switch (state) {
    case 'ACTIVE':
      return 'pill-active';
    case 'REGISTERING':
    case 'SIGNALING_DISCONNECTED':
      return 'pill-warn';
    case 'SESSION_EXPIRED':
      return 'pill-danger';
    default:
      return 'pill-idle';
  }
}

function badgeClassForMembership(state: PeerMembershipState): string {
  switch (state) {
    case 'ACTIVE':
      return 'pill-active';
    case 'SIGNAL_DISCONNECTED_GRACE':
      return 'pill-warn';
    case 'GRACE_EXPIRED_UNCONFIRMED':
      return 'pill-unconfirmed';
    case 'DEPARTED':
      return 'pill-danger';
  }
}

function formatMembershipLabel(peer: RemotePeerTelemetry, nowMs: number): string {
  if (peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE') {
    const secs = peer.graceDeadlineMs
      ? Math.max(0, Math.ceil((peer.graceDeadlineMs - nowMs) / 1000))
      : 0;
    return `GRACE (${secs}s)`;
  }
  if (peer.membershipState === 'GRACE_EXPIRED_UNCONFIRMED') {
    return 'GRACE_EXPIRED_UNCONFIRMED';
  }
  return peer.membershipState;
}

function describeEpistemicNote(peer: RemotePeerTelemetry): string | null {
  if (peer.membershipState === 'GRACE_EXPIRED_UNCONFIRMED') {
    return 'Grace Expired (Unconfirmed): local 30s countdown elapsed without server session:peer-left. Server expires silent disconnects without broadcasting removal; subsequent snapshot or peer-joined restores ACTIVE.';
  }
  if (peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE') {
    return 'Signaling disconnected: peer holds a ~30s server rejoin window. PeerManager closes WebRTC transport after 5s grace while room membership stays pending.';
  }
  if (peer.membershipState === 'DEPARTED') {
    return 'Confirmed DEPARTED via authoritative server session:peer-left event.';
  }
  if (peer.transportState === 'FAILED') {
    return 'WebRTC ICE failed (~15s timeout). Switch ICE Mode to LAN Host + Public STUN on all peers, use Chrome/Edge without WebRTC IP blocking, and verify Private Wi-Fi firewall / non-isolated hotspot.';
  }
  if (peer.dataChannelState === 'closed' || peer.transportState === 'CLOSED') {
    return 'DataChannel closed while room membership stays ACTIVE (transport drop is not room departure).';
  }
  return null;
}
