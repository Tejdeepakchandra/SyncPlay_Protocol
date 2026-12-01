import { TopologyScene } from '../../topology/topology-scene.js';
import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { DashboardView, type DashboardActions } from '../dashboard-view.js';
import type { LabPageController } from '../shell/app-shell.js';

export type TopologyPageCallbacks = Omit<DashboardActions, 'onResetCamera'>;

export interface TopologyPageDeps {
  readonly callbacks: TopologyPageCallbacks;
  readonly getSavedSession: () => { roomId: string } | null;
  readonly onWebglContextEvent?: (kind: 'lost' | 'restored', detail: string) => void;
}

export class TopologyPage implements LabPageController {
  public readonly routeId = 'topology' as const;
  public readonly element: HTMLElement;

  private readonly scene: TopologyScene;
  private readonly view: DashboardView;
  private readonly getSavedSession: () => { roomId: string } | null;
  private readonly cleanupWebglListeners: Array<() => void> = [];
  private isActive = true;
  private latestSnapshot: TelemetrySnapshot | null = null;
  private disposed = false;

  constructor(deps: TopologyPageDeps) {
    this.getSavedSession = deps.getSavedSession;
    this.element = buildTopologyPageDom();

    const canvasHost = this.element.querySelector('#topology-canvas-host') as HTMLElement | null;
    const labelsLayer = this.element.querySelector('#topology-labels') as HTMLElement | null;
    if (!canvasHost || !labelsLayer) {
      throw new Error('Topology page mount containers missing');
    }

    this.scene = new TopologyScene(canvasHost, labelsLayer);

    const canvasEl = canvasHost.querySelector('canvas');
    if (canvasEl && deps.onWebglContextEvent) {
      const emitWebgl = deps.onWebglContextEvent;
      const readWebglStatusMessage = (event: Event, fallback: string): string => {
        const candidate = (event as unknown as { statusMessage?: unknown }).statusMessage;
        return typeof candidate === 'string' && candidate.length > 0 ? candidate : fallback;
      };
      // Passive observation only: never call preventDefault() or alter WebGL lifecycle.
      const onContextLost = (event: Event) => {
        emitWebgl('lost', readWebglStatusMessage(event, 'webglcontextlost fired'));
      };
      const onContextRestored = (event: Event) => {
        emitWebgl('restored', readWebglStatusMessage(event, 'webglcontextrestored fired'));
      };
      canvasEl.addEventListener('webglcontextlost', onContextLost);
      canvasEl.addEventListener('webglcontextrestored', onContextRestored);
      this.cleanupWebglListeners.push(
        () => canvasEl.removeEventListener('webglcontextlost', onContextLost),
        () => canvasEl.removeEventListener('webglcontextrestored', onContextRestored),
      );
    }

    this.view = new DashboardView(
      {
        ...deps.callbacks,
        onResetCamera: () => this.scene.resetCamera(),
      },
      this.element,
    );

    const initialSaved = this.getSavedSession();
    this.view.setSavedSessionAvailable(initialSaved !== null, initialSaved?.roomId);
  }

  onActivate(snapshot: TelemetrySnapshot): void {
    if (this.disposed) return;
    this.isActive = true;
    this.latestSnapshot = snapshot;
    // Sync scene cleanly and nudge ResizeObserver when returning from display:none
    this.scene.update(snapshot);
    if (typeof requestAnimationFrame === 'function') {
      requestAnimationFrame(() => {
        if (!this.disposed && this.isActive && this.latestSnapshot) {
          this.scene.update(this.latestSnapshot);
        }
      });
    }
  }

  onDeactivate(): void {
    // Keep Three.js WebGLRenderer mounted across routes; stop pushing updates while hidden
    this.isActive = false;
  }

  render(snapshot: TelemetrySnapshot): void {
    if (this.disposed) return;
    this.latestSnapshot = snapshot;

    const latestSaved = this.getSavedSession();
    this.view.setSavedSessionAvailable(latestSaved !== null, latestSaved?.roomId);
    this.view.render(snapshot);

    if (this.isActive) {
      this.scene.update(snapshot);
    }
  }

  renderHeaderActions(slotEl: HTMLElement): void {
    const resetBtn = document.createElement('button');
    resetBtn.type = 'button';
    resetBtn.className = 'btn btn-secondary btn-sm';
    resetBtn.textContent = 'Reset 3D Camera';
    resetBtn.addEventListener('click', () => {
      this.scene.resetCamera();
    });
    slotEl.appendChild(resetBtn);
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const unsub of this.cleanupWebglListeners) {
      unsub();
    }
    this.cleanupWebglListeners.length = 0;
    this.scene.dispose();
    this.view.dispose();
  }
}

function buildTopologyPageDom(): HTMLElement {
  const root = document.createElement('div');

  // Session connection toolbar
  const toolbar = document.createElement('div');
  toolbar.className = 'topology-session-bar';

  const form = document.createElement('form');
  form.id = 'session-form';
  form.className = 'session-controls';
  form.autocomplete = 'off';

  const bootstrapField = document.createElement('label');
  bootstrapField.className = 'field';
  const bootstrapSpan = document.createElement('span');
  bootstrapSpan.textContent = 'Bootstrap';
  const bootstrapSelect = document.createElement('select');
  bootstrapSelect.id = 'select-bootstrap-mode';
  bootstrapSelect.setAttribute('aria-label', 'Bootstrap Mode');
  bootstrapSelect.append(
    option('proxy', 'Vite LAN Proxy (Same Origin)', true),
    option('custom', 'Custom Bootstrap URL', false),
  );
  bootstrapField.append(bootstrapSpan, bootstrapSelect);

  const customUrlWrap = document.createElement('label');
  customUrlWrap.className = 'field field-hidden';
  customUrlWrap.id = 'wrap-custom-url';
  const customUrlSpan = document.createElement('span');
  customUrlSpan.textContent = 'Server URL';
  const customUrlInput = document.createElement('input');
  customUrlInput.id = 'input-server-url';
  customUrlInput.type = 'url';
  customUrlInput.placeholder = 'http://192.168.1.10:3001';
  customUrlInput.spellcheck = false;
  customUrlWrap.append(customUrlSpan, customUrlInput);

  const iceField = document.createElement('label');
  iceField.className = 'field';
  const iceSpan = document.createElement('span');
  iceSpan.textContent = 'ICE Mode';
  const iceSelect = document.createElement('select');
  iceSelect.id = 'select-ice-preset';
  iceSelect.setAttribute('aria-label', 'ICE Mode');
  iceSelect.append(
    option('lan-stun', 'LAN Host + Public STUN', true),
    option('lan-host', 'LAN Host Only', false),
  );
  iceField.append(iceSpan, iceSelect);

  const roomField = document.createElement('label');
  roomField.className = 'field field-room';
  const roomSpan = document.createElement('span');
  roomSpan.textContent = 'Room ID';
  const roomInput = document.createElement('input');
  roomInput.id = 'input-room-id';
  roomInput.type = 'text';
  roomInput.placeholder = 'Enter room ID...';
  roomInput.spellcheck = false;
  roomField.append(roomSpan, roomInput);

  const btnRow = document.createElement('div');
  btnRow.className = 'btn-row';
  btnRow.append(
    button('btn-create-room', 'button', 'btn btn-primary', 'Create Room', false),
    button('btn-join-room', 'submit', 'btn btn-accent', 'Join Room', false),
    button('btn-rejoin-room', 'button', 'btn btn-secondary', 'Rejoin Saved', true),
    button('btn-copy-link', 'button', 'btn btn-secondary', 'Copy LAN Link', true),
    button('btn-leave-room', 'button', 'btn btn-danger', 'Leave', true),
  );

  form.append(bootstrapField, customUrlWrap, iceField, roomField, btnRow);
  toolbar.appendChild(form);

  const alertBanner = document.createElement('div');
  alertBanner.id = 'banner-alert';
  alertBanner.className = 'banner-alert';
  alertBanner.hidden = true;

  // Main split workspace: 3D topology stage + telemetry inspector
  const workspace = document.createElement('div');
  workspace.className = 'workspace-grid';

  const stage = document.createElement('section');
  stage.className = 'topology-stage';
  stage.setAttribute('aria-label', '3D Network Topology');

  const canvasHost = document.createElement('div');
  canvasHost.id = 'topology-canvas-host';
  canvasHost.className = 'topology-canvas-host';
  const labelsEl = document.createElement('div');
  labelsEl.id = 'topology-labels';
  labelsEl.className = 'topology-labels';
  canvasHost.appendChild(labelsEl);

  const hudLeft = document.createElement('div');
  hudLeft.className = 'hud-top-left';
  const hudStatusRow = document.createElement('div');
  hudStatusRow.className = 'hud-status-row';

  const badgeLocal = document.createElement('span');
  badgeLocal.id = 'badge-local-state';
  badgeLocal.className = 'pill pill-idle';
  badgeLocal.textContent = 'IDLE';

  const badgeSig = document.createElement('span');
  badgeSig.id = 'badge-signaling-link';
  badgeSig.className = 'pill pill-muted';
  badgeSig.textContent = 'Signaling: Offline';

  const hudRoomMeta = document.createElement('span');
  hudRoomMeta.id = 'hud-room-meta';
  hudRoomMeta.className = 'hud-meta';
  hudRoomMeta.textContent = 'No active room';

  hudStatusRow.append(badgeLocal, badgeSig, hudRoomMeta);

  const epistemicNote = document.createElement('p');
  epistemicNote.className = 'hud-epistemic-note';
  epistemicNote.append(
    document.createTextNode(
      'Equal-peer local perspective: edges show only WebRTC connections verified by this browser’s ',
    ),
  );
  const codeEl = document.createElement('code');
  codeEl.textContent = 'PeerManager';
  epistemicNote.append(
    codeEl,
    document.createTextNode('. Remote-to-remote DataChannel links are not directly observable.'),
  );
  hudLeft.append(hudStatusRow, epistemicNote);

  const hudRight = document.createElement('div');
  hudRight.className = 'hud-top-right';
  hudRight.appendChild(
    button('btn-reset-camera', 'button', 'btn btn-ghost', 'Reset Camera', false),
  );

  const hudLegend = document.createElement('div');
  hudLegend.className = 'hud-legend';
  hudLegend.setAttribute('aria-label', 'Topology Legend');
  hudLegend.append(
    legendItem('dot-open', 'CONNECTED (DC Open)'),
    legendItem('dot-dialing', 'SIGNALING / CONNECTING'),
    legendItem('dot-grace', 'SIGNAL_DISCONNECTED_GRACE'),
    legendItem('dot-unconfirmed', 'GRACE_EXPIRED_UNCONFIRMED'),
    legendItem('dot-closed', 'DISCONNECTED / FAILED / CLOSED'),
  );

  stage.append(canvasHost, hudLeft, hudRight, hudLegend);

  // Right inspector panel
  const inspector = document.createElement('aside');
  inspector.className = 'inspector-panel';
  inspector.setAttribute('aria-label', 'Protocol Telemetry Inspector');

  const tabs = document.createElement('div');
  tabs.className = 'inspector-tabs';

  const tabPeersBtn = button('tab-btn-peers', 'button', 'tab-btn tab-btn-active', 'Peers & RTT', false);
  tabPeersBtn.dataset['tab'] = 'peers';

  const tabLogsBtn = document.createElement('button');
  tabLogsBtn.id = 'tab-btn-logs';
  tabLogsBtn.type = 'button';
  tabLogsBtn.className = 'tab-btn';
  tabLogsBtn.dataset['tab'] = 'logs';
  const logCountSpan = document.createElement('span');
  logCountSpan.id = 'log-count';
  logCountSpan.textContent = '0';
  tabLogsBtn.append(
    document.createTextNode('Event Log ('),
    logCountSpan,
    document.createTextNode(')'),
  );

  tabs.append(tabPeersBtn, tabLogsBtn);

  const panelPeers = document.createElement('div');
  panelPeers.id = 'tab-panel-peers';
  panelPeers.className = 'tab-panel tab-panel-active';
  const localSummary = document.createElement('div');
  localSummary.id = 'local-peer-summary';
  localSummary.className = 'local-card';
  const remotePeersList = document.createElement('div');
  remotePeersList.id = 'remote-peers-list';
  remotePeersList.className = 'remote-peers-list';
  panelPeers.append(localSummary, remotePeersList);

  const panelLogs = document.createElement('div');
  panelLogs.id = 'tab-panel-logs';
  panelLogs.className = 'tab-panel';
  const logToolbar = document.createElement('div');
  logToolbar.className = 'log-toolbar';
  const logCaption = document.createElement('span');
  logCaption.className = 'log-caption';
  logCaption.textContent = 'Real signaling, PeerManager & generation fencing events (bounded 200)';
  const clearLogsBtn = button('btn-clear-logs', 'button', 'btn btn-ghost btn-sm', 'Clear', false);
  logToolbar.append(logCaption, clearLogsBtn);
  const eventLogList = document.createElement('div');
  eventLogList.id = 'event-log-list';
  eventLogList.className = 'event-log-list';
  panelLogs.append(logToolbar, eventLogList);

  inspector.append(tabs, panelPeers, panelLogs);
  workspace.append(stage, inspector);

  root.append(toolbar, alertBanner, workspace);
  return root;
}

function option(value: string, label: string, selected: boolean): HTMLOptionElement {
  const opt = document.createElement('option');
  opt.value = value;
  opt.textContent = label;
  opt.selected = selected;
  return opt;
}

function button(
  id: string,
  type: 'button' | 'submit',
  className: string,
  text: string,
  disabled: boolean,
): HTMLButtonElement {
  const btn = document.createElement('button');
  btn.id = id;
  btn.type = type;
  btn.className = className;
  btn.textContent = text;
  btn.disabled = disabled;
  return btn;
}

function legendItem(dotClass: string, label: string): HTMLSpanElement {
  const span = document.createElement('span');
  span.className = 'legend-item';
  const dot = document.createElement('i');
  dot.className = `dot ${dotClass}`;
  span.append(dot, document.createTextNode(label));
  return span;
}
