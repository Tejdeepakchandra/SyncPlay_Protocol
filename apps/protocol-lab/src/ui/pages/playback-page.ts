import type { AnyControlSyncEvent, CommandResult } from '@syncplay/control-events';
import type { EngineDecision } from '@syncplay/sync-engine';
import type { Unsubscribe } from '@syncplay/peer-mesh';
import type { SyncSessionBridge } from '../../core/sync-session-bridge.js';
import type { SyncTelemetryEntry, SyncTelemetryKind } from '../../core/sync-telemetry.js';
import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { createEpistemicCallout } from '../components/epistemic-callout.js';
import { createMetricCard, type MetricCardHandle } from '../components/metric-card.js';
import { createStatusBadge, type BadgeTone } from '../components/status-badge.js';
import type { LabPageController } from '../shell/app-shell.js';

const RATE_PRESETS = [0.5, 1, 1.5, 2] as const;
const MAX_VISIBLE_SYNC_EVENTS = 12;

const RELEVANT_FEED_KINDS = new Set<SyncTelemetryKind>([
  'generation_changed',
  'local_intent_rejected',
  'outbound_stamped',
  'outbound_retry',
  'inbound_control_received',
  'inbound_control_dropped',
  'engine_decision',
]);

interface CommandOutcomeView {
  readonly action: string;
  readonly result: CommandResult;
}

function formatPositionReadout(positionMs: number): string {
  const safeMs = Number.isFinite(positionMs) && positionMs >= 0 ? positionMs : 0;
  const totalSeconds = Math.floor(safeMs / 1000);
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  const millis = Math.floor(safeMs % 1000);
  const mm = String(minutes).padStart(2, '0');
  const ss = String(seconds).padStart(2, '0');
  const mmm = String(millis).padStart(3, '0');
  return `${mm}:${ss}.${mmm} · ${Math.round(safeMs)} ms`;
}

function formatFrontier(frontier: Readonly<Record<string, number>>): string {
  const entries = Object.entries(frontier).sort(([a], [b]) => a.localeCompare(b));
  if (entries.length === 0) return '-- empty --';
  return entries.map(([peerId, seq]) => `${peerId}:${seq}`).join(', ');
}

function formatCausalContext(ctx: Readonly<Record<string, number>> | undefined): string {
  if (!ctx) return '{}';
  const entries = Object.entries(ctx).sort(([a], [b]) => a.localeCompare(b));
  if (entries.length === 0) return '{}';
  return `{${entries.map(([k, v]) => `${k}:${v}`).join(', ')}}`;
}

export class PlaybackPage implements LabPageController {
  public readonly routeId = 'playback' as const;
  public readonly element: HTMLElement;

  private readonly sessionMetric: MetricCardHandle;
  private readonly openDcMetric: MetricCardHandle;
  private readonly clockMetric: MetricCardHandle;
  private readonly versionMetric: MetricCardHandle;

  private readonly mediaBadgeEl: HTMLSpanElement;
  private readonly engineBadgeEl: HTMLSpanElement;
  private readonly stageStatusBadgeEl: HTMLSpanElement;
  private readonly positionReadoutEl: HTMLDivElement;
  private readonly stageSubtitleEl: HTMLParagraphElement;

  private readonly playBtn: HTMLButtonElement;
  private readonly pauseBtn: HTMLButtonElement;
  private readonly seek0Btn: HTMLButtonElement;
  private readonly seek15Btn: HTMLButtonElement;
  private readonly seek30Btn: HTMLButtonElement;
  private readonly retryBtn: HTMLButtonElement;
  private readonly seekInputEl: HTMLInputElement;
  private readonly customSeekBtn: HTMLButtonElement;
  private readonly rateButtons = new Map<number, HTMLButtonElement>();
  private readonly commandResultEl: HTMLDivElement;

  private readonly kvBridgeEl: HTMLSpanElement;
  private readonly kvPlaybackEl: HTMLSpanElement;
  private readonly kvAnchorEl: HTMLSpanElement;
  private readonly kvExtrapolatedEl: HTMLSpanElement;
  private readonly kvClockEl: HTMLSpanElement;
  private readonly kvSeqEl: HTMLSpanElement;
  private readonly kvEpochEl: HTMLSpanElement;
  private readonly kvLastOpEl: HTMLSpanElement;
  private readonly kvLocalFrontierEl: HTMLSpanElement;
  private readonly kvReplicationFrontierEl: HTMLSpanElement;
  private readonly feedListEl: HTMLDivElement;

  private readonly peerReadinessBodyEl: HTMLTableSectionElement;
  private readonly cleanupFns: Array<() => void> = [];

  private bridge: SyncSessionBridge | null = null;
  private bridgeUnsubs: Unsubscribe[] = [];
  private lastTelemetrySnapshot: TelemetrySnapshot | null = null;
  private lastOutboundEvent: AnyControlSyncEvent | null = null;
  private lastDecision: EngineDecision | null = null;
  private lastCommandOutcome: CommandOutcomeView | null = null;
  private positionTimerId: ReturnType<typeof setInterval> | null = null;
  private isRouteActive = false;
  private disposed = false;

  constructor() {
    this.element = document.createElement('div');
    const container = document.createElement('div');
    container.className = 'sp-page-container';

    container.appendChild(
      createEpistemicCallout({
        title: 'Leaderless Sync & State Convergence ≠ Clock Sync',
        body: 'Stage 2B.1 executes genuine browser control synchronization over WebRTC DataChannels using ControlEventServiceImpl + CausalControlEventReceiver + LeaderlessSyncEngine. Video playback elements (HtmlVideoMediaAdapter) are deferred to Stage 2C so control convergence is verifiable without media DOM interference.',
        tone: 'info',
      }),
    );

    const metricsRow = document.createElement('div');
    metricsRow.className = 'sp-metrics-row';
    this.sessionMetric = createMetricCard({ label: 'Local Session', value: 'IDLE' });
    this.openDcMetric = createMetricCard({
      label: 'Peers w/ Open DC',
      value: '0',
      sublabel: 'Live M1 PeerManager count',
      accent: 'cyan',
    });
    this.clockMetric = createMetricCard({
      label: 'Engine Lamport Clock',
      value: '--',
      sublabel: 'Join a session to create SyncSessionBridge',
    });
    this.versionMetric = createMetricCard({
      label: 'Engine stateVersion',
      value: '--',
      sublabel: 'Local-only counter (not comparable across peers)',
    });
    metricsRow.append(
      this.sessionMetric.element,
      this.openDcMetric.element,
      this.clockMetric.element,
      this.versionMetric.element,
    );
    container.appendChild(metricsRow);

    const mainGrid = document.createElement('div');
    mainGrid.className = 'sp-grid-2';

    // Left: Stage 2B.1 Live Control Sync Surface (No <video> in Stage 2B.1)
    const mediaPanel = document.createElement('section');
    mediaPanel.className = 'sp-panel';
    const mediaHead = document.createElement('div');
    mediaHead.className = 'sp-panel-header';
    const mediaTitle = document.createElement('div');
    mediaTitle.className = 'sp-panel-title';
    mediaTitle.textContent = 'Stage 2B.1 Live Control Sync Surface (Video Deferred to Stage 2C)';
    this.mediaBadgeEl = createStatusBadge('IDLE · NO BRIDGE', 'planned');
    mediaHead.append(mediaTitle, this.mediaBadgeEl);

    const playbackStage = document.createElement('div');
    playbackStage.className = 'sp-playback-stage';
    this.stageStatusBadgeEl = createStatusBadge('BRIDGE DISCONNECTED', 'planned');
    this.stageStatusBadgeEl.dataset['testid'] = 'engine-playback-status';

    this.positionReadoutEl = document.createElement('div');
    this.positionReadoutEl.className = 'sp-playback-time';
    this.positionReadoutEl.dataset['testid'] = 'engine-position-ms';
    this.positionReadoutEl.textContent = formatPositionReadout(0);

    this.stageSubtitleEl = document.createElement('p');
    this.stageSubtitleEl.className = 'sp-panel-subtitle';
    this.stageSubtitleEl.textContent =
      'Join or create a room on Network Topology to bind SyncSessionBridge and LeaderlessSyncEngine.';

    playbackStage.append(
      this.stageStatusBadgeEl,
      this.positionReadoutEl,
      this.stageSubtitleEl,
    );

    const primaryControls = document.createElement('div');
    primaryControls.className = 'sp-controls-bar';

    this.playBtn = this.makeButton('Play', 'btn btn-primary btn-sm', 'ctrl-play', () => {
      const b = this.bridge;
      if (!b || b.isDisposed) return;
      const pos = Math.max(0, Math.round(b.getCurrentPositionMs()));
      void this.dispatchCommand('PLAY', () => b.getControls().play(pos));
    });
    this.pauseBtn = this.makeButton('Pause', 'btn btn-secondary btn-sm', 'ctrl-pause', () => {
      const b = this.bridge;
      if (!b || b.isDisposed) return;
      const pos = Math.max(0, Math.round(b.getCurrentPositionMs()));
      void this.dispatchCommand('PAUSE', () => b.getControls().pause(pos));
    });
    this.seek0Btn = this.makeButton('Seek 0s', 'btn btn-secondary btn-sm', 'ctrl-seek-0', () => {
      const b = this.bridge;
      if (!b || b.isDisposed) return;
      void this.dispatchCommand('SEEK(0)', () => b.getControls().seek(0));
    });
    this.seek15Btn = this.makeButton('Seek 15s', 'btn btn-secondary btn-sm', 'ctrl-seek-15s', () => {
      const b = this.bridge;
      if (!b || b.isDisposed) return;
      void this.dispatchCommand('SEEK(15000)', () => b.getControls().seek(15_000));
    });
    this.seek30Btn = this.makeButton('Seek 30s', 'btn btn-secondary btn-sm', 'ctrl-seek-30s', () => {
      const b = this.bridge;
      if (!b || b.isDisposed) return;
      void this.dispatchCommand('SEEK(30000)', () => b.getControls().seek(30_000));
    });
    this.retryBtn = this.makeButton('Retry Last', 'btn btn-accent btn-sm', 'ctrl-retry', () => {
      const b = this.bridge;
      const evt = this.lastOutboundEvent;
      if (!b || b.isDisposed || !evt) return;
      void this.dispatchCommand(`RETRY(${evt.message.messageType})`, () =>
        b.getControls().retry(evt),
      );
    });

    primaryControls.append(
      this.playBtn,
      this.pauseBtn,
      this.seek0Btn,
      this.seek15Btn,
      this.seek30Btn,
      this.retryBtn,
    );

    const secondaryControls = document.createElement('div');
    secondaryControls.className = 'sp-controls-bar';

    this.seekInputEl = document.createElement('input');
    this.seekInputEl.type = 'number';
    this.seekInputEl.min = '0';
    this.seekInputEl.step = '500';
    this.seekInputEl.value = '45000';
    this.seekInputEl.className = 'sp-seek-input';
    this.seekInputEl.setAttribute('aria-label', 'Seek position in milliseconds');
    this.seekInputEl.dataset['testid'] = 'input-seek-ms';

    this.customSeekBtn = this.makeButton(
      'Seek ms',
      'btn btn-secondary btn-sm',
      'ctrl-seek-custom',
      () => {
        const b = this.bridge;
        if (!b || b.isDisposed) return;
        const raw = this.seekInputEl.value.trim();
        const targetMs = raw.length === 0 ? Number.NaN : Number(raw);
        void this.dispatchCommand(`SEEK(${raw || 'NaN'})`, () => b.getControls().seek(targetMs));
      },
    );

    secondaryControls.append(this.seekInputEl, this.customSeekBtn);

    for (const rate of RATE_PRESETS) {
      const rateBtn = this.makeButton(
        `${rate}x`,
        'btn btn-secondary btn-sm',
        `ctrl-rate-${rate}`,
        () => {
          const b = this.bridge;
          if (!b || b.isDisposed) return;
          void this.dispatchCommand(`RATE(${rate}x)`, () => b.getControls().setPlaybackRate(rate));
        },
      );
      this.rateButtons.set(rate, rateBtn);
      secondaryControls.appendChild(rateBtn);
    }

    this.commandResultEl = document.createElement('div');
    this.commandResultEl.className = 'sp-command-banner';
    this.commandResultEl.dataset['testid'] = 'command-result-box';
    this.commandResultEl.textContent = 'No control commands executed in current session.';

    mediaPanel.append(
      mediaHead,
      playbackStage,
      primaryControls,
      secondaryControls,
      this.commandResultEl,
    );

    // Right: Authoritative Engine State & Causal Decision Log
    const enginePanel = document.createElement('section');
    enginePanel.className = 'sp-panel';
    const engineHead = document.createElement('div');
    engineHead.className = 'sp-panel-header';
    const engineTitle = document.createElement('div');
    engineTitle.className = 'sp-panel-title';
    engineTitle.textContent = 'LeaderlessSyncEngine Authoritative State & Causal Log';
    this.engineBadgeEl = createStatusBadge('NO ACTIVE BRIDGE', 'planned');
    engineHead.append(engineTitle, this.engineBadgeEl);

    const kvGrid = document.createElement('div');
    kvGrid.className = 'kv-grid';
    this.kvBridgeEl = this.addKvItem(kvGrid, 'Bridge / Peer / Gen', 'engine-bridge-id');
    this.kvPlaybackEl = this.addKvItem(kvGrid, 'Engine Status / Rate', 'engine-status-rate');
    this.kvAnchorEl = this.addKvItem(kvGrid, 'Anchor Position', 'engine-anchor-ms');
    this.kvExtrapolatedEl = this.addKvItem(kvGrid, 'Current Pos (ms)', 'engine-current-ms');
    this.kvClockEl = this.addKvItem(kvGrid, 'Lamport Clock (L)', 'engine-lamport-clock');
    this.kvSeqEl = this.addKvItem(kvGrid, 'Local Origin Seq', 'engine-local-seq');
    this.kvEpochEl = this.addKvItem(kvGrid, 'Epoch / Pending / Log', 'engine-epoch-log');
    this.kvLastOpEl = this.addKvItem(kvGrid, 'Last Applied Operation', 'engine-last-op');
    this.kvLocalFrontierEl = this.addKvItem(kvGrid, 'Local Frontier', 'engine-local-frontier');
    this.kvReplicationFrontierEl = this.addKvItem(
      kvGrid,
      'Replication Frontier',
      'engine-replication-frontier',
    );

    const feedHeader = document.createElement('div');
    feedHeader.className = 'sp-panel-subtitle';
    feedHeader.textContent =
      'Recent Bridge Decisions & Causal Envelopes (bounded view · full Event Inspector in Stage 2D)';

    this.feedListEl = document.createElement('div');
    this.feedListEl.className = 'sp-sync-feed';
    this.feedListEl.dataset['testid'] = 'sync-decision-feed';

    enginePanel.append(engineHead, kvGrid, feedHeader, this.feedListEl);

    mainGrid.append(mediaPanel, enginePanel);
    container.appendChild(mainGrid);

    // Bottom: Connected Peer Transport Readiness & Local Replication View
    const readinessPanel = document.createElement('section');
    readinessPanel.className = 'sp-panel';
    const rHead = document.createElement('div');
    rHead.className = 'sp-panel-header';
    const rTitle = document.createElement('div');
    rTitle.className = 'sp-panel-title';
    rTitle.textContent = 'Connected Peer Transport Readiness & Local Replication View';
    rHead.append(rTitle, createStatusBadge('LIVE · WEBRTC + ENGINE FRONTIER', 'live'));

    const tableWrap = document.createElement('div');
    tableWrap.className = 'sp-table-wrap';
    const table = document.createElement('table');
    table.className = 'sp-table';
    const thead = document.createElement('thead');
    const headRow = document.createElement('tr');
    for (const col of [
      'Peer ID',
      'Membership',
      'WebRTC / DC',
      'Measured Latest RTT',
      'Observed Causal Progress (Local Frontier View)',
    ]) {
      const th = document.createElement('th');
      th.textContent = col;
      headRow.appendChild(th);
    }
    thead.appendChild(headRow);
    this.peerReadinessBodyEl = document.createElement('tbody');
    table.append(thead, this.peerReadinessBodyEl);
    tableWrap.appendChild(table);
    readinessPanel.append(rHead, tableWrap);
    container.appendChild(readinessPanel);

    this.element.appendChild(container);
    this.refreshSyncUi();
  }

  public setSyncBridge(bridge: SyncSessionBridge | null): void {
    if (this.disposed) return;
    if (this.bridge === bridge) {
      this.refreshSyncUi();
      return;
    }

    for (const unsub of this.bridgeUnsubs) {
      unsub();
    }
    this.bridgeUnsubs = [];

    this.bridge = bridge && !bridge.isDisposed ? bridge : null;
    this.lastOutboundEvent = null;
    this.lastDecision = null;
    this.lastCommandOutcome = null;

    if (this.bridge) {
      const boundBridge = this.bridge;
      this.bridgeUnsubs.push(
        boundBridge.onStateChange(() => {
          if (this.disposed || this.bridge !== boundBridge) return;
          this.refreshSyncUi();
        }),
        boundBridge.onDecision((event, decision) => {
          if (this.disposed || this.bridge !== boundBridge) return;
          this.lastDecision = decision;
          if (event.origin === 'local' && decision.accepted) {
            this.lastOutboundEvent = event;
          }
          this.refreshSyncUi();
        }),
        boundBridge.getTelemetryStore().subscribe(() => {
          if (this.disposed || this.bridge !== boundBridge) return;
          this.refreshSyncUi();
        }),
      );
    }

    this.refreshSyncUi();
    if (this.lastTelemetrySnapshot) {
      this.renderPeerReadiness(this.lastTelemetrySnapshot);
    }
  }

  public render(snapshot: TelemetrySnapshot): void {
    if (this.disposed) return;
    this.lastTelemetrySnapshot = snapshot;

    const openDcCount = snapshot.peers.filter(
      (p) =>
        p.membershipState === 'ACTIVE' &&
        p.transportState === 'CONNECTED' &&
        p.dataChannelState === 'open',
    ).length;

    const sessionSub = snapshot.roomId
      ? `Room ${snapshot.roomId} · gen ${snapshot.localGeneration}`
      : 'No room joined';
    this.sessionMetric.update(
      snapshot.localSessionState,
      sessionSub,
      snapshot.localSessionState === 'ACTIVE' ? 'green' : 'default',
    );
    this.openDcMetric.update(
      String(openDcCount),
      `${snapshot.peers.length} tracked remote peer(s)`,
      openDcCount > 0 ? 'green' : 'cyan',
    );

    if (!this.element.hidden && !this.isRouteActive) {
      this.isRouteActive = true;
    }

    this.renderPeerReadiness(snapshot);
    this.refreshSyncUi();
  }

  public onActivate(snapshot: TelemetrySnapshot): void {
    this.isRouteActive = true;
    this.lastTelemetrySnapshot = snapshot;
    this.refreshSyncUi();
  }

  public onDeactivate(): void {
    this.isRouteActive = false;
    this.stopPositionTicker();
  }

  public dispose(): void {
    if (this.disposed) return;
    this.setSyncBridge(null);
    this.disposed = true;
    this.isRouteActive = false;
    this.stopPositionTicker();
    for (const cleanup of this.cleanupFns) {
      cleanup();
    }
    this.cleanupFns.length = 0;
  }

  private async dispatchCommand(
    action: string,
    execute: () => Promise<CommandResult>,
  ): Promise<void> {
    const activeBridge = this.bridge;
    if (this.disposed || !activeBridge || activeBridge.isDisposed) return;

    let result: CommandResult;
    try {
      result = await execute();
    } catch (err) {
      result = {
        accepted: false,
        peerCount: 0,
        deliveredCount: 0,
        partialDelivery: false,
        error: {
          code: 'ENGINE_ERROR',
          message: err instanceof Error ? err.message : String(err),
        },
      };
    }

    if (this.disposed || this.bridge !== activeBridge) return;
    this.lastCommandOutcome = { action, result };
    this.refreshSyncUi();
  }

  private refreshSyncUi(): void {
    const b = this.bridge && !this.bridge.isDisposed ? this.bridge : null;
    const hasBridge = b !== null;

    this.playBtn.disabled = !hasBridge;
    this.pauseBtn.disabled = !hasBridge;
    this.seek0Btn.disabled = !hasBridge;
    this.seek15Btn.disabled = !hasBridge;
    this.seek30Btn.disabled = !hasBridge;
    this.seekInputEl.disabled = !hasBridge;
    this.customSeekBtn.disabled = !hasBridge;
    this.retryBtn.disabled = !hasBridge || this.lastOutboundEvent === null;
    for (const btn of this.rateButtons.values()) {
      btn.disabled = !hasBridge;
      btn.classList.remove('sp-rate-active');
    }

    if (!b) {
      this.stopPositionTicker();
      this.setBadge(this.mediaBadgeEl, 'IDLE · NO BRIDGE', 'planned');
      this.setBadge(this.engineBadgeEl, 'NO ACTIVE BRIDGE', 'planned');
      this.setBadge(this.stageStatusBadgeEl, 'BRIDGE DISCONNECTED', 'planned');
      this.positionReadoutEl.textContent = formatPositionReadout(0);
      this.stageSubtitleEl.textContent =
        'Join or create a room on Network Topology to bind SyncSessionBridge and LeaderlessSyncEngine.';

      this.clockMetric.update('--', 'Join a session to initialize SyncSessionBridge', 'default');
      this.versionMetric.update(
        '--',
        'Local-only counter (not comparable across peers)',
        'default',
      );

      this.kvBridgeEl.textContent = '--';
      this.kvPlaybackEl.textContent = '--';
      this.kvAnchorEl.textContent = '--';
      this.kvExtrapolatedEl.textContent = '--';
      this.kvClockEl.textContent = '--';
      this.kvSeqEl.textContent = '--';
      this.kvEpochEl.textContent = '--';
      this.kvLastOpEl.textContent = '--';
      this.kvLocalFrontierEl.textContent = '--';
      this.kvReplicationFrontierEl.textContent = '--';

      this.commandResultEl.className = 'sp-command-banner';
      this.commandResultEl.textContent =
        'Controls disabled: active session bridge required to stamp and dispatch protocol operations.';

      this.renderFeed([]);
      return;
    }

    const playback = b.getPlaybackState();
    const diag = b.getDiagnosticSnapshot();
    const telemetry = b.getTelemetryStore().getSnapshot();
    const currentPosMs = b.getCurrentPositionMs();
    const gen = b.getLocalGeneration();

    this.setBadge(this.mediaBadgeEl, 'LIVE · NO VIDEO YET', 'live');
    this.setBadge(this.engineBadgeEl, `ACTIVE · GEN ${gen}`, 'live');
    this.setBadge(
      this.stageStatusBadgeEl,
      playback.status === 'playing' ? 'PLAYING' : 'PAUSED',
      playback.status === 'playing' ? 'live' : 'preview',
    );

    this.positionReadoutEl.textContent = formatPositionReadout(currentPosMs);
    this.stageSubtitleEl.textContent = `LeaderlessSyncEngine Continuous Position · Rate ${playback.playbackRate.toFixed(2)}x · Anchor ${Math.round(playback.anchorPositionMs)} ms (Video deferred to Stage 2C)`;

    for (const [rate, btn] of this.rateButtons.entries()) {
      if (Math.abs(playback.playbackRate - rate) < 1e-6) {
        btn.classList.add('sp-rate-active');
      }
    }

    this.clockMetric.update(
      `L = ${diag.logicalClock}`,
      `Origin seq ${diag.localOriginSequence} · ${diag.logSize} logged op(s)`,
      'cyan',
    );
    this.versionMetric.update(
      `v${diag.stateVersion}`,
      'Local-only counter (not comparable across peers)',
      'default',
    );

    this.kvBridgeEl.textContent = `${b.bridgeId} · ${b.localPeerId} (gen ${gen})`;
    this.kvPlaybackEl.textContent = `${playback.status.toUpperCase()} @ ${playback.playbackRate.toFixed(2)}x`;
    this.kvAnchorEl.textContent = `${Math.round(playback.anchorPositionMs)} ms`;
    this.kvExtrapolatedEl.textContent = `${Math.round(currentPosMs)} ms`;
    this.kvClockEl.textContent = String(diag.logicalClock);
    this.kvSeqEl.textContent = String(diag.localOriginSequence);
    this.kvEpochEl.textContent = `epoch ${diag.currentEpoch} · pending ${diag.pendingQueueSize} · log ${diag.logSize}`;
    this.kvLastOpEl.textContent = playback.lastAppliedEvent
      ? `${playback.lastAppliedEvent.messageType} by ${playback.lastAppliedEvent.originPeerId ?? playback.lastAppliedEvent.senderPeerId} (L=${playback.lastAppliedEvent.logicalTimestamp ?? '?'}, seq=${playback.lastAppliedEvent.originSequenceNumber ?? '?'})`
      : 'Initial paused @ 0 ms';
    this.kvLocalFrontierEl.textContent = formatFrontier(diag.localFrontier);
    this.kvReplicationFrontierEl.textContent = formatFrontier(diag.replicationFrontier);

    if (this.lastCommandOutcome) {
      const { action, result } = this.lastCommandOutcome;
      if (result.accepted) {
        this.commandResultEl.className = 'sp-command-banner sp-command-banner-ok';
        this.commandResultEl.textContent =
          `Accepted ${action} (evt=${result.logicalEventId ?? '?'}) · Delivered ${result.deliveredCount}/${result.peerCount} peer(s)` +
          `${result.partialDelivery ? ' · PARTIAL DELIVERY' : ''}` +
          `${this.lastDecision ? ` · Decision: ${this.lastDecision.code} (v${this.lastDecision.stateVersion})` : ''}`;
      } else {
        this.commandResultEl.className = 'sp-command-banner sp-command-banner-err';
        this.commandResultEl.textContent = `Rejected ${action} [${result.error?.code ?? 'UNKNOWN'}]: ${result.error?.message ?? 'Validation failed'}`;
      }
    } else {
      this.commandResultEl.className = 'sp-command-banner';
      this.commandResultEl.textContent =
        'Bridge bound. Execute Play, Pause, Seek, or Rate controls to emit causally stamped envelopes.';
    }

    const recentRelevant = telemetry.entries
      .filter((entry) => RELEVANT_FEED_KINDS.has(entry.kind))
      .slice(-MAX_VISIBLE_SYNC_EVENTS)
      .reverse();
    this.renderFeed(recentRelevant);
    this.syncPositionTicker(playback.status === 'playing');
  }

  private renderFeed(entries: ReadonlyArray<SyncTelemetryEntry>): void {
    this.feedListEl.replaceChildren();
    if (entries.length === 0) {
      const empty = document.createElement('div');
      empty.className = 'empty-state';
      empty.textContent = 'No stamped operations or engine decisions recorded on this bridge yet.';
      this.feedListEl.appendChild(empty);
      return;
    }

    for (const entry of entries) {
      const row = document.createElement('div');
      let toneClass = 'sp-sync-row';
      if (entry.kind === 'local_intent_rejected' || entry.kind === 'inbound_control_dropped') {
        toneClass += ' sp-sync-row-err';
      } else if (entry.kind === 'generation_changed') {
        toneClass += ' sp-sync-row-warn';
      } else if (entry.origin === 'remote') {
        toneClass += ' sp-sync-row-remote';
      } else if (entry.origin === 'local') {
        toneClass += ' sp-sync-row-local';
      }
      row.className = toneClass;

      const summaryLine = document.createElement('div');
      summaryLine.textContent = `[${entry.kind}] ${entry.summary}`;

      const metaParts: string[] = [];
      if (entry.originPeerId) metaParts.push(`origin=${entry.originPeerId}`);
      if (entry.logicalTimestamp !== undefined) metaParts.push(`L=${entry.logicalTimestamp}`);
      if (entry.originSequenceNumber !== undefined) {
        metaParts.push(`seq=${entry.originSequenceNumber}`);
      }
      if (entry.connectionGeneration !== undefined) {
        metaParts.push(`gen=${entry.connectionGeneration}`);
      }
      if (entry.causalContext) {
        metaParts.push(`ctx=${formatCausalContext(entry.causalContext)}`);
      }
      if (entry.decisionCode) metaParts.push(`decision=${entry.decisionCode}`);
      if (entry.logicalEventId) metaParts.push(`evt=${entry.logicalEventId}`);

      const metaLine = document.createElement('div');
      metaLine.className = 'sp-panel-subtitle';
      metaLine.textContent = metaParts.join(' · ') || 'lifecycle event';

      row.append(summaryLine, metaLine);
      this.feedListEl.appendChild(row);
    }
  }

  private renderPeerReadiness(snapshot: TelemetrySnapshot): void {
    this.peerReadinessBodyEl.replaceChildren();
    if (snapshot.peers.length === 0) {
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 5;
      td.textContent =
        'No remote peers tracked. Join or create a room on Network Topology to establish WebRTC DataChannels.';
      tr.appendChild(td);
      this.peerReadinessBodyEl.appendChild(tr);
      return;
    }

    const activeBridge = this.bridge && !this.bridge.isDisposed ? this.bridge : null;
    const diag = activeBridge ? activeBridge.getDiagnosticSnapshot() : null;
    const syncEntries = activeBridge
      ? activeBridge.getTelemetryStore().getSnapshot().entries
      : [];

    for (const peer of snapshot.peers) {
      const tr = document.createElement('tr');

      const idTd = document.createElement('td');
      const idCode = document.createElement('code');
      idCode.textContent = peer.peerId;
      idTd.appendChild(idCode);

      const memTd = document.createElement('td');
      memTd.textContent = `${peer.membershipState} (gen ${peer.generation})`;

      const dcTd = document.createElement('td');
      dcTd.textContent = `${peer.transportState ?? 'NONE'} / DC:${peer.dataChannelState ?? 'none'}`;

      const rttTd = document.createElement('td');
      rttTd.className = 'sp-mono';
      rttTd.textContent = peer.rttEstimate
        ? `${peer.rttEstimate.latestRttMs.toFixed(1)} ms${peer.rttEstimate.isStale ? ' (stale)' : ''}`
        : '--';

      const syncTd = document.createElement('td');
      if (!activeBridge || !diag) {
        syncTd.textContent = 'Bridge inactive';
      } else {
        const appliedSeq = diag.replicationFrontier[peer.peerId] ?? 0;
        const latestRemote = findLatestRemotePeerEntry(syncEntries, peer.peerId);
        if (latestRemote) {
          syncTd.textContent = `applied seq ${appliedSeq} · last: ${latestRemote.messageType ?? latestRemote.kind} (L=${latestRemote.logicalTimestamp ?? '?'}, ${latestRemote.decisionCode ?? latestRemote.kind})`;
        } else {
          syncTd.textContent = `applied seq ${appliedSeq} · No remote ops observed yet`;
        }
      }

      tr.append(idTd, memTd, dcTd, rttTd, syncTd);
      this.peerReadinessBodyEl.appendChild(tr);
    }
  }

  private syncPositionTicker(isPlaying: boolean): void {
    const shouldTick =
      this.isRouteActive &&
      isPlaying &&
      this.bridge !== null &&
      !this.bridge.isDisposed &&
      !this.disposed;

    if (!shouldTick) {
      this.stopPositionTicker();
      return;
    }

    if (this.positionTimerId === null) {
      this.positionTimerId = globalThis.setInterval(() => {
        if (
          this.disposed ||
          !this.isRouteActive ||
          !this.bridge ||
          this.bridge.isDisposed ||
          this.bridge.getPlaybackState().status !== 'playing'
        ) {
          this.stopPositionTicker();
          return;
        }
        const pos = this.bridge.getCurrentPositionMs();
        this.positionReadoutEl.textContent = formatPositionReadout(pos);
        this.kvExtrapolatedEl.textContent = `${Math.round(pos)} ms`;
      }, 100);
    }
  }

  private stopPositionTicker(): void {
    if (this.positionTimerId !== null) {
      globalThis.clearInterval(this.positionTimerId);
      this.positionTimerId = null;
    }
  }

  private makeButton(
    label: string,
    className: string,
    testId: string,
    onClick: () => void,
  ): HTMLButtonElement {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = className;
    btn.textContent = label;
    btn.dataset['testid'] = testId;
    btn.addEventListener('click', onClick);
    this.cleanupFns.push(() => btn.removeEventListener('click', onClick));
    return btn;
  }

  private addKvItem(grid: HTMLElement, label: string, testId: string): HTMLSpanElement {
    const item = document.createElement('div');
    item.className = 'kv-item';
    const labelEl = document.createElement('span');
    labelEl.className = 'kv-label';
    labelEl.textContent = label;
    const valueEl = document.createElement('span');
    valueEl.className = 'kv-value';
    valueEl.dataset['testid'] = testId;
    valueEl.textContent = '--';
    item.append(labelEl, valueEl);
    grid.appendChild(item);
    return valueEl;
  }

  private setBadge(el: HTMLSpanElement, label: string, tone: BadgeTone): void {
    el.className = `sp-badge sp-badge-${tone}`;
    el.textContent = label;
  }
}

function findLatestRemotePeerEntry(
  entries: ReadonlyArray<SyncTelemetryEntry>,
  peerId: string,
): SyncTelemetryEntry | undefined {
  for (let i = entries.length - 1; i >= 0; i -= 1) {
    const entry = entries[i]!;
    if (
      entry.origin === 'remote' &&
      (entry.originPeerId === peerId || entry.senderPeerId === peerId)
    ) {
      return entry;
    }
  }
  return undefined;
}
