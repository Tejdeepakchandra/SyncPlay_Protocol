import type { DiagnosticLogStore } from '../../core/diagnostic-log.js';
import type { TelemetryLogCategory, TelemetryLogEntry, TelemetrySnapshot } from '../../types/telemetry.js';
import { createEpistemicCallout } from '../components/epistemic-callout.js';
import { createStatusBadge } from '../components/status-badge.js';
import { createUnavailableStateCard } from '../components/empty-unavailable-state.js';
import type { LabPageController } from '../shell/app-shell.js';

type LogFilter = 'all' | TelemetryLogCategory;

const PIPELINE_STAGES: ReadonlyArray<{ num: string; name: string; note: string }> = [
  { num: 'Stage 1', name: 'Created', note: 'createControlEvent() + unique logicalEventId (M2)' },
  { num: 'Stage 2', name: 'Local Receiver', note: 'LeaderlessSyncEngine.receiveLocal() Lamport stamp' },
  { num: 'Stage 3', name: 'Transport Send', note: 'PeerManager.send() DataChannel enqueue only' },
  { num: 'Stage 4', name: 'Inbound Validated', note: 'Sender spoof, generation, dedup & Zod checks' },
  { num: 'Stage 5', name: 'Causally Unblocked', note: 'Dependencies satisfied (vs. PendingQueue)' },
  { num: 'Stage 6', name: 'Reduced / Rejected', note: 'APPLIED / NO_OP / SUPERSEDED / REJECTED_*' },
];

export class EventsPage implements LabPageController {
  public readonly routeId = 'events' as const;
  public readonly element: HTMLElement;

  private activeFilter: LogFilter = 'all';
  private selectedLogId: number | null = null;
  private lastSnapshot: TelemetrySnapshot | null = null;

  private readonly diagLog: DiagnosticLogStore | null;
  private readonly unsubDiag: (() => void) | null = null;
  private readonly filterBtns = new Map<LogFilter, HTMLButtonElement>();
  private readonly logBodyEl: HTMLTableSectionElement;
  private readonly inspectorPreEl: HTMLPreElement;
  private readonly countBadgeEl: HTMLSpanElement;

  private readonly diagSummaryBadgeEl: HTMLSpanElement | null = null;
  private readonly diagStorageBadgeEl: HTMLSpanElement | null = null;
  private readonly diagBodyEl: HTMLTableSectionElement | null = null;
  private readonly diagCopyBtnEl: HTMLButtonElement | null = null;

  constructor(diagLog?: DiagnosticLogStore) {
    this.diagLog = diagLog ?? null;
    this.element = document.createElement('div');
    const container = document.createElement('div');
    container.className = 'sp-page-container';

    container.appendChild(
      createEpistemicCallout({
        title: 'Local DataChannel Send ≠ Remote Engine Application',
        body: 'A successful PeerManager.send() only means frames entered the local SCTP buffer. Remote acceptance requires peer DataChannel arrival, spoof/generation checks, causal dependency unblocking, and conflict resolution.',
        tone: 'warn',
      }),
    );

    // Stage lifecycle strip
    const pipelinePanel = document.createElement('section');
    pipelinePanel.className = 'sp-panel';
    const pHead = document.createElement('div');
    pHead.className = 'sp-panel-header';
    const pTitle = document.createElement('div');
    pTitle.className = 'sp-panel-title';
    pTitle.textContent = 'Control & Transport Processing Pipeline';
    pHead.append(pTitle, createStatusBadge('STAGE TAXONOMY · M2 TARGET', 'preview'));

    const strip = document.createElement('div');
    strip.className = 'sp-stage-pipeline';
    for (const s of PIPELINE_STAGES) {
      const card = document.createElement('div');
      card.className = 'sp-stage-step';
      const numEl = document.createElement('div');
      numEl.className = 'sp-stage-step-num';
      numEl.textContent = s.num;
      const nameEl = document.createElement('div');
      nameEl.className = 'sp-stage-step-name';
      nameEl.textContent = s.name;
      const noteEl = document.createElement('div');
      noteEl.className = 'sp-stage-step-note';
      noteEl.textContent = s.note;
      card.append(numEl, nameEl, noteEl);
      strip.appendChild(card);
    }
    pipelinePanel.append(pHead, strip);
    container.appendChild(pipelinePanel);

    // Causal Envelope gate notice
    container.appendChild(
      createUnavailableStateCard({
        kind: 'unavailable',
        title: 'M2 Causal Wire Envelope Timeline Awaits ControlEventServiceImpl Wiring',
        description:
          'Play/Pause/Seek/Rate wire envelopes, Lamport timestamps, originSequenceNumber, and causalContext vectors are not emitted during M1. Live M1 transport, signaling, WebRTC, RTT, and fencing events remain observable below.',
        badgeLabel: 'M1 TRANSPORT LIVE · M2 CAUSAL PREVIEW',
        backingModules: '@syncplay/protocol (validateMessage) · @syncplay/control-events',
      }),
    );

    // Split live transport log stream + payload inspector
    const split = document.createElement('div');
    split.className = 'sp-grid-2';

    const timelinePanel = document.createElement('section');
    timelinePanel.className = 'sp-panel';
    const tHead = document.createElement('div');
    tHead.className = 'sp-panel-header';
    const tTitle = document.createElement('div');
    tTitle.className = 'sp-panel-title';
    tTitle.textContent = 'Live Observed Transport & Signaling Log';
    this.countBadgeEl = createStatusBadge('0 EVENTS', 'live');
    tHead.append(tTitle, this.countBadgeEl);

    const filterRow = document.createElement('div');
    filterRow.className = 'sp-filter-row';
    const filters: ReadonlyArray<LogFilter> = [
      'all',
      'session',
      'signaling',
      'webrtc',
      'rtt',
      'fencing',
      'error',
    ];
    for (const f of filters) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = f === 'all' ? 'sp-filter-chip sp-filter-chip-active' : 'sp-filter-chip';
      btn.textContent = f.toUpperCase();
      btn.addEventListener('click', () => {
        this.activeFilter = f;
        for (const [key, b] of this.filterBtns.entries()) {
          b.classList.toggle('sp-filter-chip-active', key === f);
        }
        if (this.lastSnapshot) {
          this.render(this.lastSnapshot);
        }
      });
      this.filterBtns.set(f, btn);
      filterRow.appendChild(btn);
    }

    const tableWrap = document.createElement('div');
    tableWrap.className = 'sp-table-wrap';
    const table = document.createElement('table');
    table.className = 'sp-table';
    const thead = document.createElement('thead');
    const hr = document.createElement('tr');
    for (const col of ['Time', 'Category', 'Observed Event']) {
      const th = document.createElement('th');
      th.textContent = col;
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    this.logBodyEl = document.createElement('tbody');
    table.append(thead, this.logBodyEl);
    tableWrap.appendChild(table);
    timelinePanel.append(tHead, filterRow, tableWrap);

    const detailPanel = document.createElement('section');
    detailPanel.className = 'sp-panel';
    const dHead = document.createElement('div');
    dHead.className = 'sp-panel-header';
    const dTitle = document.createElement('div');
    dTitle.className = 'sp-panel-title';
    dTitle.textContent = 'Redacted Event Payload & Envelope Inspector';
    dHead.append(dTitle, createStatusBadge('REDACTION SAFE', 'live'));

    this.inspectorPreEl = document.createElement('pre');
    this.inspectorPreEl.className = 'sp-json-pre';
    this.inspectorPreEl.textContent = JSON.stringify(
      {
        status: 'No event selected',
        note: 'Select any live M1 transport/signaling row on the left to inspect its structured fields. Membership tokens are always excluded from logs.',
        m2CausalFieldsPreview: {
          logicalEventId: 'unavailable (M2)',
          originPeerId: 'unavailable (M2)',
          membershipEpoch: 'unavailable (M2)',
          connectionGeneration: 'tracked locally in SessionCoordinator',
          logicalTimestamp: 'unavailable (M2)',
          originSequenceNumber: 'unavailable (M2)',
          causalContext: {},
        },
      },
      null,
      2,
    );
    detailPanel.append(dHead, this.inspectorPreEl);

    split.append(timelinePanel, detailPanel);
    container.appendChild(split);

    // Stage 1 Persisted Diagnostic Trace (only wired when DiagnosticLogStore is supplied)
    if (this.diagLog) {
      const diagPanel = document.createElement('section');
      diagPanel.className = 'sp-panel';

      const diagHead = document.createElement('div');
      diagHead.className = 'sp-panel-header';
      const diagTitle = document.createElement('div');
      diagTitle.className = 'sp-panel-title';
      diagTitle.textContent = 'Persisted Stage 1 Diagnostic Trace (Survives Same-Tab Reload)';

      const badgeGroup = document.createElement('div');
      badgeGroup.className = 'btn-row';
      this.diagSummaryBadgeEl = createStatusBadge('0 ENTRIES', 'live');
      this.diagStorageBadgeEl = createStatusBadge(
        this.diagLog.isStorageHealthy() ? 'SESSION STORAGE OK' : 'MEMORY ONLY',
        this.diagLog.isStorageHealthy() ? 'live' : 'partial',
      );
      badgeGroup.append(this.diagSummaryBadgeEl, this.diagStorageBadgeEl);
      diagHead.append(diagTitle, badgeGroup);

      const diagDesc = document.createElement('p');
      diagDesc.className = 'sp-panel-subtitle';
      diagDesc.textContent =
        'Observational evidence only (route changes, visibility/pagehide/pageshow, online/offline, WebGL context, errors, and non-RTT signaling/transport transitions). Tokens and secrets are redacted.';

      const diagActions = document.createElement('div');
      diagActions.className = 'btn-row';

      const copyBtn = document.createElement('button');
      copyBtn.type = 'button';
      copyBtn.className = 'btn btn-secondary btn-sm';
      copyBtn.textContent = 'Copy Diagnostic JSON';
      copyBtn.addEventListener('click', () => {
        void this.copyDiagnosticJson();
      });
      this.diagCopyBtnEl = copyBtn;

      const clearBtn = document.createElement('button');
      clearBtn.type = 'button';
      clearBtn.className = 'btn btn-ghost btn-sm';
      clearBtn.textContent = 'Clear Trace';
      clearBtn.addEventListener('click', () => {
        this.diagLog?.clear();
      });

      diagActions.append(copyBtn, clearBtn);

      const diagWrap = document.createElement('div');
      diagWrap.className = 'sp-table-wrap';
      const diagTable = document.createElement('table');
      diagTable.className = 'sp-table';
      const diagThead = document.createElement('thead');
      const dhr = document.createElement('tr');
      for (const col of ['Seq', 'Boot', 'Mono ms', 'Category', 'Event', 'Observed Data']) {
        const th = document.createElement('th');
        th.textContent = col;
        dhr.appendChild(th);
      }
      diagThead.appendChild(dhr);
      this.diagBodyEl = document.createElement('tbody');
      diagTable.append(diagThead, this.diagBodyEl);
      diagWrap.appendChild(diagTable);

      diagPanel.append(diagHead, diagDesc, diagActions, diagWrap);
      container.appendChild(diagPanel);

      this.unsubDiag = this.diagLog.subscribe(() => {
        this.renderDiagnostics();
      });
      this.renderDiagnostics();
    }

    this.element.appendChild(container);
  }

  render(snapshot: TelemetrySnapshot): void {
    this.lastSnapshot = snapshot;
    const filtered = snapshot.logs
      .filter((entry) => this.activeFilter === 'all' || entry.category === this.activeFilter)
      .slice()
      .reverse();

    this.countBadgeEl.textContent = `${filtered.length} / ${snapshot.logs.length}`;
    this.logBodyEl.replaceChildren();

    if (filtered.length === 0) {
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 3;
      td.textContent = 'No events matching current filter. Start or join a room on Page 1 to capture live telemetry.';
      tr.appendChild(td);
      this.logBodyEl.appendChild(tr);
    } else {
      for (const entry of filtered) {
        const tr = document.createElement('tr');
        tr.style.cursor = 'pointer';
        if (entry.id === this.selectedLogId) {
          tr.style.background = 'rgba(56, 189, 248, 0.08)';
        }

        const timeTd = document.createElement('td');
        timeTd.className = 'sp-mono';
        timeTd.textContent = new Date(entry.timestampMs).toLocaleTimeString();

        const catTd = document.createElement('td');
        const catCode = document.createElement('code');
        catCode.textContent = entry.category.toUpperCase();
        catTd.appendChild(catCode);

        const msgTd = document.createElement('td');
        msgTd.textContent = entry.message;

        tr.addEventListener('click', () => {
          this.selectedLogId = entry.id;
          this.showInspector(entry, snapshot);
          this.render(snapshot);
        });

        tr.append(timeTd, catTd, msgTd);
        this.logBodyEl.appendChild(tr);
      }
    }

    this.renderDiagnostics();
  }

  dispose(): void {
    this.unsubDiag?.();
  }

  private renderDiagnostics(): void {
    if (!this.diagLog || !this.diagBodyEl || !this.diagSummaryBadgeEl || !this.diagStorageBadgeEl) {
      return;
    }

    const entries = this.diagLog.getEntries();
    const bootNum = this.diagLog.getBootNumber();
    const recovered = this.diagLog.getRecoveredPriorCount();

    this.diagSummaryBadgeEl.textContent = `BOOT #${bootNum} (${recovered} RECOVERED) · ${entries.length} ENTRIES`;
    this.diagStorageBadgeEl.textContent = this.diagLog.isStorageHealthy()
      ? 'SESSION STORAGE OK'
      : 'MEMORY ONLY';
    this.diagStorageBadgeEl.className = this.diagLog.isStorageHealthy()
      ? 'sp-badge sp-badge-live'
      : 'sp-badge sp-badge-partial';

    this.diagBodyEl.replaceChildren();
    if (entries.length === 0) {
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 6;
      td.textContent = 'No diagnostic trace entries recorded yet.';
      tr.appendChild(td);
      this.diagBodyEl.appendChild(tr);
      return;
    }

    for (const item of entries.slice().reverse()) {
      const tr = document.createElement('tr');

      const seqTd = document.createElement('td');
      seqTd.className = 'sp-mono';
      seqTd.textContent = String(item.seq);

      const bootTd = document.createElement('td');
      bootTd.className = 'sp-mono';
      bootTd.textContent = `#${item.boot}`;

      const monoTd = document.createElement('td');
      monoTd.className = 'sp-mono';
      monoTd.textContent = item.monotonicMs.toFixed(1);

      const catTd = document.createElement('td');
      const catCode = document.createElement('code');
      catCode.textContent = item.category;
      catTd.appendChild(catCode);

      const evtTd = document.createElement('td');
      evtTd.className = 'sp-mono';
      evtTd.textContent = item.event;

      const dataTd = document.createElement('td');
      dataTd.className = 'sp-mono';
      dataTd.textContent = item.data ? JSON.stringify(item.data) : '--';

      tr.append(seqTd, bootTd, monoTd, catTd, evtTd, dataTd);
      this.diagBodyEl.appendChild(tr);
    }
  }

  private async copyDiagnosticJson(): Promise<void> {
    if (!this.diagLog || !this.diagCopyBtnEl) return;
    const json = this.diagLog.exportReportJson();
    this.inspectorPreEl.textContent = json;

    try {
      await navigator.clipboard.writeText(json);
      this.diagCopyBtnEl.textContent = 'Copied Trace JSON!';
      setTimeout(() => {
        if (this.diagCopyBtnEl) {
          this.diagCopyBtnEl.textContent = 'Copy Diagnostic JSON';
        }
      }, 1800);
    } catch {
      this.diagCopyBtnEl.textContent = 'Shown Above (Copy Manually)';
      setTimeout(() => {
        if (this.diagCopyBtnEl) {
          this.diagCopyBtnEl.textContent = 'Copy Diagnostic JSON';
        }
      }, 2200);
    }
  }

  private showInspector(entry: TelemetryLogEntry, snapshot: TelemetrySnapshot): void {
    const redacted = {
      id: entry.id,
      timestampIso: new Date(entry.timestampMs).toISOString(),
      category: entry.category,
      message: entry.message,
      detail: entry.detail ?? null,
      localSessionContext: {
        roomId: snapshot.roomId,
        localPeerId: snapshot.localPeerId,
        localGeneration: snapshot.localGeneration,
        localSessionState: snapshot.localSessionState,
        membershipToken: '[REDACTED]',
      },
      causalMetadata: 'Unavailable in M1.5 (populates once M2 ControlEventServiceImpl is wired)',
    };
    this.inspectorPreEl.textContent = JSON.stringify(redacted, null, 2);
  }
}
