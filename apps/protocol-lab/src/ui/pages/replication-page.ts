import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { createEpistemicCallout } from '../components/epistemic-callout.js';
import { createMetricCard, type MetricCardHandle } from '../components/metric-card.js';
import { createStatusBadge } from '../components/status-badge.js';
import { createUnavailableStateCard } from '../components/empty-unavailable-state.js';
import type { LabPageController } from '../shell/app-shell.js';

export class ReplicationPage implements LabPageController {
  public readonly routeId = 'replication' as const;
  public readonly element: HTMLElement;

  private readonly frontierMetric: MetricCardHandle;
  private readonly logMetric: MetricCardHandle;
  private readonly pendingMetric: MetricCardHandle;
  private readonly peersTableBodyEl: HTMLTableSectionElement;

  constructor() {
    this.element = document.createElement('div');
    const container = document.createElement('div');
    container.className = 'sp-page-container';

    container.appendChild(
      createEpistemicCallout({
        title: 'Frontier / Digest Agreement Is Not Proof of Identical History',
        body: 'In @syncplay/sync-engine compareDigests(), matching replication vectors and tail fingerprints classify as FRONTIER_AGREEMENT_ONLY unless intermediate history (k ≤ 1) or full checkpoints verify equivalence. Matching snapshots also prove byte integrity only, never semantic correctness.',
        tone: 'warn',
      }),
    );

    const metricsRow = document.createElement('div');
    metricsRow.className = 'sp-metrics-row';
    this.frontierMetric = createMetricCard({
      label: 'Replication Frontier',
      value: '--',
      sublabel: 'Awaiting M2/M3 engine wiring',
    });
    this.logMetric = createMetricCard({
      label: 'OrderedOperationLog',
      value: '-- / 256',
      sublabel: 'Retained horizon capacity K = 256',
    });
    this.pendingMetric = createMetricCard({
      label: 'PendingDependencyQueue',
      value: '--',
      sublabel: 'Unblocked gaps tracked after M2/M3',
    });
    metricsRow.append(
      this.frontierMetric.element,
      this.logMetric.element,
      this.pendingMetric.element,
    );
    container.appendChild(metricsRow);

    const grid = document.createElement('div');
    grid.className = 'sp-grid-2';

    const aePanel = document.createElement('section');
    aePanel.className = 'sp-panel';
    const aeHead = document.createElement('div');
    aeHead.className = 'sp-panel-header';
    const aeTitle = document.createElement('div');
    aeTitle.className = 'sp-panel-title';
    aeTitle.textContent = 'Anti-Entropy & Bounded Repair Pipeline';
    aeHead.append(aeTitle, createStatusBadge('IMPLEMENTED IN PKG · M3 TARGET', 'planned'));
    aePanel.append(
      aeHead,
      createUnavailableStateCard({
        kind: 'not-integrated',
        title: 'TrustedTransportAdapter + AntiEntropyManager Not Yet Wired to Protocol Lab',
        description:
          'State digests (STATE_DIGEST), sparse gap detection (RepairRequestPipeline, max 32 ops/batch, 1500ms timeout, 3 retries), and bounded supplier servicing (RepairSupplierService, 64 KB cap) exist and are unit-tested inside @syncplay/sync-engine, but remain disconnected from apps/protocol-lab.',
        badgeLabel: 'SCHEDULED FOR MILESTONE 3',
        backingModules:
          'packages/sync-engine/src/replication/anti-entropy-manager.ts · engine/leaderless-sync-engine.ts',
      }),
    );

    const knownGapsPanel = document.createElement('section');
    knownGapsPanel.className = 'sp-panel';
    const gHead = document.createElement('div');
    gHead.className = 'sp-panel-header';
    const gTitle = document.createElement('div');
    gTitle.className = 'sp-panel-title';
    gTitle.textContent = 'Known M3 Diagnostic & Integration Prerequisites';
    gHead.append(gTitle, createStatusBadge('PRE-AUDIT NOTES', 'partial'));
    knownGapsPanel.append(
      gHead,
      createUnavailableStateCard({
        kind: 'not-integrated',
        title: 'Identified Package Boundary Notes Before Wiring Page 4',
        description:
          'Source inspection verified two M3 visibility boundaries: (1) RepairRequestPipeline.peerKnowledge is private, so peer digest vectors require engine.getPeerDigests() or an additive getter; (2) LeaderlessSyncEngine.ingestRepairBatch() calls admitOperation() with originalEvent = undefined, so batch repairs update getLastDecision() without firing per-op onDecision listeners.',
        badgeLabel: 'M3 PREREQUISITES',
        backingModules: 'repair-request-pipeline.ts · leaderless-sync-engine.ts',
      }),
    );

    grid.append(aePanel, knownGapsPanel);
    container.appendChild(grid);

    // Live M1 Peers eligible for future digest exchange
    const peerPanel = document.createElement('section');
    peerPanel.className = 'sp-panel';
    const pHead = document.createElement('div');
    pHead.className = 'sp-panel-header';
    const pTitle = document.createElement('div');
    pTitle.className = 'sp-panel-title';
    pTitle.textContent = 'Peers Observable for Future Digest Exchange (Live M1 Membership/Transport)';
    pHead.append(pTitle, createStatusBadge('LIVE · M1 MEMBERSHIP', 'live'));

    const wrap = document.createElement('div');
    wrap.className = 'sp-table-wrap';
    const table = document.createElement('table');
    table.className = 'sp-table';
    const thead = document.createElement('thead');
    const hr = document.createElement('tr');
    for (const h of ['Peer ID', 'Generation', 'DataChannel', 'Last Observed Digest', 'Digest Classification']) {
      const th = document.createElement('th');
      th.textContent = h;
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    this.peersTableBodyEl = document.createElement('tbody');
    table.append(thead, this.peersTableBodyEl);
    wrap.appendChild(table);
    peerPanel.append(pHead, wrap);
    container.appendChild(peerPanel);

    this.element.appendChild(container);
  }

  render(snapshot: TelemetrySnapshot): void {
    this.frontierMetric.update(
      snapshot.roomId ? '0 origins (M3 pending)' : '--',
      snapshot.localPeerId ? `Local peer ${snapshot.localPeerId} ready after M2` : 'No active room',
    );

    this.peersTableBodyEl.replaceChildren();
    if (snapshot.peers.length === 0) {
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 5;
      td.textContent = 'No connected peers. Connect devices on Page 1 to populate peer rows.';
      tr.appendChild(td);
      this.peersTableBodyEl.appendChild(tr);
      return;
    }

    for (const peer of snapshot.peers) {
      const tr = document.createElement('tr');
      const idTd = document.createElement('td');
      const code = document.createElement('code');
      code.textContent = peer.peerId;
      idTd.appendChild(code);

      const genTd = document.createElement('td');
      genTd.className = 'sp-mono';
      genTd.textContent = `gen ${peer.generation}`;

      const dcTd = document.createElement('td');
      dcTd.textContent = peer.dataChannelState ?? 'none';

      const digTd = document.createElement('td');
      digTd.textContent = 'Not subscribed (Awaiting M3)';

      const classTd = document.createElement('td');
      classTd.textContent = '--';

      tr.append(idTd, genTd, dcTd, digTd, classTd);
      this.peersTableBodyEl.appendChild(tr);
    }
  }
}
