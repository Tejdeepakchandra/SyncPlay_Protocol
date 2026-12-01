import { M5_0_GOVERNANCE_SUMMARY } from '../../data/roadmap-evidence.js';
import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { createEpistemicCallout } from '../components/epistemic-callout.js';
import { createMetricCard } from '../components/metric-card.js';
import { createStatusBadge } from '../components/status-badge.js';
import { createUnavailableStateCard } from '../components/empty-unavailable-state.js';
import type { LabPageController } from '../shell/app-shell.js';

export class RecoveryPage implements LabPageController {
  public readonly routeId = 'recovery' as const;
  public readonly element: HTMLElement;

  constructor() {
    this.element = document.createElement('div');
    const container = document.createElement('div');
    container.className = 'sp-page-container';

    // Mandatory M5.0 design-only governance banner
    container.appendChild(
      createEpistemicCallout({
        title: `M5.0 Custody Arbitration Status: ${M5_0_GOVERNANCE_SUMMARY.acceptanceStatus}`,
        body: `${M5_0_GOVERNANCE_SUMMARY.trackBAuthorization}. ${M5_0_GOVERNANCE_SUMMARY.runtimeClosures}; ${M5_0_GOVERNANCE_SUMMARY.futureTestSpecs}. This dashboard presents static integration readiness only and never simulates M5.0 recovery execution.`,
        tone: 'danger',
      }),
    );

    const metricsRow = document.createElement('div');
    metricsRow.className = 'sp-metrics-row';
    metricsRow.append(
      createMetricCard({
        label: 'M4 Pipeline Integration',
        value: 'NOT WIRED',
        sublabel: 'SNAPSHOT_* not bound in TrustedTransportAdapter',
        accent: 'amber',
      }).element,
      createMetricCard({
        label: 'M5.0 Acceptance',
        value: 'NOT ACCEPTED',
        sublabel: 'Design & closure ledger only (Track A)',
        accent: 'red',
      }).element,
      createMetricCard({
        label: 'M5.0 Runtime Closures',
        value: '0 / 16',
        sublabel: 'R43-F01..F10, R46-F11, R49-N01..N05',
        accent: 'red',
      }).element,
      createMetricCard({
        label: 'M5.1 / M5.1a Code',
        value: 'UNAUTHORIZED',
        sublabel: '372 unexecuted future specs',
        accent: 'red',
      }).element,
    );
    container.appendChild(metricsRow);

    const grid = document.createElement('div');
    grid.className = 'sp-grid-2';

    // Left: M4 Snapshot V2 & Transfer Pipelines
    const m4Panel = document.createElement('section');
    m4Panel.className = 'sp-panel';
    const m4Head = document.createElement('div');
    m4Head.className = 'sp-panel-header';
    const m4Title = document.createElement('div');
    m4Title.className = 'sp-panel-title';
    m4Title.textContent = 'Phase 7.5 M1–M4.3 Snapshot & Transfer Subsystems';
    m4Head.append(m4Title, createStatusBadge('IMPLEMENTED IN PKG · REOPENED', 'partial'));

    m4Panel.append(
      m4Head,
      createUnavailableStateCard({
        kind: 'not-integrated',
        title: 'Isolated Recovery Components Not Wired Live into Browser Transport',
        description:
          'RecoveryCoordinator, RecoveryStateMachine (ACTIVE → RECOVERING → RECONCILING), SnapshotOutboundPipeline, SnapshotInboundPipeline, QuarantineBuffer, FutureEpochBuffer, and SnapshotInstaller exist under packages/sync-engine/src/recovery/ but lack TrustedTransportAdapter bindings for SNAPSHOT_OFFER / SNAPSHOT_REQUEST / SNAPSHOT_CHUNK / SNAPSHOT_ABORT.',
        badgeLabel: 'M4 LIVE INTEGRATION BLOCKED',
        backingModules: 'packages/sync-engine/src/recovery/recovery-coordinator.ts',
      }),
      createUnavailableStateCard({
        kind: 'error',
        title: 'Confirmed Source-Level Defects Blocking M4 Live Activation',
        description:
          'R43-F02: LeaderlessSyncEngine ignores recoveryActive during receive() and hardcodes isRecoveryActive: () => false in executeCompaction(). R43-F04: admitDrainedOperation() bypasses generation/clock/collision checks and buffers use 2-tuple (originPeerId, seq) keys across epochs. R43-F07 & R49-N01..N03: checkpoint deduplication, cleanup/reset, and HTTP LAN crypto.randomUUID() in snapshot.ts:54,196 require remediation.',
        badgeLabel: 'OPEN FINDINGS · SEE R43/R49',
        backingModules: 'docs/PHASE7_5_M5_0_R18_R43_INDEPENDENT_SAFETY_AUDIT.md',
      }),
    );

    // Right: M5.0 Concurrent Recovery Custody Governance
    const m5Panel = document.createElement('section');
    m5Panel.className = 'sp-panel';
    const m5Head = document.createElement('div');
    m5Head.className = 'sp-panel-header';
    const m5Title = document.createElement('div');
    m5Title.className = 'sp-panel-title';
    m5Title.textContent = 'Phase 7.5 M5.0 Custody Arbitration & M5.1/M5.1a';
    m5Head.append(m5Title, createStatusBadge('DESIGN-ONLY · UNAUTHORIZED', 'design-only'));

    m5Panel.append(
      m5Head,
      createUnavailableStateCard({
        kind: 'design-only',
        title: 'AuthoritativeCustodyCoordinator & Consensus Store Do Not Exist in Code',
        description:
          'Phase 7.5 M5.0 (R18–R49) defines the asynchronous linearizable custody store (IAuthoritativeCustodyStore), #private brand authenticity, LeadershipEpochFence, and async M4.3 bridge strictly in specification documents. Zero TypeScript store/coordinator files exist in packages/.',
        badgeLabel: 'DESIGN-ONLY · NOT ACCEPTED',
        backingModules: 'docs/PHASE7_5_M5_0_R18_CONCURRENT_RECOVERY_ARBITRATION_DECISION.md',
      }),
      createUnavailableStateCard({
        kind: 'design-only',
        title: 'M5.1 / M5.1a Production Rollout Prohibited',
        description:
          'Per repository governance, M5.1 and M5.1a runtime implementation remains strictly blocked and unauthorized until M5.0 completes Track B remediation, passes all 372 + Track B tests, and achieves formal Engineering Authority acceptance.',
        badgeLabel: 'M5.1 / M5.1a UNAUTHORIZED',
        backingModules: 'docs/PHASE7_5_M5_0_R18_R49_EDGE_CASE_AND_CLOSURE_LEDGER.md',
      }),
    );

    grid.append(m4Panel, m5Panel);
    container.appendChild(grid);
    this.element.appendChild(container);
  }

  render(_snapshot: TelemetrySnapshot): void {
    // Static readiness dashboard until M4 runtime remediation & wiring are authorized.
  }
}
