import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { createEpistemicCallout } from '../components/epistemic-callout.js';
import { createStatusBadge } from '../components/status-badge.js';
import { createUnavailableStateCard } from '../components/empty-unavailable-state.js';
import type { LabPageController } from '../shell/app-shell.js';

export interface FailuresPageCallbacks {
  readonly onLeaveSession: () => void;
  readonly onRejoinSaved: () => void;
  readonly onRetryPeer: (peerId: string) => void;
}

export class FailuresPage implements LabPageController {
  public readonly routeId = 'failures' as const;
  public readonly element: HTMLElement;

  private readonly callbacks: FailuresPageCallbacks;
  private readonly getSavedSession: () => { roomId: string } | null;

  private readonly leaveBtn: HTMLButtonElement;
  private readonly rejoinBtn: HTMLButtonElement;
  private readonly realStatusSummaryEl: HTMLParagraphElement;
  private readonly retryListEl: HTMLDivElement;

  constructor(
    callbacks: FailuresPageCallbacks,
    getSavedSession: () => { roomId: string } | null,
  ) {
    this.callbacks = callbacks;
    this.getSavedSession = getSavedSession;

    this.element = document.createElement('div');
    const container = document.createElement('div');
    container.className = 'sp-page-container';

    container.appendChild(
      createEpistemicCallout({
        title: 'Strict Separation: Real Protocol Actions vs. Synthetic Fault Simulation',
        body: 'Controls on the left execute real SessionCoordinator operations against the live Bootstrap Server and WebRTC PeerManager. Controls on the right are explicitly labeled synthetic fault harnesses planned for Milestone 2B and remain disabled so fake faults never corrupt live state.',
        tone: 'warn',
      }),
    );

    const grid = document.createElement('div');
    grid.className = 'sp-grid-2';

    // Column A: Real M1 fault & recovery triggers via existing SessionCoordinator API
    const realPanel = document.createElement('section');
    realPanel.className = 'sp-panel';
    const rHead = document.createElement('div');
    rHead.className = 'sp-panel-header';
    const rTitle = document.createElement('div');
    rTitle.className = 'sp-panel-title';
    rTitle.textContent = 'Real Session & Transport Recovery Controls';
    rHead.append(rTitle, createStatusBadge('LIVE · SAFE M1 ACTIONS', 'live'));

    this.realStatusSummaryEl = document.createElement('p');
    this.realStatusSummaryEl.className = 'sp-panel-subtitle';
    this.realStatusSummaryEl.textContent = 'No active session.';

    const actionRow = document.createElement('div');
    actionRow.className = 'btn-row';

    this.leaveBtn = document.createElement('button');
    this.leaveBtn.type = 'button';
    this.leaveBtn.className = 'btn btn-danger';
    this.leaveBtn.textContent = 'Graceful Leave (Start ~30s Grace)';
    this.leaveBtn.disabled = true;
    this.leaveBtn.addEventListener('click', () => this.callbacks.onLeaveSession());

    this.rejoinBtn = document.createElement('button');
    this.rejoinBtn.type = 'button';
    this.rejoinBtn.className = 'btn btn-secondary';
    this.rejoinBtn.textContent = 'Rejoin Saved Session (Advance Gen)';
    this.rejoinBtn.disabled = true;
    this.rejoinBtn.addEventListener('click', () => this.callbacks.onRejoinSaved());

    actionRow.append(this.leaveBtn, this.rejoinBtn);

    const retryTitle = document.createElement('div');
    retryTitle.className = 'sp-panel-title';
    retryTitle.style.fontSize = '0.8rem';
    retryTitle.textContent = 'Failed / Closed Remote Peer Recovery';

    this.retryListEl = document.createElement('div');
    this.retryListEl.className = 'remote-peers-list';

    realPanel.append(rHead, this.realStatusSummaryEl, actionRow, retryTitle, this.retryListEl);

    // Column B: Synthetic Network Fault Harness (explicitly disabled / planned)
    const simPanel = document.createElement('section');
    simPanel.className = 'sp-panel';
    const sHead = document.createElement('div');
    sHead.className = 'sp-panel-header';
    const sTitle = document.createElement('div');
    sTitle.className = 'sp-panel-title';
    sTitle.textContent = 'Synthetic Fault Harness (Controlled Sandbox)';
    sHead.append(sTitle, createStatusBadge('SIMULATED · NOT WIRED (M2B)', 'planned'));

    const simControls = document.createElement('div');
    simControls.className = 'btn-row';
    for (const label of [
      'Drop Outbound Control Packet (Sim)',
      'Inject 250ms Jitter (Sim)',
      'Force Stale Gen Envelope Reject (Sim)',
      'Close Local DataChannel (M2B)',
    ]) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn btn-secondary btn-sm';
      btn.disabled = true;
      btn.textContent = label;
      simControls.appendChild(btn);
    }

    simPanel.append(
      sHead,
      createUnavailableStateCard({
        kind: 'unavailable',
        title: 'Synthetic Fault Proxy Pending Milestone 2B / M3',
        description:
          'Fault injection switches (packet drop, delayed delivery, out-of-order burst, and stale-generation spoof tests) are intentionally inactive in M1.5 so no synthetic fault can be mistaken for real PeerManager telemetry.',
        badgeLabel: 'DISABLED BY GOVERNANCE',
        backingModules: 'SessionCoordinator (M1) · PeerManager · planned M2B fault proxy wrapper',
      }),
      simControls,
    );

    grid.append(realPanel, simPanel);
    container.appendChild(grid);
    this.element.appendChild(container);
  }

  render(snapshot: TelemetrySnapshot): void {
    const isActive =
      snapshot.localSessionState === 'ACTIVE' ||
      snapshot.localSessionState === 'REGISTERING' ||
      snapshot.localSessionState === 'SIGNALING_DISCONNECTED';

    this.leaveBtn.disabled = !isActive;
    const saved = this.getSavedSession();
    this.rejoinBtn.disabled = !saved || snapshot.localSessionState === 'REGISTERING';

    this.realStatusSummaryEl.textContent = snapshot.roomId
      ? `Room ${snapshot.roomId} · Local ${snapshot.localSessionState} · Local Gen ${snapshot.localGeneration} · Peers Tracked: ${snapshot.peers.length}`
      : `Local ${snapshot.localSessionState} · Join a room on Page 1 to test leave/rejoin and WebRTC recovery.`;

    this.retryListEl.replaceChildren();
    const retryablePeers = snapshot.peers.filter(
      (p) =>
        p.membershipState === 'ACTIVE' &&
        (p.transportState === 'FAILED' || p.transportState === 'CLOSED'),
    );

    if (retryablePeers.length === 0) {
      const empty = document.createElement('div');
      empty.className = 'empty-state';
      empty.textContent =
        snapshot.peers.length === 0
          ? 'No peers connected yet.'
          : 'No ACTIVE peers are currently in FAILED or CLOSED transport state.';
      this.retryListEl.appendChild(empty);
      return;
    }

    for (const peer of retryablePeers) {
      const card = document.createElement('div');
      card.className = 'peer-card';
      const header = document.createElement('div');
      header.className = 'card-header';
      const title = document.createElement('span');
      title.className = 'card-title';
      title.textContent = `${peer.peerId} (${peer.transportState} · gen ${peer.generation})`;
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn btn-secondary btn-sm';
      btn.textContent = `Retry WebRTC (gen ${peer.generation})`;
      btn.addEventListener('click', () => this.callbacks.onRetryPeer(peer.peerId));
      header.append(title, btn);
      card.appendChild(header);
      this.retryListEl.appendChild(card);
    }
  }
}
