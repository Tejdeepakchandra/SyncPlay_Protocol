import {
  M5_0_GOVERNANCE_SUMMARY,
  PROTOCOL_ROADMAP_EVIDENCE,
  type RoadmapMilestoneEntry,
} from '../../data/roadmap-evidence.js';
import type { TelemetrySnapshot } from '../../types/telemetry.js';
import { createEpistemicCallout } from '../components/epistemic-callout.js';
import { createStatusBadge } from '../components/status-badge.js';
import type { LabPageController } from '../shell/app-shell.js';

type RoadmapFilter = 'all' | 'live' | 'pending' | 'design-only';

export class RoadmapPage implements LabPageController {
  public readonly routeId = 'roadmap' as const;
  public readonly element: HTMLElement;

  private activeFilter: RoadmapFilter = 'all';
  private readonly filterBtns = new Map<RoadmapFilter, HTMLButtonElement>();
  private readonly listEl: HTMLDivElement;

  constructor() {
    this.element = document.createElement('div');
    const container = document.createElement('div');
    container.className = 'sp-page-container';

    container.appendChild(
      createEpistemicCallout({
        title: 'Evidence-Backed Status Discipline (No Planned Item Marked Complete)',
        body: `Milestones below reflect verified source, test, and physical-validation records as of HEAD 38ee2ae + local Protocol Lab workspace. M5.0 status: ${M5_0_GOVERNANCE_SUMMARY.acceptanceStatus} (${M5_0_GOVERNANCE_SUMMARY.runtimeClosures}; ${M5_0_GOVERNANCE_SUMMARY.futureTestSpecs}).`,
        tone: 'neutral',
      }),
    );

    const filterPanel = document.createElement('section');
    filterPanel.className = 'sp-panel';
    const fHead = document.createElement('div');
    fHead.className = 'sp-panel-header';
    const fTitle = document.createElement('div');
    fTitle.className = 'sp-panel-title';
    fTitle.textContent = 'Filter Milestones by Verification State';
    const filterRow = document.createElement('div');
    filterRow.className = 'sp-filter-row';

    const filters: ReadonlyArray<{ id: RoadmapFilter; label: string }> = [
      { id: 'all', label: 'All Phases (10)' },
      { id: 'live', label: 'Implemented / Browser-Verified' },
      { id: 'pending', label: 'Partial / Planned Integration' },
      { id: 'design-only', label: 'Design-Only / Unauthorized' },
    ];

    for (const f of filters) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = f.id === 'all' ? 'sp-filter-chip sp-filter-chip-active' : 'sp-filter-chip';
      btn.textContent = f.label;
      btn.addEventListener('click', () => {
        this.activeFilter = f.id;
        for (const [key, b] of this.filterBtns.entries()) {
          b.classList.toggle('sp-filter-chip-active', key === f.id);
        }
        this.renderList();
      });
      this.filterBtns.set(f.id, btn);
      filterRow.appendChild(btn);
    }

    fHead.append(fTitle, filterRow);
    filterPanel.appendChild(fHead);
    container.appendChild(filterPanel);

    this.listEl = document.createElement('div');
    this.listEl.className = 'sp-roadmap-list';
    container.appendChild(this.listEl);

    this.element.appendChild(container);
    this.renderList();
  }

  render(_snapshot: TelemetrySnapshot): void {
    // Roadmap evidence reflects audited repository state cleanly without fabricating changes.
  }

  private renderList(): void {
    this.listEl.replaceChildren();
    const entries = PROTOCOL_ROADMAP_EVIDENCE.filter((entry) => matchesFilter(entry, this.activeFilter));

    for (const entry of entries) {
      const card = document.createElement('article');
      card.className = 'sp-roadmap-card';

      const head = document.createElement('div');
      head.className = 'sp-roadmap-card-head';

      const leftHead = document.createElement('div');
      const phaseEl = document.createElement('div');
      phaseEl.className = 'sp-roadmap-phase';
      phaseEl.textContent = `${entry.phase} · ${entry.packages}`;
      const titleEl = document.createElement('h2');
      titleEl.className = 'sp-roadmap-title';
      titleEl.textContent = entry.title;
      leftHead.append(phaseEl, titleEl);

      head.append(leftHead, createStatusBadge(entry.status, entry.tone));

      const summaryEl = document.createElement('p');
      summaryEl.className = 'sp-unavailable-desc';
      summaryEl.textContent = entry.summary;

      const ul = document.createElement('ul');
      ul.className = 'sp-roadmap-bullets';
      for (const b of entry.bullets) {
        const li = document.createElement('li');
        li.textContent = b;
        ul.appendChild(li);
      }

      const evEl = document.createElement('div');
      evEl.className = 'sp-roadmap-evidence';
      evEl.textContent = `Evidence: ${entry.evidenceSource}`;

      card.append(head, summaryEl, ul, evEl);
      this.listEl.appendChild(card);
    }
  }
}

function matchesFilter(entry: RoadmapMilestoneEntry, filter: RoadmapFilter): boolean {
  if (filter === 'all') return true;
  if (filter === 'live') {
    return entry.status === 'IMPLEMENTED & TESTED' || entry.status === 'BROWSER-VERIFIED';
  }
  if (filter === 'design-only') {
    return entry.status === 'DESIGN-ONLY · NOT ACCEPTED';
  }
  return (
    entry.status === 'IMPLEMENTED (REOPENED)' ||
    entry.status === 'IN PROGRESS (M1.5)' ||
    entry.status === 'PLANNED (FUTURE)'
  );
}
