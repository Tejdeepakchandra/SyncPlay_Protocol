import { createStatusBadge, type BadgeTone } from './status-badge.js';

export type UnavailableKind =
  | 'empty'
  | 'loading'
  | 'unavailable'
  | 'not-integrated'
  | 'design-only'
  | 'error';

export interface UnavailableStateOptions {
  readonly kind: UnavailableKind;
  readonly title: string;
  readonly description: string;
  readonly badgeLabel: string;
  readonly badgeTone?: BadgeTone;
  readonly backingModules?: string;
}

function defaultToneForKind(kind: UnavailableKind): BadgeTone {
  switch (kind) {
    case 'design-only':
    case 'error':
      return 'design-only';
    case 'not-integrated':
      return 'planned';
    case 'unavailable':
      return 'preview';
    case 'loading':
      return 'partial';
    case 'empty':
      return 'planned';
  }
}

export function createUnavailableStateCard(options: UnavailableStateOptions): HTMLDivElement {
  const wrap = document.createElement('div');
  wrap.className = 'sp-unavailable';
  wrap.dataset['stateKind'] = options.kind;

  const head = document.createElement('div');
  head.className = 'sp-unavailable-head';

  const titleEl = document.createElement('div');
  titleEl.className = 'sp-unavailable-title';
  titleEl.textContent = options.title;

  const badge = createStatusBadge(
    options.badgeLabel,
    options.badgeTone ?? defaultToneForKind(options.kind),
  );

  head.append(titleEl, badge);

  const descEl = document.createElement('div');
  descEl.className = 'sp-unavailable-desc';
  descEl.textContent = options.description;

  wrap.append(head, descEl);

  if (options.backingModules) {
    const metaEl = document.createElement('div');
    metaEl.className = 'sp-unavailable-meta';
    metaEl.textContent = `Backing codebase boundary: ${options.backingModules}`;
    wrap.appendChild(metaEl);
  }

  return wrap;
}
