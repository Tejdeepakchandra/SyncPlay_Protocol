import type { FeatureAvailability } from '../../core/router.js';

export type BadgeTone = 'live' | 'preview' | 'partial' | 'planned' | 'design-only';

export function toneForAvailability(availability: FeatureAvailability): BadgeTone {
  switch (availability) {
    case 'LIVE':
      return 'live';
    case 'PREVIEW_M2':
      return 'preview';
    case 'PARTIAL':
      return 'partial';
    case 'IMPLEMENTED_NOT_INTEGRATED':
      return 'planned';
    case 'DESIGN_ONLY':
      return 'design-only';
  }
}

export function createStatusBadge(
  label: string,
  tone: BadgeTone,
  title?: string,
): HTMLSpanElement {
  const badge = document.createElement('span');
  badge.className = `sp-badge sp-badge-${tone}`;
  badge.textContent = label;
  if (title) {
    badge.title = title;
  }
  return badge;
}
