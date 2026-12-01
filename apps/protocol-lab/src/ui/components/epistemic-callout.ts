export type CalloutTone = 'info' | 'warn' | 'danger' | 'neutral';

export interface EpistemicCalloutOptions {
  readonly title: string;
  readonly body: string;
  readonly tone?: CalloutTone;
}

export function createEpistemicCallout(options: EpistemicCalloutOptions): HTMLDivElement {
  const wrap = document.createElement('div');
  wrap.className = `sp-callout sp-callout-${options.tone ?? 'info'}`;

  const content = document.createElement('div');
  const titleEl = document.createElement('strong');
  titleEl.textContent = options.title;
  const bodyEl = document.createElement('span');
  bodyEl.textContent = options.body;

  content.append(titleEl, bodyEl);
  wrap.appendChild(content);
  return wrap;
}
