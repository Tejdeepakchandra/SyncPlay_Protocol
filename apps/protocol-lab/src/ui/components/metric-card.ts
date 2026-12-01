export type MetricAccent = 'default' | 'cyan' | 'green' | 'amber' | 'red';

export interface MetricCardOptions {
  readonly label: string;
  readonly value: string;
  readonly sublabel?: string;
  readonly tooltip?: string;
  readonly accent?: MetricAccent;
}

export interface MetricCardHandle {
  readonly element: HTMLDivElement;
  update(nextValue: string, nextSublabel?: string, nextAccent?: MetricAccent): void;
}

export function createMetricCard(options: MetricCardOptions): MetricCardHandle {
  const card = document.createElement('div');
  const setAccentClass = (accent: MetricAccent = 'default') => {
    card.className =
      accent === 'default' ? 'sp-metric-card' : `sp-metric-card sp-metric-${accent}`;
  };
  setAccentClass(options.accent);
  if (options.tooltip) {
    card.title = options.tooltip;
  }

  const labelEl = document.createElement('div');
  labelEl.className = 'sp-metric-label';
  labelEl.textContent = options.label;

  const valueEl = document.createElement('div');
  valueEl.className = 'sp-metric-value';
  valueEl.textContent = options.value;

  const subEl = document.createElement('div');
  subEl.className = 'sp-metric-sub';
  subEl.textContent = options.sublabel ?? '';
  subEl.hidden = !options.sublabel;

  card.append(labelEl, valueEl, subEl);

  return {
    element: card,
    update(nextValue: string, nextSublabel?: string, nextAccent?: MetricAccent) {
      if (valueEl.textContent !== nextValue) {
        valueEl.textContent = nextValue;
      }
      if (nextSublabel !== undefined) {
        subEl.textContent = nextSublabel;
        subEl.hidden = nextSublabel.length === 0;
      }
      if (nextAccent !== undefined) {
        setAccentClass(nextAccent);
      }
    },
  };
}
