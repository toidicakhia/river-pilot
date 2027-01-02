import { useId, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { claimEscape } from './hooks';
import { imeKey } from './keys';
import { fold, searchTerms } from './settingsSearch';
import type { ModelList, ModelOption } from './types';

const completionInclude = (model: ModelOption) =>
  Boolean(model.nextMessage || model.nextMessageCompatible);
const completionRecommended = (model: ModelOption) => Boolean(model.nextMessage);

type Choice = { id: string; label: string; fast: boolean; manual?: boolean };

export function CompletionModelPicker({
  catalog,
  labels,
  value,
  choose,
  title = 'Tab completion model',
  dataSearch = 'nextMessage.model',
  describedBy = 'tab-completion-model-help',
  emptyLabel = 'Choose a model',
  searchLabel = 'Search completion models',
  listLabel = 'Completion models',
  include = completionInclude,
  recommended = completionRecommended,
  manual = false,
}: {
  catalog: ModelList | null | undefined;
  labels: ReadonlyMap<string, string>;
  value: string;
  choose(id: string): void;
  title?: string;
  dataSearch?: string;
  describedBy?: string;
  emptyLabel?: string;
  searchLabel?: string;
  listLabel?: string;
  include?: (model: ModelOption) => boolean;
  recommended?: (model: ModelOption) => boolean;
  /** Offer a typed `<provider>/<model>` not in the list when none matches. */
  manual?: boolean;
}) {
  const id = useId();
  const trigger = useRef<HTMLButtonElement>(null);
  const popup = useRef<HTMLDivElement>(null);
  const [query, setQuery] = useState<string | null>(null);
  const [highlight, setHighlight] = useState<string>();
  const open = query !== null;
  const choices = useMemo<Choice[]>(() => {
    // The shared catalog retains stale rows across a failed provider refresh.
    const failed = new Set(catalog?.errors.map((error) => error.endpoint));
    const offered = new Map<string, boolean>();
    for (const model of catalog?.models ?? []) {
      if (!include(model)) continue;
      if (model.endpoint && failed.has(model.endpoint)) continue;
      offered.set(model.id, recommended(model));
    }
    const models = [...offered]
      .map(([id, fast]) => ({ id, label: labels.get(id) ?? id, fast }))
      .sort((a, b) => Number(b.fast) - Number(a.fast) || a.label.localeCompare(b.label));
    return [{ id: '', label: emptyLabel, fast: false }, ...models];
  }, [catalog, labels, include, recommended, emptyLabel]);
  const selected = choices.find((item) => item.id === value);
  const terms = searchTerms(query ?? '');
  const listed = terms.length
    ? choices.filter((item) => {
        const text = fold(`${item.label} ${item.id}`);
        return item.id && terms.every((term) => text.includes(term));
      })
    : choices;
  const typed = (query ?? '').trim();
  const manualChoice: Choice | undefined =
    manual &&
    typed.length > 0 &&
    typed.includes('/') &&
    !/\s/.test(typed) &&
    !choices.some((item) => item.id === typed)
      ? { id: typed, label: `Use “${typed}”`, fast: false, manual: true }
      : undefined;
  const matches = manualChoice ? [...listed, manualChoice] : listed;
  const active =
    matches.find((item) => item.id === highlight) ?? (terms.length ? matches[0] : undefined);
  function finish(next?: string) {
    setQuery(null);
    trigger.current?.focus({ preventScroll: true });
    if (next !== undefined && next !== value) choose(next);
  }

  // Open into the larger part of the scrolling Settings pane.
  useLayoutEffect(() => {
    if (!open) return;
    const button = trigger.current!;
    const menu = popup.current!;
    const area = button.closest('.settings-body')!;
    const place = () => {
      const bounds = area.getBoundingClientRect();
      const anchor = button.getBoundingClientRect();
      const above = anchor.top - bounds.top;
      const below = bounds.bottom - anchor.bottom;
      menu.style.top = above > below ? '' : 'calc(100% + 4px)';
      menu.style.bottom = above > below ? 'calc(100% + 4px)' : '';
      menu.style.maxHeight = `${Math.min(320, Math.max(above, below) - 8)}px`;
    };
    place();
    area.addEventListener('scroll', place);
    window.addEventListener('resize', place);
    return () => {
      area.removeEventListener('scroll', place);
      window.removeEventListener('resize', place);
    };
  }, [open]);
  useLayoutEffect(() => {
    popup.current?.querySelector('[data-active]')?.scrollIntoView?.({ block: 'nearest' });
  }, [open, active]);

  return (
    <div className="settings-row completion-model">
      <label htmlFor={id}>
        <span>{title}</span>
      </label>
      <button
        id={id}
        ref={trigger}
        type="button"
        data-search={dataSearch}
        aria-describedby={describedBy}
        aria-haspopup="listbox"
        aria-expanded={open}
        value={value}
        title={value || undefined}
        onMouseDown={(event) => {
          if (open) event.preventDefault();
        }}
        onClick={() => {
          if (open) return finish();
          setHighlight(selected?.id);
          setQuery('');
        }}
      >
        <span data-search={choices.map((item) => `${item.id} ${item.label}`).join('\n')}>
          {selected?.label ?? `${value} (not listed)`}
        </span>
        <span aria-hidden="true">▾</span>
      </button>
      {open && (
        <div className="completion-options" ref={popup}>
          <input
            autoFocus
            type="search"
            role="combobox"
            aria-label={searchLabel}
            placeholder="Search by model or provider…"
            aria-autocomplete="list"
            aria-expanded="true"
            aria-controls={`${id}-list`}
            aria-activedescendant={active && `${id}-active`}
            spellCheck={false}
            value={query}
            onBlur={() => setQuery(null)}
            onChange={(event) => {
              setQuery(event.target.value);
              setHighlight(undefined);
            }}
            onKeyDown={(event) => {
              if (imeKey(event.nativeEvent)) {
                event.stopPropagation();
                return;
              }
              if (claimEscape(event.nativeEvent)) return finish();
              if (event.key === 'Enter') {
                event.preventDefault();
                if (active) finish(active.id);
              } else if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
                event.preventDefault();
                const n = matches.length;
                if (!n) return;
                const index = active ? matches.indexOf(active) : -1;
                const next = event.key === 'ArrowDown' ? index + 1 : Math.max(0, index) + n - 1;
                setHighlight(matches[next % n].id);
              }
            }}
          />
          <div
            role="listbox"
            id={`${id}-list`}
            aria-label={listLabel}
            onMouseDown={(event) => event.preventDefault()}
          >
            {matches.map((item) => (
              <div
                key={item.id}
                role="option"
                id={item === active ? `${id}-active` : undefined}
                data-value={item.id}
                data-active={item === active || undefined}
                aria-selected={item.id === value}
                onClick={() => finish(item.id)}
              >
                {item.label}
                {item.fast && <small>Recommended</small>}
                {item.manual && <small>Not listed</small>}
              </div>
            ))}
          </div>
          {!matches.length && <div role="status">No matches</div>}
        </div>
      )}
    </div>
  );
}
