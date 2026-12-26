/** Drives the rendered console the way a person does: by labels, roles and text. */
import { vi } from 'vitest';

export function text(): string {
  return document.body.textContent ?? '';
}

export function button(name: string): HTMLButtonElement {
  const found = [...document.querySelectorAll('button')].find((b) => b.textContent === name);
  if (!found) throw new Error(`no button "${name}" in: ${text()}`);
  return found;
}

/** The control a `<label>` or `aria-label` names. */
export function control(name: string): HTMLTextAreaElement | HTMLSelectElement {
  const labelled = [...document.querySelectorAll('label')].find((label) =>
    label.textContent?.trim().startsWith(name),
  );
  const found =
    labelled?.querySelector<HTMLTextAreaElement | HTMLSelectElement>('textarea, select') ??
    document.querySelector<HTMLTextAreaElement | HTMLSelectElement>(`[aria-label="${name}"]`);
  if (!found) throw new Error(`no control "${name}" in: ${text()}`);
  return found;
}

/** Sets a control's value past React's own tracking of it, then reports the change as the browser does. */
export function fill(name: string, value: string): void {
  const element = control(name);
  const prototype =
    element instanceof HTMLSelectElement
      ? HTMLSelectElement.prototype
      : HTMLTextAreaElement.prototype;
  Object.getOwnPropertyDescriptor(prototype, 'value')?.set?.call(element, value);
  element.dispatchEvent(
    new Event(element instanceof HTMLSelectElement ? 'change' : 'input', { bubbles: true }),
  );
}

export function alertText(): string | null {
  return document.querySelector('[role="alert"]')?.textContent ?? null;
}

/** Waits until `read` returns without throwing. */
export function eventually<T>(read: () => T): Promise<T> {
  return vi.waitFor(read, { timeout: 10_000, interval: 10 });
}

export async function click(name: string): Promise<void> {
  const target = await eventually(() => {
    const found = button(name);
    if (found.disabled) throw new Error(`"${name}" is disabled: ${alertText() ?? 'no alert'}`);
    return found;
  });
  target.click();
}
