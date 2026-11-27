export const $ = (id) => document.getElementById(id);

export const clone = (value) => JSON.parse(JSON.stringify(value));

export const round = (value) => Math.round(value * 10) / 10;

export function uid() {
  const raw = crypto.randomUUID
    ? crypto.randomUUID()
    : Date.now().toString(36) + Math.random().toString(36).slice(2);
  return raw.replace(/-/g, '').slice(0, 20);
}
