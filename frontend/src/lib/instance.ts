import { useSyncExternalStore } from "react";
import { BASE_URL } from "./api";

/*
 * Instance settings (Step 2 of the "OpenCheck Out" ticket). A provider that
 * runs its own copy names it with OPENCHECK_INSTANCE_NAME; the backend serves
 * the name, the "powered by" line, the feature switches and the source count
 * at GET /instance (opencheck/instance.py). Until that answers — and on the
 * reference instance always — the page reads exactly as opencheck.world does.
 */

export type InstanceSettings = {
  name: string;
  reference: boolean;
  powered_by: string | null;
  project_url: string;
  features: { blog: boolean; analytics: boolean };
  source_count: number | null;
};

export const REFERENCE_NAME = "OpenCheck";

/** The homepage counts used before /instance answers. Keep it equal to the
 *  number of registered sources on opencheck.world. */
export const FALLBACK_SOURCE_COUNT = 83;

export const DEFAULT_INSTANCE: InstanceSettings = {
  name: REFERENCE_NAME,
  reference: true,
  powered_by: null,
  project_url: "https://github.com/StephenAbbott/opencheck",
  features: { blog: true, analytics: true },
  source_count: null,
};

let current: InstanceSettings = DEFAULT_INSTANCE;
const listeners = new Set<() => void>();

export function getInstance(): InstanceSettings {
  return current;
}

export function setInstance(next: InstanceSettings): void {
  current = next;
  listeners.forEach((fn) => fn());
}

function subscribe(fn: () => void): () => void {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

export function useInstance(): InstanceSettings {
  return useSyncExternalStore(subscribe, getInstance, getInstance);
}

/** Reads a /instance answer, keeping the defaults for anything missing or
 *  malformed: a bad answer must never blank the name. */
export function parseInstance(body: unknown): InstanceSettings {
  if (!body || typeof body !== "object") return DEFAULT_INSTANCE;
  const b = body as Record<string, unknown>;
  const name = typeof b.name === "string" && b.name.trim() ? b.name.trim() : REFERENCE_NAME;
  const reference = typeof b.reference === "boolean" ? b.reference : name === REFERENCE_NAME;
  const f = (b.features && typeof b.features === "object" ? b.features : {}) as Record<string, unknown>;
  return {
    name,
    reference,
    powered_by: !reference && typeof b.powered_by === "string" ? b.powered_by : null,
    project_url: typeof b.project_url === "string" ? b.project_url : DEFAULT_INSTANCE.project_url,
    features: {
      blog: typeof f.blog === "boolean" ? f.blog : reference,
      analytics: typeof f.analytics === "boolean" ? f.analytics : reference,
    },
    source_count:
      typeof b.source_count === "number" && Number.isInteger(b.source_count) && b.source_count > 0
        ? b.source_count
        : null,
  };
}

/** Fetched once at boot. A failure keeps the defaults. */
export async function loadInstance(): Promise<void> {
  try {
    const r = await fetch(`${BASE_URL}/instance`, { headers: { Accept: "application/json" } });
    if (!r.ok) return;
    setInstance(parseInstance(await r.json()));
  } catch {
    /* keep the defaults */
  }
}

/** A title with the brand word swapped for the instance's name. Prose about
 *  the software keeps "OpenCheck"; titles are the brand places. */
export function brandTitle(title: string, instance: InstanceSettings = current): string {
  if (instance.reference) return title;
  return title.replace(/\bOpenCheck\b/g, instance.name);
}

export function sourceCount(instance: InstanceSettings = current): number {
  return instance.source_count ?? FALLBACK_SOURCE_COUNT;
}
