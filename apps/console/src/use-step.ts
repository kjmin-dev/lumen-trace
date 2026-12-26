import type { StepSummary, TraceStep } from '@lumen-trace/core';
import { useEffect, useMemo, useState } from 'react';
import type { LoadedBundle } from './bundle-source.js';

export interface LoadingStep {
  /** The step with its payloads, once they are here. */
  readonly step?: TraceStep;
  /** Why they could not be loaded. */
  readonly error?: string;
}

const LOADING: LoadingStep = {};

/** `summary` with its payloads, loaded when they are first needed. */
export function useStep(
  loadStep: LoadedBundle['loadStep'],
  summary: StepSummary | undefined,
): LoadingStep {
  const pending = useMemo(() => {
    const loading = summary && loadStep(summary);
    // React may call this and drop the result, and nobody would handle that promise's failure.
    if (loading instanceof Promise) loading.catch(() => undefined);
    return loading;
  }, [loadStep, summary]);
  const [settled, setSettled] = useState<LoadingStep & { readonly of?: unknown }>(LOADING);

  useEffect(() => {
    if (!(pending instanceof Promise)) return undefined;
    let current = true;
    const settle = (result: LoadingStep) => {
      if (current) setSettled({ ...result, of: pending });
    };
    pending.then(
      (step) => settle({ step }),
      (error: unknown) => settle({ error: error instanceof Error ? error.message : String(error) }),
    );
    return () => {
      current = false;
    };
  }, [pending]);

  return useMemo(() => {
    if (!(pending instanceof Promise)) return pending ? { step: pending } : LOADING;
    return settled.of === pending ? settled : LOADING;
  }, [pending, settled]);
}
