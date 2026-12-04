import { createChart } from '@lumen-ticks/core';
import type { TimeValuePoint } from '@lumen-trace/core';
import { useEffect, useRef } from 'react';

/**
 * The step-latency histogram. `App` loads this module lazily, so the chart library stays out of the
 * entry chunk and the step list renders before it arrives.
 */
export default function LatencyChart({ points }: { readonly points: readonly TimeValuePoint[] }) {
  const hostRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = hostRef.current;
    if (!el) return undefined;
    // The chart sizes itself to its container (`autoSize`), so the container sets the height.
    const chart = createChart(el, {
      worker: false,
      theme: 'dark',
      accessibility: {
        label: 'Step latency',
        description: 'Wall time of each step in milliseconds; replayed steps take 1 ms.',
      },
    });
    const latency = chart.addSeries('histogram');
    latency.setData([...points]);
    chart.timeScale().fitContent();
    return () => {
      chart.destroy();
    };
  }, [points]);

  return <div ref={hostRef} className="h-52 w-full overflow-hidden rounded-lg" />;
}
