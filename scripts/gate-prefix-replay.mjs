// Measurement gate "Cassette prefix replay", TypeScript half: replays the 49-step prefix of a recorded
// 50-step coding session through `ForkSession` from `@lumen-trace/core` (built `dist/`).
//
//   node scripts/gate-prefix-replay.mjs <bundle.json> [rounds]
//
// The bundle is written by `cargo run --release -p lumen-trace-gates -- --bundle <bundle.json>`
// (`mise run gates` does both). Each round replays requests re-parsed from JSON, as a client rebuilding
// its prompts would send them, so no comparison can short-circuit on shared objects or strings.
import { readFileSync } from 'node:fs';
import { performance } from 'node:perf_hooks';
import { ForkSession, parseTraceBundle } from '../packages/core/dist/index.js';

const [bundlePath, roundsArg = '200'] = process.argv.slice(2);
if (!bundlePath) {
  console.error('usage: node scripts/gate-prefix-replay.mjs <bundle.json> [rounds]');
  process.exit(2);
}
const rounds = Number(roundsArg);
const LIMIT_MS = 5;
const FORK_AT = 49;

const run = parseTraceBundle(JSON.parse(readFileSync(bundlePath, 'utf8'))).runs[0];
if (!run || run.steps.length !== 50) {
  console.error(`expected a 50-step run in ${bundlePath}`);
  process.exit(2);
}
const requestBytes = run.steps
  .slice(0, FORK_AT)
  .reduce((sum, step) => sum + JSON.stringify(step.request).length, 0);

async function replayOnce() {
  const requests = run.steps.slice(0, FORK_AT).map((step) => ({
    kind: step.kind,
    name: step.name,
    modelOrServer: step.modelOrServer,
    request: JSON.parse(JSON.stringify(step.request)),
  }));
  const fork = new ForkSession({
    parentRun: run,
    newRunId: 'gate-fork',
    forkStepIndex: FORK_AT,
    nowMs: 0,
    liveExecutor: () => Promise.reject(new Error('the prefix must replay without live calls')),
  });
  const start = performance.now();
  for (const request of requests) {
    // oxlint-disable-next-line no-await-in-loop -- a fork executes its steps strictly in order
    const step = await fork.executeStep(request);
    if (!step.replayedFromCassette) throw new Error(`step ${step.stepIndex} was not replayed`);
  }
  return performance.now() - start;
}

await replayOnce();
const samples = [];
for (let i = 0; i < rounds; i += 1) {
  // oxlint-disable-next-line no-await-in-loop -- rounds are timed one at a time
  samples.push(await replayOnce());
}
samples.sort((a, b) => a - b);
const rank = (p) =>
  samples[Math.min(samples.length, Math.max(1, Math.ceil(p * samples.length))) - 1];
const [p50, p99, max] = [rank(0.5), rank(0.99), samples.at(-1)];
const pass = p99 <= LIMIT_MS;
console.log(
  `${pass ? 'PASS' : 'FAIL'} Cassette prefix replay (TypeScript ForkSession)\n` +
    `    workload: 49 requests (${(requestBytes / 1e6).toFixed(2)} MB JSON) replayed and checked for divergence, ${rounds} rounds\n` +
    `    p99 ms per prefix: ${p99.toFixed(4)} (limit ${LIMIT_MS}) — p50 ${p50.toFixed(3)} ms, max ${max.toFixed(3)} ms`,
);
process.exit(pass ? 0 : 1);
