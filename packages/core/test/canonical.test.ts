import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { canonicalizeJson, type JsonValue } from '../src/index.js';

interface CanonicalCase {
  readonly name: string;
  readonly input: string;
  readonly canonical: string;
  readonly cassetteKey: string;
}

// Shared with `crates/lumen-trace-format` (`canonical_json_matches_the_shared_cross_runtime_golden_file`).
const cases = JSON.parse(
  readFileSync(new URL('../../../fixtures/canonical-json.json', import.meta.url), 'utf8'),
) as readonly CanonicalCase[];

describe('canonicalizeJson cross-runtime parity', () => {
  it('loads the shared golden file', () => {
    expect(cases.length).toBeGreaterThanOrEqual(10);
  });

  it.each(cases)('$name', ({ input, canonical, cassetteKey }) => {
    const value = JSON.parse(input) as JsonValue;
    expect(canonicalizeJson(value)).toBe(canonical);
    // The `.trace` archive key is SHA-256 over `kind:target:canonical`; Rust asserts the same digest.
    const archiveKey = createHash('sha256')
      .update(`llm_completion:claude-sonnet-4-6:${canonicalizeJson(value)}`, 'utf8')
      .digest('hex');
    expect(archiveKey).toBe(cassetteKey);
  });
});
