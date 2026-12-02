import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import {
  canonicalizeJson,
  canonicallyEqual,
  computeClientCassetteKey,
  type JsonValue,
} from '../src/index.js';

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

/** The previous BigInt implementation, kept as the reference the 32-bit version must reproduce exactly. */
function referenceClientKey(input: string): string {
  let hash = 0xcbf29ce484222325n;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= BigInt(input.charCodeAt(i));
    hash = (hash * 0x100000001b3n) & 0xffffffffffffffffn;
  }
  return hash.toString(16).padStart(16, '0');
}

describe('computeClientCassetteKey', () => {
  it.each(cases)('matches the BigInt FNV-1a reference: $name', ({ input }) => {
    const value = JSON.parse(input) as JsonValue;
    expect(computeClientCassetteKey('mcp_tool_call', 'mcp://srv', value)).toBe(
      referenceClientKey(`mcp_tool_call:mcp://srv:${canonicalizeJson(value)}`),
    );
  });

  it('matches the reference across every UTF-16 code unit', () => {
    const units = Array.from({ length: 0x10000 }, (_, i) => String.fromCharCode(i)).join('');
    for (let start = 0; start < units.length; start += 4096) {
      const text = units.slice(start, start + 4096);
      expect(computeClientCassetteKey('llm_completion', 'm', text)).toBe(
        referenceClientKey(`llm_completion:m:${canonicalizeJson(text)}`),
      );
    }
  });
});

describe('canonicallyEqual', () => {
  const values: readonly JsonValue[] = [
    null,
    true,
    false,
    0,
    -0,
    1,
    1.5,
    '',
    '0',
    'a',
    [],
    [1, 2],
    [2, 1],
    [[]],
    {},
    { a: 1 },
    { a: 1, b: 2 },
    { b: 2, a: 1 },
    { a: 1, b: null },
    { a: [1, { x: 'y', z: [] }] },
    { a: [1, { z: [], x: 'y' }] },
    { a: [1, { z: [null], x: 'y' }] },
    { '￿': 1, 𐀀: 2 },
    { 𐀀: 2, '￿': 1 },
  ];

  it('agrees with comparing canonical strings for every pair', () => {
    for (const a of values) {
      for (const b of values) {
        expect(canonicallyEqual(a, b), `${JSON.stringify(a)} vs ${JSON.stringify(b)}`).toBe(
          canonicalizeJson(a) === canonicalizeJson(b),
        );
      }
    }
  });

  it('agrees on every golden case and a key-reordered deep copy of it', () => {
    for (const { input } of cases) {
      const value = JSON.parse(input) as JsonValue;
      const reordered = JSON.parse(canonicalizeJson(value)) as JsonValue;
      expect(canonicallyEqual(value, reordered)).toBe(true);
    }
  });
});
