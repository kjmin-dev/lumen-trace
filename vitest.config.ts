import { configDefaults, defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // `e2e/` drives the release binary and real SDKs; `mise run check:e2e` runs it with its own config.
    exclude: [...configDefaults.exclude, 'e2e/**'],
  },
});
