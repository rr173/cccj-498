import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    include: ['test/**/*Test.ts'],
    testTimeout: 60_000,
    hookTimeout: 60_000,
    // PGlite instances hold WASM state; keep deterministic ordering and avoid cross-file races.
    fileParallelism: false
  }
})
