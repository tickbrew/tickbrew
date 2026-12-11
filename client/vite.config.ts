import { defineConfig } from 'vitest/config';

// `npm run dev` proxies the Gateway API to a Gateway or the mock on 127.0.0.1:7600.
export default defineConfig({
  build: { outDir: 'dist', emptyOutDir: true },
  server: { proxy: { '/v1': { target: 'http://127.0.0.1:7600', ws: true } } },
  test: { include: ['tests/**/*.test.ts'] },
});
