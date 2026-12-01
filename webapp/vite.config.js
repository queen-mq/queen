import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import { fileURLToPath, URL } from 'node:url'

// Development points at the PROXY, not the broker: sign-in, tenancy, role
// checks and 429s live there, and they are what the console has to behave
// correctly against. QUEEN_DEV_UPSTREAM=http://localhost:6632 goes straight to
// a broker, where the console runs without a sign-in (see README.md).
const UPSTREAM = process.env.QUEEN_DEV_UPSTREAM || 'http://localhost:6711'
// The proxy refuses a change whose Origin is not its Host. On this machine the
// browser's own Host goes through, so the two agree; a server elsewhere is
// found by its name, so it gets that, and only reads work there.
const here = /^https?:\/\/(localhost|127\.0\.0\.1|\[::1\])(:|\/|$)/.test(UPSTREAM)
const upstream = { target: UPSTREAM, changeOrigin: !here }

export default defineConfig({
  plugins: [vue()],
  // Served at the root today; a variable, so the same bundle can be mounted
  // under a prefix.
  base: process.env.QUEEN_APP_BASE || '/',
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  build: {
    // Its own dist, unless QUEEN_APP_OUT says another: the Dockerfile gives
    // ../server/webapp/dist, the folder both binaries embed. The swap makes
    // that the default (README.md, "The swap").
    outDir: process.env.QUEEN_APP_OUT || 'dist',
    emptyOutDir: true,
  },
  server: {
    port: 4020,
    proxy: {
      '/api': upstream,
      // The session: login, logout, /auth/me.
      '/auth': upstream,
      '/health': upstream,
      '/metrics': upstream,
      // The Streams page reads GET /streams/v1/queries.
      '/streams/': upstream,
    },
  },
})
