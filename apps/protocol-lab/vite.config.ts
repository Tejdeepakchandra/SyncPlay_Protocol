import { defineConfig } from 'vite';

const BOOTSTRAP_TARGET = process.env['SYNCPLAY_BOOTSTRAP_URL'] ?? 'http://127.0.0.1:3001';
const PROXIED_ORIGIN = 'http://localhost:5173';

export default defineConfig({
  root: '.',
  server: {
    host: true,
    port: 5173,
    strictPort: true,
    proxy: {
      '/api': {
        target: BOOTSTRAP_TARGET,
        changeOrigin: true,
        headers: {
          origin: PROXIED_ORIGIN,
        },
      },
      '/socket.io': {
        target: BOOTSTRAP_TARGET,
        ws: true,
        changeOrigin: true,
        headers: {
          origin: PROXIED_ORIGIN,
        },
        configure(proxy) {
          proxy.on('proxyReqWs', (proxyReq) => {
            proxyReq.setHeader('origin', PROXIED_ORIGIN);
          });
        },
      },
    },
  },
});
