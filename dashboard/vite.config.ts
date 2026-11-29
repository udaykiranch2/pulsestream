import { defineConfig } from 'vite';

export default defineConfig({
  server: {
    proxy: {
      '/metrics': 'http://localhost:8092',
      '/alerts': 'http://localhost:8092',
      '/window-diagnostics': 'http://localhost:8092',
      '/actuator': 'http://localhost:8092',
    },
  },
});
