import { resolve } from 'node:path';
import { renameSync, existsSync } from 'node:fs';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';

function renameSupportEntryPlugin(outDir: string): Plugin {
  return {
    name: 'rename-support-html-to-index',
    closeBundle() {
      const src = resolve(__dirname, outDir, 'support.html');
      const dst = resolve(__dirname, outDir, 'index.html');
      if (existsSync(src)) {
        renameSync(src, dst);
      }
    },
  };
}

export default defineConfig({
  plugins: [react(), renameSupportEntryPlugin('dist-support')],
  server: {
    port: 5174,
    proxy: {
      '/api': {
        target: 'http://localhost:8082',
        changeOrigin: true,
      },
    },
  },
  preview: {
    host: '127.0.0.1',
    port: 4174,
  },
  build: {
    outDir: 'dist-support',
    emptyOutDir: true,
    target: 'es2022',
    sourcemap: false,
    rollupOptions: {
      input: resolve(__dirname, 'support.html'),
      output: {
        manualChunks: {
          react: ['react', 'react-dom'],
        },
      },
    },
  },
});
