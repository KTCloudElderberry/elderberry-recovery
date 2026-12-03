import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const proxy = {
  '/api': {
    target: 'http://127.0.0.1:18000',
    changeOrigin: true,
  },
  '/health': {
    target: 'http://127.0.0.1:18000',
    changeOrigin: true,
  },
}

export default defineConfig({
  plugins: [
    react(),
    {
      name: 'isolated-read-only-guard',
      configureServer(server) {
        server.middlewares.use((req, res, next) => {
          const method = (req.method ?? '').toUpperCase()

          if (method !== 'GET' && method !== 'HEAD') {
            res.statusCode = 405
            res.setHeader('Allow', 'GET, HEAD')
            res.setHeader(
              'Content-Type',
              'application/json; charset=utf-8',
            )
            res.end(JSON.stringify({
              detail: 'Isolated test environment is read-only',
            }))
            return
          }

          next()
        })
      },
    },
  ],
  server: {
    host: '127.0.0.1',
    port: 5174,
    strictPort: true,
    cors: false,
    proxy,
  },
  preview: {
    host: '127.0.0.1',
    port: 5174,
    strictPort: true,
    proxy,
  },
})
