import {existsSync, readFileSync, readdirSync} from 'node:fs'
import {fileURLToPath} from 'node:url'
import {defineConfig, type Plugin} from 'vite'
import react from '@vitejs/plugin-react'

const evaluation = new URL('../../evaluation/', import.meta.url)
const source = (path: string) => fileURLToPath(new URL(path, evaluation))
const available = existsSync(source('replay/session.jsonl'))

function evaluationAssets(): Plugin {
  const names = available ? ['replay/session.jsonl', 'replay/manifest.json', 'metrics.json',
    ...readdirSync(source('figures')).filter(name => /^\d+_[a-z_]+\.(png|svg)$/.test(name))
      .map(name => 'figures/' + name)] : []
  const files = new Map(names.map(name => ['/evaluation/' + name, source(name)]))
  return {
    name: 'recorded-evaluation-assets',
    generateBundle() {
      for (const [url, path] of files) this.emitFile({type: 'asset', fileName: url.slice(1), source: readFileSync(path)})
    },
    configureServer(server) {
      server.middlewares.use((request, response, next) => {
        const url = request.url?.split('?')[0] ?? ''
        const path = files.get(url)
        if (!path) return next()
        response.setHeader('Content-Type', url.endsWith('.svg') ? 'image/svg+xml' :
          url.endsWith('.png') ? 'image/png' : url.endsWith('.jsonl') ? 'application/x-ndjson' : 'application/json')
        response.end(readFileSync(path))
      })
    },
  }
}

export default defineConfig(({mode}) => {
  if (mode === 'replay' && !available) throw Error('Build Replay Mode from a checkout containing evaluation/replay')
  return {
    plugins: [react(), evaluationAssets()],
    define: {__STATIC_REPLAY__: mode === 'replay', __REPLAY_AVAILABLE__: available},
    build: {outDir: mode === 'replay' ? 'dist-replay' : 'dist'},
    server: mode === 'replay' ? undefined : {proxy: {
      '/api': 'http://localhost:8000', '/health': 'http://localhost:8000',
      '/ws': {target: 'ws://localhost:8000', ws: true},
    }},
  }
})
