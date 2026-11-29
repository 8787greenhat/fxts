import { defineConfig, loadEnv } from 'vite'

export default defineConfig(({ mode }) => {
  const { FXTS_DEV_GATEWAY_TARGET } = loadEnv(mode, '.', 'FXTS_')
  if (!FXTS_DEV_GATEWAY_TARGET) return {}

  const target = new URL(FXTS_DEV_GATEWAY_TARGET)
  if (!['http:', 'https:'].includes(target.protocol) || target.username || target.password) {
    throw new Error('FXTS_DEV_GATEWAY_TARGET must be an HTTP(S) URL without credentials.')
  }

  return {
    server: {
      proxy: {
        '^/api(?:/|$)': {
          target: target.href,
          changeOrigin: true,
          rewrite: path => path.replace(/^\/api(?=\/|$)/, '') || '/',
        },
      },
    },
  }
})
