import SharedTheme from '@mfd/vitepress-theme/theme'

function loadManifoldAnalytics() {
  if (typeof document === 'undefined' || typeof location === 'undefined') return
  const host = location.hostname
  if (host !== 'manifold.soundingworks.uk' && !host.endsWith('.manifold.soundingworks.uk')) return
  if (document.querySelector('script[src*="analytics-optout.js"]')) return
  const script = document.createElement('script')
  script.src = 'https://manifold.soundingworks.uk/analytics-optout.js'
  document.head.appendChild(script)
}

export default {
  ...SharedTheme,
  enhanceApp(ctx) {
    if (SharedTheme.enhanceApp) {
      SharedTheme.enhanceApp(ctx)
    }
    loadManifoldAnalytics()
  },
}
