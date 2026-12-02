import { defineManifoldDocs } from '@mfd/vitepress-theme'
import { engineSections, engineSrcExclude } from './engine-nav.mjs'

const sidebar = [{ text: 'Home', link: '/' }, ...engineSections]

export default defineManifoldDocs({
  name: 'Mfd',
  hostname: 'manifold.soundingworks.uk',
  description:
    'Self-hosted ELT engine. Describe a source and a destination in mfd.yml, then run Mfd discover, Mfd schema, and Mfd sync.',
  srcDir: 'docs',
  outDir: '.vitepress/dist',
  srcExclude: engineSrcExclude,
  vite: {
    ssr: {
      noExternal: ['@mfd/vitepress-theme'],
    },
  },
  nav: [
    { text: 'Discover', link: '/cli/discover' },
    { text: 'Schema', link: '/cli/schema' },
    { text: 'Sync', link: '/cli/sync' },
    { text: 'Guides', link: 'https://manifold.soundingworks.uk/blog/' },
    { text: 'Contact', link: 'https://manifold.soundingworks.uk/contact' },
    { text: 'GitHub', link: 'https://github.com/skipprd/manifold' },
  ],
  sidebar: {
    '/': sidebar,
  },
  extraThemeConfig: {
    socialLinks: [
      { icon: 'github', link: 'https://github.com/skipprd/manifold' },
    ],
    footer: {
      message: 'This site is source-available under PolyForm Shield 1.0.0',
      copyright: `Copyright © ${new Date().getFullYear()} Manifold Ltd`,
    },
  },
})
