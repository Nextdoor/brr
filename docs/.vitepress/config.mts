import { defineConfig } from 'vitepress'
import { withMermaid } from 'vitepress-plugin-mermaid'

const base = process.env.DOCS_BASE ?? '/'

export default withMermaid(defineConfig({
  base,
  title: 'BRR',
  description: 'BRR documentation',
  cleanUrls: true,
  srcExclude: ['specs/**'],
  themeConfig: {
    logo: '/logo.svg',
    nav: [
      { text: 'Why brr?', link: '/overview' },
      { text: 'Getting Started', link: '/getting-started/quickstart' },
      { text: 'Concepts', link: '/concepts/architecture' },
      { text: 'Operations', link: '/operations/deployment' },
      { text: 'Integration', link: '/integration/valkey-api' },
      { text: 'Development', link: '/development/crate-structure' }
    ],
    sidebar: {
      '/getting-started/': [
        {
          text: 'Getting Started',
          items: [
            { text: 'Quickstart', link: '/getting-started/quickstart' },
            { text: 'Configuration', link: '/getting-started/configuration' },
            { text: 'Kubernetes', link: '/getting-started/kubernetes' }
          ]
        }
      ],
      '/concepts/': [
        {
          text: 'Concepts',
          items: [
            { text: 'Architecture', link: '/concepts/architecture' },
            { text: 'Data Model', link: '/concepts/data-model' },
            { text: 'Clustering', link: '/concepts/clustering' },
            { text: 'Storage', link: '/concepts/storage' },
            { text: 'Consistency', link: '/concepts/consistency' },
            { text: 'Slot Groups', link: '/concepts/slot-groups' }
          ]
        }
      ],
      '/operations/': [
        {
          text: 'Operations',
          items: [
            { text: 'Deployment', link: '/operations/deployment' },
            { text: 'Memory', link: '/operations/memory' },
            { text: 'Metrics', link: '/operations/metrics' },
            { text: 'Updates', link: '/operations/updates' },
            { text: 'Troubleshooting', link: '/operations/troubleshooting' }
          ]
        }
      ],
      '/integration/': [
        {
          text: 'Integration',
          items: [
            { text: 'Valkey API', link: '/integration/valkey-api' },
            { text: 'Client Guide', link: '/integration/client-guide' },
            { text: 'Producer', link: '/integration/producer' }
          ]
        }
      ],
      '/development/': [
        {
          text: 'Development',
          items: [
            { text: 'Crate Structure', link: '/development/crate-structure' },
            { text: 'Testing', link: '/development/testing' },
            { text: 'Benchmarking', link: '/development/benchmarking' },
            { text: 'CI Configuration', link: '/development/ci' }
          ]
        }
      ]
    },
    socialLinks: [
      { icon: 'github', link: 'https://github.com/nextdoor/brr' }
    ],
    search: {
      provider: 'local'
    },
  },
  mermaid: {
    securityLevel: 'loose',
    theme: 'base',
    themeVariables: {
      // Primary palette — warm orange matching the site brand
      primaryColor: '#fff1eb',
      primaryTextColor: '#1a1a1a',
      primaryBorderColor: '#ff6a3d',
      // Secondary — teal accent for contrast
      secondaryColor: '#e6f7f2',
      secondaryTextColor: '#1a1a1a',
      secondaryBorderColor: '#10b981',
      // Tertiary — soft blue for variety
      tertiaryColor: '#eff6ff',
      tertiaryTextColor: '#1a1a1a',
      tertiaryBorderColor: '#3b82f6',
      // Lines and labels
      lineColor: '#64748b',
      textColor: '#1a1a1a',
      // Fonts
      fontFamily: 'Inter, system-ui, sans-serif',
      fontSize: '14px',
      // Flowchart specifics
      nodeBorder: '#ff6a3d',
      clusterBkg: '#fafafa',
      clusterBorder: '#e2e8f0',
      edgeLabelBackground: '#ffffff',
    },
    flowchart: {
      htmlLabels: true,
      padding: 15,
      nodeSpacing: 30,
      rankSpacing: 50,
    },
  },
}))
