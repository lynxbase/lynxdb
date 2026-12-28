import type {PrismTheme} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';

const blogUrl = 'https://lynxdb.org/blog/';
const docsUrl = 'https://docs.lynxdb.org';

const codeTheme: PrismTheme = {
  plain: {
    color: 'var(--lynx-code-text)',
    backgroundColor: 'var(--lynx-code-bg)',
  },
  styles: [
    {types: ['comment', 'prolog', 'doctype', 'cdata'], style: {color: 'var(--lynx-code-comment)', fontStyle: 'italic'}},
    {types: ['keyword', 'tag', 'atrule', 'inserted', 'shebang'], style: {color: 'var(--lynx-code-keyword)'}},
    {types: ['function', 'property', 'attr-name', 'class-name', 'builtin', 'assign-left'], style: {color: 'var(--lynx-code-function)'}},
    {types: ['string', 'char', 'attr-value', 'regex', 'url'], style: {color: 'var(--lynx-code-string)'}},
    {types: ['number', 'boolean', 'constant', 'symbol', 'variable', 'environment'], style: {color: 'var(--lynx-code-number)'}},
    {types: ['operator', 'pipe'], style: {color: 'var(--lynx-code-operator)'}},
    {types: ['punctuation', 'parameter'], style: {color: 'var(--lynx-code-punctuation)'}},
    {types: ['deleted', 'important'], style: {color: 'var(--lynx-code-error)'}},
  ],
};

const config: Config = {
  title: 'LynxDB',
  tagline: 'S3-native search and analytics in one binary',
  favicon: 'img/lynxdb-favicon-dark.svg',
  url: docsUrl,
  baseUrl: '/',
  trailingSlash: true,
  organizationName: 'lynxbase',
  projectName: 'lynxdb',
  onBrokenLinks: 'throw',

  headTags: [
    {
      tagName: 'link',
      attributes: {rel: 'apple-touch-icon', href: '/img/apple-touch-icon.png'},
    },
    {
      tagName: 'link',
      attributes: {rel: 'describedby', href: `${docsUrl}/llms.txt`},
    },
    {
      tagName: 'link',
      attributes: {rel: 'service-desc', type: 'application/json', href: `${docsUrl}/openapi.json`},
    },
    {
      tagName: 'link',
      attributes: {
        rel: 'preload',
        href: '/fonts/geist-latin-wght-normal.woff2',
        as: 'font',
        type: 'font/woff2',
        crossorigin: 'anonymous',
      },
    },
  ],

  future: {
    v4: true,
  },

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  markdown: {
    mermaid: true,
  },

  themes: ['@docusaurus/theme-mermaid'],

  presets: [
    [
      'classic',
      {
        docs: {
          sidebarPath: './sidebars.ts',
          editUrl: 'https://github.com/lynxbase/lynxdb/edit/main/docs/site/',
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
        sitemap: {
          lastmod: 'date',
          changefreq: null,
          priority: null,
          ignorePatterns: [
            '/404',
            '/search/',
            '/docs/tags/**',
          ],
        },
      } satisfies Preset.Options,
    ],
  ],

  plugins: [
    './plugins/crawler-content.mjs',
    [
      '@easyops-cn/docusaurus-search-local',
      {
        hashed: true,
        indexBlog: false,
        language: ['en'],
        highlightSearchTermsOnTargetPage: true,
        explicitSearchResultPath: true,
      },
    ],
  ],

  themeConfig: {
    image: 'img/lynxdb-share.jpg',
    metadata: [
      {property: 'og:site_name', content: 'LynxDB'},
      {name: 'theme-color', content: '#07080f'},
    ],
    colorMode: {
      defaultMode: 'dark',
      disableSwitch: true,
    },
    navbar: {
      title: 'LynxDB',
      logo: {
        alt: '',
        src: 'img/lynxdb-mark-paper.svg',
        width: 22,
        height: 30,
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'docs',
          label: 'Docs',
          position: 'left',
        },
        {
          to: '/docs/api/overview',
          label: 'API',
          position: 'left',
        },
        {href: blogUrl, label: 'Blog', position: 'left'},
        {
          href: 'https://lynxdb.org/',
          label: 'Website',
          position: 'right',
        },
        {
          href: 'https://github.com/lynxbase/lynxdb',
          label: 'GitHub',
          position: 'right',
        },
        {
          href: 'https://discord.gg/RgggCFdgWK',
          label: 'Discord',
          position: 'right',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: 'Docs',
          items: [
            {
              label: 'Installation',
              to: '/docs/getting-started/install',
            },
            {
              label: 'Quick start',
              to: '/docs/getting-started/quickstart',
            },
            {
              label: 'SQL guide',
              to: '/docs/sql/overview',
            },
            {
              label: 'PPL guide',
              to: '/docs/ppl/overview',
            },
            {
              label: 'REST API',
              to: '/docs/api/overview',
            },
            {
              label: 'CLI reference',
              to: '/docs/cli/overview',
            },
          ],
        },
        {
          title: 'Community',
          items: [
            {
              label: 'Discord',
              href: 'https://discord.gg/RgggCFdgWK',
            },
            {
              label: 'GitHub',
              href: 'https://github.com/lynxbase/lynxdb',
            },
            {
              label: 'X (@o3vgeny)',
              href: 'https://x.com/o3vgeny',
            },
          ],
        },
        {
          title: 'More',
          items: [
            {
              label: 'LynxDB website',
              href: 'https://lynxdb.org/',
            },
            {
              label: 'Blog',
              href: blogUrl,
            },
            {
              label: 'Releases',
              href: 'https://github.com/lynxbase/lynxdb/releases',
            },
            {
              label: 'Benchmarks',
              href: 'https://benchmark.lynxdb.org/systems',
            },
          ],
        },
      ],
      copyright: `Copyright ${new Date().getFullYear()} LynxDB Authors. Apache 2.0 License.`,
    },
    docs: {
      sidebar: {
        hideable: true,
        autoCollapseCategories: true,
      },
    },
    prism: {
      theme: codeTheme,
      darkTheme: codeTheme,
      additionalLanguages: [
        'bash',
        'yaml',
        'json',
        'go',
        'sql',
        'ini',
        'diff',
        'ebnf',
        'powershell',
        'toml',
        'ruby',
        'docker',
        'csv',
      ],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
