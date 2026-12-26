import {useCallback, useEffect, useRef, useState, type ReactNode} from 'react';
import {useDoc} from '@docusaurus/plugin-content-docs/client';

function serializeInline(node: Node): string {
  if (node.nodeType === Node.TEXT_NODE) {
    return node.textContent ?? '';
  }
  if (node.nodeType !== Node.ELEMENT_NODE) {
    return '';
  }
  const el = node as HTMLElement;
  const tag = el.tagName.toLowerCase();
  if (el.classList.contains('hash-link')) {
    return '';
  }
  if (tag === 'code') {
    return `\`${el.textContent ?? ''}\``;
  }
  if (tag === 'strong' || tag === 'b') {
    return `**${Array.from(el.childNodes).map(serializeInline).join('')}**`;
  }
  if (tag === 'em' || tag === 'i') {
    return `*${Array.from(el.childNodes).map(serializeInline).join('')}*`;
  }
  if (tag === 'a') {
    const label = Array.from(el.childNodes).map(serializeInline).join('').trim();
    const href = el.getAttribute('href');
    return href ? `[${label}](${href})` : label;
  }
  if (tag === 'br') {
    return '\n';
  }
  return Array.from(el.childNodes).map(serializeInline).join('');
}

function serializeBlocks(container: Element): string {
  const parts: string[] = [];
  for (const child of Array.from(container.children)) {
    const tag = child.tagName.toLowerCase();
    if (tag === 'header') {
      const inner = serializeBlocks(child);
      if (inner) parts.push(inner);
      continue;
    }
    if (/^h[1-6]$/.test(tag)) {
      const level = Number(tag[1]);
      const text = Array.from(child.childNodes).map(serializeInline).join('').trim();
      if (text) parts.push(`${'#'.repeat(level)} ${text}`);
      continue;
    }
    if (tag === 'p') {
      const text = Array.from(child.childNodes).map(serializeInline).join('').trim();
      if (text) parts.push(text);
      continue;
    }
    if (tag === 'ul' || tag === 'ol') {
      const lines = Array.from(child.children)
        .filter((li) => li.tagName.toLowerCase() === 'li')
        .map((li, idx) => {
          const prefix = tag === 'ol' ? `${idx + 1}. ` : '- ';
          return prefix + Array.from(li.childNodes).map(serializeInline).join('').trim();
        });
      if (lines.length) parts.push(lines.join('\n'));
      continue;
    }
    if (tag === 'blockquote') {
      const text = (child.textContent ?? '')
        .trim()
        .split('\n')
        .map((line) => `> ${line}`)
        .join('\n');
      if (text) parts.push(text);
      continue;
    }
    if (tag === 'pre' || child.classList.contains('theme-code-block')) {
      const code = child.querySelector('code');
      const langClass = Array.from(child.classList).find((c) => c.startsWith('language-'));
      const lang = langClass ? langClass.slice('language-'.length) : '';
      const raw = (code?.textContent ?? child.textContent ?? '').replace(/\n$/, '');
      parts.push(`\`\`\`${lang}\n${raw}\n\`\`\``);
      continue;
    }
    if (tag === 'table') {
      const rows = Array.from(child.querySelectorAll('tr')).map((tr) =>
        Array.from(tr.children).map((cell) =>
          Array.from(cell.childNodes).map(serializeInline).join('').trim().replace(/\|/g, '\\|'),
        ),
      );
      if (rows.length > 0) {
        const header = `| ${rows[0].join(' | ')} |`;
        const sep = `| ${rows[0].map(() => '---').join(' | ')} |`;
        const body = rows.slice(1).map((r) => `| ${r.join(' | ')} |`);
        parts.push([header, sep, ...body].join('\n'));
      }
      continue;
    }
    const nested = serializeBlocks(child);
    if (nested) parts.push(nested);
  }
  return parts.join('\n\n');
}

export default function CopyMarkdownButton(): ReactNode {
  const {metadata} = useDoc();
  const [status, setStatus] = useState<'idle' | 'copied' | 'error'>('idle');
  const timerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
      }
    };
  }, []);

  const handleCopy = useCallback(async () => {
    let text = '';
    const mdPath = `${metadata.permalink.replace(/\/$/, '')}.md`;

    try {
      const res = await fetch(mdPath, {headers: {Accept: 'text/markdown, text/plain'}});
      const contentType = res.headers.get('content-type') ?? '';
      if (res.ok && !contentType.includes('text/html')) {
        text = await res.text();
      }
    } catch {
      // Fall back to DOM serialization during local dev server mode.
    }

    if (!text) {
      const article = document.querySelector('.theme-doc-markdown');
      if (article) {
        text = serializeBlocks(article) || (article.textContent ?? '').trim();
      }
    }

    if (!text) {
      setStatus('error');
      return;
    }

    try {
      await navigator.clipboard.writeText(text);
      setStatus('copied');
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
      }
      timerRef.current = window.setTimeout(() => setStatus('idle'), 2000);
    } catch {
      setStatus('error');
    }
  }, [metadata.permalink]);

  const label =
    status === 'copied' ? 'Copied' : status === 'error' ? 'Copy failed' : 'Copy Markdown';

  return (
    <button
      type="button"
      className={`lynx-copy-md${status === 'copied' ? ' lynx-copy-md--copied' : ''}`}
      onClick={handleCopy}
      aria-label="Copy page as Markdown"
      title="Copy page as Markdown">
      {status === 'copied' ? (
        <svg aria-hidden="true" viewBox="0 0 16 16" width="14" height="14" fill="none">
          <path
            d="M3.25 8.5 6.5 11.75 13 4.75"
            stroke="currentColor"
            strokeWidth="1.6"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </svg>
      ) : (
        <svg aria-hidden="true" viewBox="0 0 16 16" width="14" height="14" fill="none">
          <rect
            x="5.25"
            y="5.25"
            width="8.25"
            height="8.25"
            rx="1.5"
            stroke="currentColor"
            strokeWidth="1.35"
          />
          <path
            d="M10.75 5.25V3.75a1.25 1.25 0 0 0-1.25-1.25H3.75A1.25 1.25 0 0 0 2.5 3.75V9.5a1.25 1.25 0 0 0 1.25 1.25h1.5"
            stroke="currentColor"
            strokeWidth="1.35"
            strokeLinecap="round"
          />
        </svg>
      )}
      <span aria-live="polite">{label}</span>
    </button>
  );
}
