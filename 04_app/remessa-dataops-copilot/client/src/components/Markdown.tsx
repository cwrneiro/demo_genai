import { useMemo } from 'react';
import { marked } from 'marked';

// GFM (tables, strikethrough) + soft line breaks, matching the chat tone.
marked.setOptions({ gfm: true, breaks: true });

/**
 * Sanitize marked's HTML in the browser: drop dangerous elements, strip event
 * handlers and `javascript:` URLs, and force external links to open safely.
 * Agent output is semi-trusted (our own model over our own data + tool results),
 * so this is a lightweight guard rather than a full sanitizer.
 */
function sanitize(html: string): string {
  const doc = new DOMParser().parseFromString(html, 'text/html');
  doc.querySelectorAll('script, style, iframe, object, embed').forEach((el) => el.remove());
  doc.querySelectorAll('*').forEach((el) => {
    for (const attr of Array.from(el.attributes)) {
      const name = attr.name.toLowerCase();
      const value = attr.value.trim().toLowerCase();
      if (name.startsWith('on')) el.removeAttribute(attr.name);
      else if ((name === 'href' || name === 'src') && value.startsWith('javascript:')) {
        el.removeAttribute(attr.name);
      }
    }
    if (el.tagName === 'A') {
      el.setAttribute('target', '_blank');
      el.setAttribute('rel', 'noreferrer');
    }
  });
  return doc.body.innerHTML;
}

/**
 * Render assistant answer text as GitHub-flavored markdown (lists, tables,
 * `**bold**`, code blocks). Styled by `.markdown-prose` in index.css. Used only
 * for assistant turns — user messages stay plain text.
 */
export function Markdown({ children }: { children: string }) {
  const html = useMemo(() => sanitize(marked.parse(children, { async: false })), [children]);
  return <div className="markdown-prose" dangerouslySetInnerHTML={{ __html: html }} />;
}
