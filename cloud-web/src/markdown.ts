export function escapeHtml(raw: string): string {
  return raw
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

export function renderMarkdown(md: string): string {
  if (!md) return "";
  const codeBlocks: string[] = [];
  let text = md.replace(/```([\w-]*)\n([\s\S]*?)```/g, (_m, lang, code) => {
    const idx = codeBlocks.length;
    const cls = lang ? ` data-lang="${escapeHtml(lang)}"` : "";
    codeBlocks.push(`<pre${cls}><code>${escapeHtml(code.trimEnd())}</code></pre>`);
    return `@@CODEBLOCK_${idx}@@`;
  });

  text = escapeHtml(text);

  // Headings
  text = text.replace(/^### (.+)$/gm, "\n\n<h4>$1</h4>\n\n");
  text = text.replace(/^## (.+)$/gm, "\n\n<h3>$1</h3>\n\n");
  text = text.replace(/^# (.+)$/gm, "\n\n<h2>$1</h2>\n\n");

  // Bold & inline code & links
  text = text.replace(/`([^`]+)`/g, "<code>$1</code>");
  text = text.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
  text = text.replace(
    /\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g,
    '<a href="$2" target="_blank" rel="noopener noreferrer" style="color:var(--blue)">$1</a>'
  );

  // Paragraphs & line breaks
  const blocks = text.split(/\n{2,}/).map((block) => {
    const trimmed = block.trim();
    if (!trimmed) return "";
    if (/^<(h[2-4]|pre)/.test(trimmed) || /^@@CODEBLOCK_\d+@@$/.test(trimmed)) {
      return trimmed;
    }
    if (trimmed.split("\n").every((l) => /^[-*] /.test(l.trim()))) {
      const items = trimmed
        .split("\n")
        .map((l) => `<li>${l.trim().slice(2)}</li>`)
        .join("");
      return `<ul style="margin:4px 0 8px 18px;padding:0">${items}</ul>`;
    }
    return `<p>${trimmed.replace(/\n/g, "<br/>")}</p>`;
  });

  let html = blocks.join("");
  codeBlocks.forEach((cb, i) => {
    html = html.replace(`@@CODEBLOCK_${i}@@`, cb);
  });
  return html;
}
