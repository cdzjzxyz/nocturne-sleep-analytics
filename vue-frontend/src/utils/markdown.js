/**
 * Lightweight, XSS-safe, streaming-resilient GFM Markdown renderer.
 * Supports: headings (#..####), GFM pipe tables with alignment, fenced code blocks,
 * ordered/unordered lists, blockquotes, horizontal rules, bold/italic/strike, inline code, safe links.
 */

export function escapeHtml(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
}

function renderInline(raw) {
  if (!raw) return ''
  const codeTokens = []
  let text = escapeHtml(raw).replace(/`([^`\n]+)`/g, (_, code) => {
    const idx = codeTokens.length
    codeTokens.push(`<code>${code}</code>`)
    return `\u0000CODE${idx}\u0000`
  })

  text = text.replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g, (_, label, url) => {
    return `<a href="${url}" target="_blank" rel="noopener noreferrer">${label}</a>`
  })

  text = text
    .replace(/\*\*([^*\n]+?)\*\*/g, '<strong>$1</strong>')
    .replace(/__([^_\n]+?)__/g, '<strong>$1</strong>')
    .replace(/~~([^~\n]+?)~~/g, '<del>$1</del>')
    .replace(/(^|[^*])\*([^*\n]+?)\*(?!\*)/g, '$1<em>$2</em>')

  return text.replace(/\u0000CODE(\d+)\u0000/g, (_, i) => codeTokens[Number(i)] || '')
}

function splitTableRow(line) {
  const trimmed = line.trim().replace(/^\|/, '').replace(/\|$/, '')
  return trimmed.split('|').map(cell => cell.trim())
}

function isTableSeparator(line) {
  const trimmed = line.trim()
  if (!trimmed.includes('|')) return false
  const cells = splitTableRow(trimmed)
  return cells.length > 0 && cells.every(c => /^:?-{3,}:?$/.test(c))
}

function parseAlignments(sepLine) {
  return splitTableRow(sepLine).map(c => {
    const left = c.startsWith(':')
    const right = c.endsWith(':')
    if (left && right) return 'center'
    if (right) return 'right'
    return 'left'
  })
}

function isBlockStarter(lines, i) {
  const trimmed = lines[i].trim()
  if (!trimmed) return true
  if (/^```/.test(trimmed)) return true
  if (/^#{1,4}\s+/.test(trimmed)) return true
  if (/^([-*_])\1{2,}$/.test(trimmed)) return true
  if (/^>\s?/.test(trimmed)) return true
  if (/^[-*+•]\s+/.test(trimmed)) return true
  if (/^\d+[.)]\s+/.test(trimmed)) return true
  if (trimmed.includes('|') && i + 1 < lines.length && isTableSeparator(lines[i + 1])) return true
  return false
}

export function renderMarkdown(source) {
  if (!source) return ''
  const lines = String(source).replace(/\r\n/g, '\n').split('\n')
  const out = []
  let i = 0

  while (i < lines.length) {
    const trimmed = lines[i].trim()

    if (!trimmed) {
      i++
      continue
    }

    const fenceMatch = trimmed.match(/^```([\w-]*)$/)
    if (fenceMatch) {
      const lang = escapeHtml(fenceMatch[1] || '')
      const codeLines = []
      i++
      while (i < lines.length && !lines[i].trim().startsWith('```')) {
        codeLines.push(lines[i])
        i++
      }
      if (i < lines.length && lines[i].trim().startsWith('```')) i++
      const langBadge = lang ? `<div class="md-code-lang">${lang}</div>` : ''
      out.push(`<div class="md-code-block">${langBadge}<pre><code>${escapeHtml(codeLines.join('\n'))}</code></pre></div>`)
      continue
    }

    const hMatch = trimmed.match(/^(#{1,4})\s+(.+)$/)
    if (hMatch) {
      const level = hMatch[1].length
      out.push(`<h${level} class="md-h${level}">${renderInline(hMatch[2])}</h${level}>`)
      i++
      continue
    }

    if (/^([-*_])\1{2,}$/.test(trimmed)) {
      out.push('<hr class="md-hr"/>')
      i++
      continue
    }

    if (trimmed.includes('|') && i + 1 < lines.length && isTableSeparator(lines[i + 1])) {
      const headers = splitTableRow(trimmed)
      const aligns = parseAlignments(lines[i + 1])
      i += 2
      const rows = []
      while (i < lines.length) {
        const rowLine = lines[i].trim()
        if (!rowLine || !rowLine.includes('|') || /^#{1,4}\s+/.test(rowLine) || /^```/.test(rowLine)) break
        rows.push(splitTableRow(rowLine))
        i++
      }

      const colCount = headers.length
      const thead = headers
        .map((h, idx) => `<th style="text-align:${aligns[idx] || 'left'}">${renderInline(h)}</th>`)
        .join('')
      const tbody = rows
        .map(row => {
          const cells = []
          for (let c = 0; c < colCount; c++) {
            cells.push(`<td style="text-align:${aligns[c] || 'left'}">${renderInline(row[c] ?? '')}</td>`)
          }
          return `<tr>${cells.join('')}</tr>`
        })
        .join('')

      out.push(
        `<div class="md-table-wrap"><table class="md-table"><thead><tr>${thead}</tr></thead><tbody>${tbody}</tbody></table></div>`
      )
      continue
    }

    if (/^>\s?/.test(trimmed)) {
      const quoteLines = []
      while (i < lines.length && /^>\s?/.test(lines[i].trim())) {
        quoteLines.push(lines[i].trim().replace(/^>\s?/, ''))
        i++
      }
      out.push(`<blockquote class="md-quote">${quoteLines.map(renderInline).join('<br/>')}</blockquote>`)
      continue
    }

    if (/^[-*+•]\s+/.test(trimmed)) {
      const items = []
      while (i < lines.length && /^[-*+•]\s+/.test(lines[i].trim())) {
        items.push(`<li>${renderInline(lines[i].trim().replace(/^[-*+•]\s+/, ''))}</li>`)
        i++
      }
      out.push(`<ul class="md-list">${items.join('')}</ul>`)
      continue
    }

    if (/^\d+[.)]\s+/.test(trimmed)) {
      const items = []
      while (i < lines.length && /^\d+[.)]\s+/.test(lines[i].trim())) {
        items.push(`<li>${renderInline(lines[i].trim().replace(/^\d+[.)]\s+/, ''))}</li>`)
        i++
      }
      out.push(`<ol class="md-list md-olist">${items.join('')}</ol>`)
      continue
    }

    const paraLines = [trimmed]
    i++
    while (i < lines.length && !isBlockStarter(lines, i)) {
      paraLines.push(lines[i].trim())
      i++
    }
    out.push(`<p class="md-p">${paraLines.map(renderInline).join('<br/>')}</p>`)
  }

  return out.join('')
}
