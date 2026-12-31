export function formatRows(n: number | null | undefined): string {
  if (n == null) return '';
  if (n < 1_000) return n.toString();
  if (n < 1_000_000) return (n / 1_000).toFixed(n < 10_000 ? 1 : 0) + 'k';
  if (n < 1_000_000_000) return (n / 1_000_000).toFixed(n < 10_000_000 ? 1 : 0) + 'M';
  return (n / 1_000_000_000).toFixed(n < 10_000_000_000 ? 1 : 0) + 'B';
}

export function formatBytes(b: number | null | undefined): string {
  if (b == null) return '—';
  if (b < 1024) return b + ' B';
  if (b < 1024 ** 2) return (b / 1024).toFixed(1) + ' KB';
  if (b < 1024 ** 3) return (b / 1024 ** 2).toFixed(1) + ' MB';
  if (b < 1024 ** 4) return (b / 1024 ** 3).toFixed(1) + ' GB';
  return (b / 1024 ** 4).toFixed(1) + ' TB';
}

const keyword =
  /^(select|from|where|group by|order by|having|limit|join|left join|right join|inner join|on|and|or|with|as|case|when|then|else|end|insert|update|delete|values|distinct|union|all|interval|filter|in|between|like)$/i;

function blockCommentEnd(sql: string, start: number): number {
  let depth = 1;
  const markers = /\/\*|\*\//g;
  markers.lastIndex = start;
  for (let match; (match = markers.exec(sql)); ) {
    depth += match[0] === '/*' ? 1 : -1;
    if (!depth) return markers.lastIndex;
  }
  return sql.length;
}

function quotedEnd(sql: string, start: number, opener: string): number {
  let close = opener;
  if (/^n?q'/i.test(opener)) {
    const delimiter = opener.slice(opener.indexOf("'") + 1);
    const pairs: Record<string, string> = { '[': ']', '(': ')', '{': '}', '<': '>' };
    close = (pairs[delimiter] ?? delimiter) + "'";
  } else if (/^r/i.test(opener)) {
    close = opener.slice(1);
  } else if (/^[ex]/i.test(opener)) {
    close = "'";
  }

  const escapes = /^[ex]/i.test(opener);
  for (let i = start; i < sql.length; i++) {
    if (escapes && sql[i] === '\\') {
      i++;
    } else if (sql.startsWith(close, i)) {
      if (close.length === 1 && sql[i + 1] === close) i++;
      else return i + close.length;
    }
  }
  return sql.length;
}

export function prettifySql(sql: string): string {
  // Match GenericDialect openers before whole identifiers so embedded prefixes stay inert.
  const tokens =
    /--|\/\*|n?q'[\s\S]|r(?:'{3}|"{3})|[ex]'|['"`]|\$[\p{Alphabetic}\p{N}_]*\$|((?:(?:group|order) by|(?:left|right|inner) join)(?![\p{Alphabetic}0-9_@#$])|[\p{Alphabetic}0-9_@#$]+)|(\s+)/giu;
  let result = '';
  let cursor = 0;
  for (let match; (match = tokens.exec(sql)); ) {
    const [token, word, space] = match;
    result += sql.slice(cursor, match.index);
    if (word) {
      result += keyword.test(word) ? word.toUpperCase() : word;
    } else if (space) {
      // Keep the last newline and any indentation after it.
      result += space.slice(Math.max(0, space.lastIndexOf('\n')));
    } else {
      if (token === '--') {
        const newline = sql.indexOf('\n', tokens.lastIndex);
        tokens.lastIndex = newline < 0 ? sql.length : newline;
      } else if (token === '/*') {
        tokens.lastIndex = blockCommentEnd(sql, tokens.lastIndex);
      } else {
        tokens.lastIndex = quotedEnd(sql, tokens.lastIndex, token);
      }
      result += sql.slice(match.index, tokens.lastIndex);
    }
    cursor = tokens.lastIndex;
  }
  return result + sql.slice(cursor);
}

export function hexToSoft(hex: string, dark: boolean): string {
  const h = hex.replace('#', '');
  const r = parseInt(h.substring(0, 2), 16);
  const g = parseInt(h.substring(2, 4), 16);
  const b = parseInt(h.substring(4, 6), 16);
  return dark ? `rgba(${r},${g},${b},0.22)` : `rgba(${r},${g},${b},0.10)`;
}
