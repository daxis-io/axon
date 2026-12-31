import { StandardSQL } from '@codemirror/lang-sql';
import { describe, expect, it } from 'vitest';
import { prettifySql } from './format.ts';

describe('prettifySql', () => {
  it.each([
    ["where status = 'in transit'", "WHERE status = 'in transit'"],
    [`select'it''s in'from "from""where"`, `SELECT'it''s in'FROM "from""where"`],
    ["select 'in  \n\n\non' as `as``in`", "SELECT 'in  \n\n\non' AS `as``in`"],
    ['select 1\u00a0\nfrom t', 'SELECT 1\nFROM t'],
    ["select 1 -- 'where  \r\nfrom t", "SELECT 1 -- 'where  \r\nFROM t"],
    ["select /* 'in  \n\n /* on */ where */all", "SELECT /* 'in  \n\n /* on */ where */ALL"],
    [
      "select $$it's in$$, $tag$from $TAG$ on$tag$ as x",
      "SELECT $$it's in$$, $tag$from $TAG$ on$tag$ AS x",
    ],
    [String.raw`select E'it\'s in' as x, '\' as y`, String.raw`SELECT E'it\'s in' AS x, '\' AS y`],
    ["select q'[it's in]', NQ'!it's on!' as x", "SELECT q'[it's in]', NQ'!it's on!' AS x"],
    [
      "select R'''it's in''', B'on', N'as', U&'in', X'ff' as x",
      "SELECT R'''it's in''', B'on', N'as', U&'in', X'ff' AS x",
    ],
    [
      'select x$in, éfrom, @where, #on, $end from t',
      'SELECT x$in, éfrom, @where, #on, $end FROM t',
    ],
    [
      'select a  \n\n\nfrom t left join u on t.a=u.a group by a order by a',
      'SELECT a\nFROM t LEFT JOIN u ON t.a=u.a GROUP BY a ORDER BY a',
    ],
  ])('formats only SQL code in %s', (input, expected) => {
    expect(prettifySql(input)).toBe(expected);
    expect(prettifySql(expected)).toBe(expected);
  });

  it.each(["'", '"', '`', '/*', '--', '$tag$', "E'", "q'["])('preserves unfinished %s', (open) => {
    const tail = open + 'in  \n\nwhere';
    const input = 'select ' + (open === '--' ? '-- in  ' : tail);
    expect(prettifySql(input)).toBe('SELECT' + input.slice(6));
  });

  it('preserves non-whitespace tokens except keyword case', () => {
    function tokens(sql: string) {
      const result: string[][] = [];
      StandardSQL.language.parser.parse(sql).iterate({
        enter(node) {
          if (node.node.firstChild) return;
          const text = sql.slice(node.from, node.to);
          result.push([node.name, node.name === 'Keyword' ? text.toLowerCase() : text]);
        },
      });
      return result;
    }
    const sql = `select "where", 'in transit', 42 /* on */  \nfrom t -- as\nwhere status = 'all'`;
    expect(tokens(prettifySql(sql))).toEqual(tokens(sql));
  });
});
