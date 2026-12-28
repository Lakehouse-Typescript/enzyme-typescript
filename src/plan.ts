import { isDeepStrictEqual } from 'node:util';
import { memorySource, SqlSession, type Column, type SqlRow, type TableProvider } from 'iceberg-sql';
import type { Ranking } from './ranking.js';

export type Operator = 'key' | 'sum' | 'avg' | 'count' | 'min' | 'max';
interface Field {
  op: Operator;
  ref: string;
  // A computed measure projects SQL and binds each input separately.
  operands?: string[];
  // Offsets after the result fields for the remaining arguments of COUNT(a, b, ...).
  extra?: number[];
  distinct?: boolean;
  filter?: string;
  alias?: string;
}
interface Binding {
  name: string;
  alias: string;
  columns: readonly Column[];
  join: { index: number; nullSafe: boolean }[];
  preserved: boolean;
}
export interface Plan {
  fields: Field[];
  keys: { index: number; type: Column['type'] }[];
  tables: Binding[];
  // Each row of the projection contributes exactly once to the view.
  projection: string;
  order: string;
  ranking?: Ranking;
  grouped: boolean;
  distinct: boolean;
  having?: { condition: string; columns: Column[]; outputCount: number };
}

function incrementalColumn(column: Column) {
  return ['string', 'integer', 'bigint', 'double', 'boolean'].includes(column.type);
}

class Unsupported extends Error {}
function requirePlan(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new Unsupported(reason);
}

export function session() {
  return new SqlSession({
    access: 'restricted',
    limits: {
      maxResultRows: Number.MAX_SAFE_INTEGER,
      maxScannedRows: Number.MAX_SAFE_INTEGER,
      maxJoinComparisons: Number.MAX_SAFE_INTEGER,
      maxWorkingMemoryBytes: 512 * 1024 * 1024,
    },
  });
}

// Parse only operators with a proven change rule. The SQL engine still binds
// the original statement, resolves names and evaluates all row predicates.
function parse(sql: string, sources: Map<string, TableProvider>): Plan {
  const tokens: string[] = [];
  const offsets: number[] = [];
  const lexer = /\s+|'(?:''|[^'])*'|[A-Za-z_]\w*|\d+(?:\.\d+)?|<=>|<>|!=|<=|>=|[.,();*=<>+-]/gy;
  let end = 0;
  while (end < sql.length) {
    requirePlan(!sql.startsWith('--', end), 'Commented statements use batch evaluation');
    const match = lexer.exec(sql);
    requirePlan(match, 'SQL syntax requires batch evaluation');
    const word = match[0];
    if (word.trim()) {
      offsets.push(end);
      tokens.push(word.startsWith("'") ? word : word.toLowerCase());
    }
    end = lexer.lastIndex;
  }
  if (tokens.at(-1) === ';') tokens.pop();
  let i = 0;
  const peek = () => tokens[i] ?? '';
  const take = (word: string) => peek() === word && !!tokens[i++];
  const need = (word: string) => requirePlan(take(word), 'Expected ' + word + ' in an incremental query');
  function id() {
    const name = peek();
    requirePlan(
      /^[a-z_]\w*$/.test(name) &&
        ![
          'current_date',
          'current_time',
          'current_timestamp',
          'true',
          'false',
          'null',
          'localtime',
          'localtimestamp',
        ].includes(name),
      'Expected a simple column or table reference',
    );
    i++;
    return name;
  }
  function ref() {
    const first = id();
    return take('.') ? first + '.' + id() : first;
  }
  // Recognize complete expressions. Scanning until GROUP or ORDER could
  // accidentally include LIMIT, OFFSET or HAVING in the per-row projection.
  const predicateRefs = new Set<string>();
  function predicate(resultOperand?: () => void) {
    const start = i;
    function operand() {
      while (['not', '+', '-'].includes(peek())) i++;
      if (take('(')) {
        predicate(resultOperand);
        need(')');
      } else if (/^(?:'.*'|\d+(?:\.\d+)?|true|false|null)$/s.test(peek())) i++;
      else if (resultOperand) resultOperand();
      else predicateRefs.add(ref());
    }
    operand();
    while (true) {
      if (peek() === 'not' && ['in', 'between', 'like', 'ilike'].includes(tokens[i + 1] ?? '')) i++;
      if (take('like') || take('ilike')) {
        operand();
        if (take('escape')) operand();
        continue;
      }
      if (take('in')) {
        need('(');
        do {
          requirePlan(peek() !== 'select', 'Membership subqueries require batch evaluation');
          predicate(resultOperand);
        } while (take(','));
        need(')');
        continue;
      }
      if (take('between')) {
        // The first AND separates the bounds. The SQL engine evaluates the
        // original expression, including nulls and inclusive comparisons.
        operand();
        while (take('+') || take('-')) operand();
        need('and');
        operand();
        continue;
      }
      if (take('is')) {
        take('not');
        if (take('distinct')) need('from');
        else {
          requirePlan(take('null') || take('true') || take('false'), 'Expected a null or boolean test');
          continue;
        }
      } else if (/^(?:and|or|<=>|<>|!=|<=|>=|[<>=+-])$/.test(peek())) i++;
      else break;
      operand();
    }
    return sql.slice(offsets[start], offsets[i]).trim();
  }
  const extraRefs: string[] = [];
  const extraIndex = new Map<string, number>();
  function integerMeasure(op: 'sum' | 'avg'): Field {
    const start = i;
    const operands = new Set<string>();
    // Check just the grammar here. SQL owns precedence, nulls and overflow
    // for both snapshot rows and before/after images.
    function arithmetic() {
      do {
        const signs = i;
        while (peek() === '+' || peek() === '-') i++;
        if (take('(')) {
          arithmetic();
          need(')');
        } else if (/^\d+$/.test(peek())) {
          const negative = i > signs && tokens[i - 1] === '-';
          const literal = BigInt(peek()) * (negative ? -1n : 1n);
          // The SQL engine promotes larger integer literals to DECIMAL.
          requirePlan(BigInt.asIntN(64, literal) === literal, 'Decimal measures use batch evaluation');
          i++;
        } else operands.add(ref());
      } while (take('+') || take('-') || take('*'));
    }
    arithmetic();
    // Preserve the existing checkpoint layout when SELECT and HAVING
    // spell the same unquoted reference with different case or spaces.
    const value = tokens.slice(start, i).join(' ').replaceAll(' . ', '.');
    return { op, distinct: false, ref: value, operands: [...operands] };
  }
  function expression(): Field {
    const op = peek() as Operator;
    let field: Field;
    if (['sum', 'avg', 'count', 'min', 'max'].includes(op) && tokens[i + 1] === '(') {
      i += 2;
      const distinct = take('distinct');
      field =
        !distinct && (op === 'sum' || op === 'avg')
          ? integerMeasure(op)
          : { op, distinct, ref: !distinct && op === 'count' && take('*') ? '*' : ref() };
      if (op === 'count' && field.ref !== '*') {
        while (take(',')) {
          const name = ref();
          if (!extraIndex.has(name)) extraIndex.set(name, extraRefs.push(name) - 1);
          (field.extra ??= []).push(extraIndex.get(name)!);
        }
      }
      need(')');
      if (take('filter')) {
        need('(');
        need('where');
        field.filter = predicate();
        need(')');
      }
    } else field = { op: 'key', ref: ref() };
    return field;
  }
  const fields: Field[] = [];
  need('select');
  const distinctRows = take('distinct');
  if (!distinctRows) take('all');
  do {
    const field = expression();
    if (take('as')) field.alias = id();
    else if (peek() !== 'from' && peek() !== ',') field.alias = id();
    fields.push(field);
  } while (take(','));
  const base = i;
  need('from');
  const tables: Binding[] = [];
  function relation() {
    const name = id();
    const input = sources.get(name);
    requirePlan(input, 'Unknown relation ' + name);
    let alias = name;
    requirePlan(
      !['outer', 'natural', 'cross', 'semi', 'anti', 'asof'].includes(peek()),
      'Use an equijoin for incremental refresh',
    );
    if (
      take('as') ||
      (peek() &&
        !['inner', 'left', 'right', 'full', 'join', 'on', 'where', 'group', 'having', 'order'].includes(
          peek(),
        ))
    )
      alias = id();
    tables.push({ name, alias, columns: input.columns.filter((c) => !c.hidden), join: [], preserved: false });
  }
  relation();
  function resolve(name: string) {
    const parts = name.split('.');
    const matches = tables.flatMap((t) => {
      if (parts.length === 2 && t.alias !== parts[0]) return [];
      const index = t.columns.findIndex((c) => c.name.toLowerCase() === parts.at(-1));
      return index < 0 ? [] : [{ t, index, type: t.columns[index]!.type }];
    });
    requirePlan(matches.length === 1, 'Ambiguous or unknown column ' + name);
    const match = matches[0]!;
    requirePlan(incrementalColumn(match.t.columns[match.index]!), 'Complex types require batch conversion');
    return match;
  }
  if (['inner', 'left', 'right', 'full', 'join'].includes(peek())) {
    const kind = peek();
    if (kind !== 'join') i++;
    if (kind !== 'inner' && kind !== 'join') take('outer');
    need('join');
    relation();
    tables[0]!.preserved = kind === 'full' || kind === 'left';
    tables[1]!.preserved = kind === 'full' || kind === 'right';
    need('on');
    function conditions() {
      do {
        if (take('(')) {
          conditions();
          need(')');
          continue;
        }
        const a = resolve(ref());
        const nullSafe = !take('=');
        if (nullSafe && !take('<=>')) {
          need('is');
          need('not');
          need('distinct');
          need('from');
        }
        const b = resolve(ref());
        requirePlan(
          a.t !== b.t && a.t.name !== b.t.name && a.type === b.type && a.type !== 'double',
          'Join needs matching stable keys on distinct tables',
        );
        // Append to both sides in predicate order, even for reversed comparisons.
        a.t.join.push({ index: a.index, nullSafe });
        b.t.join.push({ index: b.index, nullSafe });
      } while (take('and'));
    }
    conditions();
    requirePlan(
      !peek() || ['where', 'group', 'having', 'order'].includes(peek()),
      'Join needs a conjunction of equalities',
    );
  }
  if (take('where')) predicate();
  const clause = sql.slice(offsets[base], offsets[i]).trim();
  const groups: string[] = [];
  if (take('group')) {
    need('by');
    do {
      groups.push(ref());
    } while (take(','));
  }
  const keys = fields.filter((f) => f.op === 'key').map((f) => f.ref);
  if (distinctRows) {
    requirePlan(keys.length === fields.length && !groups.length, 'Use DISTINCT on projected columns');
    groups.push(...keys);
  }
  const grouped = fields.some((f) => f.op !== 'key') || groups.length > 0;
  requirePlan(
    !grouped ||
      (keys.length === groups.length &&
        groups.every((g) => keys.includes(g)) &&
        keys.every((k) => groups.includes(k))),
    'Project each grouping column once',
  );
  const outputCount = fields.length;
  let having: Plan['having'];
  if (take('having')) {
    requirePlan(grouped && !distinctRows, 'HAVING needs a grouped query');
    // Replace complete operands only. SQL still evaluates the predicate, including
    // its original literals, null semantics, precedence and numeric comparisons.
    let start = offsets[i]!;
    let condition = '';
    predicate(() => {
      condition += sql.slice(start, offsets[i]);
      const term = expression();
      let at: number;
      if (term.op === 'key') {
        const alias = fields.findIndex((f) => f.alias === term.ref);
        if (alias >= 0) {
          requirePlan(
            !keys.some((k) => k.split('.').at(-1) === term.ref && k !== fields[alias]!.ref),
            'Ambiguous grouping alias in HAVING',
          );
          at = alias;
        } else {
          const key = resolve(term.ref);
          at = fields.findIndex((f) => {
            if (f.op !== 'key') return false;
            const other = resolve(f.ref);
            return other.t === key.t && other.index === key.index;
          });
          requirePlan(at >= 0, 'Use grouping keys or aggregate aliases in HAVING');
        }
      } else {
        at = fields.findIndex(
          (f) =>
            f.op === term.op &&
            f.ref === term.ref &&
            isDeepStrictEqual(f.extra, term.extra) &&
            f.distinct === term.distinct &&
            f.filter === term.filter,
        );
        // An aggregate used only in HAVING needs state but no public result column.
        if (at < 0) at = fields.push(term) - 1;
      }
      condition += '(v' + at + ')';
      start = offsets[i - 1]! + tokens[i - 1]!.length;
    });
    condition += sql.slice(start, offsets[i]);
    const columns: Column[] = fields.map((f, n) => ({
      name: 'v' + n,
      type: f.op === 'count' || f.op === 'sum' ? 'bigint' : f.op === 'avg' ? 'double' : resolve(f.ref).type,
    }));
    having = { condition: condition.trim(), columns, outputCount };
  }
  for (const column of predicateRefs) resolve(column);
  const keyColumns: Plan['keys'] = [];
  for (const [index, field] of fields.entries()) {
    if (field.ref === '*') continue;
    if (field.op !== 'key' && field.op !== 'count') {
      for (const input of field.operands ?? [field.ref]) {
        const { type } = resolve(input);
        requirePlan(type === 'integer' || type === 'bigint', 'Exact incremental measures use integer inputs');
      }
      continue;
    }
    const { type } = resolve(field.ref);
    if (field.op === 'key') keyColumns.push({ index, type });
    if (field.op === 'key' || field.distinct)
      requirePlan(type !== 'double', 'Floating-point keys require batch evaluation');
    for (const offset of field.extra ?? []) {
      const other = resolve(extraRefs[offset]!);
      if (field.distinct)
        requirePlan(other.type !== 'double', 'Floating-point keys require batch evaluation');
    }
  }
  // Resolve against the complete schema first. Keep the same row layout for
  // the join index and change images, even with metadata before a join key.
  for (const table of tables) {
    const columns = table.columns.filter(incrementalColumn);
    for (const key of table.join) key.index = columns.indexOf(table.columns[key.index]!);
    table.columns = columns;
  }
  const order: string[] = [];
  const termsByRank: Ranking['terms'] = [];
  if (take('order')) {
    need('by');
    do {
      const name = ref();
      const at = fields.findIndex((f, n) => n < outputCount && (f.alias ?? f.ref) === name);
      requirePlan(
        at >= 0 && (fields[at]!.op === 'key' || fields[at]!.alias === name),
        'Order by a projected column or alias',
      );
      const direction = take('desc') ? ' DESC' : (take('asc'), ' ASC');
      let nulls = '';
      if (take('nulls')) {
        if (take('first')) nulls = ' NULLS FIRST';
        else {
          need('last');
          nulls = ' NULLS LAST';
        }
      }
      order.push(String(at + 1) + direction + nulls);
      termsByRank.push({
        at,
        descending: direction === ' DESC',
        nullsFirst: nulls ? nulls === ' NULLS FIRST' : direction === ' ASC',
        average: fields[at]!.op === 'avg',
      });
    } while (take(','));
  }
  let ranking: Ranking | undefined;
  if (take('limit')) {
    requirePlan(
      grouped &&
        keys.length &&
        fields.every((field, n) => field.op !== 'key' || termsByRank.some((t) => t.at === n)),
      'For incremental LIMIT, order by every grouping key to break ties',
    );
    function rowCount() {
      const literal = peek();
      requirePlan(/^\d+$/.test(literal) && Number.isSafeInteger(Number(literal)), 'Use a constant row count');
      i++;
      return Number(literal);
    }
    ranking = { terms: termsByRank, limit: rowCount(), offset: take('offset') ? rowCount() : 0 };
  }
  requirePlan(i === tokens.length, 'Additional SQL operators require batch evaluation');
  const terms = fields.map((f, n) => {
    const value = f.ref === '*' ? '1' : f.ref;
    // Keep the group even when every filter is false or unknown.
    return (f.filter ? 'CASE WHEN ' + f.filter + ' THEN ' + value + ' END' : value) + ' AS v' + n;
  });
  // A filtered-out first argument already suppresses the tuple. Share the
  // remaining columns across counts, including those used only by HAVING.
  for (const name of extraRefs) terms.push(name + ' AS v' + terms.length);
  return {
    fields,
    keys: keyColumns,
    tables,
    grouped,
    ...(ranking && { ranking }),
    ...(having && { having }),
    distinct: distinctRows,
    order: order.join(', '),
    projection: 'SELECT ' + terms.join(', ') + ' ' + clause,
  };
}

export function analyze(sql: string, sources: Map<string, TableProvider>): { plan?: Plan; reason: string } {
  try {
    const plan = parse(sql, sources);
    if (plan.ranking) return { plan, reason: 'Indexed ranked groups' };
    if (plan.tables.length === 2)
      return {
        plan,
        reason: plan.tables.some((t) => t.preserved) ? 'Indexed outer join' : 'Indexed inner join',
      };
    if (plan.distinct) return { plan, reason: 'Distinct projection' };
    return { plan, reason: plan.grouped ? 'Retractable aggregates' : 'Row projection' };
  } catch (error) {
    if (!(error instanceof Unsupported)) throw error;
    return { reason: error.message };
  }
}

export async function evaluate(
  plan: Plan,
  query: string,
  rows: readonly (readonly SqlRow[])[],
  signal?: AbortSignal,
) {
  const db = session();
  plan.tables.forEach((table, n) => db.register(table.name, memorySource(table.columns, rows[n] ?? [])));
  return db.query(query, { signal });
}
