import { memorySource, SqlSession, type Column, type SqlRow, type TableProvider } from 'iceberg-sql';

export type Operator = 'key' | 'sum' | 'avg' | 'count' | 'min' | 'max';
interface Field {
  op: Operator;
  ref: string;
  alias?: string;
}
interface Binding {
  name: string;
  alias: string;
  columns: readonly Column[];
  join?: number;
}
export interface Plan {
  fields: Field[];
  tables: Binding[];
  // Each row of the projection contributes exactly once to the view.
  projection: string;
  order: string;
  grouped: boolean;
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
  const lexer = /\s+|'(?:''|[^'])*'|[A-Za-z_]\w*|\d+(?:\.\d+)?|<>|!=|<=|>=|[.,();*=<>+-]/gy;
  let end = 0;
  while (end < sql.length) {
    requirePlan(!sql.startsWith('--', end), 'Commented statements use batch evaluation');
    const match = lexer.exec(sql);
    requirePlan(match, 'SQL syntax requires batch evaluation');
    const word = match[0];
    if (word.trim()) tokens.push(word.startsWith("'") ? word : word.toLowerCase());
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
  const fields: Field[] = [];
  need('select');
  requirePlan(!['all', 'distinct'].includes(peek()), 'Set quantifiers require batch evaluation');
  do {
    const op = peek() as Operator;
    let field: Field;
    if (['sum', 'avg', 'count', 'min', 'max'].includes(op) && tokens[i + 1] === '(') {
      i += 2;
      field = { op, ref: op === 'count' && take('*') ? '*' : ref() };
      need(')');
    } else field = { op: 'key', ref: ref() };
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
      !['left', 'right', 'full', 'outer', 'natural', 'cross', 'semi', 'anti', 'asof'].includes(peek()),
      'Use an inner equijoin for incremental refresh',
    );
    if (take('as') || (peek() && !['inner', 'join', 'on', 'where', 'group', 'order'].includes(peek())))
      alias = id();
    tables.push({ name, alias, columns: input.columns.filter((c) => !c.hidden) });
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
    return matches[0]!;
  }
  if (take('inner') || peek() === 'join') {
    need('join');
    relation();
    need('on');
    const a = resolve(ref());
    need('=');
    const b = resolve(ref());
    requirePlan(
      a.t !== b.t && a.t.name !== b.t.name && a.type === b.type && a.type !== 'double',
      'Join needs matching stable keys on distinct tables',
    );
    a.t.join = a.index;
    b.t.join = b.index;
  }
  if (take('where')) {
    // Deterministic scalar comparisons, conjunctions and null checks.
    while (i < tokens.length && !['group', 'order'].includes(peek())) {
      if (/^('.*'|[0-9]+(?:\.[0-9]+)?|<>|!=|<=|>=|[()<>=+-]|and|or|is|not|null|true|false)$/s.test(peek()))
        i++;
      else {
        const column = ref();
        requirePlan(peek() !== '(', 'Function predicates require batch evaluation');
        resolve(column);
      }
    }
  }
  const clause = tokens.slice(base, i).join(' ');
  const groups: string[] = [];
  if (take('group')) {
    need('by');
    do {
      groups.push(ref());
    } while (take(','));
  }
  const grouped = fields.some((f) => f.op !== 'key') || groups.length > 0;
  const keys = fields.filter((f) => f.op === 'key').map((f) => f.ref);
  requirePlan(
    !grouped ||
      (keys.length === groups.length &&
        groups.every((g) => keys.includes(g)) &&
        keys.every((k) => groups.includes(k))),
    'Project each grouping column once',
  );
  for (const field of fields) {
    if (field.ref === '*') continue;
    const { type } = resolve(field.ref);
    if (field.op !== 'key' && field.op !== 'count')
      requirePlan(type === 'integer' || type === 'bigint', 'Exact incremental measures use integer inputs');
    if (field.op === 'key') requirePlan(type !== 'double', 'Floating-point keys require batch evaluation');
  }
  for (const table of tables)
    requirePlan(
      table.columns.every((c) => ['string', 'integer', 'bigint', 'double', 'boolean'].includes(c.type)),
      'Complex types require batch conversion',
    );
  const order: string[] = [];
  if (take('order')) {
    need('by');
    do {
      const name = ref();
      const at = fields.findIndex((f) => (f.alias ?? f.ref) === name);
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
    } while (take(','));
  }
  requirePlan(i === tokens.length, 'Additional SQL operators require batch evaluation');
  const terms = fields.map((f, n) => (f.ref === '*' ? '1' : f.ref) + ' AS v' + n);
  return {
    fields,
    tables,
    grouped,
    order: order.join(', '),
    projection: 'SELECT ' + terms.join(', ') + ' ' + clause,
  };
}

export function analyze(sql: string, sources: Map<string, TableProvider>): { plan?: Plan; reason: string } {
  try {
    const plan = parse(sql, sources);
    return {
      plan,
      reason:
        plan.tables.length === 2
          ? 'Indexed inner join'
          : plan.grouped
            ? 'Retractable aggregates'
            : 'Row projection',
    };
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
