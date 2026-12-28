import siteConfig from '@generated/docusaurus.config';
import type * as PrismNamespace from 'prismjs';
import type {Optional} from 'utility-types';

function registerPPL(Prism: typeof PrismNamespace): void {
  // Clauses/operators that may precede '(' and must stay keywords, not functions.
  const pplNonFuncKeywords =
    '(?:and|or|not|xor|in|is|by|as|on|where|when|then|else|case|exists|distinct|all|over|from|into|to|with)';

  const pplKeywords = new RegExp(
    `(?<![\\w.-])(?:addcoltotals|addtotals|append|appendcol|appendpipe|bin|chart|convert|dedup|describe|eval|eventstats|expand|explain|fields|fillnull|flatten|grok|head|join|kmeans|lookup|makeresults|multisearch|mvcombine|mvexpand|nomv|parse|patterns|rare|regex|rename|replace|reverse|rex|search|sort|spath|stats|streamstats|table|timechart|top|transpose|trendline|union|where|xyseries|source|index|earliest|latest|span|and|or|not|xor|in|like|ilike|rlike|regexp|is|as|by|over|with|from|into|to|on|left|right|inner|outer|full|semi|anti|cross|asc|desc|case|when|then|else|end|exists|distinct|all|auto|output|outputnew|keepempty|consecutive|useother|usenull|bucket_nullable|dedup_splitvalues|partitions|allnum|delim)(?![\\w.-])`,
    'i',
  );

  Prism.languages.ppl = {
    // 1. Comments and quoted strings first.
    comment: [
      {pattern: /\/\*[\s\S]*?\*\//, greedy: true},
      {pattern: /\/\/.*/, greedy: true},
    ],
    string: [
      {pattern: /'(?:\\.|''|[^'\\])*'/, greedy: true},
      {pattern: /"(?:\\.|[^"\\])*"/, greedy: true},
    ],
    // Backtick-quoted identifiers and compound field names remain plain text and are never split.
    plain: [
      {pattern: /`[^`]+`/, greedy: true},
      // Compound dotted or hyphenated identifiers (e.g. http.status, objectRef.resource, bytes-1, web-03) stay whole.
      {pattern: /(?<![\w.-])@?[a-z_]\w*(?:[.-]\w+)+(?![\w.-])/i},
    ],
    // 2. Functions before '(' recognized prior to keywords (e.g. count(), sum(), eval(), p95()).
    function: new RegExp(
      `(?<![\\w.-])(?!${pplNonFuncKeywords}\\s*\\()[a-z_][a-z0-9_]*(?=\\s*\\()`,
      'i',
    ),
    // 3. Booleans and null constant.
    boolean: /(?<![\w.-])(?:true|false)(?![\w.-])/i,
    constant: /(?<![\w.-])null(?![\w.-])/i,
    // 4. Keywords (case-insensitive, whole identifiers only).
    keyword: pplKeywords,
    // 5. Numbers and relative time literals (-1h, 5m, 30s, @d).
    number: [
      /(?:(?<=[\s=(,])|^)[+-]?\d+(?:\.\d+)?(?:ns|us|µs|ms|sec|min|hr|mon|[smhdwMy])(?:\b|(?=[@\s,)\]]))/,
      /(?<![\w.-])(?:0x[\da-f]+|\d+(?:\.\d+)?(?:e[+-]?\d+)?)(?![\w.-])/i,
    ],
    // 6. Pipe and operators.
    pipe: /\|/,
    operator: /->|>=|<=|!=|<>|==|[=<>+\-*/%]/,
    punctuation: /[[\](),;]/,
  };
}

function registerSQL(Prism: typeof PrismNamespace): void {
  // SQL keywords that can legally precede '(' and must stay keywords, not functions.
  const sqlNonFuncKeywords =
    '(?:select|from|where|group|order|having|qualify|limit|offset|as|and|or|not|in|is|between|like|ilike|rlike|regexp|exists|distinct|all|any|some|case|when|then|else|end|join|inner|left|right|full|outer|cross|semi|anti|natural|on|using|union|intersect|except|with|recursive|materialized|window|over|partition|filter|within|exclude|values|into|set|settings|kafka|sqs|s3|local|table|create|alter|drop|show|describe|explain|analyze|system)';

  const sqlKeywords = new RegExp(
    `(?<![\\w.-])(?:select|from|where|group|by|having|order|limit|offset|as|and|or|not|in|is|between|like|ilike|rlike|regexp|exists|distinct|all|any|some|asc|desc|nulls|first|last|case|when|then|else|end|cast|join|inner|left|right|full|outer|cross|semi|anti|natural|on|using|union|intersect|except|with|recursive|materialized|window|over|partition|rows|range|groups|unbounded|preceding|following|current|row|qualify|filter|within|exclude|replace|interval|array|describe|explain|analyze|show|tables|create|alter|drop|set|if|system|flush|logs|lake|indexer|indexers|source|kafka|sqs|read|store|sidecars|local|s3|settings|pause|resume|backfill|format|into|to|default|insert|update|delete|merge|table|view|index|int|integer|bigint|smallint|tinyint|float|double|real|decimal|numeric|string|varchar|char|text|bool|boolean|date|timestamp|timestamptz|datetime|time|json|jsonb|variant|object|map|struct)(?![\\w.-])`,
    'i',
  );

  Prism.languages.sql = {
    // 1. Comments and quoted strings first.
    comment: [
      {pattern: /\/\*[\s\S]*?\*\//, greedy: true},
      {pattern: /--.*/, greedy: true},
    ],
    string: [
      {pattern: /'(?:\\.|''|[^'\\])*'/, greedy: true},
      {pattern: /"(?:\\.|""|[^"\\])*"/, greedy: true},
    ],
    // 2. Functions before '(' recognized prior to keywords (supports qualified e.g. paradedb.regex()).
    function: [
      {
        pattern: /(?<![\w.-])[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*(?=\s*\()/i,
      },
      {
        pattern: new RegExp(
          `(?<![\\w.-])(?!${sqlNonFuncKeywords}\\s*\\()[a-z_][a-z0-9_]*(?=\\s*\\()`,
          'i',
        ),
      },
    ],
    // Backtick-quoted identifiers and compound dotted field names stay intact as plain text.
    plain: [
      {pattern: /`[^`]+`/, greedy: true},
      {pattern: /(?<![\w.-])@?[a-z_][\w-]*(?:\.[a-z_][\w-]*)+(?![\w.-])/i},
    ],
    // 3. Booleans and null constant.
    boolean: /(?<![\w.-])(?:true|false)(?![\w.-])/i,
    constant: /(?<![\w.-])null(?![\w.-])/i,
    // 4. Keywords (case-insensitive, whole identifiers only).
    keyword: sqlKeywords,
    // 5. Numbers.
    number: /(?<![\w.-])(?:0x[\da-f]+|\d+(?:\.\d+)?(?:e[+-]?\d+)?)(?![\w.-])/i,
    // 6. Operators.
    operator: /@@@|@@|->>|->|=>|::|##|<=>|!~\*|!~|~\*|>=|<=|!=|<>|==|\|\||&&|[=<>+\-*/%~^]/,
    punctuation: /[;[\](),.]/,
  };
}

function registerShellQueries(Prism: typeof PrismNamespace): void {
  // Match a quoted query after flags, continued lines and quoted --file globs.
  // Keep the command prefix and trailing flags in the shell grammar.
  const options = String.raw`(?:--file[ \t]+(?:'[^'\n]*'|"[^"\n]*")|\\\r?\n|[^'"\\\n|;&])*`;
  const query = (command: string, language: 'sql' | 'ppl') => ({
    pattern: new RegExp(
      String.raw`((?:^|\|)[ \t]*(?:if[ \t]+)?(?:\./)?lynxdb[ \t]+${command}\b${options})(?:'[^']+'|"(?!\$)(?:\\.|[^"\\])+")`,
      'm',
    ),
    greedy: true,
    lookbehind: true,
    inside: {
      [language]: {
        pattern: /(^['"])[\s\S]+(?=['"]$)/,
        lookbehind: true,
        inside: Prism.languages[language],
      },
      punctuation: /['"]/,
    },
  });
  Prism.languages.insertBefore('bash', 'string', {
    'lynxdb-query': [query(/(?:sql|query[ \t]+--sql)/.source, 'sql'), query('query', 'ppl')],
  });
}

export default function prismIncludeLanguages(
  PrismObject: typeof PrismNamespace,
): void {
  const {
    themeConfig: {prism},
  } = siteConfig;
  const {additionalLanguages} = prism as {additionalLanguages: string[]};

  const PrismBefore = globalThis.Prism;
  globalThis.Prism = PrismObject;

  additionalLanguages.forEach((lang) => {
    if (lang === 'php') {
      // eslint-disable-next-line @typescript-eslint/no-require-imports, global-require
      require('prismjs/components/prism-markup-templating.js');
    }
    // eslint-disable-next-line @typescript-eslint/no-require-imports, global-require, import/no-dynamic-require
    require(`prismjs/components/prism-${lang}`);
  });

  registerPPL(PrismObject);
  registerSQL(PrismObject);
  registerShellQueries(PrismObject);

  delete (globalThis as Optional<typeof globalThis, 'Prism'>).Prism;
  if (typeof PrismBefore !== 'undefined') {
    globalThis.Prism = PrismObject;
  }
}
