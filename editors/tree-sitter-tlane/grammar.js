/**
 * Tree-sitter grammar for Fieldgraph's .tlane, .trun and .tvar files.
 *
 * It mirrors the hand-written parser in crates/fg-lane (lexer.rs, parser.rs, parse_expr.rs,
 * types.rs). That parser stays authoritative; this grammar exists for editors.
 */

const PREC = { add: 1, mul: 2, unary: 3, postfix: 4 };

// Keywords the language also accepts where a name is expected (`TokenKind::as_name`).
const NAME_KEYWORDS = [
  'project', 'from', 'import', 'as', 'let', 'op', 'vars', 'fn', 'return', 'loop', 'actor', 'sql',
  'stream', 'tune', 'storage', 'worker', 'run', 'type', 'none',
];

const commaSep1 = (rule) => seq(rule, repeat(seq(',', rule)), optional(','));
const commaSep = (rule) => optional(commaSep1(rule));

module.exports = grammar({
  name: 'tlane',

  externals: ($) => [$._call_open, $._sql_chars],

  extras: ($) => [/\s/, $.comment],

  word: ($) => $.identifier,

  conflicts: ($) => [
    [$.record, $.table_block],
    [$._type_name, $._expression_name],
    [$._name, $._field_name],
    [$._pattern, $._field_name],
  ],

  rules: {
    source_file: ($) => repeat(choice($._item, ';')),

    _item: ($) => choice(
      $.namespace,
      $.project,
      $.vars,
      $.python_import,
      $.module_import,
      $.op_declaration,
      $.actor_declaration,
      $.let_declaration,
      $.function_definition,
      $.tune,
      $.storage,
      $.worker,
      $.run,
      $.type_declaration,
      $.binding,
    ),

    // ── Items ──────────────────────────────────────────────────────────────

    namespace: ($) => seq('namespace', field('name', $._name)),

    project: ($) => seq(
      'project', '(', field('name', $.string), repeat(seq(',', $.argument)), optional(','), ')',
    ),

    vars: ($) => seq('vars', field('path', $._path)),

    module_import: ($) => prec.right(seq(
      'import', field('path', $._path), optional(seq('as', field('alias', $.identifier))),
    )),

    _path: ($) => choice($.string, $.path),

    path: (_) => token(/[A-Za-z0-9_.\/*-]+/),

    python_import: ($) => seq(
      'from', 'python', '(', field('source', $.string), ')', 'import',
      choice(seq('(', commaSep($.import_item), ')'), seq($.import_item, repeat(seq(',', $.import_item)))),
    ),

    import_item: ($) => seq(field('name', $._name), optional(seq('as', field('alias', $._name)))),

    op_declaration: ($) => seq('op', field('name', $.identifier), '=', field('value', $._expression)),

    actor_declaration: ($) => seq('actor', field('name', $.identifier), '=', field('value', $._expression)),

    let_declaration: ($) => seq(
      'let',
      field('pattern', $._pattern),
      field('tier', $.tier),
      field('value', $._expression),
      optional(seq('=', field('rows', $.list))),
    ),

    function_definition: ($) => seq(
      'fn', field('name', $.identifier), field('parameters', $.parameters), field('body', $.block),
    ),

    parameters: ($) => seq('(', commaSep($.identifier), ')'),

    block: ($) => seq('{', repeat(choice($._item, ';')), optional($.return_statement), '}'),

    return_statement: ($) => seq('return', $._expression, optional(';')),

    tune: ($) => seq(
      'tune', field('target', choice($.target, $.target_list)), field('arguments', $.arguments),
    ),

    target_list: ($) => seq('[', commaSep($.target), ']'),

    target: ($) => seq($._name, repeat(seq('.', choice($._name, '*')))),

    storage: ($) => seq('storage', field('target', $.target), field('arguments', $.arguments)),

    worker: ($) => seq('worker', field('name', $.identifier), field('arguments', $.arguments)),

    run: ($) => seq('run', field('name', $.identifier), field('arguments', $.arguments)),

    type_declaration: ($) => seq(
      'type',
      field('name', $.identifier),
      choice(
        seq('=', field('variants', seq($.identifier, repeat(seq('|', $.identifier))))),
        seq('{', repeat(choice($.field_declaration, ',', ';')), '}'),
      ),
    ),

    field_declaration: ($) => seq(field('name', $._field_name), ':', field('type', $._type)),

    // A `.tvar` binding: `name = value`.
    binding: ($) => seq(field('name', $.identifier), '=', field('value', $._expression)),

    // ── Types ──────────────────────────────────────────────────────────────

    _type: ($) => choice($._type_name, $.generic_type, $.optional_type),

    _type_name: ($) => alias($.identifier, $.type_identifier),

    generic_type: ($) => seq(
      field('name', $._type_name), '[', commaSep1(field('argument', $._type)), ']',
    ),

    optional_type: ($) => prec(1, seq($._type, '?')),

    // ── Patterns and tiers ────────────────────────────────────────────────

    _pattern: ($) => choice($.identifier, $.tuple_pattern, $.typed_pattern),

    tuple_pattern: ($) => seq('(', commaSep($._pattern), ')'),

    typed_pattern: ($) => seq(field('name', $._name), ':', field('type', $._type)),

    tier: (_) => choice('=', '~=', '$=', '$~='),

    // ── Arguments ──────────────────────────────────────────────────────────

    arguments: ($) => seq('(', commaSep($.argument), ')'),

    call_arguments: ($) => seq(alias($._call_open, '('), commaSep($.argument), ')'),

    argument: ($) => choice(
      seq(field('name', $._name), '=', field('value', $._expression)),
      field('value', $._expression),
    ),

    // ── Expressions ────────────────────────────────────────────────────────

    _expression: ($) => choice(
      $.binary_expression,
      $.unary_expression,
      $.field_expression,
      $.index_expression,
      $.version_expression,
      $.call_expression,
      $.stream_expression,
      $.actor_expression,
      $.loop_expression,
      $.sql_expression,
      $.table_block,
      $.typed_table,
      $.record,
      $.list,
      $.tuple,
      $.parenthesized_expression,
      $.string,
      $.integer,
      $.float,
      $.size,
      $.duration,
      $.true,
      $.false,
      $.none,
      $._expression_name,
    ),

    _expression_name: ($) => $.identifier,

    binary_expression: ($) => choice(
      prec.left(PREC.add, seq(field('left', $._expression), field('operator', choice('+', '-')), field('right', $._expression))),
      prec.left(PREC.mul, seq(field('left', $._expression), field('operator', choice('*', '/')), field('right', $._expression))),
    ),

    unary_expression: ($) => prec(PREC.unary, seq('-', $._expression)),

    field_expression: ($) => prec(PREC.postfix, seq(
      field('object', $._expression), '.', field('field', choice($._field_name, '*')),
    )),

    index_expression: ($) => prec(PREC.postfix, seq(
      field('object', $._expression), '[', field('index', $._expression), ']',
    )),

    version_expression: ($) => prec(PREC.postfix, seq(
      field('object', $._expression), '@', field('tag', $.string),
    )),

    call_expression: ($) => prec(PREC.postfix, seq(
      field('function', $._expression), field('arguments', $.call_arguments),
    )),

    stream_expression: ($) => seq(
      'stream', '(', field('source', $._expression), repeat(seq(',', $.argument)), optional(','), ')',
    ),

    actor_expression: ($) => seq('actor', field('class', $.target), field('arguments', $.arguments)),

    loop_expression: ($) => seq('loop', field('body', $.block)),

    sql_expression: ($) => seq(
      'sql', optional(field('parameters', $.arguments)), field('template', $.sql_template),
    ),

    sql_template: ($) => seq('`', repeat(choice($._sql_chars, $.interpolation)), '`'),

    interpolation: ($) => seq('${', $._expression, '}'),

    parenthesized_expression: ($) => seq('(', $._expression, ')'),

    tuple: ($) => choice(seq('(', ')'), seq('(', $._expression, ',', commaSep($._expression), ')')),

    list: ($) => seq('[', commaSep(choice($._expression, $.spread)), ']'),

    spread: ($) => seq('...', $._expression),

    record: ($) => prec.dynamic(1, seq('{', commaSep($.record_entry), '}')),

    record_entry: ($) => seq(field('key', $._field_name), choice('=', ':'), field('value', $._expression)),

    // `{ from …; col $= op(…); field: type }`: rows, computed columns and declared fields.
    table_block: ($) => seq('{', repeat(choice($.from_clause, $.column, $.schema_field, ';', ',')), '}'),

    // `Type { … }`: the type's fields plus the block's own.
    typed_table: ($) => prec(PREC.postfix, seq(field('type', $._type_name), field('body', $.table_block))),

    from_clause: ($) => seq('from', optional($.from_options), field('source', $._expression)),

    from_options: ($) => seq('[', field('name', $.identifier), '=', field('value', $._expression), ']'),

    column: ($) => seq(field('pattern', $._pattern), field('tier', $.tier), field('value', $._expression)),

    schema_field: ($) => prec.dynamic(2, seq(field('name', $._field_name), ':', field('type', $._type))),

    // ── Names and literals ─────────────────────────────────────────────────

    _name: ($) => choice($.identifier, alias(choice(...NAME_KEYWORDS), $.identifier)),

    _field_name: ($) => choice(
      alias($.identifier, $.field_identifier),
      alias(choice(...NAME_KEYWORDS), $.field_identifier),
    ),

    identifier: (_) => /[A-Za-z_][A-Za-z0-9_]*/,

    string: ($) => seq('"', repeat(choice($.string_content, $.escape_sequence)), '"'),

    string_content: (_) => token.immediate(prec(1, /[^"\\]+/)),

    escape_sequence: (_) => token.immediate(/\\./),

    integer: (_) => /\d[\d_]*/,

    float: (_) => token(choice(
      /\d[\d_]*\.\d[\d_]*([eE][+-]?\d+)?/,
      /\d[\d_]*[eE][+-]?\d+/,
    )),

    size: (_) => /\d[\d_]*(B|KB|MB|GB|TB)/,

    duration: (_) => /\d[\d_]*(ms|s|m|h)/,

    true: (_) => 'true',

    false: (_) => 'false',

    none: (_) => 'none',

    comment: (_) => token(choice(
      seq('//', /.*/),
      seq('#', /.*/),
      seq('/*', /[^*]*\*+([^/*][^*]*\*+)*/, '/'),
    )),
  },
});
