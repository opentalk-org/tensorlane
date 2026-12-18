// Named nodes describe source syntax. Name, import and schema resolution
// belong to the full-repository compiler behind tl lsp.
const comma = rule => seq(rule, repeat(seq(',', rule)));
const trailing = rule => seq(comma(rule), optional(','));
const digits = /[0-9](_?[0-9])*/;
const operators = [
  ['||'], ['&&'], ['==', '!='], ['<', '<=', '>', '>='], ['+', '-'], ['*', '/']
];

module.exports = grammar({
  name: 'tlane',
  extras: $ => [/\s/, $.comment],
  word: $ => $.identifier,
  conflicts: $ => [[$._expr, $.call], [$.scope]],

  rules: {
    source_file: $ => repeat(choice(
      $.module_import, $.op_import, $.record_type, $.union_type, $.function,
      $.tune, $.external, $._binding
    )),
    comment: _ => token(choice(/\/\/[^\n\r]*/, /\/\*[^*]*\*+([^/*][^*]*\*+)*\//)),
    identifier: _ => /[a-zA-Z_][a-zA-Z0-9_]*/,
    module_import: $ => seq(
      'import', field('path', $.string), optional(seq('as', field('alias', $.identifier)))
    ),
    op_import: $ => seq(
      'from', optional('pkg'), field('path', $.string), 'import',
      choice(comma($.import_name), seq('(', trailing($.import_name), ')'))
    ),
    import_name: $ => seq(field('name', $.identifier), optional(seq('as', field('alias', $.identifier)))),

    record_type: $ => seq('type', field('name', $.identifier), '{', repeat1($.field), '}'),
    union_type: $ => seq('type', field('name', $.identifier), '=', $.identifier, repeat1(seq('|', $.identifier))),
    field: $ => seq(optional('key'), field('name', $.identifier), ':', field('type', $.type), optional(',')),
    type: $ => seq(
      choice($.primitive_type, $.identifier),
      optional(seq('[', comma(choice($.type, $.integer)), ']')),
      optional('?')
    ),
    primitive_type: _ => choice('int', 'str', 'float', 'bool', 'bytes', 'blob', 'timestamp', 'list', 'tensor'),

    external: $ => seq(
      'external', field('name', $.identifier), ':',
      choice(field('type', $.record_name), seq('{', repeat1($.field), '}'))
    ),
    record_name: $ => seq($.identifier, repeat(seq('.', $.identifier))),
    _binding: $ => choice($.let_binding, $.op_binding, $.actor_binding),
    let_binding: $ => seq(optional('temp'), 'let', choice($.pattern, $.alternatives), '=', field('value', $._expr)),
    op_binding: $ => seq('op', field('name', $.identifier), '=', field('value', $._expr)),
    actor_binding: $ => seq(optional('deterministic'), 'actor', field('name', $.identifier), '=', $._expr),
    pattern: $ => choice(
      seq(field('name', $.identifier), optional(seq(':', field('type', $.type)))),
      seq('(', alias($.positional, $.pattern), ',', trailing(alias($.positional, $.pattern)), ')')
    ),
    positional: $ => field('name', $.identifier),
    alternatives: $ => seq('(', $.alternative, ',', trailing($.alternative), ')'),
    alternative: $ => seq(field('name', $.identifier), ':', field('type', $.record_name)),
    function: $ => seq(
      'fn', field('name', $.identifier), '(', optional(trailing($.identifier)), ')',
      '{', repeat($._binding), $.return_statement, '}'
    ),
    return_statement: $ => seq('return', $._expr),

    extend: $ => prec.left(8, seq(field('source', $._expr), 'extend', '{', repeat1($.column), '}')),
    column: $ => seq(optional('temp'), $.pattern, '=', field('value', $._expr)),
    loop: $ => seq(
      'loop', optional(seq('(', trailing($.option), ')')), optional(seq('until', field('condition', $._expr))),
      '{', repeat($._binding), optional($.return_statement), '}'
    ),
    option: $ => seq(field('key', choice($.identifier, 'key')), '=', field('value', $._expr)),
    tune: $ => seq('tune', choice('*', comma($.target)), '{', repeat1(seq($.option, optional(','))), '}'),
    target: $ => seq($.identifier, repeat(seq('.', choice($.identifier, '*')))),

    _expr: $ => choice(
      $.extend, $.loop, $._literal, $.identifier, $.group, $.tuple, $.record, $.list, $.sql_template,
      $.unary, $.binary, $.call, $.member, $.version, $.secret, $.side_input
    ),
    group: $ => seq('(', $._expr, ')'),
    unary: $ => prec(7, seq(field('operator', choice('!', '-')), $._expr)),
    binary: $ => choice(...operators.map((ops, i) => prec.left(i + 1, seq(
      field('left', $._expr), field('operator', ops.length === 1 ? ops[0] : choice(...ops)), field('right', $._expr)
    )))),
    member: $ => prec.left(8, seq(field('object', $._expr), '.', field('property', choice($.identifier, '*')))),

    version: $ => prec.left(8, seq($._expr, '@', choice($.identifier, $.string))),
    call: $ => seq(field('function', choice($.identifier, $.member)), $.arguments),
    arguments: $ => seq('(', optional(seq(
      choice(
        seq(comma(choice($._expr, $.option)), optional($.scope), repeat(seq(',', $.invocation_option))),
        comma($.invocation_option)
      ), optional(',')
    )), ')'),
    invocation_option: $ => seq('@', choice(
      seq('batch', choice('=', '<='), $.integer),
      seq('ranks', '=', $.integer),
      seq('order', '=', $.string),
      seq('key', '=', choice($.string, seq('[', trailing($.string), ']')))
    )),
    scope: $ => choice(
      seq('group', choice('all', seq('by', comma($.group_column)))),
      seq('cogroup', choice('all', seq('by', $.equality, repeat(seq('and', $.equality)))))
    ),
    group_column: $ => seq($.identifier, repeat1(seq('.', field('property', $.identifier)))),
    equality: $ => seq($.group_column, repeat1(seq('==', $.group_column))),
    secret: $ => seq('secret', '(', $.string, ')'),
    side_input: $ => seq(choice('broadcast', 'latest'), '(', choice($.identifier, $.member), optional(','), ')'),
    list: $ => seq('[', optional(trailing(choice($._expr, $.spread))), ']'),
    spread: $ => seq('...', $._expr),
    tuple: $ => seq('(', $._expr, ',', optional(trailing($._expr)), ')'),
    record: $ => seq('{', optional(trailing($.property)), '}'),
    property: $ => seq(field('key', $.identifier), ':', field('value', $._expr)),

    _literal: $ => choice($.number, $.integer, $.duration, $.size, $.string, $.boolean, $.none),
    integer: _ => digits,
    number: _ => token(choice(
      seq(digits, '.', digits, optional(seq(/[eE][+-]?/, digits))),
      seq(digits, /[eE][+-]?/, digits)
    )),
    duration: _ => token(seq(digits, optional(seq('.', digits)), choice('ms', 's', 'm', 'h'))),
    size: _ => token(seq(digits, choice('KB', 'MB', 'GB'))),
    string: _ => token(/"([^"\\\n\r]|\\.)*"/),
    boolean: _ => choice('true', 'false'),
    none: _ => 'none',

    sql_template: $ => seq('sql', '`', repeat(choice($.sql_text, $.interpolation)), token.immediate('`')),
    sql_text: _ => token.immediate(choice(/([^`$\\]|\\.)+/, '$')),
    interpolation: $ => seq(
      token.immediate('${'),
      choice($._literal, seq('-', choice($.integer, $.number, $.duration, $.size)),
        seq($.identifier, repeat(seq('.', $.identifier)))),
      '}'
    ),
  }
});
