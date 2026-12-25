// Named nodes describe source syntax. Name, import and schema resolution
// belong to the full-repository compiler behind tl lsp.
const comma = rule => seq(rule, repeat(seq(',', rule)));
const trailing = rule => seq(comma(rule), optional(','));
// Columns and tune options can follow another expression without a comma.
// Keep both parses until the token after pick or omit distinguishes a
// new binding (= or :) from a projection ({). Calls still accept pick(x).
const bindingName = $ => choice(
  $.identifier, alias('pick', $.identifier), alias('omit', $.identifier),
  alias('store', $.identifier), alias('disk', $.identifier)
);
const digits = /[0-9](_?[0-9])*/;
// @order compares the decoded JSON string, including escaped ASCII letters.
const jsonWord = word => seq('"', ...[...word].map(letter => {
  const hex = letter.charCodeAt(0).toString(16).padStart(4, '0');
  return choice(letter, '\\u' + hex, '\\u' + hex.toUpperCase());
}), '"');
const operators = [
  ['||'], ['&&'], ['==', '!='], ['<', '<=', '>', '>='], ['+', '-'], ['*', '/']
];

module.exports = grammar({
  name: 'tlane',
  externals: $ => [$.sql_text, $._error_recovery],
  extras: $ => [/\s/, $.comment],
  word: $ => $.identifier,
  conflicts: $ => [
    [$._postfix, $.call], [$.scope], [$._expr, $.projection]
  ],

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
    type: $ => seq(choice(
      $._element,
      seq(alias('list', $.primitive_type), '[', alias($.list_element, $.type), ']')
    ), optional('?')),
    list_element: $ => seq($._element, optional('?')),
    _element: $ => choice(
      $.primitive_type, $.identifier,
      seq(alias('tensor', $.primitive_type), optional(seq('[', $.identifier, ',', comma($.integer), ']')))
    ),
    primitive_type: _ => choice('int', 'str', 'float', 'bool', 'bytes', 'blob', 'timestamp'),

    external: $ => seq(
      'external', field('name', $.identifier), ':',
      choice(field('type', $.record_name), seq('{', repeat1($.field), '}'))
    ),
    record_name: $ => seq($.identifier, repeat(seq('.', $.identifier))),
    _binding: $ => choice($.let_binding, $.op_binding, $.actor_binding),
    let_binding: $ => seq(optional(choice('temp', 'store', 'disk')), 'let', choice($.pattern, $.alternatives), '=', field('value', $._expr)),
    op_binding: $ => seq('op', field('name', $.identifier), '=', field('value', $._expr)),
    actor_binding: $ => seq(optional('deterministic'), 'actor', field('name', $.identifier), '=', $._expr),
    pattern: $ => choice(
      seq(field('name', bindingName($)), optional(seq(':', field('type', $.type)))),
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

    extend: $ => seq(field('source', $._postfix), 'extend', '{', repeat1($.column), '}'),
    projection: $ => seq(
      field('source', $._postfix),
      choice(
        seq(field('operator', 'pick'), '{',
          trailing(seq(
            field('column', $.identifier),
            optional(field('optional', '?')),
            optional(seq('as', field('alias', $.identifier)))
          )), '}'),
        seq(field('operator', 'omit'), '{', trailing(field('column', $.identifier)), '}')
      )
    ),
    column: $ => seq(optional(choice('temp', 'store', 'disk')), $.pattern, '=', field('value', $._expr)),
    loop: $ => seq(
      'loop', choice(
        seq('(', alias($.iteration_limit, $.option), optional(','), ')', optional($._until)),
        $._until
      ),
      '{', repeat($._binding), optional($.return_statement), '}'
    ),
    iteration_limit: $ => seq(field('key', alias('max_iters', $.identifier)), '=', field('value', $.integer)),
    _until: $ => seq('until', field('condition', $._expr)),
    option: $ => seq(field('key', choice($.identifier, 'key')), '=', field('value', $._expr)),
    tune_option: $ => seq(field('key', choice(bindingName($), 'key')), '=', field('value', $._expr)),
    tune: $ => seq(
      'tune', choice('*', comma($.target)), '{', repeat1(seq(alias($.tune_option, $.option), optional(','))), '}'
    ),
    target: $ => seq($.identifier, repeat(seq('.', choice($.identifier, '*')))),

    _expr: $ => choice($._postfix, $.unary, $.binary),
    _postfix: $ => choice(
      $.extend, $.projection, $.loop, $._literal, $.identifier, $.group, $.tuple, $.record, $.list, $.sql_template,
      $.call, $.member, $.version, $.secret, $.side_input
    ),
    group: $ => seq('(', $._expr, ')'),
    unary: $ => prec(7, seq(field('operator', choice('!', '-')), $._expr)),
    binary: $ => choice(...operators.map((ops, i) => prec.left(i + 1, seq(
      field('left', $._expr), field('operator', ops.length === 1 ? ops[0] : choice(...ops)), field('right', $._expr)
    )))),
    member: $ => seq(
      field('object', choice($.identifier, $.member)), '.', field('property', choice($.identifier, '*'))
    ),

    version: $ => seq(
      choice($.identifier, $.member, $.call, $.version), '@', choice($.identifier, $.string)
    ),
    call: $ => seq(field('function', choice($.identifier, $.member)), $.arguments),
    arguments: $ => seq('(', optional(seq(
      choice(
        seq(
          choice(comma($.option), seq(comma($._expr), repeat(seq(',', $.option)))),
          optional($.scope), repeat(seq(',', $.invocation_option))
        ),
        comma($.invocation_option)
      ), optional(',')
    )), ')'),
    invocation_option: $ => seq('@', choice(
      seq('batch', choice('=', '<='), $.integer),
      seq('ranks', '=', $.integer),
      seq('order', '=', alias(token(choice(jsonWord('input'), jsonWord('ready'))), $.string)),
      seq('key', '=', choice($.string, seq('[', trailing($.string), ']')))
    )),
    scope: $ => choice(
      seq('group', choice('all', seq('by', comma($.group_column)))),
      seq('cogroup', choice('all', seq('by', $.equality, repeat(seq('and', $.equality)))))
    ),
    group_column: $ => seq($.identifier, repeat1(seq('.', field('property', $.identifier)))),
    equality: $ => seq($.group_column, repeat1(seq('==', $.group_column))),
    secret: $ => seq('secret', '(', $.string, optional(','), ')'),
    side_input: $ => seq(
      choice('broadcast', 'latest'), '(', choice($.identifier, alias($.side_member, $.member)), optional(','), ')'
    ),
    side_member: $ => seq(
      field('object', choice($.identifier, alias($.side_member, $.member))), '.', field('property', $.identifier)
    ),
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
    duration: _ => token(seq(digits, optional(seq('.', digits)), optional(seq(/[eE][+-]?/, digits)),
      choice('ms', 's', 'm', 'h'))),
    size: _ => token(seq(digits, optional(seq('.', digits)), choice('KB', 'MB', 'GB'))),
    string: _ => token(/"([^"\\\x00-\x1f]|\\(["\\\/bfnrt]|u[0-9a-fA-F]{4}))*"/),
    boolean: _ => choice('true', 'false'),
    none: _ => 'none',

    sql_template: $ => seq('sql', '`', repeat(choice($.sql_text, $.interpolation)), token.immediate('`')),
    interpolation: $ => seq(
      token.immediate('${'),
      choice($._literal, seq('-', choice($.integer, $.number, $.duration, $.size)),
        seq($.identifier, repeat(seq('.', $.identifier)))),
      '}'
    ),
  }
});
