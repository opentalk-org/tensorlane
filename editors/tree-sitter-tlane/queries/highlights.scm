; Keywords

[
  "let"
  "type"
  "namespace"
  "project"
  "vars"
  "tune"
  "storage"
  "worker"
  "run"
  "op"
  "actor"
  "stream"
  "sql"
] @keyword

"fn" @keyword.function

"return" @keyword.return

"loop" @keyword.repeat

[
  "import"
  "from"
  "python"
  "as"
] @keyword.import

(from_clause
  "from" @keyword)

; Operators and punctuation

(tier) @operator

[
  "+"
  "-"
  "*"
  "/"
  "|"
  "?"
  "..."
  "@"
] @operator

[
  "("
  ")"
  "["
  "]"
  "{"
  "}"
] @punctuation.bracket

[
  ","
  "."
  ":"
  ";"
] @punctuation.delimiter

(sql_template
  "`" @punctuation.special)

(interpolation
  [
    "${"
    "}"
  ] @punctuation.special)

; Literals

(string) @string

(escape_sequence) @string.escape

(sql_template) @string.special

(path) @string.special.path

(module_import
  path: (string) @string.special.path)

(vars
  path: (string) @string.special.path)

(python_import
  source: (string) @string.special.path)

(integer) @number

(float) @number.float

[
  (size)
  (duration)
] @number

[
  (true)
  (false)
] @boolean

(none) @constant.builtin

(comment) @comment @spell

; Tables, columns and values

(identifier) @variable

(let_declaration
  pattern: (identifier) @variable)

(binding
  name: (identifier) @variable)

(field_identifier) @variable.member

(record_entry
  key: (field_identifier) @property)

(column
  pattern: (identifier) @variable.member)

(column
  pattern: (tuple_pattern
    (identifier) @variable.member))

(column
  pattern: (typed_pattern
    name: (identifier) @variable.member))

(parameters
  (identifier) @variable.parameter)

(argument
  name: (identifier) @variable.parameter)

(from_options
  name: (identifier) @variable.parameter)

(storage
  target: (target
    (identifier) @variable))

; Types

(type_identifier) @type

((type_identifier) @type.builtin
  (#any-of? @type.builtin
    "str" "int" "float" "bool" "bytes" "blob" "json" "tensor" "any" "list" "dict" "path" "date"
    "timestamp"))

(type_declaration
  (identifier) @type)

(type_declaration
  name: (identifier) @type.definition)

; `let docs $= Doc`: a root table of a declared type (types are capitalized).
((let_declaration
  value: (identifier) @type)
  (#match? @type "^[A-Z]"))

; Ops, functions and calls

(import_item
  name: (identifier) @function)

(import_item
  alias: (identifier) @function)

(op_declaration
  name: (identifier) @function)

(actor_declaration
  name: (identifier) @function)

(function_definition
  name: (identifier) @function)

(call_expression
  function: (identifier) @function.call)

(call_expression
  function: (field_expression
    field: (field_identifier) @function.method.call))

(op_declaration
  value: (call_expression
    function: (identifier) @constructor))

(actor_declaration
  value: (call_expression
    function: (identifier) @constructor))

(actor_expression
  class: (target
    (identifier) @constructor))

((call_expression
  function: (identifier) @function.builtin)
  (#any-of? @function.builtin "env" "secret" "from_parquet" "from_jsonl" "from_store" "Batch"))

(tune
  target: (target
    (identifier) @function))

(tune
  target: (target_list
    (target
      (identifier) @function)))

; Names of runs, workers, namespaces and modules

(run
  name: (identifier) @label)

(worker
  name: (identifier) @label)

(namespace
  name: (identifier) @module)

(module_import
  alias: (identifier) @module)
