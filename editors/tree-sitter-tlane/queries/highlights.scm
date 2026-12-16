(identifier) @variable
(comment) @comment
(string) @string
[(number) (integer) (duration) (size)] @number
[(boolean) (none)] @constant.builtin

["from" "import" "as" "pkg" "type" "let" "temp" "key" "op" "actor"
 "deterministic" "fn" "return" "loop" "until" "tune" "sql"] @keyword
["secret" "stream"] @function.builtin
["=" "|" "..." "@" "?"] @operator
(binary operator: _ @operator)
(unary operator: _ @operator)
["," ":" "."] @punctuation.delimiter
["(" ")" "[" "]" "{" "}" "`"] @punctuation.bracket

(module_import alias: (identifier) @module)
(import_name (identifier) @function)
(record_type name: (identifier) @type)
(union_type (identifier) @type)
(type (identifier) @type)
(primitive_type) @type.builtin
(typed_table type: (identifier) @type)
(field name: (identifier) @property)
(property key: (identifier) @property)
(option key: (identifier) @property)
(target (identifier) @variable)
(pattern name: (identifier) @variable)
(column (pattern name: (identifier) @property))
(member property: (identifier) @property)
(port name: (identifier) @type)
(function name: (identifier) @function)
(op_binding name: (identifier) @function)
(actor_binding name: (identifier) @function)
(call function: (identifier) @function)
(call function: (member property: (identifier) @function))
(interpolation ["${" "}"] @punctuation.special)
(interpolation (identifier) @variable)
