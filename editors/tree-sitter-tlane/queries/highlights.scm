(identifier) @variable
(comment) @comment
(string) @string
[(number) (integer) (duration) (size)] @number
[(boolean) (none)] @constant.builtin

["from" "import" "as" "pkg" "type" "let" "external" "extend" "pick" "omit" "temp" "store" "disk" "key" "op" "actor"
 "deterministic" "fn" "return" "loop" "until" "tune" "sql"
 "all" "by" "group" "cogroup" "and" "batch" "order" "ranks"] @keyword
(group_column property: (identifier) @property)
(projection column: (identifier) @property)
(projection alias: (identifier) @property)
["secret" "broadcast" "latest"] @function.builtin
["=" "|" "..." "@" "?"] @operator
(equality "==" @operator)
(invocation_option "<=" @operator)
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
(record_name (identifier) @type)
(external name: (identifier) @variable)
(field name: (identifier) @property)
(property key: (identifier) @property)
(option key: (identifier) @property)
(target (identifier) @variable)
(pattern name: (identifier) @variable)
(alternative name: (identifier) @variable)
(column (pattern name: (identifier) @property))
(member property: (identifier) @property)
(function name: (identifier) @function)
(op_binding name: (identifier) @function)
(actor_binding name: (identifier) @function)
(call function: (identifier) @function)
(call function: (member property: (identifier) @function))
(interpolation ["${" "}"] @punctuation.special)
(interpolation (identifier) @variable)
