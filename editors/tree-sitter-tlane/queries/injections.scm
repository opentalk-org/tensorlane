; The text of a sql`…` template is SQL; the ${…} interpolations stay tlane.
((sql_template) @injection.content
  (#set! injection.language "sql")
  (#offset! @injection.content 0 1 0 -1))

((comment) @injection.content
  (#set! injection.language "comment"))
