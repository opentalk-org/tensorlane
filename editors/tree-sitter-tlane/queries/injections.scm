; Only literal ranges belong to SQL. Spliced identifiers stay in Tensorlane.
((sql_template (sql_text) @injection.content)
 (#set! injection.language "sql")
 (#set! injection.combined))
