// External tokens the grammar can't express with regular tokens:
//   _call_open  a `(` on the same line as the token before it, which makes a call. On a new line
//               it starts something else, such as a tuple pattern `(a, b) $= f(x)` in a table
//               block (the same rule as parse_postfix in crates/fg-lane/src/parse_expr.rs).
//   _sql_chars  raw text of a sql`…` template up to the next backtick or `${`, so `#`, `//` and
//               whitespace inside SQL aren't read as comments or skipped.

#include "tree_sitter/parser.h"

enum TokenType { CALL_OPEN, SQL_CHARS };

void *tree_sitter_tlane_external_scanner_create(void) { return NULL; }
void tree_sitter_tlane_external_scanner_destroy(void *payload) { (void)payload; }
unsigned tree_sitter_tlane_external_scanner_serialize(void *payload, char *buffer) {
  (void)payload;
  (void)buffer;
  return 0;
}
void tree_sitter_tlane_external_scanner_deserialize(void *payload, const char *buffer, unsigned length) {
  (void)payload;
  (void)buffer;
  (void)length;
}

static bool scan_sql_chars(TSLexer *lexer) {
  bool any = false;
  for (;;) {
    if (lexer->eof(lexer) || lexer->lookahead == '`') {
      break;
    }
    if (lexer->lookahead == '$') {
      lexer->mark_end(lexer);
      lexer->advance(lexer, false);
      if (lexer->lookahead == '{') {
        if (any) {
          lexer->result_symbol = SQL_CHARS;
          return true;
        }
        return false;
      }
      any = true;
      continue;
    }
    lexer->advance(lexer, false);
    any = true;
  }
  lexer->mark_end(lexer);
  lexer->result_symbol = SQL_CHARS;
  return any;
}

bool tree_sitter_tlane_external_scanner_scan(void *payload, TSLexer *lexer, const bool *valid_symbols) {
  (void)payload;
  // Error recovery marks every token valid; let the regular lexer handle it.
  if (valid_symbols[CALL_OPEN] && valid_symbols[SQL_CHARS]) {
    return false;
  }
  if (valid_symbols[SQL_CHARS]) {
    return scan_sql_chars(lexer);
  }
  if (valid_symbols[CALL_OPEN]) {
    while (lexer->lookahead == ' ' || lexer->lookahead == '\t' || lexer->lookahead == '\r') {
      lexer->advance(lexer, true);
    }
    if (lexer->lookahead == '(') {
      lexer->advance(lexer, false);
      lexer->result_symbol = CALL_OPEN;
      return true;
    }
  }
  return false;
}
