// A SQL range ends only at an unquoted interpolation or the template's
// closing backtick. Nested comments and matching dollar tags need more than
// a regular expression. Nothing persists across tokens or incremental edits.
#include "tree_sitter/parser.h"

enum Token { SQL_TEXT, ERROR_RECOVERY };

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

static void advance(TSLexer *lexer) { lexer->advance(lexer, false); }

static bool take(TSLexer *lexer, int32_t c) {
    if (lexer->lookahead != c) return false;
    advance(lexer);
    return true;
}

static bool inside(TSLexer *lexer) {
    return lexer->lookahead != '`' && !lexer->eof(lexer);
}

// Template escapes protect the delimiter. Ordinary SQL strings use doubled
// quotes, while E'...' strings additionally interpret backslash escapes.
static void character(TSLexer *lexer) {
    bool slash = lexer->lookahead == '\\';
    advance(lexer);
    if (slash && (lexer->lookahead == '`' || lexer->lookahead == '\\')) advance(lexer);
}

static void quoted(TSLexer *lexer, int32_t quote, bool escapes) {
    while (inside(lexer)) {
        if (take(lexer, quote)) {
            if (!take(lexer, quote)) return;
        } else if (escapes && take(lexer, '\\')) {
            if (!lexer->eof(lexer)) advance(lexer);
        } else {
            character(lexer);
        }
    }
}

static void block_comment(TSLexer *lexer) {
    unsigned depth = 1;
    while (depth && inside(lexer)) {
        if (take(lexer, '/')) {
            if (take(lexer, '*')) ++depth;
        } else if (take(lexer, '*')) {
            if (take(lexer, '/')) --depth;
        } else {
            character(lexer);
        }
    }
}

static bool word(int32_t c) {
    return c == '_' || (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') ||
           (c >= 'a' && c <= 'z') || c >= 128;
}

// The opening dollar has already been consumed. Store only its optional
// tag, never the quoted value. A mismatched closing tag can itself contain
// the start of the actual closing delimiter.
static bool dollar(TSLexer *lexer) {
    int32_t *tag = NULL;
    size_t count = 0, capacity = 0;
    while (word(lexer->lookahead)) {
        if (count == capacity) {
            if (capacity > SIZE_MAX / sizeof(*tag) / 2) {
                free(tag);
                return false;
            }
            capacity = capacity ? capacity * 2 : 16;
            int32_t *next = realloc(tag, capacity * sizeof(*tag));
            if (!next) {
                free(tag);
                return false;
            }
            tag = next;
        }
        tag[count++] = lexer->lookahead;
        advance(lexer);
    }
    if (take(lexer, '$')) {
        while (inside(lexer)) {
            if (!take(lexer, '$')) {
                character(lexer);
                continue;
            }
            size_t i = 0;
            while (i < count && take(lexer, tag[i])) ++i;
            if (i == count && take(lexer, '$')) break;
        }
    }
    free(tag);
    return true;
}

bool tree_sitter_tlane_external_scanner_scan(void *payload, TSLexer *lexer, const bool *valid) {
    (void)payload;
    if (!valid[SQL_TEXT] || valid[ERROR_RECOVERY]) return false;
    lexer->result_symbol = SQL_TEXT;
    bool any = false;
    while (inside(lexer)) {
        int32_t c = lexer->lookahead;
        if (c == '$') {
            lexer->mark_end(lexer);
            advance(lexer);
            if (lexer->lookahead == '{') return any;
            if (!dollar(lexer)) return false;
        } else if (take(lexer, '-')) {
            if (take(lexer, '-')) {
                while (inside(lexer) && lexer->lookahead != '\n') character(lexer);
            }
        } else if (take(lexer, '/')) {
            if (take(lexer, '*')) block_comment(lexer);
        } else if (take(lexer, '\'') || take(lexer, '"')) {
            quoted(lexer, c, false);
        } else if (word(c)) {
            advance(lexer);
            if ((c == 'e' || c == 'E') && take(lexer, '\'')) {
                quoted(lexer, '\'', true);
            } else {
                while (word(lexer->lookahead)) advance(lexer);
            }
        } else {
            character(lexer);
        }
        any = true;
    }
    lexer->mark_end(lexer);
    return any;
}
