//! Source provenance of fn expansion, recorded by the compiler itself.
//!
//! Every expansion scope (`"{file}\0{n}"`) remembers the caller statement that
//! opened it. While lowering, the compiler keeps a stack of the statements it
//! is lowering: a let binding, an extend column or an op declaration. When a
//! node is emitted, the scope chain from its site up to a module yields one
//! frame per fn call, outermost first. A frame's `body` is the statement inside
//! that fn which produced the node at that level: the emitting statement for
//! the innermost call and the nested call statement for each outer one.
//!
//! Spans are presentation data. They are written only to the source map and
//! never reach an op hash, call key or any other fingerprint.
use crate::syntax::Span;
use crate::{Compiler, Map, NodeId, Result, invalid, physical, split};
use tl_graph::{ExpansionFrame, SourceSpan};

/// One scope opened by a fn call or a loop body.
pub struct Expansion {
    /// The scope that contains the call.
    pub caller: String,
    pub opened: Opened,
    /// The statement in `caller` that opened this scope.
    pub call: Span,
}

pub enum Opened {
    /// The expanded fn's symbol.
    Function(String),
    /// The loop's name.
    Loop(String),
}

#[derive(Default)]
pub struct Expansions {
    pub scopes: Map<String, Expansion>,
    /// Statements being lowered, innermost last. An emitted node or a
    /// synthetic argument belongs to the top one.
    statements: Vec<Span>,
}

impl Expansions {
    /// The graph that owns a node emitted in `scope`: the module or loop body
    /// that contains the outermost enclosing fn call.
    pub fn owner<'a>(&'a self, mut scope: &'a str) -> &'a str {
        while let Some(Expansion { caller, opened: Opened::Function(_), .. }) = self.scopes.get(scope) {
            scope = caller;
        }
        scope
    }

    /// The loop whose body contains `scope`, also behind calls of a fn.
    pub fn enclosing_loop<'a>(&'a self, scope: &'a str) -> Option<&'a str> {
        match &self.scopes.get(self.owner(scope))?.opened {
            Opened::Loop(name) => Some(name),
            Opened::Function(_) => None,
        }
    }

    pub fn statement(&self) -> Result<Span> {
        self.statements.last().copied().ok_or_else(|| invalid("no statement is being lowered"))
    }
}

impl Compiler<'_> {
    /// Lower within `span`. The stack is restored on success and on failure,
    /// so a recovered error cannot attribute later nodes to a stale statement.
    pub(crate) fn within<T>(&mut self, span: Span, lower: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.expansions.statements.push(span);
        let result = lower(self);
        self.expansions.statements.pop();
        result
    }

    /// Record the fn calls that produced `id`, emitted for site `k`. A node
    /// shared by identical calls keeps the chain of its first emission.
    pub(crate) fn trace(&mut self, k: &str, id: &NodeId) -> Result<()> {
        let mut scope = split(k).0;
        if !self.expansions.scopes.contains_key(scope) || self.map.expansions.contains_key(id) {
            return Ok(());
        }
        let mut at = self.expansions.statement()?;
        let mut frames = Vec::new();
        while let Some(expansion) = self.expansions.scopes.get(scope) {
            // A loop body is not a call. Its statement is the loop binding.
            if let Opened::Function(function) = &expansion.opened {
                frames.push(ExpansionFrame {
                    function: split(function).1.into(),
                    call: located(&expansion.caller, expansion.call),
                    body: located(scope, at),
                });
            }
            at = expansion.call;
            scope = &expansion.caller;
        }
        if !frames.is_empty() {
            frames.reverse();
            self.map.expansions.insert(id.clone(), frames);
        }
        Ok(())
    }
}

fn located(scope: &str, span: Span) -> SourceSpan {
    SourceSpan { file: physical(scope).into(), start: span.start, end: span.end }
}
