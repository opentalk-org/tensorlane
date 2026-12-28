//! Named windows, written out where they are used. DataFusion finds a name
//! only as `OVER w` in the select list. It drops the one in `OVER (w ORDER BY
//! x)` without an error.
use datafusion::sql::sqlparser::ast::{
    Expr, Ident, NamedWindowDefinition, NamedWindowExpr, Query, Select, SetExpr, VisitMut, VisitorMut,
    WindowSpec, WindowType,
};
use std::ops::ControlFlow;
use tl_core::{Error, Result, invalid};

pub(super) fn expand(query: &mut Query) -> Result<()> {
    match query.visit(&mut Expand) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

struct Expand;

impl VisitorMut for Expand {
    type Break = Error;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Error> {
        let Query { body, order_by, .. } = query;
        if let SetExpr::Select(select) = body.as_mut() {
            let mut uses = match definitions(select) {
                Ok(windows) => Uses { windows, nested: 0 },
                Err(error) => return ControlFlow::Break(error),
            };
            select.visit(&mut uses)?;
            order_by.visit(&mut uses)?;
        }
        ControlFlow::Continue(())
    }
}

type Windows = Vec<(Ident, WindowSpec)>;

/// The windows of one SELECT without references to each other.
fn definitions(select: &mut Select) -> Result<Windows> {
    let mut windows = Windows::new();
    for NamedWindowDefinition(name, window) in std::mem::take(&mut select.named_window) {
        let window = match window {
            NamedWindowExpr::NamedWindow(base) => find(&windows, &base)?.clone(),
            NamedWindowExpr::WindowSpec(window) => complete(&windows, window)?,
        };
        windows.push((name, window));
    }
    Ok(windows)
}

fn find<'a>(windows: &'a Windows, name: &Ident) -> Result<&'a WindowSpec> {
    let text = |id: &Ident| match id.quote_style {
        Some(_) => id.value.clone(),
        None => id.value.to_ascii_lowercase(),
    };
    let found = windows.iter().find(|(id, _)| text(id) == text(name));
    found
        .map(|(_, window)| window)
        .ok_or_else(|| invalid(format!("SQL: window {name} is not defined before its use")))
}

/// `window` with the clauses of the one it builds on, as PostgreSQL does.
fn complete(windows: &Windows, mut window: WindowSpec) -> Result<WindowSpec> {
    let Some(name) = window.window_name.take() else { return Ok(window) };
    let base = find(windows, &name)?;
    if !window.partition_by.is_empty() {
        return Err(invalid(format!("SQL: PARTITION BY belongs to the definition of window {name}")));
    }
    if !window.order_by.is_empty() && !base.order_by.is_empty() {
        return Err(invalid(format!("SQL: window {name} already has an ORDER BY")));
    }
    if base.window_frame.is_some() {
        return Err(invalid(format!("SQL: window {name} has a frame, use it as OVER {name}")));
    }
    window.partition_by.clone_from(&base.partition_by);
    if window.order_by.is_empty() {
        window.order_by.clone_from(&base.order_by);
    }
    Ok(window)
}

/// Replaces the names in the expressions of one SELECT.
struct Uses {
    windows: Windows,
    /// A query inside it has windows of its own.
    nested: usize,
}

impl VisitorMut for Uses {
    type Break = Error;

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.nested += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.nested -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Error> {
        if let Expr::Function(call) = expr
            && self.nested == 0
        {
            let window = match call.over.take() {
                Some(WindowType::NamedWindow(name)) => find(&self.windows, &name).cloned(),
                Some(WindowType::WindowSpec(window)) => complete(&self.windows, window),
                None => return ControlFlow::Continue(()),
            };
            match window {
                Ok(window) => call.over = Some(WindowType::WindowSpec(window)),
                Err(error) => return ControlFlow::Break(error),
            }
        }
        ControlFlow::Continue(())
    }
}
