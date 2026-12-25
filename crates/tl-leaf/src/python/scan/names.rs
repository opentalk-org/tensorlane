//! Whose object a name or an expression inside a statement stands for.
use super::effects::created;
use super::*;

/// The module global an object belongs to, and whether a call returned it.
/// `json.JSONEncoder` is part of `json`, `getcontext()` something it made or
/// may still hold.
pub(in crate::python) type Owner = (String, bool);

impl Scan<'_> {
    pub(super) fn read(&mut self, name: &str) {
        if self.is_local(name) {
            self.local_refs.insert(name.to_owned());
            return;
        }
        // Python calls `__x` in the body of a class `A` `_A__x`.
        let private = self.classes.last().filter(|_| name.starts_with("__") && !name.ends_with("__"));
        let private = private.map(|class| format!("_{}{name}", class.trim_start_matches('_')));
        for name in private.into_iter().chain([name.to_owned()]) {
            if self.deferred == 0 {
                self.eager.insert(name.clone());
            }
            if self.handing {
                self.handed.insert(name.clone());
            }
            if self.constructing > 0 {
                self.constructs.insert(name.clone());
            }
            self.refs.insert(name);
        }
    }

    /// Count the uses of a global, and take back those that only read one of
    /// its members. `m.__dict__` and its like can reach every member.
    pub(super) fn member(&mut self, expr: &Expr) {
        let (name, count, member) = match expr {
            Expr::Name(n) => (n, 1, None),
            Expr::Attribute(a) if matches!(a.ctx, ast::ExprContext::Load) && !a.attr.starts_with("__") => {
                let Expr::Name(n) = a.value.as_ref() else { return };
                (n, -1, Some(a.attr.to_string()))
            }
            _ => return,
        };
        if !self.is_local(name.id.as_str()) {
            self.join_members(Map::from([(name.id.to_string(), (count, member.into_iter().collect()))]));
        }
    }

    pub(super) fn join_members(&mut self, other: Map<String, (i32, Set<String>)>) {
        for (name, (count, members)) in other {
            let known = self.members.entry(name).or_default();
            known.0 += count;
            known.1.extend(members);
        }
    }

    pub(super) fn take_members(&mut self) -> Map<String, Option<Set<String>>> {
        let members = std::mem::take(&mut self.members).into_iter();
        members.map(|(name, (count, members))| (name, (count == 0).then_some(members))).collect()
    }

    /// Whether `expr` is or belongs to an object that outlives this scope.
    pub(super) fn shared(&self, expr: &Expr) -> bool {
        self.owner(expr).is_some()
    }

    pub(super) fn owner(&self, expr: &Expr) -> Option<Owner> {
        match expr {
            Expr::Name(n) if self.is_local(n.id.as_str()) => {
                self.home(n.id.as_str())?.aliases.get(n.id.as_str()).cloned()
            }
            Expr::Name(n) => (!self.assigns_member(n.id.as_str())).then(|| (n.id.to_string(), false)),
            Expr::Attribute(a) => self.owner(&a.value),
            Expr::Subscript(s) => self.owner(&s.value),
            Expr::Call(c) => {
                let class =
                    matches!(c.func.as_ref(), Expr::Attribute(a) if a.attr.starts_with(char::is_uppercase));
                (!class && created(expr).is_none()).then_some(())?;
                Some((self.owner(&c.func)?.0, true))
            }
            _ => None,
        }
    }

    /// Remember that `x = json.JSONEncoder` in a function names no new object.
    pub(super) fn alias(&mut self, target: &Expr, value: &Expr) {
        let Expr::Name(n) = target else { return };
        if !self.is_local(n.id.as_str()) {
            return;
        }
        if let Some(owner) = self.owner(value)
            && let Some(at) = self.locals.iter().rposition(|scope| scope.bound.contains(n.id.as_str()))
        {
            self.locals[at].aliases.insert(n.id.to_string(), owner);
        }
    }

    /// Whether `name` is an argument of the enclosing function.
    pub(super) fn argument(&self, name: &str) -> bool {
        self.is_local(name) && self.home(name).is_some_and(|scope| scope.arguments.contains(name))
    }

    /// The scope that binds a local name.
    fn home(&self, name: &str) -> Option<&Scope> {
        self.locals.iter().rev().find(|scope| scope.bound.contains(name))
    }
}
