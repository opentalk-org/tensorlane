//! Explicit references to owner-supplied system columns decide whether a
//! query needs writer labels, which in turn disables partitioned reads.
use datafusion::sql::sqlparser::ast;

/// Explicit references to owner-supplied system columns. Only column
/// references count: an output alias, table alias, function name, literal or
/// comment cannot request writer labels. A reference to a local alias that
/// happens to use a system name still counts: it costs partitioned reads and
/// is refused on a shared-table read, but never drops a needed label.
#[derive(Default)]
pub(super) struct System {
    pub writers: bool,
    pub parents: bool,
    /// `_id` itself, or a parent link rendered from the parent's `_id`.
    pub identities: bool,
}

impl System {
    // Identifier normalization is disabled, so matching is exact.
    pub fn column(&mut self, name: &ast::Ident) {
        match name.value.as_str() {
            "_source" | "_job" | "_call" => self.writers = true,
            "_parent" | "_cursor" => {
                self.parents = true;
                self.identities = true;
            }
            "_id" => self.identities = true,
            _ => {}
        }
    }

    // Wildcard options name input columns without an expression node.
    pub fn wildcard(&mut self, options: &ast::WildcardAdditionalOptions) {
        use ast::{ExcludeSelectItem as Exclude, RenameSelectItem as Rename};
        let excluded = match &options.opt_exclude {
            Some(Exclude::Single(name)) => std::slice::from_ref(name),
            Some(Exclude::Multiple(names)) => names.as_slice(),
            None => &[],
        };
        excluded
            .iter()
            .flat_map(|name| &name.0)
            .filter_map(|part| part.as_ident())
            .for_each(|id| self.column(id));
        if let Some(except) = &options.opt_except {
            std::iter::once(&except.first_element)
                .chain(&except.additional_elements)
                .for_each(|id| self.column(id));
        }
        let renamed = match &options.opt_rename {
            Some(Rename::Single(item)) => std::slice::from_ref(item),
            Some(Rename::Multiple(items)) => items.as_slice(),
            None => &[],
        };
        renamed.iter().for_each(|item| self.column(&item.ident));
    }

    // USING names columns without an expression node.
    pub fn joins(&mut self, joins: &[ast::Join]) {
        for join in joins {
            use ast::{JoinConstraint::Using, JoinOperator as J};
            let (J::Join(Using(names))
            | J::Inner(Using(names))
            | J::Left(Using(names))
            | J::LeftOuter(Using(names))
            | J::Right(Using(names))
            | J::RightOuter(Using(names))
            | J::FullOuter(Using(names))
            | J::CrossJoin(Using(names))
            | J::Semi(Using(names))
            | J::LeftSemi(Using(names))
            | J::RightSemi(Using(names))
            | J::Anti(Using(names))
            | J::LeftAnti(Using(names))
            | J::RightAnti(Using(names))) = &join.join_operator
            else {
                continue;
            };
            for name in names {
                name.0.iter().filter_map(|part| part.as_ident()).for_each(|id| self.column(id));
            }
        }
    }
}
