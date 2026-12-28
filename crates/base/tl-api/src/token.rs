//! What a token allows, and the pure check whether it allows an operation.
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result, Set, invalid};

mod needs;
pub use needs::changes;
pub use tl_run::Limits;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Permission {
    Read,
    Edit,
    Run,
    Code,
    Call,
    Branches,
    Services,
    UseSecret,
    ReadSecret,
    Secrets,
    Storage,
    Workers,
    Screen,
    Delete,
}

impl Permission {
    pub const ALL: [Permission; 14] = {
        use Permission::*;
        [
            Read, Edit, Run, Code, Call, Branches, Services, UseSecret, ReadSecret, Secrets, Storage,
            Workers, Screen, Delete,
        ]
    };

    pub fn name(self) -> &'static str {
        use Permission::*;
        match self {
            Read => "read",
            Edit => "edit",
            Run => "run",
            Code => "code",
            Call => "call",
            Branches => "branches",
            Services => "services",
            UseSecret => "use-secret",
            ReadSecret => "read-secret",
            Secrets => "secrets",
            Storage => "storage",
            Workers => "workers",
            Screen => "screen",
            Delete => "delete",
        }
    }

    pub fn parse(name: &str) -> Result<Self> {
        Self::ALL.into_iter().find(|p| p.name() == name).ok_or_else(|| {
            let known = Self::ALL.map(Self::name).join(", ");
            invalid(format!("unknown permission {name:?}, expected one of {known}"))
        })
    }

    /// Whether it can be limited to named tables, targets, actors or secrets.
    pub fn narrows(self) -> bool {
        use Permission::*;
        matches!(self, Read | Edit | Run | Call | UseSecret | ReadSecret)
    }
}

/// None allows every item.
pub type Items = Option<Set<String>>;

/// Everything one token allows. An empty `allow` allows nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Access {
    pub allow: Map<Permission, Items>,
    /// Branch names, or prefixes ending in `*`. None allows every branch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branches: Option<Set<String>>,
    /// Web pages that may use it, by exact origin.
    #[serde(skip_serializing_if = "Set::is_empty")]
    pub origins: Set<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at_s: Option<u64>,
    pub limits: Limits,
}

fn denied(message: impl Into<String>) -> Error {
    Error::PermissionDenied(message.into())
}

impl Access {
    pub fn everything() -> Self {
        Self::of(&Permission::ALL)
    }

    fn of(permissions: &[Permission]) -> Self {
        Access { allow: permissions.iter().map(|p| (*p, None)).collect(), ..Default::default() }
    }

    /// A named starting list.
    pub fn preset(name: &str) -> Result<Self> {
        use Permission::*;
        Ok(match name {
            "viewer" => Self::of(&[Read]),
            "client" => Self::of(&[Read, Run, Code]),
            "editor" => Self::of(&[Read, Edit, Run, Call]),
            "developer" => Self::of(&[Read, Edit, Run, Call, Code, Branches, Services, Screen]),
            "admin" => Self::everything(),
            "worker" => Self::of(&[Workers]),
            _ => {
                return Err(invalid(format!(
                    "unknown preset {name:?}, expected viewer, client, editor, developer, admin or worker"
                )));
            }
        })
    }

    /// Allow `permission`, for one item or for all of them. Both together
    /// mean all.
    pub fn grant(&mut self, permission: Permission, item: Option<String>) {
        let known = self.allow.entry(permission).or_insert_with(|| Some(Set::new()));
        match (known, item) {
            (Some(items), Some(item)) => {
                items.insert(item);
            }
            (known, None) => *known = None,
            (None, Some(_)) => {}
        }
    }

    /// Allow what a preset does as well.
    pub fn add(&mut self, preset: &str) -> Result<()> {
        for permission in Self::preset(preset)?.allow.into_keys() {
            self.grant(permission, None);
        }
        Ok(())
    }

    pub fn check(&self) -> Result<()> {
        for (permission, items) in &self.allow {
            let Some(items) = items else { continue };
            if !permission.narrows() {
                return Err(invalid(format!("{} cannot be limited to names", permission.name())));
            }
            if items.is_empty() || items.len() > 1024 || items.iter().any(|i| i.is_empty() || i.len() > 512) {
                return Err(invalid(format!("{} needs 1 to 1024 names", permission.name())));
            }
        }
        // New code reads any table, so a narrower token would only look safe.
        if self.allow.contains_key(&Permission::Code) && self.allow.get(&Permission::Read) != Some(&None) {
            return Err(invalid("code requires read without a list of tables"));
        }
        if let Some(branches) = &self.branches {
            let name = |b: &str| b.strip_suffix('*').unwrap_or(b).to_owned();
            if branches.is_empty() || branches.iter().any(|b| b.is_empty() || name(b).contains('*')) {
                return Err(invalid("a branch pattern is a name, or a prefix that ends in *"));
            }
        }
        for origin in &self.origins {
            let rest = origin.strip_prefix("https://").or_else(|| origin.strip_prefix("http://"));
            let host = rest.filter(|host| !host.is_empty() && host.len() <= 2048);
            if !host.is_some_and(|h| h.bytes().all(|b| b.is_ascii_alphanumeric() || b".-:[]_".contains(&b))) {
                return Err(invalid(format!("{origin:?} is not an exact web origin such as https://a.com")));
            }
        }
        if let Some((name, _)) = self.limits.each().into_iter().find(|(_, limit)| *limit == Some(0)) {
            return Err(invalid(format!("limit {name} must be positive")));
        }
        Ok(())
    }

    /// Whether this token has `permission` for `item`. No item asks for all.
    pub fn has(&self, permission: Permission, item: Option<&str>) -> bool {
        match (self.allow.get(&permission), item) {
            (Some(None), _) => true,
            (Some(Some(items)), Some(item)) => items.contains(item),
            (Some(Some(_)), None) | (None, _) => false,
        }
    }

    /// Whether it allows this and nothing else.
    pub fn only(&self, permission: Permission) -> bool {
        self.allow.keys().eq([&permission])
    }

    pub fn require(&self, permission: Permission, item: Option<&str>) -> Result<()> {
        if self.has(permission, item) {
            return Ok(());
        }
        let of = item.map(|item| format!(" for {item}")).unwrap_or_default();
        Err(denied(format!("this token does not allow {}{of}", permission.name())))
    }

    pub fn branch(&self, branch: &str) -> Result<()> {
        match &self.branches {
            Some(allowed) if !allowed.iter().any(|pattern| tl_run::covers(pattern, branch)) => {
                Err(denied(format!("this token does not allow branch {branch}")))
            }
            _ => Ok(()),
        }
    }

    /// Whether it may list, create and revoke tokens: one with any limit
    /// could make another without it.
    pub fn manages(&self) -> Result<()> {
        if *self == Self::everything() {
            return Ok(());
        }
        Err(denied("only an admin token without limits manages tokens"))
    }

    pub fn expired(&self, now_s: u64) -> bool {
        self.expires_at_s.is_some_and(|at| at <= now_s)
    }
}

impl crate::SchemaApp {
    /// What the token of a declared app allows.
    pub fn access(&self) -> Access {
        // One app must not slow the project down for everyone else.
        let limits = Limits {
            requests_per_s: Some(100),
            rows: Some(10_000),
            bytes: Some(32 << 20),
            upload_bytes_per_min: Some(512 << 20),
        };
        let origins = self.allowed_origins.iter().cloned().collect();
        let mut access = Access { origins, limits, ..Default::default() };
        for (permission, items) in [
            (Permission::Read, &self.read),
            (Permission::Edit, &self.write),
            (Permission::Call, &self.actors),
            (Permission::ReadSecret, &self.secrets),
        ] {
            for item in items {
                access.grant(permission, Some(item.clone()));
            }
        }
        access
    }
}

/// One stored token, without its secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Token {
    pub id: String,
    pub name: String,
    pub access: Access,
    pub created_at_s: u64,
}

/// Only the local account and an unlimited `admin` token manage tokens, so
/// no token can make a stronger one.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Tokens {
    List,
    Create {
        name: String,
        /// A starting list that `access` adds to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preset: Option<String>,
        #[serde(default)]
        access: Box<Access>,
    },
    /// By ID, or by name for every token of that name.
    Revoke {
        token: String,
    },
}

/// A project's secrets. Only `Get` answers with a value.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Secrets {
    List,
    Get { name: String },
    Set { name: String, value: String },
    Remove { name: String },
}

#[cfg(test)]
mod tests;
