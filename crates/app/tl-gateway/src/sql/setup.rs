//! Statements that clients send to set up a session. All of them ask for what holds anyway or change nothing here.
use super::guard::SqlGuardError;
use super::lexer::Token;

/// A statement about the session. It reads nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Setup {
    Begin,
    Start,
    Commit,
    Rollback,
    Set,
    Reset,
    Discard,
}

impl Setup {
    /// What tells a client that the statement is done.
    pub fn tag(self) -> &'static str {
        match self {
            Self::Begin => "BEGIN",
            Self::Start => "START TRANSACTION",
            Self::Commit => "COMMIT",
            Self::Rollback => "ROLLBACK",
            Self::Set => "SET",
            Self::Reset => "RESET",
            Self::Discard => "DISCARD ALL",
        }
    }
}

/// Each statement reads the head of its branch, which can move between two of them.
fn snapshot() -> SqlGuardError {
    SqlGuardError::unsupported(
        "a transaction keeps no snapshot here: use READ COMMITTED, or a token that is pinned to a commit",
    )
}

/// What is left of a statement.
struct Rest<'a>(&'a [Token<'a>]);

impl<'a> Rest<'a> {
    /// Go past these words, if they come next.
    fn take(&mut self, words: &str) -> bool {
        let mut rest = self.0;
        for word in words.split(' ') {
            match rest {
                [first, others @ ..] if first.is_word(word) => rest = others,
                _ => return false,
            }
        }
        self.0 = rest;
        true
    }

    fn symbol(&mut self, symbol: &str) -> bool {
        let found = self.0.first().is_some_and(|token| token.text == symbol);
        self.0 = &self.0[usize::from(found)..];
        found
    }

    /// The name of a setting in lower case. One of an extension has several parts.
    fn setting(&mut self) -> Option<String> {
        let mut name = String::new();
        loop {
            let (first, rest) = self.0.split_first()?;
            name += &first.name()?.to_ascii_lowercase();
            self.0 = rest;
            if !self.symbol(".") {
                return Some(name);
            }
            name.push('.');
        }
    }

    /// Everything that is left as values between commas, in lower case. `None` if anything is no plain value.
    fn values(&mut self) -> Option<Vec<String>> {
        let mut values = Vec::new();
        loop {
            let sign = if self.symbol("-") { "-" } else { "" };
            let (first, rest) = self.0.split_first()?;
            let value = format!("{sign}{}", first.value()?.to_ascii_lowercase());
            // Text can be a list too, as in 'ISO, MDY'.
            values.extend(value.split(',').map(|part| part.trim().to_owned()));
            self.0 = rest;
            if rest.is_empty() {
                return Some(values);
            }
            if !self.symbol(",") {
                return None;
            }
        }
    }

    /// Everything that is left as modes of a transaction, which is read-only in any case.
    fn modes(&mut self) -> Result<(), SqlGuardError> {
        while !self.0.is_empty() {
            if self.take("READ WRITE") {
                return Err(SqlGuardError::read_only("cannot set transaction read-write mode"));
            }
            let level = self.take("ISOLATION LEVEL");
            if level && (self.take("SERIALIZABLE") || self.take("REPEATABLE READ")) {
                return Err(snapshot());
            }
            let known: &[&str] = if level {
                &["READ COMMITTED", "READ UNCOMMITTED"]
            } else {
                &["READ ONLY", "DEFERRABLE", "NOT DEFERRABLE"]
            };
            if !known.iter().any(|mode| self.take(mode)) || self.symbol(",") && self.0.is_empty() {
                return Err(SqlGuardError::syntax("unknown transaction mode"));
            }
        }
        Ok(())
    }
}

/// The statement, if it is one about the session that may change nothing. `None` for any other.
pub(super) fn setup(tokens: &[Token<'_>]) -> Result<Option<Setup>, SqlGuardError> {
    if tokens.iter().any(|token| token.text == ";") {
        return Ok(None);
    }
    let mut rest = Rest(tokens);
    let found = if rest.take("BEGIN") {
        let _ = rest.take("WORK") || rest.take("TRANSACTION");
        rest.modes()?;
        Setup::Begin
    } else if rest.take("START TRANSACTION") {
        rest.modes()?;
        Setup::Start
    } else if rest.take("COMMIT") || rest.take("END") {
        let _ = rest.take("WORK") || rest.take("TRANSACTION");
        Setup::Commit
    } else if rest.take("ROLLBACK") || rest.take("ABORT") {
        let _ = rest.take("WORK") || rest.take("TRANSACTION");
        Setup::Rollback
    } else if rest.take("DISCARD ALL") {
        Setup::Discard
    } else if rest.take("RESET") {
        if !rest.take("TIME ZONE") && rest.setting().is_none() {
            return Ok(None);
        }
        Setup::Reset
    } else if rest.take("SET") {
        if !set(&mut rest)? {
            return Ok(None);
        }
        Setup::Set
    } else {
        return Ok(None);
    };
    Ok(rest.0.is_empty().then_some(found))
}

/// Whether this is a complete `SET`. One that would change what the client reads is refused.
fn set(rest: &mut Rest<'_>) -> Result<bool, SqlGuardError> {
    if rest.take("TRANSACTION") || rest.take("SESSION CHARACTERISTICS AS TRANSACTION") {
        return rest.modes().map(|()| true);
    }
    let _ = rest.take("LOCAL") || rest.take("SESSION");
    let name = if rest.take("TIME ZONE") {
        "timezone".into()
    } else if rest.take("NAMES") {
        "client_encoding".into()
    } else {
        let Some(name) = rest.setting() else { return Ok(false) };
        if !rest.symbol("=") && !rest.take("TO") {
            return Ok(false);
        }
        name
    };
    let Some(values) = rest.values() else { return Ok(false) };
    keeps(&name, &values).map(|()| true)
}

/// Refuse a setting that has only one value here, unless this is the one.
fn keeps(name: &str, values: &[String]) -> Result<(), SqlGuardError> {
    let all = |known: &[&str]| values.iter().all(|value| known.contains(&value.as_str()));
    const ON: &[&str] = &["on", "true", "yes", "1"];
    let kept = match name {
        _ if all(&["default"]) => true,
        "transaction_read_only" | "default_transaction_read_only" if !all(ON) => {
            return Err(SqlGuardError::read_only("cannot set transaction read-write mode"));
        }
        "role" | "session_authorization" => {
            return Err(SqlGuardError::read_only("cannot change the user of a session"));
        }
        "transaction_isolation" | "default_transaction_isolation"
            if !all(&["read committed", "read uncommitted"]) =>
        {
            return Err(snapshot());
        }
        "standard_conforming_strings" => all(ON),
        "client_encoding" => all(&["utf8", "utf-8", "unicode"]),
        "bytea_output" => all(&["hex"]),
        "datestyle" => all(&["iso", "mdy"]),
        "search_path" => all(&["public", "pg_catalog", "$user", ""]),
        _ => true,
    };
    if kept { Ok(()) } else { Err(SqlGuardError::unsupported(format!("{name} cannot be changed here"))) }
}
