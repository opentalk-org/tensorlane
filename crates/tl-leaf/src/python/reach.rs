//! Which statements of a module can change what an operation returns.
use super::super::{Map, Result, Set, invalid};
use super::scan::Part;
use super::{Links, Module, stdlib};

/// What a call made on import can touch.
#[derive(Default)]
pub(super) struct Touched {
    /// Names of this module and paths of imported ones.
    names: Set<String>,
    /// It reaches another module of this repository, or changes a library. Code that names neither can see the difference.
    pub(super) elsewhere: bool,
    /// It takes random numbers from a library.
    drawn: bool,
}

pub(super) struct Reach<'a> {
    pub(super) parts: Vec<&'a Part>,
    pub(super) imports: Set<usize>,
}

impl Module {
    /// Whether importing this module can change another one.
    pub(super) fn has_effects(&self, links: &Links<'_>) -> bool {
        self.parts.iter().any(|part| {
            part.label.is_none() && !part.top_level_import
                || part.runs() && self.touched(part, links).elsewhere
        })
    }

    pub(super) fn reach(&self, symbols: Option<&Set<String>>, links: &Links<'_>) -> Result<Reach<'_>> {
        let mut definitions = Map::<&str, Vec<&Part>>::new();
        let mut parts = Vec::new();
        for part in &self.parts {
            if let Some(name) = &part.label
                && symbols.is_some()
            {
                let entries = definitions.entry(name.as_str()).or_default();
                if part.decl && entries.iter().any(|p| p.decl && p.label.as_ref() == Some(name)) {
                    return Err(invalid(format!("duplicate definition of {name}")));
                }
                entries.push(part);
                for other in part.binds.iter().filter(|other| *other != name) {
                    definitions.entry(other.as_str()).or_default().push(part);
                }
                // A generic function calls what was registered with it.
                if let Some(generic) = part.registers.as_deref().filter(|generic| self.defines(generic)) {
                    definitions.entry(generic).or_default().push(part);
                }
            } else {
                parts.push(part);
            }
        }
        let mut names = Set::new();
        if let Some(syms) = symbols {
            names.extend(syms.iter().map(String::as_str));
            // The module's `__getattr__` answers for names it does not bind.
            if syms.iter().any(|name| !self.bindings.contains_key(name)) {
                names.insert("__getattr__");
            }
        }
        // A call whose result nobody reads still counts for what it does.
        let mut calls = Vec::new();
        for part in definitions.values().flatten().filter(|part| part.runs()) {
            let touched = self.touched(part, links);
            if touched.elsewhere {
                names.extend(part.label.as_deref());
            } else if !touched.names.is_empty() {
                calls.push((*part, touched.names));
            }
        }
        // Parts keep this order in the hash: visiting them differently would
        // give every operation a new identity.
        let mut next = 0;
        let mut taken = Set::new();
        loop {
            for part in &parts[next..] {
                names.extend(part.refs.iter().map(String::as_str));
                if part.dynamic(self) {
                    names.extend(definitions.keys());
                }
            }
            next = parts.len();
            if let Some(name) = names.pop_first() {
                let found = definitions.remove(name).into_iter().flatten();
                parts.extend(found.filter(|part| taken.insert(std::ptr::from_ref(*part))));
                continue;
            }
            let labels = parts.iter().filter_map(|part| part.label.as_deref()).collect();
            let mut read = self.follow(labels, None, links).names;
            // Only a function that ran on import may have bound a name.
            read.extend(parts.iter().flat_map(|part| part.refs.iter().cloned()));
            calls.retain(|(part, touched)| {
                let unread = touched.is_disjoint(&read);
                if !unread {
                    names.extend(part.label.as_deref());
                }
                unread
            });
            if names.is_empty() {
                break;
            }
        }
        let imports = parts.iter().flat_map(|part| part.import_indices.iter().copied()).collect();
        let mut reach = Reach { parts, imports };
        self.with_future(&mut reach);
        Ok(reach)
    }

    /// What a statement can change through the names it reads on import.
    pub(super) fn touched(&self, part: &Part, links: &Links<'_>) -> Touched {
        let names = part.immediate().map(String::as_str).collect();
        let mut touched = self.follow(names, Some(part), links);
        if touched.names.contains("*") || !part.decl && part.sets.contains("*") {
            touched.names.extend(self.parts.iter().filter_map(|part| part.label.clone()));
        }
        if part.decl && !part.acts && !touched.drawn {
            // `x = Field(1)` in one class leaves its library alone.
            touched.names.retain(|name| !name.starts_with('.'));
        }
        touched
    }

    /// `root` runs on import. The classes in its `built` only create an
    /// object there. A new object starts out unknown to the rest of the
    /// program, unlike what its constructor reads.
    fn follow<'a>(&'a self, mut pending: Set<&'a str>, root: Option<&'a Part>, links: &Links<'_>) -> Touched {
        let mut built = root.iter().flat_map(|part| &part.built).map(String::as_str).collect::<Set<_>>();
        let mut mutates = root.is_some_and(|part| part.mutates);
        // Without a call, a name counts for the code behind its operators.
        let operands = root.filter(|part| !part.calls);
        let mut seen = Set::new();
        let mut touched = Touched::default();
        let mut stateful = false;
        let drawing = |part: &Part| part.attributes.iter().any(|name| stdlib::draws(name));
        let mut draws = root.is_some_and(drawing);
        let mut library = false;
        let mut patches = root.iter().flat_map(|part| &part.patches).collect::<Set<_>>();
        // Names of libraries whose settings every module shares.
        let mut shared = Set::new();
        let mut functions = Set::new();
        // What it hands to a function that changes its arguments.
        let given = root.iter().flat_map(|part| &part.eager);
        while let Some(name) = pending.pop_first() {
            if !seen.insert(name) {
                continue;
            }
            if self.opens(name) {
                built.remove(name);
            }
            for part in self.parts.iter().filter(|part| part.label.as_deref() == Some(name)) {
                // `ADD = lambda row: ..` is no class, whatever its name.
                if built.contains(name) && (part.decl || part.handed.is_empty()) {
                    if part.decl && !part.function {
                        // Its bases take part in creating the object. A
                        // function that the constructor calls runs.
                        let called = |base: &&str| part.constructs.contains(*base) && !self.creates(base);
                        let bases = part.eager.iter().map(String::as_str).filter(|base| !seen.contains(base));
                        let bases = bases.collect::<Vec<_>>();
                        pending.extend(&bases);
                        built.extend(bases.into_iter().filter(|base| !called(base)));
                        pending.extend(part.constructs.iter().map(String::as_str));
                        touched.names.extend(part.sets.intersection(&part.constructs).cloned());
                        // `field(default_factory=lambda: next(IDS))`
                        pending.extend(part.handed.iter().map(String::as_str));
                        mutates |= part.alters || !part.handed.is_empty() && part.mutates;
                        patches.extend(part.patches.iter().filter(|_| part.alters));
                    } else if !part.decl && !part.top_level_import && !part.calls {
                        // `Alias = Rule` is another name for the class.
                        let classes =
                            part.eager.iter().map(String::as_str).filter(|name| !seen.contains(name));
                        let classes = classes.collect::<Vec<_>>();
                        pending.extend(&classes);
                        built.extend(classes);
                    }
                    continue;
                }
                if part.decl {
                    pending.extend(part.refs.iter().map(String::as_str));
                    touched.names.extend(part.sets.iter().cloned());
                    mutates |= part.mutates;
                    patches.extend(&part.patches);
                    patches.extend(given.clone().filter(|_| part.argued && part.function));
                    draws |= drawing(part);
                    // Its defaults and attributes last as long as it does.
                    if part.function && (part.keeps && part.argued) {
                        touched.names.insert(name.into());
                    }
                    functions.extend(part.function.then_some(name));
                }
                if !part.top_level_import && !part.function && !part.constant {
                    touched.names.insert(name.into());
                    // It can hold the object it was made from.
                    pending.extend(part.eager.iter().map(String::as_str));
                    // It can be a function as well: `ADD = lambda row: ..`.
                    if !part.handed.is_empty() {
                        pending.extend(part.handed.iter().map(String::as_str));
                        mutates |= part.mutates;
                        patches.extend(&part.patches);
                    }
                }
                for &index in &part.import_indices {
                    let import = &self.imports[index];
                    let top = import.module.split('.').next().unwrap_or_default();
                    if operands.is_some_and(|part| part.eager.contains(name) && links.plain(import, part)) {
                        continue;
                    }
                    let local = links.local(import);
                    library |= !local;
                    draws |= !local
                        && (import.module.split('.').chain(import.names.iter().map(String::as_str)))
                            .any(stdlib::draws);
                    if local {
                        touched.elsewhere = true;
                    } else if stdlib::stdlib(top) {
                        stateful |= stdlib::stateful(top);
                        if !stdlib::HELPERS.contains(&top) {
                            shared.insert(name);
                            touched.elsewhere |= import.names.iter().any(|name| stdlib::mutator(name));
                        }
                        mutates |= import.names.iter().any(|name| stdlib::mutator(name));
                        if !stdlib::READ_OFTEN.contains(&top) {
                            continue;
                        }
                    } else {
                        shared.insert(name);
                        touched.elsewhere |= import.names.iter().any(|name| stdlib::mutator(name));
                    }
                    touched.names.insert(format!("{}{top}", ".".repeat(import.level.max(1))));
                }
            }
        }
        // `scaled.rate = 3` changes what a later call of `scaled` finds.
        let patched = functions.into_iter().filter(|name| patches.iter().any(|patch| patch == name));
        touched.names.extend(patched.map(str::to_owned));
        touched.drawn = library && draws;
        touched.elsewhere |=
            stateful && mutates || touched.drawn || patches.iter().any(|name| shared.contains(name.as_str()));
        touched
    }

    /// Whether calling `name` creates an object of a class of this module.
    fn creates(&self, name: &str) -> bool {
        self.parts.iter().any(|part| part.decl && !part.function && part.label.as_deref() == Some(name))
    }

    /// Whether `name` is a function of this module.
    fn defines(&self, name: &str) -> bool {
        self.parts.iter().any(|part| part.function && part.label.as_deref() == Some(name))
    }

    /// Whether creating an object of `class` runs any of its methods. A base
    /// can call a method that the class defines.
    fn opens(&self, class: &str) -> bool {
        let (mut seen, mut pending) = (Set::new(), Set::from([class]));
        let (mut own, mut guards) = (Set::new(), Set::new());
        while let Some(class) = pending.pop_first() {
            if !seen.insert(class) {
                continue;
            }
            let label = |part: &&Part| part.label.as_deref() == Some(class) && part.decl && !part.function;
            for part in self.parts.iter().filter(label) {
                // `Rule.names.append(x)` in the constructor of `Rule`.
                let itself = part.mutates && part.constructs.contains(class);
                if part.opens || itself {
                    return true;
                }
                own.extend(&part.own);
                guards.extend(&part.guards);
                pending.extend(part.eager.iter().map(String::as_str));
            }
        }
        !own.is_disjoint(&guards) || !own.is_empty() && guards.iter().any(|name| *name == "*")
    }

    /// Packages whose submodules the reached code can read as attributes, and
    /// the attribute names it uses.
    pub(super) fn packages(&self, reach: &Reach<'_>) -> (Vec<(usize, String)>, Set<String>) {
        let mut found = Vec::new();
        for part in reach.parts.iter().filter(|part| part.top_level_import) {
            for &index in &part.import_indices {
                let import = &self.imports[index];
                let module = import.module.as_str();
                let top = module.split('.').next().unwrap_or_default();
                let names: Vec<_> = match import.names.as_slice() {
                    [] if part.label.as_deref() == Some(top) => vec![top.to_owned()],
                    [] => vec![module.to_owned()],
                    names if module.is_empty() => names.to_vec(),
                    names => names.iter().map(|name| format!("{module}.{name}")).collect(),
                };
                found.extend(names.into_iter().map(|name| (import.level, name.replace('.', "/"))));
            }
        }
        let attributes = reach.parts.iter().flat_map(|part| part.attributes.iter().cloned()).collect();
        (found, attributes)
    }
}

impl Part {
    /// Whether importing the module runs code for it beyond binding a name.
    pub(super) fn runs(&self) -> bool {
        self.calls || self.operates
    }

    /// Names it reads while the module is imported, also in the functions that
    /// it passes to a call.
    pub(super) fn immediate(&self) -> impl Iterator<Item = &String> {
        self.eager.iter().chain(self.handed.iter().filter(|_| self.calls))
    }

    /// Whether it reads a docstring, possibly one of another module.
    pub(super) fn documents(&self) -> bool {
        ["__doc__", "getdoc", "help", "render_doc"]
            .iter()
            .any(|&name| self.refs.contains(name) || self.attributes.contains(name))
    }

    /// Whether it can look up any name of its module.
    pub(super) fn dynamic(&self, module: &Module) -> bool {
        let bindings = &module.bindings;
        let reads = |name: &str| self.refs.contains(name);
        let namespace = |name: &str| self.eager.contains(name) && !bindings.contains_key(name);
        // `sys.modules[__name__]` under any name, also imported in a function.
        let listed =
            |path: &str| path == "sys.modules" || path == "sys" && self.attributes.contains("modules");
        let imported = |&index: &usize| {
            let import = &module.imports[index];
            import.module == "sys"
                && (self.attributes.contains("modules") || import.names.iter().any(|name| name == "modules"))
        };
        reads("globals") && !bindings.contains_key("globals")
            || namespace("locals")
            || namespace("vars")
            || self.attributes.contains("__globals__")
            || self.refs.iter().filter_map(|name| bindings.get(name)).any(|path| listed(path.as_str()))
            || !self.top_level_import && self.import_indices.iter().any(imported)
    }
}
