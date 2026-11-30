use super::*;

#[test]
fn native_errors_map_to_python_exceptions() {
    let s = String::from;
    let cases = [
        (Error::Conflict(s("c")), Class::Project("RecipeConflict")),
        (Error::Gone(s("v")), Class::Project("VersionGone")),
        (Error::Denied(s("d")), Class::Project("PermissionDenied")),
        (Error::Plan(s("p")), Class::Planning),
        (Error::Invalid(s("i")), Class::Value),
        (Error::NotFound(s("n")), Class::Key),
        (Error::Failed(s("f")), Class::Fieldgraph),
        (Error::Transient(s("t")), Class::Fieldgraph),
        (Error::Oom(s("o")), Class::Fieldgraph),
        (Error::Corrupt(s("x")), Class::Fieldgraph),
    ];
    for (error, want) in cases {
        assert_eq!(class(&error), want, "{error:?}");
    }
}
