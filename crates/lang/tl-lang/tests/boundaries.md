## Dependency boundaries

Source checking has no run, work or worker dependencies.

```compile_fail,E0432
use tl_core::JobEvent;
```

```compile_fail,E0432
use tl_job::JobAssignment;
```

```compile_fail,E0432
use tl_run::GitRun;
```

```compile_fail,E0432
use tl_work::StageWork;
```

Only a frontend with a SQL validator exposes checked compilation.

```compile_fail,E0432
use tl_lang::compile;
```

Editors use the same checked compilation. There is no separate unvalidated entry point.

```compile_fail,E0432
use tl_lang::analyze;
```


Editor responses and leaf parser implementations stay outside the compiler.

```compile_fail
use tl_lsp::Editor;
```

```compile_fail
use rustpython_parser::Parse;
```

```compile_fail
use syn::File;
```
