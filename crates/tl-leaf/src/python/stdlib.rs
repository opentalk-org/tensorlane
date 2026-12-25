// Static standard-library names keep validation independent of the worker installation.
pub(super) fn stdlib(name: &str) -> bool {
    const NAMES: &str = "
__future__ abc antigravity argparse array ast asyncio atexit
base64 bdb binascii bisect builtins bz2 cProfile calendar
cmath cmd code codecs codeop collections colorsys compileall
concurrent configparser contextlib contextvars copy copyreg csv ctypes
curses dataclasses datetime dbm decimal difflib dis doctest
email encodings ensurepip enum errno faulthandler fcntl filecmp
fileinput fnmatch fractions ftplib functools gc genericpath getopt
getpass gettext glob graphlib grp gzip hashlib heapq
hmac html http idlelib imaplib importlib inspect io
ipaddress itertools json keyword linecache locale logging lzma
mailbox marshal math mimetypes mmap modulefinder msvcrt multiprocessing
netrc nt ntpath nturl2path numbers opcode operator optparse
os pathlib pdb pickle pickletools pkgutil platform plistlib
poplib posix posixpath pprint profile pstats pty pwd
py_compile pyclbr pydoc pydoc_data pyexpat queue quopri random
re readline reprlib resource rlcompleter runpy sched secrets
select selectors shelve shlex shutil signal site smtplib
socket socketserver sqlite3 sre_compile sre_constants sre_parse ssl stat
statistics string stringprep struct subprocess symtable sys sysconfig
syslog tabnanny tarfile tempfile termios textwrap this threading
time timeit tkinter token tokenize tomllib trace traceback
tracemalloc tty turtle turtledemo types typing unicodedata unittest
urllib uuid venv warnings wave weakref webbrowser winreg
winsound wsgiref xml xmlrpc zipapp zipfile zipimport zlib
zoneinfo
";
    NAMES.split_whitespace().any(|s| s == name)
}

/// Whether a method of this name usually changes its object or the process.
pub(super) fn mutator(name: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "add",
        "append",
        "clear",
        "delete",
        "disable",
        "enable",
        "extend",
        "filterwarnings",
        "insert",
        "install",
        "patch",
        "pop",
        "push",
        "put",
        "register",
        "remove",
        "reset",
        "seed",
        "set",
        "simplefilter",
        "unregister",
        "unset",
        "update",
    ];
    matches!(
        name,
        "__enter__" | "basicConfig" | "chdir" | "field_size_limit" | "init" | "pickle" | "signal" | "umask"
    ) || PREFIXES.iter().any(|prefix| name.starts_with(prefix))
}

/// Whether this names a source of random numbers (`random`, `randint`). Each
/// number drawn from a shared generator changes the ones after it.
pub(super) fn draws(name: &str) -> bool {
    name.starts_with("rand")
}

/// Standard modules with state that a later call anywhere can read.
pub(super) fn stateful(name: &str) -> bool {
    READ_OFTEN.contains(&name)
        || matches!(
            name,
            "asyncio"
                | "atexit"
                | "logging"
                | "mimetypes"
                | "multiprocessing"
                | "shutil"
                | "sqlite3"
                | "threading"
                | "warnings"
        )
}

/// Those whose `update_wrapper` or `setitem` changes only its arguments.
pub(super) const HELPERS: &[&str] = &["functools", "operator"];

/// Those whose plain calls (`random.random()`) already change or read it.
pub(super) const READ_OFTEN: &[&str] =
    &["codecs", "copyreg", "csv", "decimal", "gettext", "locale", "os", "random", "signal", "socket", "sys"];
