"""What an actor keeps outside its instance: random generators and class data."""

from array import array
from base64 import b64decode, b64encode
from collections import deque
from functools import wraps
from itertools import count, repeat
import json
from pathlib import Path
import random
import sys

_RANDOM, _STATE = "\0tensorlane.random.v1", "\0tensorlane.state.v1"
_PLAIN = (bool, bytes, float, int, str, tuple, type(None))
# Also what derives from them: Counter, defaultdict, OrderedDict.
_CONTAINERS = (array, bytearray, deque, dict, list, set)
# Compared after every call. A larger array is taken for a constant.
_ARRAY_BYTES = 1 << 20
# Stands for an iterator, which does not show how far it has been read.
_ITERATOR = object()

# One process can host several actors, and each continues its own generators.
_generators = {}
_before = {}
_classes = {}


def _watched(function):
    @wraps(function)
    def seeded(*args, **kwargs):
        global _seeded
        _seeded = _seeded or any(value is not None for value in (*args, *kwargs.values()))
        return function(*args, **kwargs)
    return seeded


# An unseeded generator is random on purpose: saving it would make every retry
# of a failed call draw the same numbers. Python does not tell whether its
# generator was seeded, so watch the functions that do it.
_seeded = False
_restore_random = random.setstate
random.seed, random.setstate = _watched(random.seed), _watched(random.setstate)


def _python(value=None):
    if value is None:
        version, words, gauss = random.getstate()
        packed = b"".join(word.to_bytes(4, "little") for word in words)
        return [version, b64encode(packed).decode(), gauss]
    version, packed, gauss = value
    packed = b64decode(packed)
    words = tuple(int.from_bytes(packed[i:i + 4], "little") for i in range(0, len(packed), 4))
    return _restore_random((version, words, gauss))


def _numpy(value=None):
    import numpy as np
    if value is None:
        kind, words, position, has_gauss, gauss = np.random.get_state()
        return [kind, b64encode(words.astype("<u4").tobytes()).decode(), position, has_gauss, gauss]
    kind, packed, *rest = value
    return np.random.set_state((kind, np.frombuffer(b64decode(packed), "<u4"), *rest))


_CODECS = {"random": _python, "numpy": _numpy}


def _current(names=()):
    """The raw states of the seeded generators and of `names`, cheap enough to
    compare after every call."""
    found = {}
    if _seeded or "random" in names:
        found["random"] = random.getstate()
    if "numpy" in sys.modules:
        import numpy as np
        # Seeding drops the sequence that NumPy took its first state from.
        generator = np.random.mtrand._rand._bit_generator
        if getattr(generator, "_seed_seq", None) is None or "numpy" in names:
            kind, words, *rest = np.random.get_state()
            found["numpy"] = (kind, words.tobytes(), *rest)
    return found


def _resume(generators):
    for name, value in generators.items():
        _CODECS[name](value)


def _track(instance):
    """Record the generators this actor has used since it last took over."""
    known = _generators.setdefault(id(instance), {})
    now = _current(known)
    before = _before.setdefault(id(instance), now)
    # A generator missing before was seeded meanwhile.
    for name, value in now.items():
        if name in known or before.get(name) != value:
            known[name] = _CODECS[name]()
    return known


def construct(cls, make):
    """Create the instance and note which generators its constructor used."""
    _classes.setdefault(cls, _data(cls))
    before = _current()
    instance = make()
    _generators.pop(id(instance), None)
    _before[id(instance)] = before
    _track(instance)
    check(instance)
    return instance


def enter(instance):
    """Continue the generators where this actor left them. Another actor of
    this process may have moved the ones it has not used yet."""
    _resume(_generators.get(id(instance), {}))
    _before[id(instance)] = _current()


def pack(instance, snapshot):
    found = _track(instance)
    if not found:
        return snapshot
    head = json.dumps({_RANDOM: found}, separators=(",", ":"))[:-1]
    return f'{head},{json.dumps(_STATE)}:'.encode() + snapshot + b"}"


def unpack(snapshot):
    """Return the instance state and the generators saved with it."""
    if not snapshot.startswith(json.dumps({_RANDOM: 0}, separators=(",", ":"))[:-2].encode()):
        return snapshot, {}
    data = json.loads(snapshot)
    state = json.dumps(data[_STATE], separators=(",", ":"), allow_nan=False).encode()
    return state, data[_RANDOM]


def restored(cls, instance, generators):
    _classes.setdefault(cls, _data(cls))
    _generators[id(instance)] = generators
    enter(instance)


def _data(cls):
    found, seen = {}, set()
    for layer in cls.__mro__:
        if layer is not object:
            for name, value in vars(layer).items():
                if not name.startswith("__"):
                    _describe(value, (layer, name), found, seen, _root(cls))
    return found


def _root(cls):
    """The folder that the imports of this class's module start from."""
    module = sys.modules.get(cls.__module__)
    file = getattr(module, "__file__", None)
    if not file:
        return None
    path = Path(file).with_suffix("")
    parts = len(cls.__module__.split(".")) + (path.name == "__init__")
    return path.parents[parts - 1] if parts <= len(path.parents) else None


def _describe(value, place, found, seen, root):
    """Record the data below `value`. Objects of installed packages are left
    out: many, such as loggers, fill caches of their own while they are used."""
    kind = type(value)
    if kind in _PLAIN and kind is not tuple:
        found[place] = repr(value)
        return
    if id(value) in seen or isinstance(value, type):
        return
    numpy = sys.modules.get("numpy")
    if kind is tuple or isinstance(value, _CONTAINERS):
        seen.add(id(value))
        found[place] = repr(value)
        children = value.items() if isinstance(value, dict) else enumerate(value)
        children = [(key, child) for key, child in children if type(child) not in _PLAIN or type(child) is tuple]
    elif numpy and isinstance(value, numpy.ndarray) and value.nbytes <= _ARRAY_BYTES:
        found[place] = repr((value.dtype, value.shape, value.tolist() if value.dtype.hasobject else value.tobytes()))
        return
    elif root is not None and _root(kind) == root:
        seen.add(id(value))
        slots = [name for layer in kind.__mro__ for name in _slots(layer) if hasattr(value, name)]
        children = [*getattr(value, "__dict__", {}).items(), *((name, getattr(value, name)) for name in slots)]
    elif isinstance(value, random.Random) and not isinstance(value, random.SystemRandom):
        found[place] = value.getstate()
        return
    elif numpy and isinstance(value, (numpy.random.Generator, numpy.random.RandomState)):
        found[place] = repr((getattr(value, "bit_generator", None) or value._bit_generator).state)
        return
    elif kind in (count, repeat):
        found[place] = repr(value)
        return
    elif kind.__module__ in ("builtins", "itertools") and hasattr(kind, "__next__"):
        found[place] = _ITERATOR
        return
    else:
        return
    for key, child in children:
        _describe(child, (*place, repr(key)), found, seen, root)


def _slots(layer):
    slots = vars(layer).get("__slots__", ())
    names = (slots,) if isinstance(slots, str) else slots
    return [name for name in names if name not in ("__dict__", "__weakref__")]


def check(instance):
    """Refuse state in the class, which another process would not see."""
    cls = type(instance)
    before = _classes.get(cls)
    if before is None:
        return
    for place, value in _data(cls).items():
        if value is _ITERATOR or before.get(place) != value:
            layer, name = place[:2]
            what = "holds an iterator" if value is _ITERATOR else "changed"
            raise TypeError(f"{layer.__name__}.{name} {what}, but an actor keeps only state on self")
