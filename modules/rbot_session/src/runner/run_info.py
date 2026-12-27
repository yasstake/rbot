"""Describe an agent and its environment as JSON for the log of a run.

Runs before every run, so nothing here may change the agent, and what cannot be read is None
instead of a guess. Values that look like secrets are masked.
"""
import ast
import dataclasses
import datetime
import dis
import functools
import hashlib
import importlib.machinery
import io
import json
import logging
import math
import numbers
import os
import platform
import re
import subprocess
import sys
import threading
import time
import types
import uuid
import warnings
from decimal import Decimal
from enum import Enum

MAX_TEXT = 200
MAX_ITEMS = 100
MAX_HASHED = 100_000
MAX_DEPTH = 4
MAX_FILES = 500
MASK = "***"
SECRET_NAME = re.compile(r"key|secret|token|passw|passphrase|credential|private|auth|mnemonic|seed_?phrase", re.I)
CALLBACKS = ("on_init", "on_clock", "on_tick", "on_update", "on_account_update", "on_backtest_trade")
#: Objects a strategy may use that decide nothing.
INERT = (logging.Logger, logging.LoggerAdapter, io.IOBase, type(threading.Lock()), type(threading.RLock()))
_git_seen = {}


class Unrecorded(Exception):
    """The value is no plain setting, such as a model or a data frame."""


def env_file_values():
    """Names and values of ~/.rusty-bot/.env. Replaced by rbot, which reads the file as for trading."""
    return []


@functools.lru_cache(maxsize=1)
def file_values():
    """Read once for each description, which asks for every value."""
    return env_file_values()


def secret_values():
    """API keys of this process and of the key file. A setting may hold one under a harmless name."""
    return {v for k, v in [*os.environ.items(), *file_values()] if SECRET_NAME.search(k) and 8 <= len(v)}


def mask(text):
    file_values.cache_clear()
    for secret in sorted(secret_values(), key=len, reverse=True):
        text = text.replace(secret, MASK)
    return text


class Reader:
    """Limits for reading values. `partial` tells that a value was masked or cut, so that two
    different values can look the same."""

    def __init__(self, items=MAX_ITEMS, text=MAX_TEXT):
        self.items, self.text, self.partial = items, text, False
        self.secrets = secret_values()

    def mask(self):
        self.partial = True
        return MASK

    def write(self, text):
        """Text or a name as it may be recorded."""
        if any(secret in text for secret in self.secrets):
            return self.mask()
        text = text.encode("utf-8", "replace").decode()
        self.partial |= self.text < len(text)
        return text[:self.text]


def plain(value, reader, depth=0):
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Enum):
        return plain(value.value, reader, depth)
    if isinstance(value, str):
        return reader.write(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime.date, datetime.time, datetime.timedelta, datetime.timezone)):
        return repr(value)
    if isinstance(value, numbers.Integral):
        value = int(value)
        return value if abs(value) < 2 ** 63 else str(value)
    if isinstance(value, numbers.Real):
        value = float(value)
        return value if math.isfinite(value) else str(value)
    if MAX_DEPTH <= depth:
        raise Unrecorded
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        value = {f.name: getattr(value, f.name) for f in dataclasses.fields(value)}
    if type(value) is types.SimpleNamespace:
        value = vars(value)
    if isinstance(value, dict) and len(value) <= reader.items:
        return {reader.write(str(k)): reader.mask() if SECRET_NAME.search(str(k)) else plain(v, reader, depth + 1)
                for k, v in value.items()}
    if isinstance(value, (list, tuple)) and len(value) <= reader.items:
        return [plain(v, reader, depth + 1) for v in value]
    if isinstance(value, (set, frozenset)) and len(value) <= reader.items:  # its order differs between processes
        return sorted((plain(v, reader, depth + 1) for v in value), key=repr)
    raise Unrecorded


def attributes(agent):
    """Public attributes of the agent that hold data, with the defaults of its classes."""
    found = {}
    if not isinstance(agent, types.ModuleType):
        for cls in reversed(type(agent).__mro__[:-1]):
            found.update(vars(cls))
    found.update(getattr(agent, "__dict__", {}))
    skip = (type, types.ModuleType, property, staticmethod, classmethod, types.MemberDescriptorType,
            types.GetSetDescriptorType)
    return {k: v for k, v in found.items()
            if not k.startswith("_") and k != "params" and not callable(v) and not isinstance(v, skip)}


def parameters(agent):
    declared = getattr(agent, "params", None)
    source = "attributes"
    if declared is not None and not callable(declared):
        source = "params"
        if dataclasses.is_dataclass(declared):
            declared = {f.name: getattr(declared, f.name) for f in dataclasses.fields(declared)}
        elif not isinstance(declared, dict):
            declared = {k: v for k, v in getattr(declared, "__dict__", {}).items() if not k.startswith("_")}
    else:
        declared = attributes(agent)
    values, unrecorded, partial = {}, [], []
    for name, value in declared.items():
        reader = Reader()
        name = reader.write(str(name))
        if name == MASK or SECRET_NAME.search(name):
            values[name] = MASK
            partial.append(name)
            continue
        try:
            values[name] = plain(value, reader)
        except Exception:
            unrecorded.append(name)
        if reader.partial:
            partial.append(name)
    return dict(params=values, params_from=source, params_unrecorded=sorted(unrecorded)), {*unrecorded, *partial}


def class_functions(cls):
    """Python functions of a class with their names, those of its base classes included."""
    found = []
    for base in cls.__mro__[:-1]:
        for name, value in vars(base).items():
            members = (value.fget, value.fset) if isinstance(value, property) else (value,)
            for member in members:
                member = getattr(member, "__func__", member)
                if isinstance(member, types.FunctionType):
                    found.append((base.__qualname__ + "." + name, member))
    return found


def functions(agent):
    found = [] if isinstance(agent, types.ModuleType) else class_functions(type(agent))
    for name in CALLBACKS:  # a module, or callbacks set on the object itself
        member = getattr(agent, "__dict__", {}).get(name)
        member = getattr(member, "__func__", member)
        if isinstance(member, types.FunctionType):
            found.append((name, member))
    return found


def constant(value):
    if isinstance(value, types.CodeType):
        return code(value)
    if isinstance(value, tuple):
        return [constant(v) for v in value]
    if isinstance(value, frozenset):  # its order differs between processes
        return sorted(repr(v) for v in value)
    return repr(value)


def code(c):
    return [c.co_code.hex(), [constant(v) for v in c.co_consts], c.co_names, c.co_varnames]


def setting(name, value, unclear, where=None):
    """A value for the hash of the code. Goes into nothing else, so it is read further than a parameter.
    Adds the name to `unclear` if the hash cannot tell another value from this one."""
    reader = Reader(MAX_HASHED, sys.maxsize)
    try:
        result = reader.mask() if SECRET_NAME.search(name) else plain(value, reader)
    except Exception:
        result = type(value).__name__
        reader.partial |= not (callable(value) or isinstance(value, INERT) or type(value) is object)
    if reader.partial:
        unclear.add(where or name)
    return result


@functools.lru_cache(maxsize=1)
def library_folders():
    """Folders of Python and its environment, also as they are named without symbolic links."""
    folders = {sys.prefix, sys.base_prefix, sys.exec_prefix, os.path.dirname(os.__file__)}
    return tuple(os.path.join(f, "") for f in folders | {os.path.realpath(f) for f in folders})


def installed(path):
    """Library code, which the strategy uses but does not consist of."""
    path = os.path.abspath(path)
    return "site-packages" in path or path.startswith(library_folders())


def names(c):
    """Global names a code object may use, those of its nested functions included."""
    found = set(c.co_names)
    for value in c.co_consts:
        if isinstance(value, types.CodeType):
            found |= names(value)
    return found


def class_data(cls, unclear):
    """Class attributes that hold data, those of its own base classes included."""
    return {base.__qualname__ + "." + k: setting(k, v, unclear, base.__qualname__ + "." + k)
            for base in cls.__mro__[:-1] if not from_library(base)
            for k, v in vars(base).items() if not k.startswith("__") and not callable(v) and not isinstance(
                v, (property, types.DynamicClassAttribute, staticmethod, classmethod, types.MemberDescriptorType,
                    types.GetSetDescriptorType))}


def from_library(cls):
    module = cls.__module__
    path = getattr(sys.modules.get(module), "__file__", None)
    return installed(path) if path else module in sys.builtin_module_names


def loaded_code(agent, found, unclear):
    """The code that runs: the callbacks, and the helpers and module constants they use. Works in a
    notebook too. Also returns the names of the modules it comes from or imports."""
    # Class attributes too, because declared params need not contain them.
    parts = {} if isinstance(agent, types.ModuleType) else class_data(type(agent), unclear)
    todo, seen = list(found), set()
    modules = {cls.__module__ for cls in type(agent).__mro__}
    for value in getattr(agent, "__dict__", {}).values():  # helpers handed to the agent
        modules |= {getattr(value, "__module__", None), type(value).__module__}

    def add(where, name, value):
        """A value that a function uses."""
        modules.add(type(value).__module__)
        if isinstance(value, types.FunctionType):
            if not installed(value.__code__.co_filename):
                todo.append((value.__module__ + ":" + value.__qualname__, value))
        elif isinstance(value, type):
            modules.update(cls.__module__ for cls in value.__mro__)
            parts[where] = class_data(value, unclear)
            todo.extend((value.__module__ + ":" + n, f) for n, f in class_functions(value)
                        if not installed(f.__code__.co_filename))
        elif isinstance(value, types.ModuleType):
            modules.add(value.__name__)
        elif not callable(value):
            parts[where] = setting(name, value, unclear, name or where)

    while todo and len(seen) < 2000:
        name, function = todo.pop()
        if (name, id(function)) in seen:
            continue
        seen.add((name, id(function)))
        while name in parts:  # functions made by the same function share a name
            name += "'"
        parts[name] = code(function.__code__)
        modules.add(function.__globals__.get("__name__"))
        modules.update(imported(function.__code__))
        if IMPORTERS & names(function.__code__) and not os.path.isfile(function.__code__.co_filename):
            unclear.add("import_module in " + name)  # a notebook: `own_files` cannot read its source
        for i, value in enumerate(function.__defaults__ or ()):
            add("%s default %d" % (name, i), "", value)
        for k, value in (function.__kwdefaults__ or {}).items():
            add("%s default %s" % (name, k), k, value)
        for k, cell in zip(function.__code__.co_freevars, function.__closure__ or ()):
            if k != "__class__" and cell != types.CellType():
                add("%s uses %s" % (name, k), "", cell.cell_contents)
        for used in sorted(names(function.__code__)):
            if used not in function.__globals__:
                continue
            add("%s:%s" % (function.__module__, used), used, function.__globals__[used])
    return parts, {name for name in modules if isinstance(name, str)}


def imported(c):
    """Modules that a code object imports when it runs. A notebook has no file to read them from."""
    found, module = set(), ""
    for step in dis.get_instructions(c):
        if step.opname == "IMPORT_NAME":
            module = step.argval
            found.add(module)
        elif step.opname == "IMPORT_FROM":  # may be a module of a package
            found.add(module + "." + step.argval)
    for value in c.co_consts:
        if isinstance(value, types.CodeType):
            found |= imported(value)
    return found


IMPORTERS = {"import_module", "__import__"}


def absolute(level, name, package):
    """Full name of a relative import, None if it leaves the package."""
    if not level:
        return name
    parents = package.split(".") if package else []
    if len(parents) < level:
        return None
    return ".".join([*parents[:len(parents) - level + 1], *filter(None, [name])])


def called_import(call, package):
    """Module that a call of import_module or __import__ loads. None if only running it tells."""
    given = dict(zip(("name", "package"), call.args), **{k.arg: k.value for k in call.keywords})
    simple = getattr(call.func, "id", None) != "__import__" or len(call.args) + len(call.keywords) == 1
    if not simple or not given.keys() <= {"name", "package"}:  # level and fromlist of __import__, or **options
        return None
    name, base = given.get("name"), given.get("package")
    name = name.value if isinstance(name, ast.Constant) else None
    if not isinstance(name, str):
        return None
    level = len(name) - len(name.lstrip("."))
    if not level:
        return name
    if isinstance(base, ast.Name) and base.id == "__package__":
        base = package
    else:
        base = base.value if isinstance(base, ast.Constant) else None
    return absolute(level, name[level:], base) if isinstance(base, str) else None


@functools.lru_cache(maxsize=MAX_FILES)
def read_source(source, package):
    """Hash of a source file without its comments and formatting, the modules it imports, and
    whether it also imports modules whose names are known only when it runs."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            tree = ast.parse(source)
        digest = hashlib.sha256(ast.dump(tree).encode("utf-8", "replace")).hexdigest()
    except (SyntaxError, ValueError, RecursionError):
        return hashlib.sha256(source).hexdigest(), (), False
    nodes = list(ast.walk(tree))
    importers = IMPORTERS | {alias.asname for node in nodes if isinstance(node, ast.ImportFrom)
                             for alias in node.names if alias.name in IMPORTERS and alias.asname}
    imports, dynamic = set(), False
    for node in nodes:
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            imports.add(absolute(node.level, module, package))
            imports.update(absolute(node.level, (module + "." + alias.name).lstrip("."), package) for alias in node.names)
        elif isinstance(node, ast.Call) and getattr(node.func, "attr", getattr(node.func, "id", None)) in importers:
            name = called_import(node, package)
            dynamic |= name is None
            imports.add(name)
    return digest, tuple(sorted(imports - {None})), dynamic


def locate(name):
    """File of a module and the folders of its submodules. Imports nothing, because that runs code."""
    module = sys.modules.get(name)
    if module is not None:
        path, folders = getattr(module, "__file__", None), getattr(module, "__path__", None)
    else:
        parent = name.rpartition(".")[0]
        folders = locate(parent)[1] if parent else None
        if parent and folders is None:
            return None, None
        spec = importlib.machinery.PathFinder.find_spec(name, folders)
        if spec is None:
            return None, None
        path, folders = spec.origin if spec.has_location else None, spec.submodule_search_locations
    return os.path.abspath(path) if isinstance(path, str) else None, None if folders is None else list(folders)


def own_files(modules, main, unclear):
    """Files of the user that the strategy consists of: those of `modules` and all they import.
    Returns the hash of each file and the hash of its code. `main`, the file of the agent, has no
    hash of its code, because it often holds the period to run too. `loaded_code` covers it.
    Names are as they are imported, without the folder of the project."""
    files, sources, todo, seen = {}, {}, sorted(modules), set()
    while todo:
        name = todo.pop()
        if name in seen or not name or name.partition(".")[0] == "rbot":  # its version is recorded
            continue
        seen.add(name)
        try:
            path, _ = locate(name)
        except Exception:  # a finder or a module object of a library
            path = None
        if path and installed(path):
            continue
        todo.append(name.rpartition(".")[0])  # runs before its submodule
        if path is None:
            continue
        if name == "__main__":  # started with python -m
            name = getattr(getattr(sys.modules[name], "__spec__", None), "name", None) or name
        base = os.path.basename(path)
        package = name if base.startswith("__init__.") else name.rpartition(".")[0]
        label = "/".join([*filter(None, package.split(".")), base])
        try:
            with open(path, "rb") as file:
                source = file.read()
        except FileNotFoundError:  # a notebook, or code without a file: `loaded_code` read it
            continue
        except OSError:
            unclear.add(label)
            continue
        if len(files) == MAX_FILES:
            unclear.add("files")
            break
        files[label] = digest = hashlib.sha256(source).hexdigest()
        imports, dynamic = (), False
        if path.endswith((".py", ".pyw")):
            digest, imports, dynamic = read_source(source, package)
        if path != main:
            sources[label] = digest
        if dynamic:
            unclear.add("import_module in " + label)
        todo.extend(imports)
    return files, sources


def file_hash(path):
    try:
        with open(path, "rb") as file:
            return hashlib.sha256(file.read()).hexdigest()
    except (OSError, TypeError, ValueError):
        return None


def git(folder, *args):
    flags = dict(creationflags=subprocess.CREATE_NO_WINDOW) if os.name == "nt" else {}
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
    return subprocess.run(["git", "-C", folder, *args], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, env=env, timeout=2, **flags)


def git_state(path, digest):
    """Commit of the strategy file, and whether anything differs from it."""
    if path is None:
        return None
    seen = _git_seen.get((path, digest))
    if seen and time.monotonic() - seen[0] < 60:  # many runs in a row
        return seen[1]
    state = None
    try:
        folder, name = os.path.split(path)
        head = git(folder, "rev-parse", "HEAD")
        if head.returncode == 0:
            changed = git(folder, "status", "--porcelain", "--untracked-files=no")
            tracked = git(folder, "ls-files", "--error-unmatch", "--", name)
            state = dict(commit=head.stdout.decode().strip(), file_tracked=tracked.returncode == 0,
                         uncommitted_changes=bool(changed.stdout.strip()) if changed.returncode == 0 else None)
    except (OSError, subprocess.SubprocessError):
        pass
    _git_seen[path, digest] = (time.monotonic(), state)
    return state


def describe_agent(agent):
    module = agent if isinstance(agent, types.ModuleType) else sys.modules.get(type(agent).__module__)
    found = functions(agent)
    path = getattr(module, "__file__", None)
    path = os.path.abspath(path) if isinstance(path, str) else None
    digest = file_hash(path) if path else None
    if digest is None:
        path = None  # a notebook, or code without a file
    name = module.__name__ if module is agent else type(agent).__name__
    params, unclear = parameters(agent)
    parts, modules = loaded_code(agent, found, unclear)
    files, sources = own_files(modules | ({module.__name__} if path else set()), path, unclear)
    code_sha256 = None
    if found:
        if sources:
            parts["files"] = sources
        code_sha256 = hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()
    elif digest is None:
        unclear.add("code")
    return dict(name=name, file=os.path.basename(path) if path else None, file_sha256=digest,
                files=dict(sorted(files.items())), code_sha256=code_sha256, git=git_state(path, digest), not_compared=sorted(unclear), **params)


def describe(agent):
    file_values.cache_clear()
    try:
        about = describe_agent(agent)
    except Exception as error:  # a strange agent must not stop its run
        about = dict(name=type(agent).__name__, unreadable=type(error).__name__, not_compared=["agent"])
    rbot = sys.modules.get("rbot")
    return json.dumps(dict(
        run_id=uuid.uuid4().hex,
        agent=about,
        # Nothing about the computer or its user. Logs are passed on.
        environment=dict(rbot=getattr(rbot, "__version__", None), python=platform.python_version())), allow_nan=False)
