"""
tbadb — Python binding for TurBoADB via ctypes.

Usage:
    import tbadb
    db = tbadb.connect("data.tba")
    rows = db.execute("SELECT COUNT(*), SUM(amount) FROM sales")
    for row in rows:
        print(row)
    db.close()

Or as a context manager:
    with tbadb.connect("data.tba") as db:
        for row in db.execute("SELECT * FROM events LIMIT 10"):
            print(row)
"""

import ctypes
import ctypes.util
import os
import sys
from pathlib import Path
from typing import Iterator, List, Optional, Any

# ── Library loading ────────────────────────────────────────────────────────────

def _find_library() -> ctypes.CDLL:
    """Locate and load liblsm (TurBoADB shared library)."""
    # 1. Explicit env var override
    override = os.environ.get("TBADB_LIB")
    if override:
        return ctypes.CDLL(override)

    # 2. Adjacent to this file (installed wheel)
    here = Path(__file__).parent
    for name in ("liblsm.so", "liblsm.dylib", "lsm.dll"):
        candidate = here / name
        if candidate.exists():
            return ctypes.CDLL(str(candidate))

    # 3. Cargo build output (development)
    project_root = here.parent.parent
    for profile in ("debug", "release"):
        for name in ("liblsm.so", "liblsm.dylib", "lsm.dll"):
            candidate = project_root / "target" / profile / name
            if candidate.exists():
                return ctypes.CDLL(str(candidate))

    # 4. System library path
    sys_name = ctypes.util.find_library("lsm")
    if sys_name:
        return ctypes.CDLL(sys_name)

    raise OSError(
        "Cannot find TurBoADB shared library (liblsm.so). "
        "Build it with `cargo build` and set TBADB_LIB if needed."
    )


_lib: Optional[ctypes.CDLL] = None


def _get_lib() -> ctypes.CDLL:
    global _lib
    if _lib is None:
        _lib = _find_library()
        _setup_ffi(_lib)
    return _lib


def _setup_ffi(lib: ctypes.CDLL) -> None:
    """Declare argtypes and restypes for all exported C functions."""
    # Opaque pointer types
    VoidP = ctypes.c_void_p

    lib.tba_open.argtypes = [ctypes.c_char_p]
    lib.tba_open.restype = VoidP

    lib.tba_close.argtypes = [VoidP]
    lib.tba_close.restype = None

    lib.tba_prepare.argtypes = [VoidP, ctypes.c_char_p]
    lib.tba_prepare.restype = VoidP

    lib.tba_execute.argtypes = [VoidP, VoidP]
    lib.tba_execute.restype = VoidP

    lib.tba_exec.argtypes = [VoidP, ctypes.c_char_p]
    lib.tba_exec.restype = ctypes.c_int

    lib.tba_step.argtypes = [VoidP]
    lib.tba_step.restype = ctypes.c_int

    lib.tba_column_count.argtypes = [VoidP]
    lib.tba_column_count.restype = ctypes.c_int

    lib.tba_column_name.argtypes = [VoidP, ctypes.c_int]
    lib.tba_column_name.restype = ctypes.c_char_p

    lib.tba_column_type.argtypes = [VoidP, ctypes.c_int]
    lib.tba_column_type.restype = ctypes.c_int

    lib.tba_column_int64.argtypes = [VoidP, ctypes.c_int]
    lib.tba_column_int64.restype = ctypes.c_int64

    lib.tba_column_double.argtypes = [VoidP, ctypes.c_int]
    lib.tba_column_double.restype = ctypes.c_double

    lib.tba_column_text.argtypes = [VoidP, ctypes.c_int]
    lib.tba_column_text.restype = ctypes.c_char_p

    lib.tba_column_is_null.argtypes = [VoidP, ctypes.c_int]
    lib.tba_column_is_null.restype = ctypes.c_int

    lib.tba_errmsg.argtypes = [VoidP]
    lib.tba_errmsg.restype = ctypes.c_char_p

    lib.tba_finalize.argtypes = [VoidP]
    lib.tba_finalize.restype = None

    lib.tba_result_free.argtypes = [VoidP]
    lib.tba_result_free.restype = None


# ── Constants ─────────────────────────────────────────────────────────────────
TBA_OK    = 0
TBA_ERROR = 1
TBA_ROW   = 100
TBA_DONE  = 101

TBA_TYPE_NULL   = 0
TBA_TYPE_INT64  = 1
TBA_TYPE_DOUBLE = 2
TBA_TYPE_TEXT   = 3


# ── Exceptions ────────────────────────────────────────────────────────────────

class TbaError(Exception):
    """Raised when the TurBoADB C API returns an error."""


# ── Result iterator ───────────────────────────────────────────────────────────

class Cursor:
    """Wraps a TbaResult handle; iterates rows as dicts or lists."""

    def __init__(self, lib: ctypes.CDLL, result_ptr, columns: List[str]):
        self._lib = lib
        self._ptr = result_ptr
        self._columns = columns
        self._closed = False

    @property
    def columns(self) -> List[str]:
        return self._columns

    def _read_row(self) -> List[Any]:
        row = []
        for i in range(len(self._columns)):
            if self._lib.tba_column_is_null(self._ptr, i):
                row.append(None)
                continue
            col_type = self._lib.tba_column_type(self._ptr, i)
            if col_type == TBA_TYPE_INT64:
                row.append(self._lib.tba_column_int64(self._ptr, i))
            elif col_type == TBA_TYPE_DOUBLE:
                row.append(self._lib.tba_column_double(self._ptr, i))
            elif col_type == TBA_TYPE_TEXT:
                raw = self._lib.tba_column_text(self._ptr, i)
                row.append(raw.decode("utf-8") if raw else None)
            else:
                row.append(None)
        return row

    def fetchone(self) -> Optional[dict]:
        if self._closed or self._ptr is None:
            return None
        rc = self._lib.tba_step(self._ptr)
        if rc == TBA_ROW:
            values = self._read_row()
            return dict(zip(self._columns, values))
        return None

    def fetchall(self) -> List[dict]:
        rows = []
        while True:
            row = self.fetchone()
            if row is None:
                break
            rows.append(row)
        return rows

    def __iter__(self) -> Iterator[dict]:
        while True:
            row = self.fetchone()
            if row is None:
                break
            yield row

    def close(self):
        if not self._closed and self._ptr is not None:
            self._lib.tba_result_free(self._ptr)
            self._ptr = None
            self._closed = True

    def __del__(self):
        self.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


# ── Connection ────────────────────────────────────────────────────────────────

class Connection:
    """A connection to a TurBoADB database."""

    def __init__(self, path: str):
        self._lib = _get_lib()
        self._ptr = self._lib.tba_open(path.encode("utf-8"))
        if not self._ptr:
            raise TbaError(f"Failed to open database at '{path}'")
        self._closed = False

    def execute(self, sql: str) -> Cursor:
        """Execute a SQL statement and return a Cursor over the results."""
        if self._closed:
            raise TbaError("Connection is closed")
        stmt_ptr = self._lib.tba_prepare(self._ptr, sql.encode("utf-8"))
        if not stmt_ptr:
            errmsg = self._lib.tba_errmsg(self._ptr)
            msg = errmsg.decode("utf-8") if errmsg else "Unknown error"
            raise TbaError(f"Prepare failed: {msg}")
        result_ptr = self._lib.tba_execute(self._ptr, stmt_ptr)
        self._lib.tba_finalize(stmt_ptr)
        if not result_ptr:
            errmsg = self._lib.tba_errmsg(self._ptr)
            msg = errmsg.decode("utf-8") if errmsg else "Unknown error"
            raise TbaError(f"Execute failed: {msg}")
        col_count = self._lib.tba_column_count(result_ptr)
        columns = []
        for i in range(col_count):
            raw = self._lib.tba_column_name(result_ptr, i)
            columns.append(raw.decode("utf-8") if raw else f"col{i}")
        return Cursor(self._lib, result_ptr, columns)

    def exec(self, sql: str) -> None:
        """Execute a DDL/DML statement; raise TbaError on failure."""
        if self._closed:
            raise TbaError("Connection is closed")
        rc = self._lib.tba_exec(self._ptr, sql.encode("utf-8"))
        if rc != TBA_OK:
            errmsg = self._lib.tba_errmsg(self._ptr)
            msg = errmsg.decode("utf-8") if errmsg else "Unknown error"
            raise TbaError(f"exec failed: {msg}")

    def sql(self, query: str) -> List[dict]:
        """Shorthand: execute and return all rows as a list of dicts."""
        with self.execute(query) as cursor:
            return cursor.fetchall()

    def close(self):
        if not self._closed and self._ptr:
            self._lib.tba_close(self._ptr)
            self._ptr = None
            self._closed = True

    def __del__(self):
        self.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


# ── Public API ────────────────────────────────────────────────────────────────

def connect(path: str) -> Connection:
    """Open or create a TurBoADB database at `path`. Returns a Connection."""
    return Connection(path)


# ── CLI helper (python -m tbadb path "SELECT ...") ────────────────────────────

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python tbadb.py <db_path> <sql>", file=sys.stderr)
        sys.exit(1)
    db_path, query = sys.argv[1], sys.argv[2]
    try:
        with connect(db_path) as conn:
            rows = conn.sql(query)
            if rows:
                print("\t".join(rows[0].keys()))
                for r in rows:
                    print("\t".join(str(v) for v in r.values()))
            else:
                print("(no rows)")
    except TbaError as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
