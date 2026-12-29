"""libbdx from Python: a thin layer over the C functions, only the standard library is needed.

    node = bdx.Node("/path/to/libbdx.so", dir="data")
    node.search(text="big buck bunny")["hits"]
"""
import ctypes
import json


class Error(Exception):
    pass


class Node:
    def __init__(self, library, **config):
        lib = self._lib = ctypes.CDLL(library)
        # void*, not char*: ctypes would copy a char* and lose the address that has to be freed
        for name, result, args in (
            ("bdx_start", ctypes.c_void_p, [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]),
            ("bdx_call", ctypes.c_void_p, [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]),
            ("bdx_next", ctypes.c_void_p, [ctypes.c_void_p, ctypes.c_uint32]),
            ("bdx_free", None, [ctypes.c_void_p]),
            ("bdx_stop", None, [ctypes.c_void_p]),
        ):
            f = getattr(lib, name)
            f.restype, f.argtypes = result, args
        error = ctypes.c_void_p()
        self._node = lib.bdx_start(json.dumps(config).encode(), ctypes.byref(error))
        if not self._node:
            raise Error(self._text(error.value))

    def _text(self, p):
        if not p:
            return None
        try:
            return ctypes.string_at(p).decode()
        finally:
            self._lib.bdx_free(p)

    def call(self, method, **params):
        r = json.loads(self._text(self._lib.bdx_call(self._node, method.encode(), json.dumps(params).encode())))
        if "error" in r:
            raise Error(r["error"])
        return r

    def __getattr__(self, method):
        if method.startswith("_"):
            raise AttributeError(method)
        return lambda **params: self.call(method, **params)

    def next(self, timeout=1.0):
        """The next event of the subscriptions, None if none came in time."""
        r = self._text(self._lib.bdx_next(self._node, int(timeout * 1000)))
        return json.loads(r) if r else None

    def stop(self):
        node, self._node = self._node, None
        if node:
            self._lib.bdx_stop(node)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()
