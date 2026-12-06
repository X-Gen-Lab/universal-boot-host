"""File-backed interlock evidence for Native fixtures."""

from pathlib import Path

from uff_release import atomic_write, decode_json, limited_read

from .models import encode
from .scheduler import TaskBlocked


class NativeInterlock:
    def __init__(self, path):
        self.path = Path(path).resolve()

    def observe(self):
        try:
            state = decode_json(limited_read(self.path, 4096))
        except FileNotFoundError:
            return None
        if (not isinstance(state, dict) or set(state) != {"phase", "run", "manifest"}
                or state["phase"] not in {"held", "released"}):
            raise TaskBlocked("invalid Native interlock evidence")
        return state

    def hold(self, current, expected):
        if self.observe() != expected:
            raise TaskBlocked("Native interlock changed before hold")
        atomic_write(self.path, encode(current))

    def release(self, current, expected):
        if self.observe() != expected:
            raise TaskBlocked("Native interlock changed before release")
        atomic_write(self.path, encode(current))
