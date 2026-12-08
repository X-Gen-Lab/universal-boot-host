"""File-backed interlock evidence for Native fixtures."""

from pathlib import Path
from typing import Protocol

from uff_release import atomic_write, decode_json, limited_read

from .models import encode
from .scheduler import TaskBlocked


class SafetyInterlock(Protocol):
    """A provisioned station controller must keep a hold independently of Host.
    Read fresh feedback on observe and conditionally mutate the specified owner.
    An ambiguous release is reconciled from observed controller state.
    """

    binding: str

    def observe(self): ...
    def hold(self, current, expected): ...
    def release(self, current, expected): ...


class NativeInterlock:
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.binding = str(self.path)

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
