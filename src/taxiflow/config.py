"""Read timing settings without opening connections or loading secrets."""

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class WindowSettings:
    window_seconds: int = 60
    allowed_lateness_seconds: int = 30

    def __post_init__(self) -> None:
        if self.window_seconds <= 0:
            raise ValueError("WINDOW_SECONDS must be positive")
        if self.allowed_lateness_seconds < 0:
            raise ValueError("ALLOWED_LATENESS_SECONDS cannot be negative")

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "WindowSettings":
        defaults = cls()
        return cls(
            window_seconds=int(env.get("WINDOW_SECONDS", defaults.window_seconds)),
            allowed_lateness_seconds=int(
                env.get("ALLOWED_LATENESS_SECONDS", defaults.allowed_lateness_seconds)
            ),
        )
