import subprocess
import sys
from pathlib import Path

import pytest

from taxiflow.config import WindowSettings


def test_processing_imports_without_network_access() -> None:
    # Import in a fresh interpreter so cached modules cannot hide startup work.
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "from unittest.mock import patch\n"
            "with patch('socket.socket.connect', side_effect=AssertionError('network access')):\n"
            "    import taxiflow.processing\n"
            "    import sys\n"
            "    assert 'taxiflow.adapters' not in sys.modules",
        ],
        check=True,
    )


def test_defaults_match_the_submission_and_example() -> None:
    example = Path(__file__).resolve().parents[2] / ".env.example"
    settings = dict(
        line.split("=", 1)
        for line in example.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#")
    )
    assert WindowSettings.from_env({}) == WindowSettings(60, 30)
    assert WindowSettings.from_env(settings) == WindowSettings(60, 30)


def test_explicit_settings_allow_zero_lateness() -> None:
    env = {"WINDOW_SECONDS": "120", "ALLOWED_LATENESS_SECONDS": "0"}
    assert WindowSettings.from_env(env) == WindowSettings(120, 0)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("WINDOW_SECONDS", "0"),
        ("WINDOW_SECONDS", "-1"),
        ("WINDOW_SECONDS", "1.5"),
        ("ALLOWED_LATENESS_SECONDS", "-1"),
        ("ALLOWED_LATENESS_SECONDS", "invalid"),
    ],
)
def test_invalid_settings_are_rejected(key: str, value: str) -> None:
    with pytest.raises(ValueError):
        WindowSettings.from_env({key: value})
