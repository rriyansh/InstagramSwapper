
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from main import gen_username, validate_session_id, mask


def test_gen_username_format() -> None:
    for _ in range(50):
        u = gen_username()
        assert "_" in u
        word, suffix = u.split("_", 1)
        assert 7 <= len(word) <= 10
        assert 4 <= len(suffix) <= 6
        assert all(c.isalnum() for c in word + suffix)


def test_validate_session_accepts() -> None:
    assert validate_session_id("sessionid=abc123; csrftoken=xyz")
    assert validate_session_id("a" * 20)


def test_validate_session_rejects() -> None:
    assert not validate_session_id("")
    assert not validate_session_id("short")
    assert not validate_session_id("has\nnewline_here_123")
    assert not validate_session_id("x" * 5000)


def test_mask() -> None:
    assert mask(None) == "<none>"
    assert mask("abc") == "abc"
    assert mask("abcdefghij") == "abcdef..."
