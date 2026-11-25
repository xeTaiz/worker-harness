from __future__ import annotations

import pytest

from wh_server.adapters import hujson


def test_comments_and_trailing_commas_are_ignored_outside_strings() -> None:
    text = """{
      // line comment
      "url": "https://x//y", /* block */ "s": "a,]b\\"",
      "list": [1, 2,],
    }"""
    assert hujson.loads(text) == {"url": "https://x//y", "s": 'a,]b"', "list": [1, 2]}


def test_empty_document_and_unterminated_comment() -> None:
    assert hujson.loads("  ") == {}
    with pytest.raises(ValueError):
        hujson.loads("{ /* open")
