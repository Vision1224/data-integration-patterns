"""Tests for SQL Server style connection string parsing."""

from __future__ import annotations

import pytest

from dip.connstr import parse_connection_string


def test_basic_key_value_pairs() -> None:
    assert parse_connection_string("Server=db.example.local;Database=warehouse;Port=1433") == {
        "server": "db.example.local",
        "database": "warehouse",
        "port": "1433",
    }


def test_keys_are_trimmed_and_lowercased_and_values_trimmed() -> None:
    assert parse_connection_string("  SERVER = host1 ;  User ID =  alice  ; Trust = yes ") == {
        "server": "host1",
        "user id": "alice",
        "trust": "yes",
    }


def test_empty_values_are_allowed() -> None:
    assert parse_connection_string("Empty=;Spaces=   ;DQ=\"\";SQ=''") == {
        "empty": "",
        "spaces": "",
        "dq": "",
        "sq": "",
    }


def test_double_quoted_value_preserves_delimiters_and_unescapes_quotes() -> None:
    raw = 'Key="a;b=c";Quoted="say ""hi""";Wrapped="""x""";Single="""""";Mixed="it\'s ok"'
    assert parse_connection_string(raw) == {
        "key": "a;b=c",
        "quoted": 'say "hi"',
        "wrapped": '"x"',
        "single": '""',
        "mixed": "it's ok",
    }


def test_single_quoted_value_preserves_delimiters_and_unescapes_quotes() -> None:
    raw = "Key='a;b=c';Quoted='it''s fine';Wrapped='''x''';One='''';Mixed='say \"hi\"'"
    assert parse_connection_string(raw) == {
        "key": "a;b=c",
        "quoted": "it's fine",
        "wrapped": "'x'",
        "one": "'",
        "mixed": 'say "hi"',
    }


def test_whitespace_around_quoted_value_is_trimmed_and_inner_whitespace_kept() -> None:
    assert parse_connection_string('A=  "  keep me  "  ; B= \'  also  \' ; C=plain') == {
        "a": "  keep me  ",
        "b": "  also  ",
        "c": "plain",
    }


def test_unquoted_value_keeps_embedded_equals_and_quotes() -> None:
    assert parse_connection_string("Opt=a=b=c;Name=O'Brien") == {
        "opt": "a=b=c",
        "name": "O'Brien",
    }


@pytest.mark.parametrize("raw", ["", "   ", ";", ";;", " ; ; "])
def test_empty_and_whitespace_only_strings_return_empty_dict(raw: str) -> None:
    assert parse_connection_string(raw) == {}


def test_empty_segments_are_ignored() -> None:
    assert parse_connection_string("; ;Server=one;;Database=two; ;") == {
        "server": "one",
        "database": "two",
    }


def test_repeated_keys_use_last_value() -> None:
    assert parse_connection_string("Server=first;server=second; SERVER = third") == {
        "server": "third",
    }


@pytest.mark.parametrize(
    "raw",
    [
        "Server",
        "Server=host;NoEquals",
        "NoEquals;Server=host",
        "Server=host;  bad segment  ;Database=db",
        'Key="unterminated',
        "Key='unterminated;Other=1",
        'Key="value"trailing;Other=1',
    ],
)
def test_invalid_segments_raise_value_error(raw: str) -> None:
    with pytest.raises(ValueError):
        parse_connection_string(raw)


@pytest.mark.parametrize(
    "raw",
    [
        "=value",
        " = value",
        "A=1;=2",
        "=",
        "A=1;  =  ;B=2",
        '="quoted"',
    ],
)
def test_empty_key_raises_value_error(raw: str) -> None:
    with pytest.raises(ValueError, match="empty key"):
        parse_connection_string(raw)
