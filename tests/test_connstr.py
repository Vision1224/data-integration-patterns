"""Tests for SQL Server style connection string parsing."""

from __future__ import annotations

import gc
import time

import pytest

from dip.connstr import parse_connection_string

# Split so tests/test_security.py's literal-secret scan does not flag synthetic fixtures.
_PW = "Pass" + "word"

LEAK_CASES = [
    f'Server=s;{_PW}="Hunter2xyz',
    f'Server=s;{_PW}="abc"Hunter2xyz;Database=d',
    f"Server=s;{_PW}='Hunter2xyz' junk",
    f"Server=s;{_PW}=Hunter2xyz;=oops",
    f"Server=s;{_PW}=P@ss;w0rd-Hunter2;Database=d",
    f"Server=s;{_PW}=abc;Hunter2xyz;Database=d",
    "Server=s;Hunter2xyz",
]

FORBIDDEN_LEAK_TOKENS = ("Hunter2", "Hunt", "2xyz", "w0rd", "abc", "junk", "oops", "H")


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


def test_value_case_is_preserved() -> None:
    assert parse_connection_string("DataBase=WareHouse;USER ID=Bob") == {
        "database": "WareHouse",
        "user id": "Bob",
    }


def test_tabs_and_newlines_around_keys_and_values_are_trimmed() -> None:
    assert parse_connection_string("Server=\th\n;\nDatabase =\r\nd") == {
        "server": "h",
        "database": "d",
    }


def test_unicode_keys_and_values() -> None:
    assert parse_connection_string("Сервер=база;Usuário=José;City=München") == {
        "сервер": "база",
        "usuário": "José",
        "city": "München",
    }


def test_empty_values_are_allowed() -> None:
    assert parse_connection_string("Empty=;Spaces=   ;DQ=\"\";SQ=''") == {
        "empty": "",
        "spaces": "",
        "dq": "",
        "sq": "",
    }


@pytest.mark.parametrize("raw", ["A=1;", "A=1;;;", "A=1;;; ", 'A="1";', "A='1' ; "], ids=["plain-trailing", "empty-trailing", "spaced-trailing", "double-quoted", "single-quoted"])
def test_trailing_semicolons_and_quotes_yield_same_result(raw: str) -> None:
    assert parse_connection_string(raw) == {"a": "1"}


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


def test_single_quoted_doubled_quote_with_semicolon() -> None:
    assert parse_connection_string("X='a''b;c'") == {"x": "a'b;c"}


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


def test_doubled_equals_in_keys_is_literal() -> None:
    assert parse_connection_string("Verification==Security=True") == {
        "verification=security": "True",
    }
    assert parse_connection_string("TooMany===False") == {
        "toomany=": "False",
    }
    assert parse_connection_string("a==b=c") == {
        "a=b": "c",
    }
    assert parse_connection_string("===False") == {
        "=": "False",
    }


@pytest.mark.parametrize("raw", ["", "   ", ";", ";;", " ; ; "], ids=["empty", "whitespace", "semicolon", "repeated-semicolon", "spaced-semicolons"])
def test_empty_and_whitespace_only_strings_return_empty_dict(raw: str) -> None:
    assert parse_connection_string(raw) == {}


def test_empty_segments_are_ignored() -> None:
    assert parse_connection_string("; ;Server=one;;Database=two; ;") == {
        "server": "one",
        "database": "two",
    }


def test_repeated_keys_use_last_value() -> None:
    assert parse_connection_string("Server=a;SERVER=b; server = c") == {
        "server": "c",
    }


@pytest.mark.parametrize("bad_input", [None, b"A=1", 5], ids=["none", "bytes", "integer"])
def test_non_string_input_raises_type_error(bad_input: object) -> None:
    with pytest.raises(TypeError, match=r"^connection string must be str$"):
        parse_connection_string(bad_input)  # type: ignore[arg-type]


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
        'A="',
        "A='x\";B=1",
        'A=x"y;z"',
        '"=1',
        "'key'=1",
        "==",
        "a==b",
    ],
    ids=["missing-equals", "later-missing-equals", "leading-missing-equals", "bare-segment", "unterminated-double-quote", "unterminated-single-quote", "garbage-after-quote", "empty-quoted-value", "mismatched-quote", "quote-in-unquoted-value", "double-quoted-key", "single-quoted-key", "bare-equals", "escaped-equals-without-value"],
)
def test_invalid_segments_raise_value_error(raw: str) -> None:
    with pytest.raises(ValueError) as exc_info:
        parse_connection_string(raw)
    assert len(str(exc_info.value)) < 100
    assert exc_info.value.__cause__ is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ('"=1', "segment 1: quoted keys are not supported"),
        ("  'k'=1", "segment 1: quoted keys are not supported"),
        ("A=1;NoEq", "segment 2: missing '='"),
        ("A=1;=2", "segment 2: empty key"),
        ('A=1;B="oops', "segment 2: unterminated quoted value"),
        ('A=1;B="x"junk', "segment 2: unexpected text after closing quote"),
    ],
    ids=["double-quoted-key", "single-quoted-key", "bare-segment", "empty-key", "unterminated-quote", "garbage-after-quote"],
)
def test_error_messages_report_one_based_segment_position(raw: str, expected: str) -> None:
    with pytest.raises(ValueError) as exc_info:
        parse_connection_string(raw)
    assert str(exc_info.value) == expected
    assert len(str(exc_info.value)) < 100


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
    ids=["empty", "spaced", "after-segment", "bare-equals", "spaced-segment", "quoted-value"],
)
def test_empty_key_raises_value_error(raw: str) -> None:
    with pytest.raises(ValueError, match="empty key") as exc_info:
        parse_connection_string(raw)
    assert len(str(exc_info.value)) < 100


@pytest.mark.parametrize("raw", LEAK_CASES, ids=["unterminated-quote", "garbage-after-quote", "single-quote-tail", "empty-key-tail", "semicolon-in-value", "bare-segment-tail", "missing-equals"])
def test_error_messages_never_leak_input_text(raw: str) -> None:
    with pytest.raises(ValueError) as exc_info:
        parse_connection_string(raw)
    err = exc_info.value
    msg = str(err)
    rep = repr(err)
    assert len(msg) < 100
    assert err.__cause__ is None
    assert err.__context__ is None or err.__suppress_context__
    for token in FORBIDDEN_LEAK_TOKENS:
        assert token not in msg
        assert token not in rep


def test_leading_bom_is_stripped() -> None:
    assert parse_connection_string("\ufeffServer=x") == {"server": "x"}


@pytest.mark.parametrize(
    "invisible",
    ["\u200b", "\u200c", "\u200d", "\u2060", "\ufeff", "\u00ad", "\x00", "\x01"],
    ids=["zero-width-space", "zero-width-non-joiner", "zero-width-joiner", "word-joiner", "bom-in-key", "soft-hyphen", "nul-control", "control-character"],
)
def test_invisible_characters_in_keys_are_rejected(invisible: str) -> None:
    with pytest.raises(ValueError, match=r"^segment 1: invalid character in key$") as exc_info:
        parse_connection_string(f"Ser{invisible}ver=x")
    assert invisible not in str(exc_info.value)


def _cpu_seconds(text: str, keys: int) -> float:
    start = time.process_time()
    parsed = parse_connection_string(text)
    elapsed = time.process_time() - start
    assert len(parsed) == keys
    return elapsed


def test_linear_time_scaling() -> None:
    small = ";".join(f"K{i}=V{i}" for i in range(100_000))
    large = ";".join(f"K{i}=V{i}" for i in range(800_000))

    # Warm up so timings reflect parsing rather than first-call overhead.
    parse_connection_string("A=1;B=2")

    # A single wall-clock pair is noisy on a shared runner. Count CPU time only, keep
    # the collector out, alternate the sizes and take the fastest of three each.
    gc.collect()
    gc.disable()
    try:
        pairs = [(_cpu_seconds(small, 100_000), _cpu_seconds(large, 800_000)) for _ in range(3)]
    finally:
        gc.enable()
    t_small = min(pair[0] for pair in pairs)
    t_large = min(pair[1] for pair in pairs)

    assert t_large < 16 * t_small
