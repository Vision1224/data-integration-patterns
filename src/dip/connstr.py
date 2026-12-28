"""Parser for SQL Server style ``Key=Value;Key2=Value2`` connection strings."""

from __future__ import annotations

import unicodedata


def parse_connection_string(s: str) -> dict[str, str]:
    """Parse a SQL Server style connection string into a lowercase-keyed dict.

    Keys are trimmed and lowercased; unquoted values are trimmed. Following the
    OLE DB/ADO.NET rule, a doubled ``==`` inside a key stands for one literal
    ``=`` in the key, while values may contain ``=`` freely. Keys have no
    quoting syntax: a key starting with ``"`` or ``'`` raises ``ValueError``.

    A value may be wrapped in matching double or single quotes, inside which
    ``;`` and ``=`` are literal and a doubled quote character (``""`` or ``''``)
    stands for one quote; surrounding quotes are removed while inner whitespace
    is preserved.

    Empty segments are ignored and repeated keys take the last value. Passing a
    non-``str`` raises ``TypeError``. Error messages identify failing segments
    only by 1-based position and never echo input text, so credentials cannot
    leak through exception messages.
    """
    if not isinstance(s, str):
        raise TypeError("connection string must be str")

    # Connection strings copied from text sources may carry a leading BOM.
    s = s.removeprefix("\ufeff")

    result: dict[str, str] = {}
    n = len(s)
    i = 0
    segment = 0

    while i < n:
        while i < n and s[i].isspace():
            i += 1
        if i >= n:
            break
        if s[i] == ";":
            i += 1
            continue

        segment += 1

        if s[i] in ('"', "'"):
            raise ValueError(f"segment {segment}: quoted keys are not supported") from None

        span_start = i
        key_parts: list[str] | None = None
        found_eq = False
        while i < n:
            ch = s[i]
            if ch == ";":
                break
            if ch == "=":
                if i + 1 < n and s[i + 1] == "=":
                    if key_parts is None:
                        key_parts = []
                    key_parts.append(s[span_start:i])
                    key_parts.append("=")
                    i += 2
                    span_start = i
                    continue
                found_eq = True
                break
            i += 1

        if not found_eq:
            raise ValueError(f"segment {segment}: missing '='") from None

        if key_parts is None:
            raw_key = s[span_start:i]
        else:
            key_parts.append(s[span_start:i])
            raw_key = "".join(key_parts)

        key = raw_key.strip().lower()
        if not key:
            raise ValueError(f"segment {segment}: empty key") from None
        if any(unicodedata.category(ch) in {"Cc", "Cf"} for ch in key):
            raise ValueError(
                f"segment {segment}: invalid character in key"
            ) from None
        i += 1  # consume '='

        while i < n and s[i].isspace():
            i += 1

        if i < n and s[i] in ('"', "'"):
            quote = s[i]
            i += 1  # consume opening quote
            chars: list[str] = []
            closed = False
            while i < n:
                ch = s[i]
                if ch == quote:
                    if i + 1 < n and s[i + 1] == quote:
                        chars.append(quote)
                        i += 2
                        continue
                    closed = True
                    i += 1  # consume closing quote
                    break
                chars.append(ch)
                i += 1

            if not closed:
                raise ValueError(
                    f"segment {segment}: unterminated quoted value"
                ) from None

            while i < n and s[i].isspace():
                i += 1
            if i < n:
                if s[i] != ";":
                    raise ValueError(
                        f"segment {segment}: unexpected text after closing quote"
                    ) from None
                i += 1  # consume ';'

            value = "".join(chars)
        else:
            val_start = i
            while i < n and s[i] != ";":
                i += 1
            value = s[val_start:i].strip()
            if i < n and s[i] == ";":
                i += 1  # consume ';'

        result[key] = value

    return result
