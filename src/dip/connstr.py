"""Parser for SQL Server style ``Key=Value;Key2=Value2`` connection strings."""

from __future__ import annotations


def parse_connection_string(s: str) -> dict[str, str]:
    """Parse a SQL Server style connection string into a lowercase-keyed dict.

    Keys are trimmed and lowercased; unquoted values are trimmed. A value may
    be wrapped in matching double or single quotes, inside which ``;`` and ``=``
    are literal and a doubled quote character (``""`` or ``''``) stands for one
    quote; surrounding quotes are removed while inner whitespace is preserved.
    Empty segments are ignored, repeated keys take the last value, and a
    segment without ``=``, with an empty key, or with malformed quoting raises
    ``ValueError``.
    """
    result: dict[str, str] = {}
    n = len(s)
    i = 0

    while i < n:
        while i < n and s[i].isspace():
            i += 1
        if i >= n:
            break
        if s[i] == ";":
            i += 1
            continue

        key_start = i
        while i < n and s[i] not in ("=", ";"):
            i += 1

        if i >= n or s[i] == ";":
            segment = s[key_start:i].strip()
            raise ValueError(f"missing '=' in connection string segment: {segment!r}")

        key = s[key_start:i].strip().lower()
        if not key:
            raise ValueError("empty key in connection string segment")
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
                raise ValueError(f"unterminated quoted value for key {key!r}")

            while i < n and s[i].isspace():
                i += 1
            if i < n:
                if s[i] != ";":
                    raise ValueError(
                        f"unexpected character {s[i]!r} after closing quote for key {key!r}"
                    )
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
