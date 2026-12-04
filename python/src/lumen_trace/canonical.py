"""Canonical JSON (RFC 8785) and cassette keys, byte for byte as the Rust and TypeScript implementations.

Every number is printed as an ECMAScript double (integers beyond 2**53 lose precision exactly as
``JSON.parse`` loses it), object keys are sorted by UTF-16 code units, and strings are escaped as
``JSON.stringify`` escapes them. ``fixtures/canonical-json.json`` pins the output for all three runtimes.
"""

from __future__ import annotations

import hashlib
import math
from decimal import Decimal
from typing import TypeAlias

JsonValue: TypeAlias = "bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None"

__all__ = [
    "JsonValue",
    "canonical_json",
    "compute_cassette_key",
    "compute_client_cassette_key",
]

_ESCAPES = {
    '"': '\\"',
    "\\": "\\\\",
    "\b": "\\b",
    "\f": "\\f",
    "\n": "\\n",
    "\r": "\\r",
    "\t": "\\t",
}


def _string(text: str) -> str:
    out = ['"']
    for char in text:
        escaped = _ESCAPES.get(char)
        if escaped is not None:
            out.append(escaped)
            continue
        point = ord(char)
        # Control characters, and lone surrogates (which `JSON.stringify` escapes rather than emit invalid
        # UTF-16), as lowercase `\uXXXX`.
        if point < 0x20 or 0xD800 <= point <= 0xDFFF:
            out.append(f"\\u{point:04x}")
        else:
            out.append(char)
    out.append('"')
    return "".join(out)


def _number(value: int | float) -> str:
    try:
        number = float(value)
    except OverflowError:
        raise ValueError(f"{value} is beyond the range of a double") from None
    if not math.isfinite(number):
        raise ValueError(f"{value} is not a JSON number")
    if number == 0:
        return "0"  # Also -0.
    # `repr` prints the shortest digits that round-trip, as ECMAScript's Number::toString chooses them.
    sign, digit_tuple, exponent = Decimal(repr(number)).as_tuple()
    assert isinstance(exponent, int)
    digits = "".join(map(str, digit_tuple)).rstrip("0")
    exponent += len(digit_tuple) - len(digits)
    k = len(digits)
    n = k + exponent  # The decimal point sits after `n` digits.
    if k <= n <= 21:
        text = digits + "0" * (n - k)
    elif 0 < n <= 21:
        text = f"{digits[:n]}.{digits[n:]}"
    elif -6 < n <= 0:
        text = f"0.{'0' * -n}{digits}"
    else:
        mantissa = digits if k == 1 else f"{digits[0]}.{digits[1:]}"
        text = f"{mantissa}e{'+' if n - 1 >= 0 else '-'}{abs(n - 1)}"
    return ("-" if sign else "") + text


def _utf16_units(key: str) -> bytes:
    return key.encode("utf-16-be", "surrogatepass")


def _write(value: object, out: list[str]) -> None:
    if value is None:
        out.append("null")
    elif value is True:
        out.append("true")
    elif value is False:
        out.append("false")
    elif isinstance(value, (int, float)):
        out.append(_number(value))
    elif isinstance(value, str):
        out.append(_string(value))
    elif isinstance(value, (list, tuple)):
        out.append("[")
        for i, item in enumerate(value):
            if i:
                out.append(",")
            _write(item, out)
        out.append("]")
    elif isinstance(value, dict):
        for key in value:
            if not isinstance(key, str):
                raise TypeError(f"object keys must be strings, not {type(key).__name__}")
        out.append("{")
        for i, key in enumerate(sorted(value, key=_utf16_units)):
            if i:
                out.append(",")
            out.append(_string(key))
            out.append(":")
            _write(value[key], out)
        out.append("}")
    else:
        raise TypeError(f"{type(value).__name__} is not a JSON value")


def canonical_json(value: JsonValue) -> str:
    """The RFC 8785 canonical form of ``value``, as Rust's ``canonical_json`` and TypeScript's
    ``canonicalizeJson`` print it."""
    out: list[str] = []
    _write(value, out)
    return "".join(out)


def compute_cassette_key(kind: str, model_or_server: str, request: JsonValue) -> str:
    """The SHA-256 cassette key a ``.trace`` archive stores for a step: the hex digest of
    ``kind:model_or_server:canonical_json(request)`` in UTF-8."""
    hasher = hashlib.sha256()
    hasher.update(f"{kind}:{model_or_server}:".encode())
    hasher.update(canonical_json(request).encode("utf-8", "surrogatepass"))
    return hasher.hexdigest()


def compute_client_cassette_key(kind: str, model_or_server: str, request: JsonValue) -> str:
    """The 64-bit FNV-1a key ``ForkSession`` in ``@lumen-trace/core`` gives steps it runs live: over the
    UTF-16 code units of ``kind:model_or_server:canonical_json(request)``, as 16 hex digits."""
    units = _utf16_units(f"{kind}:{model_or_server}:{canonical_json(request)}")
    value = 0xCBF29CE484222325
    for i in range(0, len(units), 2):
        value ^= (units[i] << 8) | units[i + 1]
        value = (value * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return f"{value:016x}"
