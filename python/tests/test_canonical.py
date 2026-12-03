import hashlib
import json
import unittest
from pathlib import Path

from lumen_trace import canonical_json, compute_cassette_key, compute_client_cassette_key

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"
# Shared with `crates/lumen-trace-format` and `packages/core/test/canonical.test.ts`.
CASES = json.loads((FIXTURES / "canonical-json.json").read_text(encoding="utf-8"))


def reference_client_key(text: str) -> str:
    units = text.encode("utf-16-be", "surrogatepass")
    value = 0xCBF29CE484222325
    for i in range(0, len(units), 2):
        value ^= int.from_bytes(units[i : i + 2], "big")
        value = (value * 0x100000001B3) % (1 << 64)
    return f"{value:016x}"


class CanonicalJsonTest(unittest.TestCase):
    def test_the_shared_golden_file(self) -> None:
        self.assertGreaterEqual(len(CASES), 10)
        for case in CASES:
            with self.subTest(case["name"]):
                value = json.loads(case["input"])
                self.assertEqual(canonical_json(value), case["canonical"])
                self.assertEqual(
                    compute_cassette_key("llm_completion", "claude-sonnet-4-6", value),
                    case["cassetteKey"],
                )

    def test_numbers_print_as_ecmascript_doubles(self) -> None:
        for value, text in [
            (0, "0"),
            (-0.0, "0"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (123e-20, "1.23e-18"),
            (0.000001, "0.000001"),
            (1e-7, "1e-7"),
            (-1.5, "-1.5"),
            (2**53 + 1, "9007199254740992"),
            (5e-324, "5e-324"),
        ]:
            with self.subTest(value=value):
                self.assertEqual(canonical_json(value), text)
        for bad in [float("nan"), float("inf"), 10**400]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                canonical_json(bad)

    def test_strings_and_keys_follow_json_stringify_and_utf16_order(self) -> None:
        separator = chr(0x2028)  # Printed as is, as `JSON.stringify` does since ES2019.
        self.assertEqual(
            canonical_json(separator + "\x7f\x1f\ud800\u00e9"),
            '"' + separator + '\x7f\\u001f\\ud800\u00e9"',
        )
        # U+FF61 sorts before U+1F600 by code point, but after it by UTF-16 code unit (0xD83D).
        self.assertEqual(
            canonical_json({"\U0001f600": 1, chr(0xFF61): 2, "b": 3, "a": [True, None]}),
            '{"a":[true,null],"b":3,"\U0001f600":1,"' + chr(0xFF61) + '":2}',
        )
        with self.assertRaises(TypeError):
            canonical_json({1: 2})
        with self.assertRaises(TypeError):
            canonical_json({"set": {1}})

    def test_client_keys_match_the_typescript_fnv_reference(self) -> None:
        for case in CASES:
            value = json.loads(case["input"])
            text = f"mcp_tool_call:mcp://srv:{canonical_json(value)}"
            self.assertEqual(
                compute_client_cassette_key("mcp_tool_call", "mcp://srv", value),
                reference_client_key(text),
            )

    def test_archive_keys_hash_the_utf8_canonical_text(self) -> None:
        request = {"messages": [{"role": "user", "content": "héllo"}]}
        expected = hashlib.sha256(
            f"llm_completion:m:{canonical_json(request)}".encode()
        ).hexdigest()
        self.assertEqual(compute_cassette_key("llm_completion", "m", request), expected)


if __name__ == "__main__":
    unittest.main()
