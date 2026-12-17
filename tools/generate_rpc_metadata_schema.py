#!/usr/bin/env python3
from __future__ import annotations

import argparse
import pathlib
import re
import sys

MESSAGE_RE = re.compile(r"\bmessage\s+(\w+)\s*\{(.*?)\}", re.S)
FIELD_RE = re.compile(
    r"^\s*(?:repeated\s+)?[A-Za-z_][A-Za-z0-9_.<>]*\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([1-9][0-9]*)\s*;",
    re.M,
)


def cpp_name(name: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in name.split("_"))


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate RPC metadata field-number constants from .proto")
    parser.add_argument("--proto", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    proto_path = pathlib.Path(args.proto)
    text = proto_path.read_text(encoding="utf-8")
    messages = {}
    for message_name, body in MESSAGE_RE.findall(text):
        fields = [(name, int(number)) for name, number in FIELD_RE.findall(body)]
        if fields:
            messages[message_name] = fields

    required = {"RequestMeta", "ResponseMeta"}
    missing = required.difference(messages)
    if missing:
        print(f"missing message(s) in {proto_path}: {sorted(missing)}", file=sys.stderr)
        return 2

    lines = [
        "#pragma once",
        "",
        "#include <cstdint>",
        "",
        "// Generated from My_Mini_RPC/proto/rpc_metadata.proto. Do not edit by hand.",
        "namespace mmrpc::rpc::schema {",
        "",
    ]
    for message_name in ("RequestMeta", "ResponseMeta"):
        namespace = "request_meta" if message_name == "RequestMeta" else "response_meta"
        lines.append(f"namespace {namespace} {{")
        seen = set()
        for field_name, field_number in messages[message_name]:
            if field_number in seen:
                print(f"duplicate field number {field_number} in {message_name}", file=sys.stderr)
                return 2
            seen.add(field_number)
            lines.append(
                f"inline constexpr std::uint32_t k{cpp_name(field_name)} = {field_number}U;"
            )
        lines.append(f"}}  // namespace {namespace}")
        lines.append("")
    lines.append("}  // namespace mmrpc::rpc::schema")
    lines.append("")

    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    content = "\n".join(lines)
    if not out.exists() or out.read_text(encoding="utf-8") != content:
        out.write_text(content, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
