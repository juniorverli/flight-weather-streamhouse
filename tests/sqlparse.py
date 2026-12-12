"""Just enough SQL splitting for the static checks: statements, CREATE TABLE columns, SELECT lists."""

from __future__ import annotations

import re
from pathlib import Path


def strip_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def statements(sql: str) -> list[str]:
    """Split on semicolons outside single quotes. `EXECUTE STATEMENT SET BEGIN ... END;` stays one
    statement even though its body contains semicolons."""
    text = strip_comments(sql)
    out, buf, in_quote, depth_block = [], [], False, False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "'":
            in_quote = not in_quote
        if not in_quote:
            head = text[i : i + 5].upper()
            if head == "BEGIN" and text[:i].rstrip().upper().endswith("STATEMENT SET"):
                depth_block = True
            if (
                depth_block
                and text[i : i + 3].upper() == "END"
                and text[i + 3 :].lstrip().startswith(";")
            ):
                depth_block = False
            if ch == ";" and not depth_block:
                out.append("".join(buf).strip())
                buf = []
                i += 1
                continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        out.append(tail)
    return [s for s in out if s]


def split_top_level(text: str, sep: str = ",") -> list[str]:
    parts, depth, buf, in_quote = [], 0, [], False
    for ch in text:
        if ch == "'":
            in_quote = not in_quote
        if not in_quote:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == sep and depth == 0:
                parts.append("".join(buf).strip())
                buf = []
                continue
        buf.append(ch)
    if buf:
        parts.append("".join(buf).strip())
    return [p for p in parts if p]


def create_table_columns(statement: str) -> list[str]:
    """Column names of a CREATE TABLE statement, in order (constraints excluded)."""
    start = statement.index("(")
    depth, end = 0, start
    for i in range(start, len(statement)):
        depth += statement[i] == "("
        depth -= statement[i] == ")"
        if depth == 0:
            end = i
            break
    cols = []
    for part in split_top_level(statement[start + 1 : end]):
        first = part.split()[0].upper()
        if first in ("PRIMARY", "CONSTRAINT", "WATERMARK", "UNIQUE", "CHECK", "FOREIGN"):
            continue
        cols.append(part.split()[0].strip("`"))
    return cols


def select_list_names(select_sql: str) -> list[str]:
    """Output column names of `SELECT a, b AS c, t.d FROM ...` (plain references and aliases)."""
    body = re.search(r"SELECT\s+(.*?)\s+FROM\b", select_sql, re.S | re.I).group(1)
    names = []
    for item in split_top_level(body):
        alias = re.search(r"\bAS\s+`?(\w+)`?\s*$", item, re.I)
        names.append(alias.group(1) if alias else item.split(".")[-1].strip("`"))
    return names


def read(path: Path) -> str:
    return path.read_text()
