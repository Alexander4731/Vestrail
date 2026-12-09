"""Read and display only Vestrail's finding-summary/v1 file contract."""

import sys

# Fail before stdlib imports when invoked without the documented isolation flags.
# This cannot retroactively sandbox Python's interpreter initialization.
if __name__ == "__main__" and not (
    sys.flags.isolated and sys.flags.no_site and sys.flags.dont_write_bytecode
):
    sys.stderr.write("error: isolated_python_required\n")
    raise SystemExit(2)

import json
import os
import stat


MAX_BYTES = 4 * 1024 * 1024
MAX_RECORDS = 10_000
MIN_INT64 = -(1 << 63)
MAX_INT64 = (1 << 63) - 1

FIELDS = (
    "finding_id",
    "severity",
    "manual_status",
    "verification_state",
    "assurance",
    "evidence_version",
    "verification_evidence_version",
    "stale",
)
FIELD_SET = frozenset(FIELDS)
ENUMS = {
    "severity": {"critical", "high", "medium", "low", "info", "unknown"},
    "manual_status": {
        "pending", "in_progress", "confirmed", "resolved", "fixed",
        "false_positive", "ignored", "duplicate", "risk_accepted", "unknown",
    },
    "verification_state": {
        "candidate", "running", "verified", "not_reproduced", "inconclusive",
        "legacy_unverified", "unknown",
    },
    "assurance": {"none", "evidence_bound", "semantic_verified", "unknown"},
}


class Rejected(ValueError):
    pass


def read_stdin():
    if sys.stdin is None:
        raise Rejected("regular_stdin_required")
    data = bytearray()
    try:
        descriptor = sys.stdin.fileno()
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise Rejected("regular_stdin_required")
        # Read the checked descriptor without buffered read-ahead. Short reads
        # are not EOF; stop only on empty input or after the sentinel byte.
        while len(data) <= MAX_BYTES:
            remaining = MAX_BYTES + 1 - len(data)
            chunk = os.read(descriptor, min(64 * 1024, remaining))
            if not chunk:
                break
            data.extend(chunk)
    except OSError:
        raise Rejected("stdin_unavailable") from None
    if len(data) > MAX_BYTES:
        raise Rejected("too_many_bytes")
    return data


def bound_structure(text):
    # Bound the structure before json builds Python containers. This pass just
    # budgets delimiters outside strings; json still checks the entire grammar.
    opens = "{[{"
    closes = "}]}"
    max_separators = (1, MAX_RECORDS - 1, len(FIELDS) - 1)
    separators = [0, 0, 0]
    depth = 0
    in_string = False
    escaped = False
    for char in text:
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char in "{[":
            if depth == len(opens) or char != opens[depth]:
                raise Rejected("invalid_summary")
            separators[depth] = 0
            depth += 1
        elif char in "}]":
            if depth == 0 or char != closes[depth - 1]:
                raise Rejected("invalid_summary")
            depth -= 1
        elif char == "," and depth:
            separators[depth - 1] += 1
            if separators[depth - 1] > max_separators[depth - 1]:
                reason = "too_many_records" if depth == 2 else "invalid_summary"
                raise Rejected(reason)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Rejected("invalid_summary")
        result[key] = value
    return result


def int64(token):
    if len(token) > 20:
        raise Rejected("invalid_summary")
    try:
        value = int(token)
    except ValueError:
        raise Rejected("invalid_summary") from None
    if not MIN_INT64 <= value <= MAX_INT64:
        raise Rejected("invalid_summary")
    return value


def non_integer_number(_token):
    raise Rejected("invalid_summary")


def parse_summary(data):
    try:
        text = data.decode("utf-8", errors="strict")
        bound_structure(text)
        envelope = json.loads(
            text,
            object_pairs_hook=unique_object,
            parse_int=int64,
            parse_float=non_integer_number,
            parse_constant=non_integer_number,
        )
    except (UnicodeError, json.JSONDecodeError):
        raise Rejected("invalid_summary") from None

    if type(envelope) is not dict or envelope.keys() != {"format", "findings"}:
        raise Rejected("invalid_summary")
    if envelope["format"] != "finding-summary/v1" or type(envelope["findings"]) is not list:
        raise Rejected("invalid_summary")
    rows = envelope["findings"]
    identifiers = set()
    for row in rows:
        if type(row) is not dict or row.keys() != FIELD_SET:
            raise Rejected("invalid_summary")
        identifier = row["finding_id"]
        if type(identifier) is not str or str(int64(identifier)) != identifier:
            raise Rejected("invalid_summary")
        if identifier in identifiers:
            raise Rejected("invalid_summary")
        identifiers.add(identifier)
        for key, allowed in ENUMS.items():
            if type(row[key]) is not str or row[key] not in allowed:
                raise Rejected("invalid_summary")
        if type(row["evidence_version"]) is not int or type(row["verification_evidence_version"]) is not int:
            raise Rejected("invalid_summary")
        if type(row["stale"]) is not bool:
            raise Rejected("invalid_summary")
    return rows


def render(rows):
    lines = [
        "以下仅展示输入文件的声明；未独立核验来源、选取范围、当前状态或原始证据。",
        "过期按文件原值展示；false 不证明当前有效。验证证据版本 -1 表示无验证版本。",
        f"记录数：{len(rows)}",
    ]
    if any(
        row["finding_id"] == "0" or row["finding_id"].startswith("-")
        or row["evidence_version"] < 0 or row["verification_evidence_version"] < -1
        for row in rows
    ):
        lines.append("附件中有不符合常规序列或计数的值，已按输入原值展示。")
    lines.append("发现编号\t严重度\t人工处置\t验证状态\t保障\t当前证据版本\t验证证据版本\t过期")
    for row in rows:
        cells = [str(row[key]) for key in FIELDS[:-1]]
        cells.append("true" if row["stale"] else "false")
        lines.append("\t".join(cells))
    return ("\n".join(lines) + "\n").encode("utf-8")


def main():
    if len(sys.argv) != 1:
        sys.stderr.write("error: arguments_not_accepted\n")
        return 2
    try:
        output = render(parse_summary(read_stdin()))
    except Rejected as error:
        sys.stderr.write(f"error: {error}\n")
        return 2
    sys.stdout.buffer.write(output)
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
