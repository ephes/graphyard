"""Admission of controller evidence before collection or tag expansion."""

import json
import re
import sys


# Sized for real multi-device sites: a large switch record (48+ port_table
# rows with all counters) is roughly 6,000-7,000 nodes, so the node budget
# admits well over a hundred such devices while still bounding expansion.
MAX_NODES = 1_000_000
MAX_DEPTH = 32
MAX_ARRAY_ITEMS = 4096
MAX_TAG_CHARS = 256
TAG_KEYS = frozenset({"name", "mac", "speed", "rc"})
_WHITESPACE = re.compile(r"[ \t\n\r]*")
_SCALAR = re.compile(
    r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][-+]?[0-9]+)?|true|false|null"
)
REFUSED = "UniFi evidence refused"
_ARRAY = ord("[")
_OBJECT = ord("{")


class UnifiEvidenceError(ValueError):
    pass


def int_digit_limit_exceeded(text):
    """Whether ``json.loads`` would refuse an integer literal for its digit count.

    Mirrors the Rust ``int_digit_limit_error`` scan so the check is independent
    of where the literal appears relative to an admission refusal.
    """
    limit = sys.get_int_max_str_digits()
    if not limit:
        return False
    index = 0
    length = len(text)
    while index < length:
        char = text[index]
        if char == '"':
            index += 1
            while index < length and text[index] != '"':
                index += 2 if text[index] == "\\" else 1
            index += 1
        elif char == "-" or "0" <= char <= "9":
            digits = 0
            is_integer = True
            while index < length:
                char = text[index]
                if "0" <= char <= "9":
                    digits += 1
                elif char in ".eE":
                    is_integer = False
                elif char not in "-+":
                    break
                index += 1
            if is_integer and digits > limit:
                return True
        else:
            index += 1
    return False


def _decoder_error(text):
    """Preserve decoder error order when the digit pre-scan finds an oversized integer.

    Deep nesting can exhaust Python's recursion before the syntax error is
    found; it is unparseable like serde_json's own nesting limit in Rust.
    """
    try:
        json.loads(text)
    except RecursionError:
        raise json.JSONDecodeError("Nesting too deep", text, 0) from None


def _scan(text):
    """Iterative RFC 8259 syntax check that also measures the admission limits.

    Nothing is decoded into Python objects, so a document over the node, depth
    or array limits is refused without materializing it, and documents too
    deep for ``json.loads`` are checked without recursion. Returns ``None`` for
    invalid JSON within the limits (``json.loads`` then reports the detailed
    syntax error), otherwise the first admission refusal or ``""``. Invalid
    JSON that has already crossed a limit raises ``JSONDecodeError`` here, so it
    is never decoded either. Counting matches ``_admit``: every value and every
    member name is a node, and the root container is level one.
    """
    # One byte per open container; array item counters only until a refusal.
    stack = bytearray()
    items = []
    state = "value"
    nodes = 0
    refusal = ""

    def invalid(pos):
        if refusal:
            raise json.JSONDecodeError("Invalid JSON", text, pos)
        return None

    pos = _WHITESPACE.match(text).end()
    while pos < len(text):
        char = text[pos]
        start = pos
        string = scalar = False
        if char == '"':
            try:
                pos = json.decoder.scanstring(text, pos + 1)[1]
            except json.JSONDecodeError:
                return invalid(start)
            string = True
        elif char in "[]{}:,":
            pos += 1
        elif match := _SCALAR.match(text, pos):
            pos = match.end()
            scalar = True
        else:
            return invalid(start)
        starts_value = (string or scalar or char in "[{") and state in (
            "value",
            "value_or_close",
        )
        if starts_value and not refusal:
            nodes += 1
            if stack and stack[-1] == _ARRAY:
                items[-1] += 1
                if items[-1] > MAX_ARRAY_ITEMS:
                    refusal = "UniFi array limit"
        if string and state in ("key", "key_or_close"):
            state = "colon"
            nodes += 1
        elif (string or scalar) and state in ("value", "value_or_close"):
            state = "after"
        elif string or scalar:
            return invalid(start)
        elif char in "[{" and state in ("value", "value_or_close"):
            stack.append(_ARRAY if char == "[" else _OBJECT)
            if not refusal:
                items.append(0)
                if len(stack) > MAX_DEPTH:
                    refusal = "UniFi JSON depth limit"
            state = "value_or_close" if char == "[" else "key_or_close"
        elif (
            char in "]}"
            and stack
            and stack[-1] == (_ARRAY if char == "]" else _OBJECT)
            and state in ("after", "value_or_close" if char == "]" else "key_or_close")
        ):
            stack.pop()
            if items:
                items.pop()
            state = "after"
        elif char == "," and state == "after" and stack:
            state = "value" if stack[-1] == _ARRAY else "key"
        elif char == ":" and state == "colon":
            state = "value"
        else:
            return invalid(start)
        if nodes > MAX_NODES and not refusal:
            refusal = "UniFi JSON work limit"
        if refusal and items:
            items.clear()
        pos = _WHITESPACE.match(text, pos).end()
    if state != "after" or stack:
        return invalid(pos)
    return refusal


def _refuse_constant(name):
    # NaN/Infinity are unparseable here, as in the Rust collector.
    raise json.JSONDecodeError("Non-standard JSON constant", name, 0)


def _admit(payload):
    # Containers, member names and values count as nodes; the root container
    # is level one. Every refusal has the same outcome, so order is irrelevant.
    nodes = 0
    pending = [(payload, 1)]
    while pending:
        value, level = pending.pop()
        nodes += 1 + (len(value) if isinstance(value, dict) else 0)
        if nodes > MAX_NODES:
            raise UnifiEvidenceError("UniFi JSON work limit")
        if not isinstance(value, (dict, list)):
            continue
        if level > MAX_DEPTH:
            raise UnifiEvidenceError("UniFi JSON depth limit")
        if isinstance(value, list):
            if len(value) > MAX_ARRAY_ITEMS:
                raise UnifiEvidenceError("UniFi array limit")
            pending.extend((item, level + 1) for item in value)
            continue
        for key in TAG_KEYS.intersection(value):
            item = value[key]
            if isinstance(item, (dict, list)) or len(str(item)) > MAX_TAG_CHARS:
                raise UnifiEvidenceError("UniFi scalar metadata required")
        pending.extend((item, level + 1) for item in value.values())


def decode_unifi_json(body):
    # UTF-8 only, like the Rust collector: json.loads(bytes) would also accept
    # UTF-16/32, which is unparseable here (UnicodeDecodeError) instead.
    text = body.decode("utf-8-sig")
    # Keep syntax and digit errors ahead of admission refusals, as in Rust.
    if int_digit_limit_exceeded(text):
        _decoder_error(text)
        raise ValueError("Exceeds the limit for integer string conversion")
    # Refuse valid documents over the limits before json.loads builds them;
    # invalid ones fall through so the decoder reports the syntax error.
    refusal = _scan(text)
    if refusal:
        raise UnifiEvidenceError(refusal)
    duplicate = False

    def members(pairs):
        nonlocal duplicate
        result = dict(pairs)
        # Only flag here: a later syntax error must still win over the refusal.
        duplicate = duplicate or len(result) != len(pairs)
        return result

    try:
        payload = json.loads(
            text, object_pairs_hook=members, parse_constant=_refuse_constant
        )
    except RecursionError:
        # Valid JSON this deep is far beyond MAX_DEPTH: refused, as before
        # and in Rust; a syntax error anywhere keeps it unparseable.
        if refusal is not None:
            raise UnifiEvidenceError("UniFi JSON depth limit") from None
        raise json.JSONDecodeError("Nesting too deep", text, 0) from None
    if duplicate:
        raise UnifiEvidenceError("UniFi duplicate JSON member")
    _admit(payload)
    return payload
