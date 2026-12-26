"""Portable JSON values for snapshot footers and provenance."""

from __future__ import annotations

import datetime as dt
import json
import math
from typing import Any, TextIO

from ionbus_parquet_cache.exceptions import ValidationError


def _encode(value: Any, path: str, errors: list[str] | None = None) -> Any:
    kind = type(value)
    if value is None or kind in (bool, str, int):
        return value
    if kind is float and math.isfinite(value):
        return value
    if kind is dt.datetime:
        return {"$datetime": value.isoformat()}
    if kind is dt.date:
        return {"$date": value.isoformat()}
    if kind is list:
        return [
            _encode(item, f"{path}[{i}]", errors)
            for i, item in enumerate(value)
        ]
    if kind is dict:
        tagged = False
        for key in value:
            if type(key) not in (str, int):
                message = f"{path}: unsupported key type {type(key).__name__}"
                if errors is None:
                    raise ValidationError(message)
                errors.append(message)
                continue
            if type(key) is int or key.startswith("$"):
                tagged = True
        items = {
            k: _encode(v, f"{path}[{k!r}]", errors) for k, v in value.items()
        }
        if tagged:
            return {"$map": [[k, v] for k, v in items.items()]}
        return items
    message = f"{path}: unsupported JSON value {kind.__name__}"
    if errors is None:
        raise ValidationError(message)
    errors.append(message)


def validation_errors(value: Any) -> list[str]:
    """Report all unsupported fields in one pass for conversion previews."""
    errors = []
    encoded = _encode(value, "$", errors)
    if not errors:
        _serialize(encoded)
    return errors


def dumps(value: Any) -> bytes:
    """Encode supported values without coercing dictionary keys to text."""
    return _serialize(_encode(value, "$"))


def _serialize(encoded: Any) -> bytes:
    return json.dumps(
        encoded,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def _mapping(pairs: list) -> dict:
    result = {}
    for pair in pairs:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ValidationError("Expected a key/value pair")
        key, value = pair
        if type(key) not in (str, int) or key in result:
            raise ValidationError(f"Invalid or duplicate key {key!r}")
        result[key] = value
    return result


def _object(pairs: list) -> Any:
    obj = _mapping(pairs)
    if not any(k.startswith("$") for k in obj):
        return obj
    if len(obj) == 1:
        key, value = pairs[0]
        if key == "$map" and isinstance(value, list):
            return _mapping(value)
        if isinstance(value, str):
            if key == "$date":
                return dt.date.fromisoformat(value)
            if key == "$datetime" and "T" in value:
                return dt.datetime.fromisoformat(value)
    raise ValidationError("Unknown or malformed snapshot JSON tag")


def _finite(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValidationError("Non-finite JSON number")
    return value


def loads(raw: bytes) -> Any:
    """Reject duplicate keys, malformed tags and non-finite numbers."""
    try:
        return json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_object,
            parse_float=_finite,
            parse_constant=_finite,
        )
    except (ValueError, RecursionError) as exc:
        raise ValidationError(f"Invalid snapshot JSON: {exc}") from exc


def load_yaml_metadata(
    text: str | TextIO, *, reject_duplicates: bool = False
) -> Any:
    """Validate raw mapping keys before YAML can merge True with 1."""
    import yaml

    class MetadataLoader(yaml.SafeLoader):
        def construct_mapping(self, node, deep=False):
            # Inspect inline merge keys too, before dict construction.
            self.flatten_mapping(node)
            seen = set()
            for key_node, _ in node.value:
                key = self.construct_object(key_node, deep=deep)
                if type(key) not in (int, str):
                    hint = "Use a string or integer key."
                    if isinstance(key_node, yaml.ScalarNode):
                        quoted = json.dumps(
                            key_node.value, ensure_ascii=False
                        )
                        hint += (
                            f" Quote the key as {quoted} to keep it as text."
                        )
                    raise ValidationError(
                        f"Unsupported YAML key ({type(key).__name__}). "
                        f"{hint}\n{key_node.start_mark}"
                    )
                if reject_duplicates:
                    if key in seen:
                        raise ValidationError(
                            f"Duplicate YAML key {key!r} at {key_node.start_mark}"
                        )
                    seen.add(key)
            return super().construct_mapping(node, deep=deep)

    return yaml.load(text, Loader=MetadataLoader)
