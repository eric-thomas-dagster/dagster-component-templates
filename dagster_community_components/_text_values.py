"""Keep text in a component's YAML as text when a field asks for text.

Dagster renders every YAML string as a template, and a string that reads as a Python value comes out as that value: a quoted
"5" becomes the number 5, "true"-like and list-like text becomes a bool or a list, and "{{ env.ACCOUNT_ID }}" becomes a number
when the variable holds digits. A field declared as text then refuses it ("Input should be a valid string"). Turning the number
back into text would lose what was written: "3.10" would come back as "3.1".

`keep_text` wraps a component class's `resolve_from_model`. Before Dagster renders the values, each one that sits where the field
takes text, and would come out as something the field does not take, is replaced by the quoted form of its own text, which
renders to exactly that text. Every other value goes to Dagster untouched.
"""
import types
from ast import literal_eval, parse
from collections.abc import Mapping, Sequence
from typing import Annotated, Any, Literal, Union, get_args, get_origin

_TEMPLATE_MARKS = ("{{", "{%", "{#")
_SEQUENCES = (list, tuple, set, frozenset, Sequence)
_MAPPINGS = (dict, Mapping)


def keep_text(cls: type) -> type:
    """Make `cls` (a resolvable component class) keep text values as text. Safe to call more than once."""
    from dagster.components import Resolvable

    if not (isinstance(cls, type) and issubclass(cls, Resolvable)) or "__dcc_keeps_text__" in vars(cls):
        return cls
    resolve = cls.resolve_from_model.__func__

    def resolve_from_model(klass, context, model):
        return resolve(klass, context, _keep_in_model(context, model, klass))

    resolve_from_model.__doc__ = resolve.__doc__
    cls.resolve_from_model = classmethod(resolve_from_model)
    cls.__dcc_keeps_text__ = True
    return cls


def _members(annotation) -> list:
    """The types a field accepts: a union's members, without Annotated. Empty when a custom resolver reads the value."""
    if get_origin(annotation) is Annotated:
        from dagster.components import Resolver

        inner, *extra = get_args(annotation)
        if any(isinstance(e, Resolver) and not e.is_default for e in extra):
            return []
        return _members(inner)
    if get_origin(annotation) in (Union, types.UnionType):
        return [m for arg in get_args(annotation) for m in _members(arg)]
    return [annotation]


def _is_text(member) -> bool:
    return member is str or (get_origin(member) is Literal and all(isinstance(a, str) for a in get_args(member)))


def _takes(members: list, value: Any) -> bool:
    """Whether one of the non-text members takes the rendered value as it is."""
    for member in members:
        kind = get_origin(member) or member
        if _is_text(member):
            continue
        if kind is Any or kind is object or (value is None and kind is type(None)):
            return True
        if isinstance(value, (int, float)) and kind in (int, float, bool):
            return True
        if isinstance(value, (list, tuple, set)) and kind in _SEQUENCES:
            return True
        if isinstance(value, dict) and (kind in _MAPPINGS or hasattr(kind, "model_fields")):
            return True
        if kind is Literal and value in get_args(member):
            return True
    return False


def _literal(text: str) -> Any:
    try:
        return literal_eval(parse(text, mode="eval"))
    except (ValueError, SyntaxError, MemoryError, RecursionError, TypeError):
        return text


def _keep_string(context, value: str, members: list) -> str:
    if not value or not any(_is_text(m) for m in members):
        return value
    if any(mark in value for mark in _TEMPLATE_MARKS):
        try:
            rendered = context.resolve_value(value)
        except Exception:  # noqa: BLE001 - Dagster renders it again and reports the error with its place in the file
            return value
        if not isinstance(rendered, (int, float, complex)) or _takes(members, rendered):
            return value
        from jinja2 import Template

        text = Template(value).render(**context.scope)      # the text itself, before it is read as a number
        return repr(text) if not any(mark in text for mark in _TEMPLATE_MARKS) else value
    text = value[:-1] if value.endswith("\n") else value    # templates drop one final newline
    rendered = _literal(text)
    return value if isinstance(rendered, str) or _takes(members, rendered) else repr(text)


def _keep(context, value: Any, annotation) -> Any:
    members = _members(annotation)
    if isinstance(value, str):
        return _keep_string(context, value, members)
    if isinstance(value, (list, tuple)):
        inner = [m for m in members if get_origin(m) in _SEQUENCES and get_args(m)]
        if len(inner) != 1:
            return value
        args = [a for a in get_args(inner[0]) if a is not Ellipsis]
        if len(args) != 1:
            return value
        return type(value)([_keep(context, v, args[0]) for v in value])
    if isinstance(value, dict):
        inner = [m for m in members if get_origin(m) in _MAPPINGS and len(get_args(m)) == 2]
        return {k: _keep(context, v, get_args(inner[0])[1]) for k, v in value.items()} if len(inner) == 1 else value
    if hasattr(type(value), "model_fields"):
        from dagster.components import Resolvable

        for member in members:      # Dagster renders values inside a Resolvable, never inside a plain pydantic model
            if isinstance(member, type) and issubclass(member, Resolvable) and member.model() is type(value):
                return _keep_in_model(context, value, member)
    return value


def _keep_in_model(context, model, resolved_cls: type):
    if model is None or not hasattr(type(model), "model_fields"):
        return model
    changed = {}
    for name, annotation in _annotations(resolved_cls).items():
        if name not in model.model_fields_set:
            continue
        before = getattr(model, name)
        after = _keep(context, before, annotation)
        if after != before:
            changed[name] = after
    return model.model_copy(update=changed) if changed else model


def _annotations(resolved_cls: type) -> dict[str, Any]:
    from dagster.components.resolved.base import _get_annotations

    return {name: info.type for name, info in _get_annotations(resolved_cls).items()}
