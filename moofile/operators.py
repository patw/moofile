"""Filter operator evaluation ($gt, $lt, $in, $all, etc.).

Mirrors ``eval_field_condition`` in core/src/query.rs, including MongoDB's
array semantics: when the field holds an array, equality and range operators
match if ANY ELEMENT matches (an array operand to ``$eq`` compares the whole
value, as in MongoDB).  The Rust core is the system of record; this module is
the pure-Python backend's counterpart.
"""


def values_equal(a, b):
    """Structural equality, safe on mixed types."""
    try:
        return bool(a == b)
    except Exception:
        return False


def eq_matches(field_value, operand):
    """$eq with MongoDB's array rule.

    An array field matches when the whole value equals the operand, or — when
    the operand is not itself an array — when any element does.
    """
    if isinstance(field_value, (list, tuple)) and not isinstance(operand, (list, tuple)):
        if any(values_equal(e, operand) for e in field_value):
            return True
    return values_equal(field_value, operand)


def _compare(op, a, b):
    """One comparison, False on incomparable types (never raises)."""
    try:
        if op == "$gt":
            return bool(a > b)
        if op == "$gte":
            return bool(a >= b)
        if op == "$lt":
            return bool(a < b)
        if op == "$lte":
            return bool(a <= b)
    except TypeError:
        return False
    raise ValueError(f"Unknown comparison operator: {op!r}")


def _range_matches(op, field_value, operand):
    """Range operators with MongoDB's array rule: an array field matches when
    any element falls in the range."""
    if isinstance(field_value, (list, tuple)):
        return any(_compare(op, e, operand) for e in field_value)
    return _compare(op, field_value, operand)


def in_matches(present, field_value, op_value):
    """$in/$nin with MongoDB's array rule: an array field matches when any
    element is in the list, or the whole value is.

    ``present`` says whether the field exists at all — a missing field never
    matches $in (and therefore always matches $nin), mirroring the Rust core,
    where the Option tells missing apart from an explicit null.  A non-list
    operand matches nothing, as in the Rust core (the old pure-Python
    ``in`` operator silently did substring checks on strings).
    """
    if not isinstance(op_value, (list, tuple)):
        return False
    if not present:
        return False
    if isinstance(field_value, (list, tuple)):
        if any(values_equal(e, o) for e in field_value for o in op_value):
            return True
        return any(values_equal(field_value, o) for o in op_value)
    return any(values_equal(field_value, o) for o in op_value)


def apply_op(op: str, field_value, op_value) -> bool:
    """
    Evaluate a single filter operator against a field value.
    Raises ValueError for unknown operators.
    """
    if op == "$eq":
        return eq_matches(field_value, op_value)
    if op == "$ne":
        return not eq_matches(field_value, op_value)
    if op in ("$gt", "$gte", "$lt", "$lte"):
        return _range_matches(op, field_value, op_value)
    if op == "$in":
        return in_matches(True, field_value, op_value)
    if op == "$nin":
        return not in_matches(True, field_value, op_value)
    raise ValueError(f"Unknown operator: {op!r}")