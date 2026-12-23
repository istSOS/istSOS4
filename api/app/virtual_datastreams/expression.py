"""The validated pointwise language and its native PostgreSQL compiler."""

import ast
import math
import operator
from typing import NamedTuple

from sqlalchemy import (
    BigInteger,
    Boolean,
    Double,
    Numeric,
    Text,
    and_,
    case,
    cast,
    func,
    literal,
    select,
)

ARITHMETIC = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.Mod: operator.mod,
    ast.Pow: func.power,
}
COMPARISONS = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
}
CONSTANTS = {"pi": math.pi, "e": math.e}
UNARY_FUNCTIONS = {
    "abs",
    "sqrt",
    "exp",
    "log",
    "log10",
    "sin",
    "cos",
    "tan",
    "asin",
    "acos",
    "atan",
}
REDUCTIONS = {"min", "max", "mean"}
RESERVED = CONSTANTS.keys() | UNARY_FUNCTIONS | REDUCTIONS
NO_ERROR = cast(None, Text)
ZERO = literal(0, BigInteger)
NUMBER = Double()
MAX_NODES = 64
MAX_DEPTH = 16
NO_DATA_VALUE = -999.9


def parse_expression(expression, aliases):
    # Cap SQL planner work as well as parser input. Each evaluated operation can add a lateral stage.
    if (
        not isinstance(expression, str)
        or len(expression) > 1024
        or not expression.isascii()
    ):
        raise ValueError("Expression must be ASCII and at most 1024 characters.")
    try:
        root = ast.parse(expression, mode="eval").body
    except (SyntaxError, RecursionError) as exc:
        raise ValueError("Invalid virtual expression syntax.") from exc
    pending = [(root, 1)]
    count = 0
    while pending:
        node, depth = pending.pop()
        count += 1
        if count > MAX_NODES or depth > MAX_DEPTH:
            raise ValueError("Virtual expression is too complex.")
        pending.extend((child, depth + 1) for child in ast.iter_child_nodes(node))

    if expression_type(root, aliases) != "number":
        raise ValueError("A virtual expression must produce a number or None.")
    return root


def expression_type(node, aliases):
    def require(nodes, expected):
        if any(expression_type(value, aliases) != expected for value in nodes):
            raise ValueError(f"Expected {expected} operands in virtual expression.")

    if isinstance(node, ast.Constant):
        if type(node.value) is bool:
            return "boolean"
        if node.value is None or (
            type(node.value) in (int, float)
            and abs(node.value) <= 1.7976931348623157e308
        ):
            return "number"
    elif isinstance(node, ast.Name) and node.id in aliases | CONSTANTS.keys():
        return "number"
    elif isinstance(node, ast.UnaryOp):
        if isinstance(node.op, ast.Not):
            require([node.operand], "boolean")
            return "boolean"
        if isinstance(node.op, (ast.UAdd, ast.USub)):
            require([node.operand], "number")
            return "number"
    elif isinstance(node, ast.BinOp) and type(node.op) in ARITHMETIC:
        require([node.left, node.right], "number")
        return "number"
    elif isinstance(node, ast.Compare) and all(
        type(op) in COMPARISONS for op in node.ops
    ):
        require([node.left, *node.comparators], "number")
        return "boolean"
    elif isinstance(node, ast.BoolOp) and isinstance(node.op, (ast.And, ast.Or)):
        require(node.values, "boolean")
        return "boolean"
    elif isinstance(node, ast.IfExp):
        require([node.test], "boolean")
        branch_type = expression_type(node.body, aliases)
        require([node.orelse], branch_type)
        return branch_type
    elif (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and not node.keywords
    ):
        name = node.func.id
        if (name in UNARY_FUNCTIONS and len(node.args) == 1) or (
            name in REDUCTIONS and 1 <= len(node.args) <= 8
        ):
            require(node.args, "number")
            return "number"
    raise ValueError(f"Unsupported virtual expression element: {type(node).__name__}.")


class Evaluation(NamedTuple):
    value: object
    used: object
    error: object


def finite(value):
    return (value > literal(-math.inf, NUMBER)) & (value < literal(math.inf, NUMBER))


def usable_source_value(value):
    return finite(value) & (value != NO_DATA_VALUE)


def decimal(value):
    return cast(cast(value, Text), Numeric)


def narrow(value):
    # Native float operators raise before a result-side finite check can run.
    text = cast(value, Text)
    return case((func.pg_input_is_valid(text, "double precision"), cast(text, NUMBER)))


def ordinary_magnitude(value):
    absolute = func.abs(value)
    return (absolute == 0) | absolute.between(1e-150, 1e150)


def exp_value(value):
    native = func.exp(value)
    half = decimal(func.exp(value * 0.5))
    return case(
        (value.between(-700, 700), native),
        (value.between(-746, 710), narrow(half * half)),
    )


def power_value(a, b):
    native = func.power(a, b)
    absolute = func.abs(a)
    # Above this exponent magnitude, even the closest float to one is outside
    # the representable power range. Clamp only the estimate.
    estimate = func.ln(func.nullif(absolute, 0)) * func.least(
        func.greatest(b, -1e20), 1e20
    )
    half = decimal(func.power(absolute, b * 0.5))
    sign = case(((a < 0) & (func.mod(decimal(b), 2) != 0), -1), else_=1)
    return case(
        (
            (absolute == 0)
            | (absolute == 1)
            | (absolute.between(1e-100, 1e100) & (func.abs(b) <= 3)),
            native,
        ),
        else_=case(
            (estimate.between(-700, 700), native),
            (estimate.between(-746, 710), narrow(sign * half * half)),
        ),
    )


def contributors(values):
    used = ZERO
    for value in values:
        used = used.bitwise_or(value.used)
    return used


class Compiler:
    def __init__(self, aligned, aliases, variables=(), selector=None):
        self.aligned = aligned
        self.relation = aligned
        self.references = [aligned]
        self.aliases = {alias: index for index, alias in enumerate(aliases)}
        self.variables = {name: index for index, name in enumerate(variables, 1)}
        self.selector = selector

    def stage(self, value, used, error):
        stage = (
            select(value.label("value"), used.label("used"), error.label("error"))
            .correlate(*self.references)
            .offset(0)
            .lateral()
        )
        self.relation = self.relation.join(stage, literal(True))
        self.references.append(stage)
        return Evaluation(stage.c.value, stage.c.used, stage.c.error)

    def checked(self, active, operands, operation, invalid, diagnostic):
        error = func.coalesce(*(value.error for value in operands), NO_ERROR)
        eligible = active & error.is_(None)
        for operand in operands:
            eligible = eligible & operand.value.is_not(None)
        guarded = self.stage(
            case((eligible & ~invalid, operation)),
            contributors(operands),
            case((eligible & invalid, literal(diagnostic)), else_=error),
        )
        return self.stage(
            case((finite(guarded.value), guarded.value)),
            guarded.used,
            case(
                (
                    eligible
                    & ~invalid
                    & (guarded.value.is_(None) | ~finite(guarded.value)),
                    literal("non_finite_result"),
                ),
                else_=guarded.error,
            ),
        )

    def visit(self, node, active):
        if isinstance(node, ast.Name) and node.id in self.variables:
            index = self.variables[node.id]
            value = self.aligned.c.coefficients[index]
            used = 1 << (len(self.aliases) + index - 1)
            error = literal("no_variable_row")
            if self.selector is not None:
                used |= 1 << self.selector
                x = self.aligned.c[f"value{self.selector}"]
                error = case(
                    (usable_source_value(x), error),
                    else_=literal("variable_selector_unavailable"),
                )
            return self.stage(
                case((active, value)),
                case((active, literal(used, BigInteger)), else_=ZERO),
                case((active & value.is_(None), error), else_=NO_ERROR),
            )
        if isinstance(node, ast.Name) and node.id in self.aliases:
            index = self.aliases[node.id]
            value = self.aligned.c[f"value{index}"]
            return self.stage(
                case((active & usable_source_value(value), value)),
                case((active, literal(1 << index, BigInteger)), else_=ZERO),
                case(
                    (active & (value == NO_DATA_VALUE), literal("source_no_data")),
                    (
                        active & value.is_not(None) & ~finite(value),
                        literal("non_finite_input"),
                    ),
                    else_=NO_ERROR,
                ),
            )
        if isinstance(node, (ast.Name, ast.Constant)):
            value = node.value if isinstance(node, ast.Constant) else CONSTANTS[node.id]
            sql_type = Boolean() if type(value) is bool else NUMBER
            if value is not None and sql_type is NUMBER:
                value = float(value)
            # The row dependency and non-flattened stages keep inactive arithmetic out of constant folding.
            return self.stage(case((active, literal(value, sql_type))), ZERO, NO_ERROR)
        if isinstance(node, ast.UnaryOp):
            child = self.visit(node.operand, active)
            if isinstance(node.op, ast.Not):
                return Evaluation(~child.value, child.used, child.error)
            if isinstance(node.op, ast.USub):
                return Evaluation(-child.value, child.used, child.error)
            return child
        if isinstance(node, ast.BinOp):
            left = self.visit(node.left, active)
            right = self.visit(node.right, active & left.error.is_(None))
            op = type(node.op)
            a, b = left.value, right.value
            invalid, diagnostic = literal(False), "invalid_operation"
            if op in (ast.Div, ast.Mod):
                invalid, diagnostic = b == 0, "division_by_zero"
                b = func.nullif(b, 0)
            if op is ast.Pow:
                invalid = ((a == 0) & (b < 0)) | ((a < 0) & (b != func.trunc(b)))
                diagnostic = "invalid_power"
            if op is ast.Mod:
                wide_b = decimal(b)
                remainder = func.mod(decimal(a), wide_b)
                operation = narrow(
                    case(
                        (
                            (remainder != 0) & ((remainder < 0) != (b < 0)),
                            remainder + wide_b,
                        ),
                        else_=remainder,
                    ),
                )
            elif op is ast.Pow:
                operation = power_value(a, b)
            else:
                operator_ = ARITHMETIC[op]
                safe = (
                    (func.abs(a) <= 8e307) & (func.abs(b) <= 8e307)
                    if op in (ast.Add, ast.Sub)
                    else ordinary_magnitude(a) & ordinary_magnitude(b)
                )
                operation = case(
                    (safe, operator_(a, b)),
                    else_=narrow(operator_(decimal(a), decimal(b))),
                )
            return self.checked(active, [left, right], operation, invalid, diagnostic)
        if isinstance(node, ast.Compare):
            left = self.visit(node.left, active)
            value = Evaluation(literal(True), left.used, left.error)
            for op, operand in zip(node.ops, node.comparators, strict=True):
                continues = active & value.value.is_(True) & value.error.is_(None)
                right = self.visit(operand, continues)
                compared = COMPARISONS[type(op)](left.value, right.value)
                value = self.stage(
                    case((continues, compared), else_=value.value),
                    value.used.bitwise_or(right.used),
                    func.coalesce(value.error, right.error),
                )
                left = right
            return value
        if isinstance(node, ast.BoolOp):
            value = self.visit(node.values[0], active)
            for operand in node.values[1:]:
                continues = (
                    active
                    & value.error.is_(None)
                    & value.value.is_(isinstance(node.op, ast.And))
                )
                child = self.visit(operand, continues)
                value = self.stage(
                    case((continues, child.value), else_=value.value),
                    value.used.bitwise_or(child.used),
                    func.coalesce(value.error, child.error),
                )
            return value
        if isinstance(node, ast.IfExp):
            condition = self.visit(node.test, active)
            eligible = active & condition.error.is_(None)
            yes = self.visit(node.body, eligible & condition.value.is_(True))
            no = self.visit(node.orelse, eligible & condition.value.is_(False))
            return self.stage(
                case((condition.value.is_(True), yes.value), else_=no.value),
                contributors([condition, yes, no]),
                func.coalesce(condition.error, yes.error, no.error),
            )
        if isinstance(node, ast.Call):
            values = []
            for arg in node.args:
                values.append(
                    self.visit(
                        arg,
                        active
                        & func.coalesce(*(v.error for v in values), NO_ERROR).is_(None),
                    )
                )
            args = [arg.value for arg in values]
            name = node.func.id
            a = args[0]
            invalid = {
                "sqrt": a < 0,
                "log": a <= 0,
                "log10": a <= 0,
                "asin": func.abs(a) > 1,
                "acos": func.abs(a) > 1,
            }.get(name, literal(False))
            if name == "mean":
                operation = case(
                    (and_(*(func.abs(arg) <= 1e307 for arg in args)), sum(args) / len(args)),
                    else_=narrow(sum(decimal(arg) for arg in args) / len(args)),
                )
            elif name == "exp":
                operation = exp_value(a)
            else:
                sql_name = {
                    "log": "ln",
                    "log10": "log",
                    "min": "least",
                    "max": "greatest",
                }.get(name, name)
                # PostgreSQL's one-argument log accepts numeric, with no float overload.
                operation = (
                    getattr(func, sql_name)(cast(a, Numeric))
                    if name == "log10"
                    else getattr(func, sql_name)(*args)
                )
            return self.checked(
                active, values, cast(operation, NUMBER), invalid, f"invalid_{name}"
            )
        raise AssertionError("Expression was not validated.")
