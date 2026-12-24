"""Wire protocol implementation for Cap'n Web.

Implements the JSON-based wire format as specified in the protocol:
https://github.com/cloudflare/capnweb/blob/main/protocol.md
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class PropertyKey:
    """A property key, either string or numeric."""

    value: str | int

    def to_json(self) -> str | int:
        """Convert to JSON representation."""
        return self.value

    @staticmethod
    def from_json(value: Any) -> PropertyKey:
        """Parse from JSON value."""
        if isinstance(value, str):
            return PropertyKey(value)
        if isinstance(value, int):
            return PropertyKey(value)
        msg = f"Invalid property key: {value}"
        raise ValueError(msg)


# Wire Expressions


# Both markers must remain ordinary JSON-serializable lists for the low-level API.
class EncodedOperation(list[Any]):  # noqa: FURB189
    """An encoded RPC operation, distinct from a literal list with the same contents."""

    __slots__ = ()


class LiteralArray(list[Any]):  # noqa: FURB189
    """A decoded literal whose first element must never be treated as an opcode."""

    __slots__ = ()


@dataclass(frozen=True)
class WireError:
    """Error expression: ["error", type, message, stack?, data?]

    The data field allows encoding custom properties that have been added to the error,
    enabling richer error information to be transmitted across the RPC boundary.
    """

    error_type: str
    message: str
    stack: str | None = None
    data: dict[str, Any] | None = None

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        result: list[Any] = ["error", self.error_type, self.message]
        if self.stack is not None:
            result.append(self.stack)
            # If we have data but no stack, we need to add null for stack
            if self.data is not None:
                result.append(self.data)
        elif self.data is not None:
            # No stack but we have data - add null for stack position
            result.extend((None, self.data))
        return result

    @staticmethod
    def from_json(arr: list[Any]) -> WireError:
        """Parse from JSON array."""
        if len(arr) < 3:
            msg = "Error expression requires at least 3 elements"
            raise ValueError(msg)
        error_type = arr[1]
        message = arr[2]
        stack = arr[3] if len(arr) > 3 else None
        data = arr[4] if len(arr) > 4 and isinstance(arr[4], dict) else None
        return WireError(error_type, message, stack, data)


@dataclass(frozen=True)
class WireImport:
    """Import expression: ["import", id]"""

    import_id: int

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["import", self.import_id]

    @staticmethod
    def from_json(arr: list[Any]) -> WireImport:
        """Parse from JSON array."""
        if len(arr) != 2:
            msg = "Import expression requires exactly 2 elements"
            raise ValueError(msg)
        return WireImport(arr[1])


@dataclass(frozen=True)
class WireExport:
    """Export expression: ["export", id]"""

    export_id: int
    is_promise: bool = False

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["export", self.export_id]

    @staticmethod
    def from_json(arr: list[Any]) -> WireExport:
        """Parse from JSON array."""
        if len(arr) != 2:
            msg = "Export expression requires exactly 2 elements"
            raise ValueError(msg)
        return WireExport(arr[1])


@dataclass(frozen=True)
class WirePromise:
    """Promise expression: ["promise", id]"""

    promise_id: int

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["promise", self.promise_id]

    @staticmethod
    def from_json(arr: list[Any]) -> WirePromise:
        """Parse from JSON array."""
        if len(arr) != 2:
            msg = "Promise expression requires exactly 2 elements"
            raise ValueError(msg)
        return WirePromise(arr[1])


@dataclass(frozen=True)
class WirePipeline:
    """Pipeline expression: ["pipeline", import_id, property_path?, args?]"""

    import_id: int
    property_path: list[PropertyKey] | None = None
    args: WireExpression | None = None

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        result: list[Any] = ["pipeline", self.import_id]
        if self.property_path is not None:
            result.append([pk.to_json() for pk in self.property_path])
        else:
            result.append(None)
        if self.args is not None:
            # Args: the args array itself shouldn't be escaped, but values within should be
            # TypeScript requires literal arrays as values to be escaped
            if isinstance(self.args, list):
                # Process each argument value with escaping enabled
                result.append([
                    wire_expression_to_json(arg, escape_arrays=True)
                    for arg in self.args
                ])
            else:
                result.append(wire_expression_to_json(self.args, escape_arrays=True))
        return result

    @staticmethod
    def from_json(arr: list[Any]) -> WirePipeline:
        """Parse from JSON array."""
        if len(arr) < 2:
            msg = "Pipeline expression requires at least 2 elements"
            raise ValueError(msg)
        import_id = arr[1]
        property_path = (
            [PropertyKey.from_json(k) for k in arr[2]]
            if len(arr) > 2 and arr[2]
            else None
        )
        raw_args = arr[3] if len(arr) > 3 else None
        if isinstance(raw_args, list):
            # The argument vector contains expressions; it is not itself an expression.
            args = LiteralArray(wire_expression_from_json(arg) for arg in raw_args)
        else:
            args = wire_expression_from_json(raw_args)
        return WirePipeline(import_id, property_path, args)


@dataclass(frozen=True)
class WireDate:
    """Date expression: ["date", timestamp]"""

    timestamp: float

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["date", self.timestamp]

    @staticmethod
    def from_json(arr: list[Any]) -> WireDate:
        """Parse from JSON array."""
        if len(arr) != 2:
            msg = "Date expression requires exactly 2 elements"
            raise ValueError(msg)
        return WireDate(arr[1])


@dataclass(frozen=True)
class WireCapture:
    """Capture expression for remap: ["import", importId] or ["export", exportId]"""

    type: str  # "import" or "export"
    id: int

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return [self.type, self.id]

    @staticmethod
    def from_json(arr: list[Any]) -> WireCapture:
        """Parse from JSON array."""
        if len(arr) != 2 or arr[0] not in ("import", "export"):
            msg = "Capture requires ['import'|'export', id]"
            raise ValueError(msg)
        return WireCapture(arr[0], arr[1])


@dataclass(frozen=True)
class WireRemap:
    """Remap expression: ["remap", importId, propertyPath, captures, instructions]"""

    import_id: int
    property_path: list[PropertyKey] | None
    captures: list[WireCapture]
    instructions: list[Any]  # List of WireExpression

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        path_json = (
            [pk.to_json() for pk in self.property_path] if self.property_path else None
        )
        captures_json = [c.to_json() for c in self.captures]
        instructions_json = [
            wire_expression_to_json(instr) for instr in self.instructions
        ]
        return ["remap", self.import_id, path_json, captures_json, instructions_json]

    @staticmethod
    def from_json(arr: list[Any]) -> WireRemap:
        """Parse from JSON array."""
        if len(arr) != 5:
            msg = "Remap expression requires exactly 5 elements"
            raise ValueError(msg)
        import_id = arr[1]
        property_path = (
            [PropertyKey.from_json(pk) for pk in arr[2]] if arr[2] is not None else None
        )
        captures = [WireCapture.from_json(c) for c in arr[3]]
        instructions = [wire_expression_from_json(instr) for instr in arr[4]]
        return WireRemap(import_id, property_path, captures, instructions)


# Wire expression type union
WireExpression = (
    None
    | bool
    | int
    | float
    | str
    | list[Any]
    | dict[str, Any]
    | WireError
    | WireImport
    | WireExport
    | WirePromise
    | WirePipeline
    | WireDate
    | WireRemap
)


def wire_expression_from_json(value: Any) -> WireExpression:  # noqa: C901
    """Parse a wire expression from JSON."""
    if value is None or isinstance(value, bool | int | float | str):
        return value

    if isinstance(value, dict):
        return {k: wire_expression_from_json(v) for k, v in value.items()}

    if isinstance(value, list):
        if not value:
            return value

        # A wrapper always denotes a literal array, even when its data resembles an opcode.
        if len(value) == 1 and isinstance(value[0], list):
            return LiteralArray(wire_expression_from_json(item) for item in value[0])

        # Check for special forms (arrays starting with a string)
        if isinstance(value[0], str):
            tag = value[0]
            match tag:
                case "error":
                    return WireError.from_json(value)
                # DON'T convert export/import/promise here - these are application-level
                # expressions that the Parser needs to handle to create RpcStubs.
                # Only convert wire-level expressions (error, pipeline, date, remap).
                case "import" | "export" | "promise":
                    return EncodedOperation(value)
                case "pipeline":
                    return WirePipeline.from_json(value)
                case "date":
                    return WireDate.from_json(value)
                case "remap":
                    return WireRemap.from_json(value)
                case _:
                    # Regular array, parse elements
                    return [wire_expression_from_json(item) for item in value]
        else:
            # Regular array
            return [wire_expression_from_json(item) for item in value]

    msg = f"Invalid wire expression: {value}"
    raise ValueError(msg)


def wire_expression_to_json(expr: WireExpression, escape_arrays: bool = False) -> Any:
    """Convert a wire expression to JSON.

    Args:
        expr: The expression to convert
        escape_arrays: Wrap each literal array in an expression (call arguments and results).
    """
    match expr:
        case None | bool() | int() | float() | str():
            return expr

        case dict():
            # Propagate escape_arrays flag to dict values (for arrays nested in objects)
            return {
                k: wire_expression_to_json(v, escape_arrays) for k, v in expr.items()
            }

        case EncodedOperation():
            return expr

        case list():
            items = [wire_expression_to_json(item, escape_arrays) for item in expr]
            return [items] if escape_arrays else items

        case (
            WireError()
            | WireImport()
            | WireExport()
            | WirePromise()
            | WirePipeline()
            | WireDate()
            | WireRemap()
        ):
            return expr.to_json()

        case _:
            msg = f"Invalid wire expression: {expr}"
            raise ValueError(msg)


# Wire Messages


@dataclass(frozen=True)
class WirePush:
    """Push message: ["push", expression]"""

    expression: WireExpression

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["push", wire_expression_to_json(self.expression)]


@dataclass(frozen=True)
class WirePull:
    """Pull message: ["pull", import_id]"""

    import_id: int

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["pull", self.import_id]


@dataclass(frozen=True)
class WireResolve:
    """Resolve message: ["resolve", export_id, value]"""

    export_id: int
    value: WireExpression

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        # Arrays in resolve values must be escaped with [[...]] to match TypeScript behavior
        # This includes both top-level arrays and arrays nested in objects
        serialized_value = wire_expression_to_json(self.value, escape_arrays=True)
        return ["resolve", self.export_id, serialized_value]


@dataclass(frozen=True)
class WireReject:
    """Reject message: ["reject", export_id, error]"""

    export_id: int
    error: WireExpression

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["reject", self.export_id, wire_expression_to_json(self.error)]


@dataclass(frozen=True)
class WireRelease:
    """Release message: ["release", importId, refcount]"""

    import_id: int
    refcount: int

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["release", self.import_id, self.refcount]


@dataclass(frozen=True)
class WireAbort:
    """Abort message: ["abort", error]"""

    error: WireExpression

    def to_json(self) -> list[Any]:
        """Convert to JSON array."""
        return ["abort", wire_expression_to_json(self.error)]


WireMessage = WirePush | WirePull | WireResolve | WireReject | WireRelease | WireAbort


def parse_wire_message(data: str) -> WireMessage:  # noqa: C901
    """Parse a wire message from JSON string."""
    arr = json.loads(data)
    if not isinstance(arr, list) or not arr:
        msg = "Wire message must be a non-empty array"
        raise ValueError(msg)

    msg_type = arr[0]
    if not isinstance(msg_type, str):
        msg = "Message type must be a string"
        raise ValueError(msg)

    match msg_type:
        case "push":
            if len(arr) != 2:
                msg = "Push message requires exactly 2 elements"
                raise ValueError(msg)
            return WirePush(wire_expression_from_json(arr[1]))

        case "pull":
            if len(arr) != 2:
                msg = "Pull message requires exactly 2 elements"
                raise ValueError(msg)
            return WirePull(arr[1])

        case "resolve":
            if len(arr) != 3:
                msg = "Resolve message requires exactly 3 elements"
                raise ValueError(msg)
            return WireResolve(arr[1], wire_expression_from_json(arr[2]))

        case "reject":
            if len(arr) != 3:
                msg = "Reject message requires exactly 3 elements"
                raise ValueError(msg)
            return WireReject(arr[1], wire_expression_from_json(arr[2]))

        case "release":
            if len(arr) != 3:
                msg = "Release message requires exactly 3 elements"
                raise ValueError(msg)
            return WireRelease(arr[1], arr[2])

        case "abort":
            if len(arr) != 2:
                msg = "Abort message requires exactly 2 elements"
                raise ValueError(msg)
            return WireAbort(wire_expression_from_json(arr[1]))

        case _:
            msg = f"Unknown message type: {msg_type}"
            raise ValueError(msg)


def serialize_wire_message(msg: WireMessage) -> str:
    """Serialize a wire message to JSON string."""
    return json.dumps(msg.to_json())


def parse_wire_batch(data: str) -> list[WireMessage]:
    """Parse a batch of newline-delimited wire messages."""
    lines = data.strip().split("\n")
    return [parse_wire_message(line) for line in lines if line.strip()]


def serialize_wire_batch(messages: list[WireMessage]) -> str:
    """Serialize a batch of wire messages to newline-delimited JSON."""
    return "\n".join(serialize_wire_message(msg) for msg in messages)
