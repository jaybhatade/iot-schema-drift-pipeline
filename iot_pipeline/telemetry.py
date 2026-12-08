import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError


@dataclass(frozen=True)
class Telemetry:
    schema_version: int
    sensor_id: str
    event_time_utc: datetime
    temperature_c: float
    battery_pct: float | None


class RejectedEvent(ValueError):
    def __init__(self, code: str, detail: str, version: int | None = None):
        super().__init__(detail)
        self.code = code
        self.version = version


def reject_json_constant(value: str) -> None:
    raise ValueError(f"{value} is not a JSON number")


class SchemaRegistry:
    def __init__(self):
        schemas = Path(__file__).with_name("schemas")
        self.validators = {}
        for version in (1, 2):
            schema = json.loads((schemas / f"v{version}.json").read_text(encoding="utf-8"))
            Draft202012Validator.check_schema(schema)
            self.validators[version] = Draft202012Validator(
                schema, format_checker=Draft202012Validator.FORMAT_CHECKER
            )

    def normalize(self, raw: bytes | None) -> Telemetry:
        if raw is None:
            raise RejectedEvent("empty_payload", "Kafka record has no value")
        try:
            event = json.loads(raw.decode("utf-8"), parse_constant=reject_json_constant)
        except (ValueError, RecursionError) as error:
            raise RejectedEvent("invalid_json", "Expected valid UTF-8 JSON") from error

        if not isinstance(event, dict):
            raise RejectedEvent("invalid_payload", "Expected a JSON object")
        version = event.get("schema_version")
        if type(version) is not int:
            raise RejectedEvent("invalid_version", "schema_version must be an integer")
        if version not in self.validators:
            raise RejectedEvent("unknown_version", "Schema version is unsupported", version)

        try:
            self.validators[version].validate(event)
        except ValidationError as error:
            field = ".".join(map(str, error.absolute_path)) or "payload"
            detail = f"{field} failed the {error.validator} check"
            if error.validator == "required":
                missing = [name for name in error.validator_value if name not in event]
                detail = f"Missing required fields: {', '.join(missing)}"
            raise RejectedEvent("schema_violation", detail, version) from error

        id_field, temperature_field = (
            ("device_id", "temperature") if version == 1 else ("sensor_id", "temperature_c")
        )
        try:
            sensor_id = event[id_field].strip()
            sensor_id.encode("utf-8")
            timestamp = event["event_time"].upper().replace("Z", "+00:00")
            event_time = datetime.fromisoformat(timestamp).astimezone(timezone.utc)
            temperature = float(event[temperature_field])
            if not math.isfinite(temperature):
                raise ValueError("Temperature must be finite")
        except (ValueError, OverflowError) as error:
            raise RejectedEvent("invalid_value", str(error), version) from error

        battery = event.get("battery_pct") if version == 2 else None
        return Telemetry(
            version, sensor_id, event_time, temperature, None if battery is None else float(battery)
        )
