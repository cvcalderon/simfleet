"""Time conversions for educational allocation policies."""

import math


TIME_SCALE = 60.0 / 4.3


def _finite_number(value, name):
    if type(value) not in (int, float):
        raise ValueError(f"Invalid {name}: {value!r}")

    try:
        result = float(value)
    except OverflowError as exc:
        raise ValueError(f"Invalid {name}") from exc

    if not math.isfinite(result):
        raise ValueError(f"Invalid {name}: {value!r}")

    return result


def nominal_duration(distance_m, speed_kmh):
    """Return nominal seconds from metres and configured km/h."""

    distance = _finite_number(distance_m, "distance_m")
    speed = _finite_number(speed_kmh, "speed_kmh")

    if distance < 0 or speed <= 0:
        raise ValueError(
            "Distance must be non-negative and speed positive"
        )

    duration = TIME_SCALE * (3.6 * distance / speed)

    if not math.isfinite(duration):
        raise ValueError("Non-finite nominal duration")

    return duration