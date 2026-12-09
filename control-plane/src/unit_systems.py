"""Unit systems people choose to see values in (their ``units`` preference).

Each picks a unit per dimension; a dimension a system doesn't list is shown as
stored. Values are converted by the API (``unit`` on reads), metrics by their kind.
"""

from typing import Literal

UnitSystem = Literal["us", "metric"]

#: The unit a system shows each dimension in (public units, by symbol).
UNIT_SYSTEMS: dict[str, dict[str, str]] = {
    "us": {
        "volume_flow": "[cft_i]/s",
        "length": "[ft_i]",
        "length_rate": "[in_i]/h",
        "temperature": "[degF]",
    },
    "metric": {
        "volume_flow": "m3/s",
        "length": "m",
        "length_rate": "mm/h",
        "temperature": "Cel",
        "volume": "m3",
    },
}
