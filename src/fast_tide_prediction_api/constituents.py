"""On-disk format for the harmonic coefficient files.

The parquet files under ``station_constituents/`` are the only interface
between the data-processing scripts in ``src/scripts`` (which write them) and
this API (which reads them back to reconstruct tides). The format is therefore
declared exactly once, here, and used from both directions: the column set, the
metadata keys and the ``opt`` whitelist all come from the tables below.

Changing what is written means changing it here, and bumping
:data:`FORMAT_VERSION` if the change is not backwards compatible.

This module lives in the API package rather than in ``src/scripts`` because the
API is the deployed artifact and must not depend on the dev-only scripts
package -- the scripts import from here instead. For the same reason the reader
uses polars' native parquet support and never touches ``pyarrow`` (which is a
dev-only dependency); :func:`write_coefficients` needs pyarrow to attach
schema-level metadata, so it imports it lazily inside the function. Importing
this module must stay free of any pyarrow requirement.
"""

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from .exceptions import CoefficientsNotFoundError, DomainError

#: Version of the on-disk layout written by :func:`write_coefficients`.
#: The layout that predates this constant is version ``"1"``, so files without
#: a ``format_version`` key (everything built before this module existed) are
#: read as version 1 rather than rejected.
FORMAT_VERSION = "1"

#: Versions this build knows how to read.
SUPPORTED_FORMAT_VERSIONS = frozenset({"1"})

# One row per constituent. Each entry maps the column name to the attribute of
# the ``utide.solve()`` result it is taken from; the reader requires the same
# set of columns to be present.
_COLUMN_SOURCES = {
    "constituent_name": lambda coefs: coefs.name,
    "amplitude": lambda coefs: coefs.A,
    "phase": lambda coefs: coefs.g,
    "amplitude_ci": lambda coefs: coefs.A_ci,
    "frequency": lambda coefs: coefs.aux.frq,
    "lind": lambda coefs: coefs.aux.lind,
}

#: Columns every coefficient file must contain.
CONSTITUENT_COLUMNS = tuple(_COLUMN_SOURCES)

# Station-level scalars, stored as parquet key/value metadata because they are
# constant across constituents. Values are written as ``str(float(...))``.
_FLOAT_METADATA_SOURCES = {
    "mean": lambda coefs: float(coefs.mean),
    "slope": lambda coefs: float(coefs.slope),
    "reftime": lambda coefs: float(coefs.aux.reftime),
    "latitude": lambda coefs: float(coefs.aux.lat),
}

#: Numeric metadata keys every coefficient file must carry. All of them feed
#: straight into ``utide.reconstruct``, so a missing one silently shifts the
#: predictions -- they are required, never defaulted.
FLOAT_METADATA_KEYS = tuple(_FLOAT_METADATA_SOURCES)

STATION_ID_METADATA_KEY = "station_id"
FORMAT_VERSION_METADATA_KEY = "format_version"
OPT_METADATA_KEY = "opt"

# The subset of ``utide`` options needed to reconstruct, with the type each one
# is normalised to. Stored as a JSON object under the ``opt`` metadata key.
OPT_FIELDS = {
    "twodim": bool,
    "gwchlint": bool,
    "gwchnone": bool,
    "nodiagn": int,
    "nodsatlint": int,
    "nodsatnone": int,
    "notrend": bool,
    "prefilt": list,
}


class CoefficientsFormatError(DomainError):
    """Raised when a coefficient file exists but does not match the format.

    Distinct from :class:`CoefficientsNotFoundError`: the file is there, it is
    simply corrupt, truncated or written by an incompatible version. That is a
    server-side data problem, so it must not be reported to the client as a
    404. Failing loudly here is deliberate -- defaulting a missing ``reftime``
    or ``opt`` would produce plausible-looking but wrong tide predictions.
    """

    def __init__(self, station_id: str, reason: str):
        self.station_id = station_id
        self.reason = reason
        super().__init__(
            f"Coefficient file for station {station_id} is invalid: {reason}"
        )


@dataclass(frozen=True)
class CoefficientsMetadata:
    """Validated station-level metadata from a coefficient file."""

    format_version: str
    mean: float
    slope: float
    reftime: float
    latitude: float
    opt: dict[str, Any]
    station_id: str | None = None


@dataclass(frozen=True)
class CoefficientsFile:
    """A coefficient file read back off disk (or S3)."""

    metadata: CoefficientsMetadata
    constituents: pl.DataFrame


def coefficients_filename(station_id: str) -> str:
    """File name holding the coefficients for a station."""
    return f"coefs_{station_id}.parquet"


def coefficients_path(constituents_dir: str | os.PathLike[str], station_id: str) -> str:
    """Full path (local path or ``s3://`` URL) to a station's coefficient file."""
    return os.path.join(constituents_dir, coefficients_filename(station_id))


def write_coefficients(
    coefs,
    station_id: str,
    constituents_dir: str | os.PathLike[str],
) -> Path:
    """Write a ``utide.solve()`` result as a coefficient parquet file.

    Args:
        coefs: The Bunch returned by ``utide.solve()``.
        station_id: Station identifier; determines the output file name.
        constituents_dir: Directory to write into.

    Returns:
        Path of the file written.
    """
    # Imported here, not at module scope: pyarrow is a dev-only dependency and
    # only the scripts ever write. See the module docstring.
    import pyarrow.parquet as pq

    df = pl.DataFrame({name: source(coefs) for name, source in _COLUMN_SOURCES.items()})

    metadata = {
        STATION_ID_METADATA_KEY: str(station_id),
        FORMAT_VERSION_METADATA_KEY: FORMAT_VERSION,
        OPT_METADATA_KEY: json.dumps(
            {name: cast(coefs.aux.opt[name]) for name, cast in OPT_FIELDS.items()}
        ),
        **{key: str(source(coefs)) for key, source in _FLOAT_METADATA_SOURCES.items()},
    }

    # Attach as parquet key/value metadata alongside whatever Arrow already put
    # in the schema.
    arrow_table = df.to_arrow()
    arrow_table = arrow_table.replace_schema_metadata(
        {
            **(arrow_table.schema.metadata or {}),
            **{key.encode(): value.encode() for key, value in metadata.items()},
        }
    )

    output_path = Path(coefficients_path(constituents_dir, station_id))
    pq.write_table(arrow_table, output_path, compression="zstd")
    return output_path


def read_coefficients(
    station_id: str,
    constituents_dir: str | os.PathLike[str],
    storage_options: dict[str, str] | None = None,
) -> CoefficientsFile:
    """Read and validate a station's coefficient file.

    Args:
        station_id: Station identifier.
        constituents_dir: Directory (or ``s3://`` prefix) holding the files.
        storage_options: Object-store options passed through to polars.

    Returns:
        The parsed file, with every required metadata key present.

    Raises:
        CoefficientsNotFoundError: The file is missing or unreadable.
        CoefficientsFormatError: The file is readable but does not match the
            format -- unknown ``format_version``, missing column, or missing or
            unparseable metadata.
    """
    path = coefficients_path(constituents_dir, station_id)

    try:
        constituents = pl.read_parquet(path, storage_options=storage_options)
        raw_metadata = pl.read_parquet_metadata(path, storage_options=storage_options)
    except Exception as e:
        raise CoefficientsNotFoundError(station_id) from e

    return CoefficientsFile(
        metadata=_parse_metadata(station_id, raw_metadata or {}),
        constituents=_validate_columns(station_id, constituents),
    )


def _validate_columns(station_id: str, constituents: pl.DataFrame) -> pl.DataFrame:
    missing = [c for c in CONSTITUENT_COLUMNS if c not in constituents.columns]
    if missing:
        raise CoefficientsFormatError(
            station_id, f"missing required column(s): {', '.join(missing)}"
        )
    if constituents.height == 0:
        raise CoefficientsFormatError(station_id, "no constituents in file")
    return constituents


def _parse_metadata(station_id: str, raw: dict[str, str]) -> CoefficientsMetadata:
    # A missing format_version means the file predates versioning, which is
    # exactly version 1 -- the ~300 files already in the bucket must keep
    # working.
    version = raw.get(FORMAT_VERSION_METADATA_KEY, FORMAT_VERSION)
    if version not in SUPPORTED_FORMAT_VERSIONS:
        raise CoefficientsFormatError(
            station_id,
            f"unsupported format_version {version!r} "
            f"(this build reads {sorted(SUPPORTED_FORMAT_VERSIONS)})",
        )

    floats = {key: _require_float(station_id, raw, key) for key in FLOAT_METADATA_KEYS}

    return CoefficientsMetadata(
        format_version=version,
        station_id=raw.get(STATION_ID_METADATA_KEY),
        opt=_require_opt(station_id, raw),
        **floats,
    )


def _require_float(station_id: str, raw: dict[str, str], key: str) -> float:
    if key not in raw:
        raise CoefficientsFormatError(station_id, f"missing metadata key {key!r}")
    try:
        return float(raw[key])
    except (TypeError, ValueError) as e:
        raise CoefficientsFormatError(
            station_id, f"metadata key {key!r} is not a number: {raw[key]!r}"
        ) from e


def _require_opt(station_id: str, raw: dict[str, str]) -> dict[str, Any]:
    if OPT_METADATA_KEY not in raw:
        raise CoefficientsFormatError(
            station_id, f"missing metadata key {OPT_METADATA_KEY!r}"
        )
    try:
        opt = json.loads(raw[OPT_METADATA_KEY])
    except json.JSONDecodeError as e:
        raise CoefficientsFormatError(
            station_id, f"metadata key {OPT_METADATA_KEY!r} is not valid JSON"
        ) from e
    if not isinstance(opt, dict):
        raise CoefficientsFormatError(
            station_id, f"metadata key {OPT_METADATA_KEY!r} is not a JSON object"
        )

    missing = [name for name in OPT_FIELDS if name not in opt]
    if missing:
        raise CoefficientsFormatError(
            station_id, f"metadata key 'opt' is missing field(s): {', '.join(missing)}"
        )
    try:
        return {name: cast(opt[name]) for name, cast in OPT_FIELDS.items()}
    except (TypeError, ValueError) as e:
        raise CoefficientsFormatError(
            station_id, f"metadata key 'opt' has an unusable value: {e}"
        ) from e
