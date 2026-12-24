"""Provenance metadata for a packaging run.

:class:`PackagingProvenance` is the single source of truth for the version keys
written to every output (parquet ``df.attrs`` and NWB ``was_generated_by``).
Adding a new metadata field means editing only this file.
"""

import importlib.metadata

import aind_behavior_vr_foraging
import semver
from aind_behavior_vr_foraging.data_contract import versions
from contraqctor.contract import Dataset
from pydantic import BaseModel, ConfigDict

_PACKAGING_PKG = "aind-behavior-vr-foraging-packaging"


class PackagingProvenance(BaseModel):
    """Immutable provenance snapshot for one packaging run.

    All version strings are validated as semver-compatible on construction, so
    any call site is guaranteed a well-formed object.

    Attributes
    ----------
    packaging_version:
        Version of this package (``aind-behavior-vr-foraging-packaging``).
    data_contract_version:
        Version of ``aind-behavior-vr-foraging`` (the behavioural schema library).
    dataset_version:
        Version recorded in the session's ``tasklogic_input.json``.
    """

    model_config = ConfigDict(frozen=True)

    packaging_version: str
    data_contract_version: str
    dataset_version: str

    @property
    def dataset_semver(self) -> semver.Version:
        """Dataset version as a parsed :class:`semver.Version`."""
        return semver.Version.parse(self.dataset_version)

    @property
    def data_contract_semver(self) -> semver.Version:
        """Data-contract (parser) version as a parsed :class:`semver.Version`."""
        return semver.Version.parse(self.data_contract_version)

    @classmethod
    def build(cls, dataset: Dataset) -> "PackagingProvenance":
        """Construct a :class:`PackagingProvenance` from a live dataset."""
        return cls(
            packaging_version=importlib.metadata.version(_PACKAGING_PKG),
            data_contract_version=aind_behavior_vr_foraging.__semver__,
            dataset_version=_session_version(dataset),
        )


def _session_version(dataset: Dataset) -> str:
    """Version the session records in its task logic file, else the version of its contract.

    ``dataset.version`` is the version of the contract class that opened the session (for
    example ``0.6.0`` for every 0.6.x session), not the session's own.
    """
    try:
        root = dataset.resolved_path
    except ValueError:
        return str(dataset.version)
    return versions.infer_version(root) or str(dataset.version)
