import logging
import typing as ty

import contraqctor.contract as data_contract
import pandas as pd
import pydantic

from .._base import AbstractProcessor, VrForagingDataset

logger = logging.getLogger(__name__)

# Kept for backwards compatibility: before contraqctor 0.7 the session, rig and task files were
# PydanticModel streams under Behavior/InputSchemas, and their NWB tables are still named that way.
_NWB_LEGACY_METADATA_NAMES = {"session": "Session", "rig": "Rig", "task": "TaskLogic"}


class AcquisitionProcessor(AbstractProcessor):
    __output_name__ = "acquisition"

    def __init__(self, dataset: VrForagingDataset, *, strict_parsing: bool = False) -> None:
        super().__init__(dataset, strict_parsing=strict_parsing)

    def _compute(self) -> pd.DataFrame:
        """Returns a tall DataFrame of all acquisition streams.

        Includes a ``_stream_name`` column (e.g. ``"Behavior.HarpBehavior.PwmStart"``)
        so the parquet can be filtered per stream downstream.
        """
        _ = self._dataset.load_all(strict=False)
        frames = []
        for stream in self._dataset.walk():
            if stream.is_absent or stream.is_collection:
                continue
            if stream.has_error:
                logger.debug("Stream %s has error: %s", stream.name, stream.collect_errors())
                if self._strict_parsing:
                    raise ValueError(f"Stream {stream.name} has error")
                continue
            name = stream.resolved_name.replace("::", ".")
            data = stream.data
            if not isinstance(data, pd.DataFrame):
                # Non-tabular streams (e.g. PydanticModel) have no representation in a
                # tall table; nwbize() handles them separately. Not an error.
                logger.debug("Skipping non-tabular stream %s (%s)", stream.name, type(data).__name__)
                continue
            df = data.reset_index()
            df["_stream_name"] = name
            frames.append(df)
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def nwbize(self, nwb_file: ty.Any) -> ty.Any:
        """Add all acquisition streams as DynamicTables to *nwb_file*."""
        import pynwb

        from .helper import clean_dataframe_for_nwb

        _ = self._dataset.load_all(strict=False)
        for stream in self._dataset.walk():
            if stream.is_absent or stream.is_collection:
                err = stream.collect_errors()
                if err:
                    logger.debug("Collection stream %s has errors: %s", stream.name, err)
                    if self._strict_parsing:
                        raise ValueError(f"Collection stream {stream.name} has errors: {err}")
                continue

            name = stream.resolved_name.replace("::", ".")
            if stream.has_error:
                logger.debug("Stream %s has error: %s", stream.name, stream.collect_errors())
                if self._strict_parsing:
                    raise ValueError(f"Stream {stream.name} has error: {stream.collect_errors()}")
                continue
            if isinstance(stream, (data_contract.harp.HarpRegister, data_contract.csv.Csv)):
                table = pynwb.core.DynamicTable.from_dataframe(
                    name=name, table_description=stream.description, df=stream.data.reset_index()
                )
                nwb_file.add_acquisition(table)
            elif isinstance(stream, data_contract.json.SoftwareEvents):
                table = pynwb.core.DynamicTable.from_dataframe(
                    name=name,
                    table_description=stream.description,
                    df=clean_dataframe_for_nwb(stream.data.reset_index()),
                )
                nwb_file.add_acquisition(table)
            elif isinstance(stream, data_contract.json.PydanticModel):
                nwb_file.add_acquisition(
                    pynwb.core.DynamicTable(
                        name=name,
                        description=stream.data.model_dump_json(),
                    )
                )
            elif isinstance(stream, data_contract.MetadataFile) and isinstance(stream.data, pydantic.BaseModel):
                # The session, rig and task files, written as the validated model (as before 0.7).
                root = stream.resolved_name.split("::")[0]
                legacy_name = f"{root}.Behavior.InputSchemas.{_NWB_LEGACY_METADATA_NAMES[stream.name]}"
                nwb_file.add_acquisition(
                    pynwb.core.DynamicTable(name=legacy_name, description=stream.data.model_dump_json())
                )
            else:
                # Also untyped metadata (0.6 contracts read it as a raw dict), which main skipped too.
                # A stream type nwbize() has not been taught to express: a known,
                # nameable gap, so it is governed by strict_parsing.
                msg = f"Stream {stream.name} has unsupported type {type(stream)}"
                if self._strict_parsing:
                    raise TypeError(msg)
                logger.warning("%s; skipping.", msg)
        return nwb_file
