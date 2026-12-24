"""Tests for SoftwareEventsProcessor."""

import json
import typing as ty
from unittest.mock import MagicMock

import pandas as pd
import pytest

from aind_behavior_vr_foraging_packaging.processing._software_events import SoftwareEventsProcessor, _nwb_table_name

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_sw_stream(name: str, rows: list[tuple[float, ty.Any]]) -> MagicMock:
    """Create a mock SoftwareEvents stream that passes isinstance checks."""
    import contraqctor.contract as _dc

    index = pd.Index([t for t, _ in rows], name="Time")
    df = pd.DataFrame({"data": [d for _, d in rows]}, index=index)

    # spec= makes isinstance(mock, SoftwareEvents) return True
    mock = MagicMock(spec=_dc.json.SoftwareEvents)
    mock.name = name
    mock.is_collection = False
    mock.has_error = False
    mock.is_absent = False
    mock.data = df
    mock.collect_errors.return_value = []
    return mock


def _make_processor(streams: list) -> SoftwareEventsProcessor:
    """Build a processor whose SoftwareEvents collection yields *streams*."""
    sw_collection = MagicMock()
    sw_collection.is_collection = True
    sw_collection.load_all.return_value = None
    sw_collection.walk.return_value = iter(streams)

    dataset = MagicMock()
    dataset.behavior.software_events = sw_collection
    dataset.behavior.updater_events = None  # contracts before 0.5 have no UpdaterEvents
    dataset.version = "0.6.0"  # required by AbstractProcessor.compute() for dataset_version
    dataset.resolved_path = "missing-session"  # no task file: the contract version stands in

    proc = SoftwareEventsProcessor.__new__(SoftwareEventsProcessor)
    proc._dataset = dataset
    proc._strict_parsing = False
    return proc


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestSoftwareEventsCompute:
    def test_returns_dataframe_with_correct_columns(self):
        proc = _make_processor([_make_sw_stream("ActiveSite", [(1.0, {"label": "RewardSite"})])])
        df = proc.compute()
        assert isinstance(df, pd.DataFrame)
        assert "event_name" in df.columns
        assert "data" in df.columns

    def test_index_named_timestamp(self):
        proc = _make_processor([_make_sw_stream("GiveReward", [(2.0, {"amount": 5.0})])])
        df = proc.compute()
        assert df.index.name == "timestamp"

    def test_data_column_is_valid_json(self):
        payload = {"label": "RewardSite", "start_position": 0.0}
        proc = _make_processor([_make_sw_stream("ActiveSite", [(1.0, payload)])])
        df = proc.compute()
        assert json.loads(df.iloc[0]["data"]) == payload

    def test_multiple_streams_concatenated(self):
        proc = _make_processor(
            [
                _make_sw_stream("ActiveSite", [(1.0, {"label": "RewardSite"}), (3.0, {"label": "InterSite"})]),
                _make_sw_stream("GiveReward", [(2.0, {"amount": 5.0})]),
            ]
        )
        df = proc.compute()
        assert len(df) == 3
        assert set(df["event_name"].unique()) == {"ActiveSite", "GiveReward"}

    def test_rows_sorted_by_timestamp(self):
        proc = _make_processor(
            [
                _make_sw_stream("GiveReward", [(5.0, {"amount": 5.0})]),
                _make_sw_stream("ActiveSite", [(1.0, {"label": "R"}), (3.0, {"label": "I"})]),
            ]
        )
        df = proc.compute()
        assert list(df.index) == sorted(df.index.tolist())

    def test_empty_when_no_streams(self):
        proc = _make_processor([])
        df = proc.compute()
        assert df.empty
        assert df.index.name == "timestamp"
        assert set(df.columns) == {"event_name", "data"}

    def test_non_dict_data_serialised_as_json(self):
        proc = _make_processor([_make_sw_stream("RngSeed", [(1.0, 42)])])
        df = proc.compute()
        assert json.loads(df.iloc[0]["data"]) == 42

    def test_parquet_round_trip(self, tmp_path):
        payload = {"label": "RewardSite", "start_position": 10.0}
        proc = _make_processor([_make_sw_stream("ActiveSite", [(1.0, payload)])])
        df = proc.compute()
        path = tmp_path / "software_events.parquet"
        df.to_parquet(path)
        loaded = pd.read_parquet(path)
        assert loaded.iloc[0]["event_name"] == "ActiveSite"
        assert json.loads(loaded.iloc[0]["data"]) == payload

    def test_output_name_is_software_events(self):
        proc = SoftwareEventsProcessor.__new__(SoftwareEventsProcessor)
        assert proc.output_name == "software_events"

    def test_stream_with_no_rows_is_skipped(self):
        """An event type that never fired contributes nothing, and may lack a 'data' column."""
        proc = _make_processor([_make_sw_stream("NeverFired", []), _make_sw_stream("ActiveSite", [(1.0, {"a": 1})])])
        df = proc.compute()
        assert list(df["event_name"]) == ["ActiveSite"]

    @pytest.mark.parametrize("strict_parsing", [False, True])
    def test_malformed_stream_propagates(self, strict_parsing):
        """A non-empty stream with the wrong schema must fail, not be silently dropped.

        ``has_error`` is the *known* condition and stays governed by ``strict_parsing``
        (asserted separately). A stream that loads fine but has no ``data`` column is a
        bug or a corrupt file: swallowing the ``KeyError`` dropped the whole event type
        from the parquet while the pipeline still reported success.
        """
        broken = _make_sw_stream("Broken", [(1.0, {"a": 1})])
        broken.data = pd.DataFrame({"not_data": [1]}, index=pd.Index([1.0], name="Time"))

        proc = _make_processor([broken])
        proc._strict_parsing = strict_parsing
        with pytest.raises(KeyError, match="data"):
            proc.compute()

    @pytest.mark.parametrize("strict_parsing", [False, True])
    def test_has_error_stream_is_governed_by_flag(self, strict_parsing):
        """``has_error`` is a known condition contraqctor already reported: flag decides."""
        bad = _make_sw_stream("Errored", [(1.0, {"a": 1})])
        bad.has_error = True
        bad.collect_errors.return_value = ["parse failed"]

        proc = _make_processor([bad])
        proc._strict_parsing = strict_parsing
        if strict_parsing:
            with pytest.raises(ValueError, match="Errored"):
                proc.compute()
        else:
            assert proc.compute().empty


class TestNwbTableNames:
    """The updater tables keep their pre-UpdaterEvents NWB names, for backwards compatibility."""

    @pytest.mark.parametrize(
        "event", ["UpdaterStopDurationOffset", "UpdaterStopVelocityThreshold", "UpdaterRewardDelayOffset"]
    )
    def test_updater_tables_keep_their_software_events_names(self, event):
        name = _nwb_table_name(f"VrForagingDataset::Behavior::UpdaterEvents::{event}")
        assert name == f"VrForagingDataset.Behavior.SoftwareEvents.{event}"

    def test_other_streams_keep_their_resolved_name(self):
        name = _nwb_table_name("VrForagingDataset::Behavior::SoftwareEvents::ActiveSite")
        assert name == "VrForagingDataset.Behavior.SoftwareEvents.ActiveSite"
