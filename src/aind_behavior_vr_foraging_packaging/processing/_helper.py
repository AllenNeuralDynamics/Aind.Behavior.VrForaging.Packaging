import enum
import logging
import typing as t

import numpy as np
import pandas as pd

from .._base import VrForagingDataset

logger = logging.getLogger(__name__)


def register_flags(device: t.Any, register: str) -> type[enum.IntFlag]:
    """The flag enum of a Harp bit-mask register, as the device's ``device.yml`` declares it.

    contraqctor 0.7 keeps a bit-mask register as a single integer ``value`` column. The device
    module built from the session's ``device.yml`` holds the register's mask (``maskType``) as an
    ``IntFlag``, so flags are tested with bitwise operators against its members.
    """
    mask = device.device_schema.registers[register].maskType
    return getattr(device.device_module, mask.root)


def bit_is_set(register_data: pd.DataFrame, mask: int) -> pd.Series:
    """Whether *mask* is set in each sample of a bit-mask register's ``value`` column."""
    # int(): pandas takes an IntFlag, which is iterable, for a sequence of values.
    return (register_data["value"].astype(int) & int(mask)) != 0


def parse_water_delivery(dataset: VrForagingDataset) -> pd.Series:
    """Hardware valve-open times (``HarpBehavior/OutputSet``, ``SupplyPort0`` writes)."""
    harp_behavior = dataset.behavior.harp_behavior
    output_set = harp_behavior.output_set.data
    supply_port0 = bit_is_set(output_set, register_flags(harp_behavior, "OutputSet")["SUPPLY_PORT0"])
    return supply_port0[(output_set["message_type"] == "Write") & supply_port0].rename("SupplyPort0")


def parse_reward_metadata(dataset: VrForagingDataset) -> pd.DataFrame:
    """Automatic (contingent) reward deliveries (``SoftwareEvents/GiveReward``)."""
    return dataset.behavior.software_events.give_reward.data


def session_start_time(dataset: VrForagingDataset) -> float | None:
    """Harp time the session started: the ``StartSessionTime`` event, else the first ``RngSeed`` event.

    ``StartSessionTime`` is absent from older datasets; ``RngSeed`` is logged a few ms after it.
    Returns ``None`` when neither stream has data.
    """
    software_events = dataset.behavior.software_events
    for name in ("start_session_time", "rng_seed"):
        # Not declared at all by the contracts of older datasets.
        stream = getattr(software_events, name, None)
        if stream is None:
            continue
        try:
            data = stream.data
        except FileNotFoundError:
            continue
        return float(data.index.min())
    return None


def parse_force_reward(dataset: VrForagingDataset) -> pd.DataFrame:
    """Forced/manual reward events (``SoftwareEvents/ForceGiveReward``).

    Not declared at all in pre-0.6.0 contracts, and optional (absent) in later ones; either way
    there is no data to read.

    Events before :func:`session_start_time` are dropped: until the acquisition fix in
    AllenNeuralDynamics/Aind.Behavior.VrForaging#604, ``ForceGiveReward`` was a ``BehaviorSubject``
    that logged one spurious event when the workflow started, with no valve opening behind it.
    """
    stream = getattr(dataset.behavior.software_events, "force_give_reward", None)
    if stream is None:
        return pd.DataFrame(columns=["data"])
    try:
        force_reward = stream.data
    except FileNotFoundError:
        return pd.DataFrame(columns=["data"])
    start = session_start_time(dataset)
    if start is not None:
        force_reward = force_reward[force_reward.index >= start]
    return force_reward


def nearest_positions(sorted_values: np.ndarray, query: np.ndarray) -> np.ndarray:
    """Position in ``sorted_values`` (ascending, non-empty) nearest each ``query``; ties go earlier."""
    right = np.searchsorted(sorted_values, query, side="left")
    left = np.clip(right - 1, 0, sorted_values.size - 1)
    right = np.clip(right, 0, sorted_values.size - 1)
    use_left = np.abs(sorted_values[left] - query) <= np.abs(sorted_values[right] - query)
    return np.where(use_left, left, right)


def parse_manual_water_delivery(dataset: VrForagingDataset) -> pd.DataFrame:
    """Forced/manual reward events (``ForceGiveReward``), re-timestamped to their valve-open time.

    ``GiveReward`` deliveries claim their nearest valve open; each ``ForceGiveReward`` is then
    matched to its nearest remaining one, recovering a hardware time for the software event.

    This is the single source of truth for forced/manual rewards: :class:`EventsProcessor` emits
    these rows as ``ManualWaterDelivery`` events, and :class:`SiteTableProcessor` derives
    ``Site.has_forced_rewards`` by binning these hardware times into site intervals. Returns a
    ``data``-column frame indexed by hardware valve-open time (harp seconds), or an empty frame
    when there are no forced rewards / no valve openings to match.
    """
    force_reward = parse_force_reward(dataset)
    if force_reward.empty:
        return pd.DataFrame(columns=["data"])

    valve_opens = np.sort(parse_water_delivery(dataset).index.to_numpy(dtype=float))
    if valve_opens.size == 0:
        return pd.DataFrame(columns=["data"])

    # Step 1: account for automatic deliveries -- mark their nearest valve opens as consumed.
    reward_metadata = parse_reward_metadata(dataset)
    auto_times = reward_metadata.index[reward_metadata["data"].fillna(0) != 0].to_numpy(dtype=float)
    consumed = np.zeros(valve_opens.size, dtype=bool)
    if auto_times.size:
        consumed[nearest_positions(valve_opens, auto_times)] = True

    # Step 2: whatever valve opens are left get matched to the forced-reward events.
    leftover = valve_opens[~consumed]
    if leftover.size == 0:
        logger.warning("Found %d ForceGiveReward event(s) but no unclaimed valve openings.", len(force_reward))
        return pd.DataFrame(columns=["data"])

    matched = force_reward.copy()
    matched.index = leftover[nearest_positions(leftover, force_reward.index.to_numpy(dtype=float))]
    matched = matched[~matched.index.duplicated(keep="first")].sort_index()
    if len(matched) != len(force_reward):
        logger.warning(
            "Matched %d ForceGiveReward event(s) to %d distinct valve opening(s).", len(force_reward), len(matched)
        )
    return matched


def get_closest_from_timestamp(
    timestamps: np.ndarray,
    df: pd.DataFrame | pd.Series,
    *,
    search_mode: t.Literal["closest", "next", "previous"] = "closest",
) -> np.ndarray:
    """
    For each timestamp in `timestamps`, find the index in df.index that is:
      - 'closest': closest in value
      - 'next': the first index >= timestamp
      - 'previous': the last index <= timestamp

    Returns an array of indices from df.index.
    """
    df_index = np.asarray(df.index.values)

    # Use numpy searchsorted for efficient lookup
    timestamps = np.asarray(timestamps)
    if search_mode == "closest":
        idxs = nearest_positions(df_index, timestamps)
    elif search_mode == "next":
        idxs = np.searchsorted(df_index, timestamps, side="left")
        idxs = np.clip(idxs, 0, len(df_index) - 1)
    elif search_mode == "previous":
        idxs = np.searchsorted(df_index, timestamps, side="right") - 1
        idxs = np.clip(idxs, 0, len(df_index) - 1)
    else:
        raise ValueError(f"Unknown search_mode: {search_mode}")
    return df.index[idxs]


_TSliceable = t.TypeVar("_TSliceable", pd.DataFrame, pd.Series)


def slice_by_index(df: _TSliceable, start_time: float, end_time: float, *, end_inclusive: bool = False) -> _TSliceable:
    """
    Subsets the DataFrame to only include rows within the specified range.
    Assumes the DataFrame index is a datetime-like index.
    """
    _df = t.cast(t.Any, df)
    end_mask = df.index <= end_time if end_inclusive else df.index < end_time
    return _df[(df.index >= start_time) & end_mask]
