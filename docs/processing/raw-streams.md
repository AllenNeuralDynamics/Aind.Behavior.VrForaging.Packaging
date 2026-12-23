# Raw streams

!!! package "Uses this package"
    This page reads the raw files of a session folder.
    The reader comes from the [`aind-behavior-vr-foraging`](https://github.com/AllenNeuralDynamics/Aind.Behavior.VrForaging) data contract and [contraqctor](https://github.com/AllenNeuralDynamics/contraqctor), which are installed with this package.

The processed tables cover what most analyses need.
Read the raw streams when you need something they do not extract, or to check how a table was made.
Every stream is listed, with its file and description, in [Raw data contract](../reference/raw-data-contract.md).
To read one stream straight from a session's public raw asset, without downloading the session, see [Load raw streams](../data/load-raw.md).

## Load a session

```python
from aind_behavior_vr_foraging.data_contract import dataset

ds = dataset("path/to/session")
```

Nothing is read yet; each stream is loaded the first time you ask for its data.

## Find a stream

Streams are nested: a collection (such as `behavior`) holds devices and logs, which hold streams.
Walk down with attributes; each stream's attribute is its name in snake_case:

```python
[stream.name for stream in ds.behavior]
# ['HarpBehavior', 'HarpManipulator', 'HarpTreadmill', ..., 'SoftwareEvents', 'UpdaterEvents', ..., 'Logs']
```

The session, rig and task files are in `ds.metadata`, not under `behavior`.
To see a whole branch at once:

```python
from contraqctor.contract import print_contract

print_contract(ds.behavior.software_events)
```

## Read a stream

`.data` loads the stream and returns it, usually as a pandas DataFrame indexed by harp time:

```python
# Raw treadmill encoder (what position and velocity are computed from)
encoder = ds.behavior.harp_treadmill.sensor_data.data

# Lickometer state
lick_state = ds.behavior.harp_lickometer.lick_state.data

# One software event stream
active_site = ds.behavior.software_events.active_site.data

# The task configuration used for the session
task_logic = ds.metadata.task.data
```

Harp registers come with a `message_type` column (`"Read"`, `"Write"` or `"Event"`) and snake_case payload columns.
A bit-mask register, such as `lick_state`, is one integer `value` column; test a flag with a bitwise operator:

```python
events = lick_state[lick_state["message_type"] == "Event"]
lick0 = (events["value"] & 0b01) != 0  # lickometer channel 0
```

=== "Polars"

    ```python
    import polars as pl  # pip install polars

    encoder = pl.from_pandas(encoder.reset_index())  # keep the harp time as a column
    ```

=== "Pandas"

    ```python
    encoder.head()  # indexed by harp time
    ```

Which streams exist depends on the session's data version; `dataset` opens each session with the contract for its version (`ds.version`), and older sessions may be missing some streams or name them differently.

## Turn it into a table

To add your own table to the pipeline, subclass `AbstractProcessor` and pass it to `process_session` with the standard ones:

```python
import pandas as pd
from aind_behavior_vr_foraging_packaging._base import AbstractProcessor
from aind_behavior_vr_foraging_packaging.pipeline.session import create_processors, process_session


class EncoderProcessor(AbstractProcessor):
    """Raw treadmill encoder counts, one row per sample."""

    __output_name__ = "encoder"  # the table name and parquet file name

    def _compute(self) -> pd.DataFrame:
        data = self.dataset.behavior.harp_treadmill.sensor_data.data
        return data[["encoder"]]


tables = process_session(ds, "output/my_session", processors=[*create_processors(ds), EncoderProcessor(ds)])
# output/my_session/encoder.parquet, alongside the standard tables
```

Your table gets the same provenance metadata as the built-in ones.
See [Processors](../api/processors.md) for the full interface.
