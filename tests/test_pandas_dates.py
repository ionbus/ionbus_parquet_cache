"""Calendar date preferences apply to pandas reads only."""

import datetime as dt

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache.snapshot_reader import to_pandas

DAY = dt.date(2024, 1, 2)
ENV = "IBU_PARQUET_DATE_MODE"
MODERN = int(pd.__version__.split(".")[0]) >= 2


@pytest.fixture
def calendar(tmp_path, monkeypatch):
    monkeypatch.delenv(ENV, raising=False)
    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)
    source = tmp_path / "source.parquet"
    pq.write_table(
        pa.table({"day": [DAY, None], "label": ["one", "two"]}), source
    )
    root = tmp_path / "market"
    ipc.NonDatedParquetDataset(
        cache_dir=root, name="calendar"
    ).import_snapshot(source)
    registry = ipc.CacheRegistry()
    registry.add_cache("market", root)
    return registry


def test_read_time_precedence(calendar, monkeypatch):
    dataset = calendar.get_dataset("market:calendar")
    default = dataset.read_data(date_mode=None)
    assert default.day.dt.day.iloc[0] == 2
    if MODERN:
        assert default.day.dtype == pd.ArrowDtype(pa.date32())
    else:
        assert pd.api.types.is_datetime64_dtype(default.day.dtype)

    for empty in ("", "  "):
        monkeypatch.setenv(ENV, empty)
        pd.testing.assert_frame_equal(calendar.read_data("calendar"), default)
    with pytest.raises(ipc.ValidationError, match="date_mode"):
        dataset.read_data(date_mode="")

    monkeypatch.setenv(ENV, "python")
    assert type(calendar.read_data("calendar").day.iloc[0]) is dt.date
    assert type(dataset.read_data(date_mode=None).day.iloc[0]) is dt.date
    frame = calendar.read_data("market:calendar", date_mode="datetime")
    assert frame.day.dt.tz is None
    assert frame.day.iloc[0] == pd.Timestamp(DAY)
    assert pd.isna(frame.day.iloc[1])
    monkeypatch.setenv(ENV, "datetime")
    assert dataset.read_data().day.dtype == frame.day.dtype
    assert type(dataset.read_data(date_mode="python").day.iloc[0]) is dt.date
    monkeypatch.setenv(ENV, "invalid")
    with pytest.raises(ipc.ValidationError, match=ENV):
        dataset.read_data()
    assert dataset.read_data(date_mode="python").day.iloc[0] == DAY
    assert dataset.to_table().schema.field("day").type == pa.date32()
    assert dataset.read_data_pl()["day"].to_list() == [DAY, None]


def test_calendar_filters_and_timestamp_join(calendar):
    default = calendar.read_data("calendar")
    key = DAY if MODERN else pd.Timestamp(DAY)
    assert default.loc[default.day == key, "label"].tolist() == ["one"]

    dates = calendar.read_data("calendar", date_mode="python")
    assert dates.loc[dates.day == DAY, "label"].tolist() == ["one"]

    prices = calendar.read_data("calendar", date_mode="datetime")
    timestamp = pd.Timestamp(DAY)
    assert prices.loc[prices.day == timestamp, "label"].tolist() == ["one"]
    other = pd.DataFrame({"day": [timestamp], "price": [42]})
    assert prices.merge(other, on="day").label.tolist() == ["one"]


def test_calendar_columns_and_timestamps(monkeypatch):
    monkeypatch.setenv(ENV, "python")
    table = pa.table(
        {
            "day": [DAY, None],
            "other": pa.array([None, DAY], type=pa.date64()),
            "naive": [dt.datetime(2024, 1, 2, 13), None],
            "zoned": [
                dt.datetime(2024, 1, 2, 15, tzinfo=dt.timezone.utc),
                None,
            ],
        }
    )
    for mode in ["python", "datetime", "arrow"]:
        if mode == "arrow" and not MODERN:
            with pytest.raises(ipc.ValidationError, match="requires pandas"):
                to_pandas(table, date_mode=mode)
            continue
        frame = to_pandas(table, date_mode=mode)
        for key in ["naive", "zoned"]:
            pd.testing.assert_series_equal(frame[key], table.to_pandas()[key])
        for key, index in [("day", 0), ("other", 1)]:
            assert pd.isna(frame[key].iloc[1 - index])
            if mode == "arrow":
                assert frame[key].dtype == pd.ArrowDtype(
                    table.schema.field(key).type
                )
                assert frame[key].dt.day.iloc[index] == 2
            elif mode == "python":
                assert type(frame[key].iloc[index]) is dt.date
            else:
                assert frame[key].iloc[index] == pd.Timestamp(DAY)
    with pytest.raises(ipc.ValidationError, match="date_mode"):
        to_pandas(table, date_mode="bogus")


@pytest.mark.skipif(not MODERN, reason="Arrow-backed pandas writer")
def test_saved_pandas_dtype_does_not_override_reader():
    frame = pd.DataFrame(
        {
            "day": pd.array([DAY, None], dtype=pd.ArrowDtype(pa.date32())),
            "count": pd.array([1, None], dtype="Int64"),
        },
        index=[4, 7],
    )
    table = pa.Table.from_pandas(frame)
    for mode in ("arrow", "datetime", "python"):
        result = to_pandas(table, date_mode=mode)
        pd.testing.assert_series_equal(result["count"], frame["count"])
        if mode == "arrow":
            assert result.day.dtype == frame.day.dtype
        elif mode == "datetime":
            assert pd.api.types.is_datetime64_dtype(result.day.dtype)
        else:
            assert result.day.dtype == object
            assert type(result.day.loc[4]) is dt.date
