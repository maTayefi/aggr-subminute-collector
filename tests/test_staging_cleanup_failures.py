from __future__ import annotations

from pathlib import Path
from unittest import mock

import pyarrow as pa
import pytest

from collector.manifest import (
    PartitionManifest,
    partition_manifest_path,
    write_partition_manifest,
)
from collector.partition import _atomic_parquet_write


@pytest.mark.parametrize("exception_type", [OSError, KeyboardInterrupt])
def test_parquet_cleanup_failure_preserves_primary_exception(
    tmp_path: Path,
    exception_type: type[BaseException],
) -> None:
    target = tmp_path / "day.parquet"
    target.write_bytes(b"original")
    primary = exception_type("parquet write failed")
    cleanup = PermissionError("unlink failed")
    with (
        mock.patch("collector.partition.pq.write_table", side_effect=primary),
        mock.patch.object(Path, "unlink", side_effect=cleanup) as unlink,
    ):
        with pytest.raises(exception_type) as caught:
            _atomic_parquet_write(target, pa.table({"ts_utc": [1]}))
    assert caught.value is primary
    unlink.assert_called_once_with(missing_ok=True)
    assert target.read_bytes() == b"original"
    assert any("unlink failed" in note for note in getattr(primary, "__notes__", ()))


@pytest.mark.parametrize("exception_type", [OSError, KeyboardInterrupt])
def test_manifest_cleanup_failure_preserves_primary_exception(
    tmp_path: Path,
    exception_type: type[BaseException],
) -> None:
    day_ms = 1_786_492_800_000
    manifest = mock.Mock(spec=PartitionManifest)
    manifest.base = "BTC"
    manifest.source_interval_ms = 60_000
    manifest.partition_start_ms = day_ms
    manifest.to_bytes.return_value = b'{"ok":true}\n'

    target = tmp_path / partition_manifest_path("BTC", 60_000, day_ms)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(b"original")

    primary = exception_type("replace failed")
    cleanup = PermissionError("unlink failed")
    with (
        mock.patch("collector.manifest.os.replace", side_effect=primary),
        mock.patch.object(Path, "unlink", side_effect=cleanup) as unlink,
    ):
        with pytest.raises(exception_type) as caught:
            write_partition_manifest(tmp_path, manifest)
    assert caught.value is primary
    unlink.assert_called_once_with(missing_ok=True)
    assert target.read_bytes() == b"original"
    assert any("unlink failed" in note for note in getattr(primary, "__notes__", ()))