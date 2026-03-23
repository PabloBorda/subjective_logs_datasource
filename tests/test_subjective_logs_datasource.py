import csv
import json
import sys
from datetime import datetime as RealDateTime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import SubjectiveLogsDataSource as logs_module
from SubjectiveLogsDataSource import EXPECTED_LOG_COLUMNS
from SubjectiveLogsDataSource import SubjectiveLogsDataSource


LIVE_LOG_DIR = Path(
    r"C:\Users\pablo\.Subjective\com_subjective_userdata\com_subjective_logs"
)


def _write_log_file(
    path: Path,
    rows: list[list[str]],
    *,
    delimiter: str = "|",
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(
            handle,
            delimiter=delimiter,
            quotechar="'",
            quoting=csv.QUOTE_MINIMAL,
        )
        writer.writerow(EXPECTED_LOG_COLUMNS)
        writer.writerows(rows)


def _make_datasource(
    log_dir: Path,
    output_dir: Path,
) -> SubjectiveLogsDataSource:
    return SubjectiveLogsDataSource(
        connection={"log_dir": str(log_dir)},
        config={
            "connection_name": "pytest_logs",
            "output_dir": str(output_dir),
        },
    )


def test_connection_schema_exposes_expected_metadata() -> None:
    schema = SubjectiveLogsDataSource.connection_schema()

    assert set(schema.keys()) == {"log_dir"}
    assert schema["log_dir"]["type"] == "folder_path"


def test_run_filters_by_datasource_and_connection(tmp_path: Path) -> None:
    log_dir = tmp_path / "logs"
    output_dir = tmp_path / "context"

    _write_log_file(
        log_dir / "2026_03_22_10_53_36-OpenaiChatGpt-chat_gpt_desktop-log.log",
        [
            [
                "20260322105336",
                "message",
                "OpenaiChatGpt-chat_gpt_desktop",
                "launcher.py:10",
                "Started datasource",
                "0.0",
            ],
            [
                "20260322105436",
                "warning",
                "OpenaiChatGpt-chat_gpt_desktop",
                "launcher.py:20",
                "Slow response",
                "0.2",
            ],
        ],
    )
    _write_log_file(
        log_dir / "2026_03_22_10_53_36-Gemini-chat_gemini-log.log",
        [
            [
                "20260322105336",
                "message",
                "Gemini-chat_gemini",
                "launcher.py:10",
                "Started datasource",
                "0.0",
            ]
        ],
    )

    datasource = _make_datasource(log_dir, output_dir)
    result = datasource.run(
        {
            "start_timestamp": "2026-03-22 10:53:00",
            "end_timestamp": "2026-03-22 10:55:00",
            "datasource_name": "SubjectiveOpenaiChatGptDataSource",
            "connection_name": "chat_gpt_desktop",
            "write_context_file": False,
        }
    )

    assert result["success"] is True
    assert result["count"] == 2
    assert result["total_count"] == 2
    assert result["datasource_name"] == "SubjectiveOpenaiChatGptDataSource"
    assert result["connection_name"] == "chat_gpt_desktop"
    assert all(
        item["process"] == "OpenaiChatGpt-chat_gpt_desktop"
        for item in result["logs"]
    )


def test_yesterday_preset_filters_expected_day(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log_dir = tmp_path / "logs"
    output_dir = tmp_path / "context"

    _write_log_file(
        log_dir / "2026_03_21_09_00_00-Pipeline-worktwins-log.log",
        [
            [
                "20260321100000",
                "message",
                "Pipeline-worktwins",
                "pipeline.py:10",
                "Yesterday log",
                "0.0",
            ],
            [
                "20260322100000",
                "message",
                "Pipeline-worktwins",
                "pipeline.py:20",
                "Today log",
                "0.0",
            ],
        ],
    )

    class FrozenDateTime(RealDateTime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 3, 22, 12, 0, 0, tzinfo=tz)

    monkeypatch.setattr(logs_module, "datetime", FrozenDateTime)

    datasource = _make_datasource(log_dir, output_dir)
    result = datasource.run(
        {
            "date_preset": "yesterday",
            "datasource_name": "Pipeline",
            "write_context_file": False,
        }
    )

    assert result["success"] is True
    assert result["count"] == 1
    assert result["logs"][0]["message"] == "Yesterday log"
    assert result["logs"][0]["timestamp"] == "20260321100000"


def test_run_writes_context_file(tmp_path: Path) -> None:
    log_dir = tmp_path / "logs"
    output_dir = tmp_path / "context"

    _write_log_file(
        log_dir / "2026_03_22_10_53_36-Pipeline-worktwins-log.log",
        [
            [
                "20260322105336",
                "message",
                "Pipeline-worktwins",
                "pipeline.py:10",
                "Pipeline started",
                "0.0",
            ]
        ],
    )

    datasource = _make_datasource(log_dir, output_dir)
    result = datasource.run(
        {
            "date_preset": "all",
            "datasource_name": "Pipeline",
            "write_context_file": True,
        }
    )

    context_path = Path(result["context_file_path"])

    assert result["success"] is True
    assert context_path.is_file()

    payload = json.loads(context_path.read_text(encoding="utf-8"))
    assert payload["type"] == "logs"
    assert payload["summary"]["count"] == 1
    assert payload["logs"][0]["message"] == "Pipeline started"


def test_live_logs_folder_smoke(tmp_path: Path) -> None:
    if not LIVE_LOG_DIR.is_dir():
        pytest.skip(f"Live logs folder not found: {LIVE_LOG_DIR}")

    datasource = _make_datasource(LIVE_LOG_DIR, tmp_path / "context")
    result = datasource.run(
        {
            "date_preset": "today",
            "log_scope": "all",
            "max_entries": 1,
            "write_context_file": False,
        }
    )

    assert result["success"] is True
    assert result["count"] == 1
    assert result["total_count"] >= 1
    assert isinstance(result["logs"], list)
    assert result["logs"][0]["timestamp"]
