import csv
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from brainboost_configuration_package.BBConfig import BBConfig
from brainboost_data_source_logger_package.BBLogger import BBLogger
from subjective_abstract_data_source_package import SubjectiveDataSource


EXPECTED_LOG_COLUMNS = [
    "timestamp",
    "log_type",
    "process",
    "code_location",
    "message",
    "processing_time",
]

DATE_PRESET_OPTIONS = [
    "today",
    "yesterday",
    "week_ago",
    "this_week",
    "last_week",
    "last_7_days",
    "last_24_hours",
    "all",
    "custom",
]

LOG_SCOPE_OPTIONS = ["all", "per_run", "daily"]
SORT_ORDER_OPTIONS = ["desc", "asc"]
LOG_TYPE_OPTIONS = ["", "message", "warning", "error"]

BOOLEAN_TRUE = {"1", "true", "yes", "on"}
BOOLEAN_FALSE = {"0", "false", "no", "off"}


class SubjectiveLogsDataSource(SubjectiveDataSource):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        conn = getattr(self, "_connection", {}) or {}
        params = getattr(self, "params", {}) or {}

        self.log_dir = self._normalize_path(
            conn.get("log_dir")
            or params.get("log_dir")
            or self._default_log_dir()
        )
        self.default_date_preset = "today"
        self.default_log_scope = "all"
        self.default_max_entries = 200
        self.default_write_context_file = True

    @classmethod
    def connection_schema(cls) -> dict:
        default_dir = cls._default_log_dir()
        return {
            "log_dir": {
                "type": "folder_path",
                "label": "Logs Folder",
                "description": (
                    "Folder that contains Subjective log files."
                ),
                "required": False,
                "default": default_dir,
                "placeholder": default_dir
                or "C:\\Users\\<user>\\.Subjective\\...\\com_subjective_logs",
            },
        }

    @classmethod
    def request_schema(cls) -> dict:
        return {
            "date_preset": {
                "type": "select",
                "label": "Date Preset",
                "description": "Use custom with explicit timestamps.",
                "required": False,
                "options": DATE_PRESET_OPTIONS,
                "default": "today",
            },
            "start_timestamp": {
                "type": "text",
                "label": "Start Timestamp",
                "description": (
                    "Accepts YYYYMMDDHHMMSS, ISO time, YYYY-MM-DD,"
                    " or epoch seconds."
                ),
                "required": False,
                "placeholder": "20260322100000",
            },
            "end_timestamp": {
                "type": "text",
                "label": "End Timestamp",
                "description": (
                    "Accepts YYYYMMDDHHMMSS, ISO time, YYYY-MM-DD,"
                    " or epoch seconds."
                ),
                "required": False,
                "placeholder": "20260322115959",
            },
            "datasource_name": {
                "type": "text",
                "label": "Datasource Name",
                "description": "Examples: OpenaiChatGpt, Pipeline, QwenLocal.",
                "required": False,
                "placeholder": "OpenaiChatGpt",
            },
            "connection_name": {
                "type": "text",
                "label": "Connection Name",
                "description": "Filter by connection name.",
                "required": False,
                "placeholder": "chat_gpt_desktop",
            },
            "process_name": {
                "type": "text",
                "label": "Process Name",
                "description": "Filter by raw process name.",
                "required": False,
                "placeholder": "Pipeline-worktwins",
            },
            "log_type": {
                "type": "select",
                "label": "Log Type",
                "description": "Optional severity filter.",
                "required": False,
                "options": LOG_TYPE_OPTIONS,
                "default": "",
            },
            "message_contains": {
                "type": "text",
                "label": "Message Contains",
                "description": "Substring filter for log messages.",
                "required": False,
                "placeholder": "Failed to load",
            },
            "log_scope": {
                "type": "select",
                "label": "Log Scope",
                "description": "Search daily, per-run, or both.",
                "required": False,
                "options": LOG_SCOPE_OPTIONS,
                "default": "all",
            },
            "sort_order": {
                "type": "select",
                "label": "Sort Order",
                "description": "Newest first or oldest first.",
                "required": False,
                "options": SORT_ORDER_OPTIONS,
                "default": "desc",
            },
            "max_entries": {
                "type": "int",
                "label": "Max Entries",
                "description": "Use 0 for no limit.",
                "required": False,
                "default": 200,
                "min": 0,
            },
            "write_context_file": {
                "type": "bool",
                "label": "Write Context File",
                "description": "Override the saved behavior.",
                "required": False,
                "default": True,
            },
        }

    @classmethod
    def output_schema(cls) -> dict:
        return {
            "success": {"type": "bool", "label": "Success"},
            "status": {"type": "text", "label": "Status"},
            "message": {"type": "text", "label": "Message"},
            "error": {"type": "text", "label": "Error"},
            "count": {"type": "int", "label": "Returned Count"},
            "total_count": {"type": "int", "label": "Matched Count"},
            "files_scanned": {"type": "int", "label": "Files Scanned"},
            "start_timestamp": {"type": "text", "label": "Start Timestamp"},
            "end_timestamp": {"type": "text", "label": "End Timestamp"},
            "datasource_name": {"type": "text", "label": "Datasource Name"},
            "connection_name": {"type": "text", "label": "Connection Name"},
            "process_name": {"type": "text", "label": "Process Name"},
            "log_scope": {"type": "text", "label": "Log Scope"},
            "context_file_path": {
                "type": "text",
                "label": "Context File Path",
            },
            "text": {"type": "textarea", "label": "Log Text"},
            "logs": {"type": "json", "label": "Logs"},
        }

    @classmethod
    def icon(cls) -> str:
        icon_path = os.path.join(os.path.dirname(__file__), "icon.svg")
        try:
            with open(icon_path, "r", encoding="utf-8") as handle:
                return handle.read()
        except Exception as exc:
            BBLogger.log(f"Error reading icon file: {exc}")
            return ""

    def run(self, request: dict) -> Any:
        request = request or {}
        result = self._empty_result()
        try:
            log_dir_path = self._validated_log_dir()
            start_dt, end_dt, preset = self._resolve_time_window(request)
            filters = self._resolve_filters(request)
            files = self._select_candidate_files(
                log_dir=log_dir_path,
                log_scope=filters["log_scope"],
                start_dt=start_dt,
                end_dt=end_dt,
                datasource_filter=filters["datasource_name"],
                connection_filter=filters["connection_name"],
                process_filter=filters["process_name"],
            )
            entries = self._collect_entries(
                files=files,
                start_dt=start_dt,
                end_dt=end_dt,
                datasource_filter=filters["datasource_name"],
                connection_filter=filters["connection_name"],
                process_filter=filters["process_name"],
                log_type_filter=filters["log_type"],
                message_filter=filters["message_contains"],
                sort_order=filters["sort_order"],
            )
            total_count = len(entries)
            limited_entries = (
                entries
                if filters["max_entries"] == 0
                else entries[: filters["max_entries"]]
            )
            for entry in limited_entries:
                entry.pop("_timestamp_dt", None)

            text_output = self._render_text_output(
                entries=limited_entries,
                total_count=total_count,
                start_dt=start_dt,
                end_dt=end_dt,
                resolved_preset=preset,
                filters=filters,
                files_scanned=len(files),
            )

            context_file_path = ""
            if filters["write_context_file"]:
                context_file_path = self._write_context_file(
                    entries=limited_entries,
                    total_count=total_count,
                    start_dt=start_dt,
                    end_dt=end_dt,
                    resolved_preset=preset,
                    filters=filters,
                    files_scanned=len(files),
                    text_output=text_output,
                )

            returned_count = len(limited_entries)
            truncated = total_count > returned_count
            result.update(
                {
                    "success": True,
                    "status": "completed",
                    "message": (
                        f"Returned {returned_count} of {total_count}"
                        " matching log entries."
                        if truncated
                        else f"Returned {returned_count} matching log entries."
                    ),
                    "count": returned_count,
                    "total_count": total_count,
                    "files_scanned": len(files),
                    "start_timestamp": self._format_output_timestamp(start_dt),
                    "end_timestamp": self._format_output_timestamp(end_dt),
                    "datasource_name": filters["datasource_name"],
                    "connection_name": filters["connection_name"],
                    "process_name": filters["process_name"],
                    "log_scope": filters["log_scope"],
                    "context_file_path": context_file_path,
                    "text": text_output,
                    "logs": limited_entries,
                }
            )
            return result
        except Exception as exc:
            BBLogger.log(f"Logs datasource failed: {exc}")
            result.update(
                {
                    "status": "error",
                    "message": "Failed to read logs.",
                    "error": str(exc),
                }
            )
            return result

    def _validated_log_dir(self) -> Path:
        if not self.log_dir:
            raise ValueError("Logs folder is not configured.")
        path = Path(self.log_dir)
        if not path.exists():
            raise FileNotFoundError(f"Logs folder does not exist: {path}")
        if not path.is_dir():
            raise NotADirectoryError(f"Configured logs path is not a folder: {path}")
        return path

    def _resolve_filters(self, request: dict[str, Any]) -> dict[str, Any]:
        return {
            "datasource_name": self._string_or_empty(
                self._resolve_request_value(request, "datasource_name")
            ),
            "connection_name": self._string_or_empty(
                self._resolve_request_value(request, "connection_name")
            ),
            "process_name": self._string_or_empty(
                self._resolve_request_value(request, "process_name")
            ),
            "log_type": self._normalize_log_type(
                self._resolve_request_value(request, "log_type")
            ),
            "message_contains": self._string_or_empty(
                self._resolve_request_value(request, "message_contains")
            ),
            "log_scope": self._normalize_log_scope(
                self._resolve_request_value(request, "log_scope")
                or self.default_log_scope
            ),
            "sort_order": self._normalize_sort_order(
                self._resolve_request_value(request, "sort_order")
            ),
            "max_entries": self._coerce_int(
                self._resolve_request_value(request, "max_entries"),
                default=self.default_max_entries,
                minimum=0,
            ),
            "write_context_file": self._coerce_bool(
                self._resolve_request_value(request, "write_context_file"),
                default=self.default_write_context_file,
            ),
        }

    def _resolve_request_value(self, request: dict[str, Any], key: str) -> Any:
        value = request.get(key)
        if value not in (None, ""):
            return value
        conn = getattr(self, "_connection", {}) or {}
        value = conn.get(key)
        if value not in (None, ""):
            return value
        value = self.params.get(key)
        if value not in (None, ""):
            return value
        return None

    def _resolve_time_window(
        self, request: dict[str, Any]
    ) -> tuple[datetime | None, datetime | None, str]:
        explicit_start = self._resolve_request_value(request, "start_timestamp")
        explicit_end = self._resolve_request_value(request, "end_timestamp")
        if explicit_start not in (None, "") or explicit_end not in (None, ""):
            start_dt = (
                self._parse_timestamp(explicit_start, is_end=False)
                if explicit_start not in (None, "")
                else None
            )
            end_dt = (
                self._parse_timestamp(explicit_end, is_end=True)
                if explicit_end not in (None, "")
                else None
            )
            if start_dt and end_dt and start_dt > end_dt:
                raise ValueError(
                    "start_timestamp must be less than or equal to end_timestamp."
                )
            return start_dt, end_dt, "custom"

        preset = self._normalize_date_preset(
            self._resolve_request_value(request, "date_preset")
            or self.default_date_preset
        )
        return self._time_window_from_preset(preset)

    def _time_window_from_preset(
        self, preset: str
    ) -> tuple[datetime | None, datetime | None, str]:
        now = datetime.now()
        today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        if preset == "today":
            return today_start, now, preset
        if preset == "yesterday":
            start = today_start - timedelta(days=1)
            end = today_start - timedelta(seconds=1)
            return start, end, preset
        if preset == "week_ago":
            start = today_start - timedelta(days=7)
            end = start + timedelta(days=1) - timedelta(seconds=1)
            return start, end, preset
        if preset == "this_week":
            start = today_start - timedelta(days=today_start.weekday())
            return start, now, preset
        if preset == "last_week":
            this_week_start = today_start - timedelta(days=today_start.weekday())
            start = this_week_start - timedelta(days=7)
            end = this_week_start - timedelta(seconds=1)
            return start, end, preset
        if preset == "last_7_days":
            start = today_start - timedelta(days=6)
            return start, now, preset
        if preset == "last_24_hours":
            return now - timedelta(hours=24), now, preset
        if preset in {"all", "custom"}:
            return None, None, preset
        raise ValueError(f"Unsupported date_preset '{preset}'.")

    def _parse_timestamp(self, value: Any, *, is_end: bool) -> datetime:
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, (int, float)):
            parsed = self._parse_epoch_timestamp(value)
        else:
            text = str(value or "").strip()
            if not text:
                raise ValueError("Timestamp value is empty.")
            if text.isdigit():
                if len(text) == 14:
                    parsed = datetime.strptime(text, "%Y%m%d%H%M%S")
                elif len(text) == 8:
                    parsed = datetime.strptime(text, "%Y%m%d")
                    if is_end:
                        parsed += timedelta(days=1) - timedelta(seconds=1)
                elif len(text) in {10, 13}:
                    parsed = self._parse_epoch_timestamp(int(text))
                else:
                    raise ValueError("Unsupported numeric timestamp format.")
            else:
                parsed = self._parse_text_timestamp(text, is_end=is_end)
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone().replace(tzinfo=None)
        return parsed

    def _parse_epoch_timestamp(self, value: int | float) -> datetime:
        epoch_value = float(value)
        if epoch_value > 1_000_000_000_000:
            epoch_value /= 1000.0
        return datetime.fromtimestamp(epoch_value)

    def _parse_text_timestamp(self, text: str, *, is_end: bool) -> datetime:
        normalized = text.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None and len(text) <= 10 and is_end:
                parsed += timedelta(days=1) - timedelta(seconds=1)
            return parsed
        except ValueError:
            pass
        patterns = [
            ("%Y-%m-%d %H:%M:%S", False),
            ("%Y_%m_%d %H:%M:%S", False),
            ("%Y/%m/%d %H:%M:%S", False),
            ("%Y-%m-%d %H:%M", False),
            ("%Y_%m_%d %H:%M", False),
            ("%Y/%m/%d %H:%M", False),
            ("%Y-%m-%d", True),
            ("%Y_%m_%d", True),
            ("%Y/%m/%d", True),
        ]
        for pattern, date_only in patterns:
            try:
                parsed = datetime.strptime(text, pattern)
                if date_only and is_end:
                    parsed += timedelta(days=1) - timedelta(seconds=1)
                return parsed
            except ValueError:
                continue
        raise ValueError(f"Unsupported timestamp '{text}'.")

    def _select_candidate_files(
        self,
        *,
        log_dir: Path,
        log_scope: str,
        start_dt: datetime | None,
        end_dt: datetime | None,
        datasource_filter: str,
        connection_filter: str,
        process_filter: str,
    ) -> list[tuple[Path, dict[str, Any]]]:
        candidates: list[tuple[Path, dict[str, Any]]] = []
        for file_path in sorted(log_dir.iterdir()):
            if not file_path.is_file() or file_path.suffix.lower() != ".log":
                continue

            file_meta = self._inspect_log_file(file_path)
            if log_scope == "daily" and file_meta["source_kind"] != "daily":
                continue
            if log_scope == "per_run" and file_meta["source_kind"] != "per_run":
                continue

            modified_dt = datetime.fromtimestamp(file_path.stat().st_mtime)
            if start_dt and modified_dt < start_dt:
                continue
            if end_dt and file_meta["source_kind"] == "daily":
                file_day = file_meta.get("file_day")
                if file_day and file_day > end_dt.date():
                    continue
            if end_dt:
                file_start = file_meta.get("file_start")
                if file_start and file_start > end_dt:
                    continue

            if file_meta["source_kind"] == "per_run":
                if process_filter and not self._contains_value(
                    file_meta["process"], process_filter
                ):
                    continue
                if datasource_filter and not self._datasource_matches(
                    file_meta["datasource_name"], datasource_filter
                ):
                    continue
                if connection_filter and not self._contains_value(
                    file_meta["connection_name"], connection_filter
                ):
                    continue

            candidates.append((file_path, file_meta))
        return candidates

    def _inspect_log_file(self, file_path: Path) -> dict[str, Any]:
        name = file_path.name
        if "_log_" in name:
            prefix, _, remainder = name.partition("_log_")
            if remainder.endswith(".log"):
                try:
                    file_day = datetime.strptime(
                        remainder[:-4], "%Y_%m_%d"
                    ).date()
                    return {
                        "source_kind": "daily",
                        "process": prefix,
                        "datasource_name": "",
                        "connection_name": "",
                        "file_day": file_day,
                    }
                except ValueError:
                    pass

        process = ""
        file_start = None
        if len(name) > 24 and name[:19].count("_") == 5:
            try:
                file_start = datetime.strptime(
                    name[:19], "%Y_%m_%d_%H_%M_%S"
                )
                if name[19] in {"-", "_"}:
                    process = name[20:-4]
            except ValueError:
                file_start = None

        datasource_name, connection_name = self._split_process_name(process)
        if process:
            return {
                "source_kind": "per_run",
                "process": process,
                "datasource_name": datasource_name,
                "connection_name": connection_name,
                "file_start": file_start,
            }

        fallback_process = file_path.stem
        datasource_name, connection_name = self._split_process_name(
            fallback_process
        )
        return {
            "source_kind": "misc",
            "process": fallback_process,
            "datasource_name": datasource_name,
            "connection_name": connection_name,
            "file_start": None,
        }

    def _collect_entries(
        self,
        *,
        files: list[tuple[Path, dict[str, Any]]],
        start_dt: datetime | None,
        end_dt: datetime | None,
        datasource_filter: str,
        connection_filter: str,
        process_filter: str,
        log_type_filter: str,
        message_filter: str,
        sort_order: str,
    ) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        seen: dict[tuple[str, str, str, str, str, str], int] = {}

        for file_path, file_meta in files:
            file_entries = self._read_log_file(file_path, file_meta)
            for entry in file_entries:
                if not self._entry_matches_filters(
                    entry=entry,
                    start_dt=start_dt,
                    end_dt=end_dt,
                    datasource_filter=datasource_filter,
                    connection_filter=connection_filter,
                    process_filter=process_filter,
                    log_type_filter=log_type_filter,
                    message_filter=message_filter,
                ):
                    continue

                key = (
                    entry["timestamp"],
                    entry["log_type"],
                    entry["process"],
                    entry["code_location"],
                    entry["message"],
                    entry["processing_time"],
                )
                current = seen.get(key)
                if current is None:
                    seen[key] = len(entries)
                    entries.append(entry)
                    continue

                if (
                    entries[current]["source_kind"] == "daily"
                    and entry["source_kind"] == "per_run"
                ):
                    entries[current] = entry

        entries.sort(
            key=lambda item: (
                item["_timestamp_dt"],
                item["process"].lower(),
                item["code_location"].lower(),
                item["message"].lower(),
            ),
            reverse=sort_order == "desc",
        )
        return entries

    def _read_log_file(
        self,
        file_path: Path,
        file_meta: dict[str, Any],
    ) -> list[dict[str, Any]]:
        try:
            with open(
                file_path,
                "r",
                encoding="utf-8",
                errors="replace",
                newline="",
            ) as handle:
                first_line = ""
                while True:
                    first_line = handle.readline()
                    if not first_line or first_line.strip():
                        break
                if not first_line:
                    return []
                handle.seek(0)

                delimiter = self._detect_delimiter(first_line)
                reader = csv.reader(handle, delimiter=delimiter, quotechar="'")
                entries: list[dict[str, Any]] = []
                header_checked = False

                for row in reader:
                    if not row or not any(str(cell).strip() for cell in row):
                        continue

                    if not header_checked:
                        header_checked = True
                        normalized = [
                            str(cell).strip().lower() for cell in row
                        ]
                        if normalized[: len(EXPECTED_LOG_COLUMNS)] == (
                            EXPECTED_LOG_COLUMNS
                        ):
                            continue

                    if len(row) < 6:
                        continue
                    if len(row) > 6:
                        row = row[:4] + [delimiter.join(row[4:-1]), row[-1]]

                    values = [str(value).strip() for value in row[:6]]
                    (
                        timestamp_text,
                        log_type,
                        process,
                        code_location,
                        message,
                        processing_time,
                    ) = values

                    try:
                        timestamp_dt = self._parse_timestamp(
                            timestamp_text, is_end=False
                        )
                    except Exception:
                        continue

                    datasource_name, connection_name = (
                        self._split_process_name(process)
                    )
                    if not datasource_name and file_meta.get("datasource_name"):
                        datasource_name = str(
                            file_meta.get("datasource_name") or ""
                        )
                    if not connection_name and file_meta.get("connection_name"):
                        connection_name = str(
                            file_meta.get("connection_name") or ""
                        )

                    entries.append(
                        {
                            "timestamp": timestamp_dt.strftime("%Y%m%d%H%M%S"),
                            "timestamp_iso": timestamp_dt.isoformat(
                                timespec="seconds"
                            ),
                            "log_type": (log_type or "message").lower(),
                            "process": process,
                            "datasource_name": datasource_name,
                            "connection_name": connection_name,
                            "code_location": code_location,
                            "message": message,
                            "processing_time": processing_time,
                            "source_file": file_path.name,
                            "source_path": str(file_path.resolve()),
                            "source_kind": str(
                                file_meta.get("source_kind") or ""
                            ),
                            "_timestamp_dt": timestamp_dt,
                        }
                    )
                return entries
        except Exception as exc:
            BBLogger.log(f"Failed reading log file {file_path}: {exc}")
            return []

    def _entry_matches_filters(
        self,
        *,
        entry: dict[str, Any],
        start_dt: datetime | None,
        end_dt: datetime | None,
        datasource_filter: str,
        connection_filter: str,
        process_filter: str,
        log_type_filter: str,
        message_filter: str,
    ) -> bool:
        timestamp_dt = entry["_timestamp_dt"]
        if start_dt and timestamp_dt < start_dt:
            return False
        if end_dt and timestamp_dt > end_dt:
            return False
        if datasource_filter and not self._datasource_matches(
            entry["datasource_name"], datasource_filter
        ):
            return False
        if connection_filter and not self._contains_value(
            entry["connection_name"], connection_filter
        ):
            return False
        if process_filter and not self._contains_value(
            entry["process"], process_filter
        ):
            return False
        if log_type_filter and entry["log_type"].lower() != log_type_filter:
            return False
        if message_filter and not self._contains_value(
            entry["message"], message_filter
        ):
            return False
        return True

    def _render_text_output(
        self,
        *,
        entries: list[dict[str, Any]],
        total_count: int,
        start_dt: datetime | None,
        end_dt: datetime | None,
        resolved_preset: str,
        filters: dict[str, Any],
        files_scanned: int,
    ) -> str:
        lines = [
            "Subjective Logs Query",
            f"preset: {resolved_preset}",
            (
                f"range: {self._format_output_timestamp(start_dt) or 'unbounded'}"
                f" -> {self._format_output_timestamp(end_dt) or 'unbounded'}"
            ),
            f"log_scope: {filters['log_scope']}",
            f"datasource_name: {filters['datasource_name'] or '*'}",
            f"connection_name: {filters['connection_name'] or '*'}",
            f"process_name: {filters['process_name'] or '*'}",
            f"log_type: {filters['log_type'] or '*'}",
            f"message_contains: {filters['message_contains'] or '*'}",
            f"files_scanned: {files_scanned}",
            f"matched_entries: {total_count}",
            "",
        ]
        if not entries:
            lines.append("No log entries matched the request.")
            return "\n".join(lines)

        for entry in entries:
            lines.append(
                f"{entry['timestamp_iso']} | {entry['log_type']} | "
                f"{entry['process']} | {entry['code_location']} | "
                f"{entry['message']}"
            )
        return "\n".join(lines)

    def _write_context_file(
        self,
        *,
        entries: list[dict[str, Any]],
        total_count: int,
        start_dt: datetime | None,
        end_dt: datetime | None,
        resolved_preset: str,
        filters: dict[str, Any],
        files_scanned: int,
        text_output: str,
    ) -> str:
        output_dir = str(getattr(self, "_config", {}).get("output_dir") or "").strip()
        if not output_dir:
            return ""

        target_dir = Path(output_dir).expanduser().resolve()
        target_dir.mkdir(parents=True, exist_ok=True)

        label_parts = ["logs"]
        if filters["datasource_name"]:
            label_parts.append(
                self._sanitize_filename_component(filters["datasource_name"])
            )
        if filters["connection_name"]:
            label_parts.append(
                self._sanitize_filename_component(filters["connection_name"])
            )
        file_label = "-".join(part for part in label_parts if part) or "logs"
        context_path = target_dir / (
            f"{datetime.now().strftime('%Y_%m_%d_%H_%M_%S')}-"
            f"{file_label}-context.json"
        )

        payload = {
            "type": "logs",
            "created_at": datetime.now().isoformat(timespec="seconds"),
            "query": {
                "preset": resolved_preset,
                "start_timestamp": self._format_output_timestamp(start_dt),
                "end_timestamp": self._format_output_timestamp(end_dt),
                "datasource_name": filters["datasource_name"],
                "connection_name": filters["connection_name"],
                "process_name": filters["process_name"],
                "log_type": filters["log_type"],
                "message_contains": filters["message_contains"],
                "log_scope": filters["log_scope"],
            },
            "summary": {
                "count": len(entries),
                "total_count": total_count,
                "files_scanned": files_scanned,
            },
            "text": text_output,
            "logs": entries,
        }

        with open(context_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
        return str(context_path)

    def _split_process_name(self, process: Any) -> tuple[str, str]:
        raw_process = self._string_or_empty(process)
        if not raw_process:
            return "", ""
        if "-" not in raw_process:
            return raw_process, ""
        datasource_name, connection_name = raw_process.split("-", 1)
        return datasource_name.strip(), connection_name.strip()

    def _datasource_matches(self, current_value: Any, filter_value: str) -> bool:
        normalized_current = self._normalize_datasource_token(current_value)
        normalized_filter = self._normalize_datasource_token(filter_value)
        if not normalized_filter:
            return True
        return normalized_filter in normalized_current

    def _normalize_datasource_token(self, value: Any) -> str:
        text = self._string_or_empty(value)
        if text.startswith("Subjective"):
            text = text[len("Subjective") :]
        for suffix in (
            "RealTimeDataSource",
            "OnDemandDataSource",
            "PipelineDataSource",
            "DataSource",
        ):
            if text.endswith(suffix):
                text = text[: -len(suffix)]
        return "".join(ch.lower() for ch in text if ch.isalnum())

    def _contains_value(self, current_value: Any, filter_value: str) -> bool:
        current_text = self._string_or_empty(current_value).lower()
        filter_text = self._string_or_empty(filter_value).lower()
        if not filter_text:
            return True
        return filter_text in current_text

    def _detect_delimiter(self, line: str) -> str:
        lower_line = line.strip().lower()
        if lower_line.startswith(
            "timestamp|log_type|process|code_location|message|processing_time"
        ):
            return "|"
        if lower_line.startswith(
            "timestamp,log_type,process,code_location,message,processing_time"
        ):
            return ","
        return "|" if line.count("|") >= line.count(",") else ","

    def _empty_result(self) -> dict[str, Any]:
        return {
            "success": False,
            "status": "error",
            "message": "",
            "error": "",
            "count": 0,
            "total_count": 0,
            "files_scanned": 0,
            "start_timestamp": "",
            "end_timestamp": "",
            "datasource_name": "",
            "connection_name": "",
            "process_name": "",
            "log_scope": "",
            "context_file_path": "",
            "text": "",
            "logs": [],
        }

    @classmethod
    def _default_log_dir(cls) -> str:
        env_value = cls._normalize_path(os.environ.get("LOG_PATH", ""))
        if env_value:
            return env_value

        config_path = cls._normalize_path(cls._safe_get_config_value("LOG_PATH"))
        if config_path:
            return config_path

        userdata_path = (
            cls._safe_get_config_value("USERDATA_PATH")
            or os.environ.get("USERDATA_PATH", "")
        )
        normalized_userdata = cls._normalize_path(userdata_path)
        if normalized_userdata:
            return cls._normalize_path(
                os.path.join(normalized_userdata, "com_subjective_logs")
            )

        return cls._normalize_path(
            os.path.join(
                "~",
                ".Subjective",
                "com_subjective_userdata",
                "com_subjective_logs",
            )
        )

    @staticmethod
    def _safe_get_config_value(key: str) -> Any:
        try:
            return BBConfig.get(key)
        except Exception:
            return None

    @staticmethod
    def _normalize_path(path_value: Any) -> str:
        text = str(path_value or "").strip()
        if not text:
            return ""
        text = os.path.expandvars(os.path.expanduser(text))
        if not os.path.isabs(text):
            text = os.path.abspath(text)
        return os.path.normpath(text)

    @staticmethod
    def _string_or_empty(value: Any) -> str:
        return str(value or "").strip()

    @staticmethod
    def _coerce_bool(value: Any, *, default: bool) -> bool:
        if value in (None, ""):
            return default
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in BOOLEAN_TRUE:
            return True
        if normalized in BOOLEAN_FALSE:
            return False
        return bool(value)

    @staticmethod
    def _coerce_int(value: Any, *, default: int, minimum: int = 0) -> int:
        if value in (None, ""):
            return default
        coerced = int(value)
        if coerced < minimum:
            raise ValueError(
                f"Expected an integer greater than or equal to {minimum}."
            )
        return coerced

    @staticmethod
    def _normalize_date_preset(value: Any) -> str:
        preset = str(value or "today").strip().lower()
        return preset if preset in DATE_PRESET_OPTIONS else "today"

    @staticmethod
    def _normalize_log_scope(value: Any) -> str:
        scope = str(value or "all").strip().lower()
        return scope if scope in LOG_SCOPE_OPTIONS else "all"

    @staticmethod
    def _normalize_sort_order(value: Any) -> str:
        order = str(value or "desc").strip().lower()
        return order if order in SORT_ORDER_OPTIONS else "desc"

    @staticmethod
    def _normalize_log_type(value: Any) -> str:
        log_type = str(value or "").strip().lower()
        return log_type if log_type in LOG_TYPE_OPTIONS else ""

    @staticmethod
    def _format_output_timestamp(value: datetime | None) -> str:
        return value.isoformat(timespec="seconds") if value else ""

    @staticmethod
    def _sanitize_filename_component(value: str) -> str:
        cleaned = "".join(
            ch if ch.isalnum() or ch in ("-", "_") else "_"
            for ch in str(value or "")
        )
        return cleaned.strip("._-") or "logs"
