# SubjectiveContextDataSource

Datasource for reading local Subjective context JSON files.

It supports:

- Date presets such as `today`, `yesterday`, `week_ago`, `this_week`, `last_week`, `last_7_days`, and `last_24_hours`
- Explicit `start_timestamp` and `end_timestamp` values
- Filtering by datasource name, connection name, filename content, and JSON payload content
- Reading standard `-context.json` files, `-output.json` files, and other JSON artifacts
- Writing a dedicated context-query artifact to `output_dir` for workflow/end-node usage

## Connection Fields

- `context_dir`

## Request Fields

- `date_preset`
- `start_timestamp`
- `end_timestamp`
- `datasource_name`
- `connection_name`
- `file_name_contains`
- `content_contains`
- `context_scope`
- `sort_order`
- `max_entries`
- `write_context_file`

## Outputs

- `contexts`
- `text`
- `context_file_path`
- `count`
- `total_count`
- `files_scanned`
