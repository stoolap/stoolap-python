# Changelog

Earlier releases are described on the [GitHub releases page](https://github.com/stoolap/stoolap-python/releases).

## 0.5.2

Runs on [Stoolap 0.5.2](https://github.com/stoolap/stoolap/releases/tag/v0.5.2). Read that page's "Changes to check before upgrading" before you upgrade; the points that reach a Python program are below.

### Changes to check before upgrading

- A database directory opened by 0.5.2 does not open in 0.5.1 or earlier. Copy it first if you may need to go back.
- A statement takes exactly as many positional parameters as it has `$n` slots. Extra values were dropped; they are now a `StoolapError` with kind `invalid_argument`, and `execute_batch` fails on the first row with a wrong count.
- A double-quoted word in SQL is always a name, never text. Write text in single quotes.
- Arithmetic on a non-number, SUM/AVG over a non-number column, a CAST the target type cannot read, an unknown PRAGMA or SET name, a FROM that names one table twice, and AUTO_INCREMENT on a column other than the INTEGER PRIMARY KEY are errors where they used to answer NULL or do nothing.
- `KEY` is a reserved word: write a column of that name as `"key"`.
- A TIMESTAMP stores years 0000 to 9999. The driver returns years 1 to 9999 as `datetime` and a year 0000 value as an ISO 8601 string; digits below a microsecond are truncated.

### Added

- `StoolapError.kind`: the engine's stable name for the error (`not_null_constraint`, `primary_key_constraint`, `unique_constraint`, `check_constraint_violation`, `write_conflict`, `parse`, `table_or_view_not_found`, ...), or `driver` for an error this binding raised. `StoolapError.retryable` is `True` when the statement may succeed if run again, as after a write conflict. `str(e)` is still the engine's message and `StoolapError` is still a `RuntimeError`.
- A write that another transaction's write is in the way of fails at once with kind `write_conflict` instead of an internal error; a NULL in a NOT NULL column is `not_null_constraint` on every path.
- The engine's new functions are available through SQL: `REGEXP_REPLACE`, `JSON_SET`, `JSON_INSERT`, `JSON_REPLACE`, `JSON_REMOVE` and the table function `JSON_EACH`.

### Build

- Depends on the `stoolap` crate 0.5.2 with the `parallel` and `jemalloc` features. Building from source needs Rust 1.89 or newer.
