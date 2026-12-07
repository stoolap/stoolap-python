# Copyright 2025 Stoolap Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Error classification: StoolapError.kind and StoolapError.retryable."""

import pytest
from stoolap import Database, StoolapError


def test_error_is_a_runtime_error_with_the_engine_message():
    db = Database.open(":memory:")
    with pytest.raises(StoolapError) as info:
        db.query("SELECT * FROM no_such_table")
    e = info.value
    assert isinstance(e, RuntimeError)
    assert str(e) == "table or view 'no_such_table' not found"
    assert e.kind == "table_or_view_not_found"
    assert e.retryable is False
    db.close()


def test_parse_error_kind():
    db = Database.open(":memory:")
    with pytest.raises(StoolapError) as info:
        db.execute("SELEC 1")
    assert info.value.kind == "parse"
    db.close()


def test_not_null_constraint_kind():
    db = Database.open(":memory:")
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT NOT NULL)")
    with pytest.raises(StoolapError) as info:
        db.execute("INSERT INTO t VALUES ($1, $2)", [1, None])
    assert info.value.kind == "not_null_constraint"
    assert info.value.retryable is False

    with db.begin() as tx:
        tx.execute("INSERT INTO t VALUES ($1, $2)", [2, "ok"])
        with pytest.raises(StoolapError) as info:
            tx.execute("INSERT INTO t VALUES ($1, $2)", [3, None])
        assert info.value.kind == "not_null_constraint"
    db.close()


def test_constraint_kinds():
    db = Database.open(":memory:")
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE, c INTEGER CHECK (c > 0))")
    db.execute("INSERT INTO t VALUES ($1, $2, $3)", [1, "a", 1])

    with pytest.raises(StoolapError) as info:
        db.execute("INSERT INTO t VALUES ($1, $2, $3)", [1, "b", 1])
    assert info.value.kind == "primary_key_constraint"

    with pytest.raises(StoolapError) as info:
        db.execute("INSERT INTO t VALUES ($1, $2, $3)", [2, "a", 1])
    assert info.value.kind == "unique_constraint"

    with pytest.raises(StoolapError) as info:
        db.execute("INSERT INTO t VALUES ($1, $2, $3)", [3, "c", 0])
    assert info.value.kind == "check_constraint_violation"
    db.close()


def test_write_conflict_is_retryable():
    """A second session writing a row an open transaction changed fails at once."""
    a = Database.open("memory://py-test-write-conflict")
    b = Database.open("memory://py-test-write-conflict")
    a.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
    a.execute("INSERT INTO t VALUES (1, 0)")

    tx = a.begin()
    tx.execute("UPDATE t SET v = 1 WHERE id = 1")
    with pytest.raises(StoolapError) as info:
        b.execute("UPDATE t SET v = 2 WHERE id = 1")
    assert info.value.kind == "write_conflict"
    assert info.value.retryable is True
    tx.commit()

    # Once the holder has committed, the same statement succeeds.
    assert b.execute("UPDATE t SET v = 2 WHERE id = 1") == 1
    assert a.query_one("SELECT v FROM t WHERE id = 1")["v"] == 2
    a.close()
    b.close()


def test_commit_refused_on_a_key_another_transaction_committed_first():
    db = Database.open(":memory:")
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")

    first = db.begin()
    second = db.begin()
    first.execute("INSERT INTO t VALUES ($1, $2)", [1, "first"])
    second.execute("INSERT INTO t VALUES ($1, $2)", [1, "second"])
    first.commit()
    with pytest.raises(StoolapError) as info:
        second.commit()
    assert info.value.kind in ("primary_key_constraint", "write_conflict")
    assert db.query_one("SELECT v FROM t WHERE id = 1")["v"] == "first"
    db.close()


def test_too_many_positional_params_is_an_error():
    db = Database.open(":memory:")
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    with pytest.raises(StoolapError) as info:
        db.execute("INSERT INTO t VALUES ($1, $2)", [1, "a", "extra"])
    assert info.value.kind == "invalid_argument"
    assert db.query("SELECT * FROM t") == []

    with pytest.raises(StoolapError):
        db.query("SELECT $1 AS a", [1, 2])
    db.close()


def test_driver_errors_have_kind_driver():
    db = Database.open(":memory:")
    tx = db.begin()
    tx.commit()
    with pytest.raises(StoolapError) as info:
        tx.execute("SELECT 1")
    assert info.value.kind == "driver"
    assert info.value.retryable is False
    assert str(info.value) == "Transaction is no longer active"
    db.close()


def test_error_can_be_raised_from_python():
    e = StoolapError("boom")
    assert str(e) == "boom"
    assert e.kind == "driver"
    assert e.retryable is False
    with pytest.raises(StoolapError, match="boom"):
        raise e
