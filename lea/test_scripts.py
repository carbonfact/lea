from __future__ import annotations

import pytest

from .dialects import BigQueryDialect, DuckDBDialect
from .scripts import SQLScript
from .table_ref import TableRef


@pytest.mark.parametrize("sql_dialect", [DuckDBDialect(), BigQueryDialect()])
@pytest.mark.parametrize(
    "code, header_statements",
    [
        ("SELECT 1 AS x;  -- note", []),
        ("SELECT 1 AS x;\n-- note", []),
        ("SET x = 1;  -- note\nSELECT 1 AS x", ["SET x = 1"]),
    ],
)
def test_comment_after_semicolon(sql_dialect, code, header_statements):
    script = SQLScript(
        table_ref=TableRef("read", ("core",), "users", None),
        code=code,
        sql_dialect=sql_dialect,
    )
    assert [field.name for field in script.fields] == ["x"]  # ty: ignore[not-iterable]
    assert script.header_statements == header_statements
    assert script.query.startswith("SELECT")
