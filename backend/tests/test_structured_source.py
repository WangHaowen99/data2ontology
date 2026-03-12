from __future__ import annotations

import unittest
from unittest.mock import Mock, patch

from _test_utils import ensure_backend_on_path

ensure_backend_on_path()

from fastapi import HTTPException
from sqlalchemy.exc import SQLAlchemyError

from app import structured_source


class StructuredSourceTests(unittest.TestCase):
    def test_normalize_db_type(self) -> None:
        self.assertEqual(structured_source._normalize_db_type("postgres"), "postgresql")
        self.assertEqual(structured_source._normalize_db_type("MySQL"), "mysql")

    def test_build_url_mysql_encodes_credentials(self) -> None:
        url = structured_source._build_url(
            {
                "db_type": "mysql",
                "host": "localhost",
                "port": 3306,
                "username": "user name",
                "password": "p@ss",
                "database_name": "db name",
            }
        )
        self.assertIn("user+name", url)
        self.assertIn("p%40ss", url)
        self.assertIn("db name", url)

    def test_preview_table_from_connection_quotes_mysql_table_name(self) -> None:
        row = {
            "db_type": "mysql",
            "host": "localhost",
            "port": 3306,
            "username": "u",
            "password": "p",
            "database_name": "d",
        }
        with patch("app.structured_source.create_engine") as create_engine:
            conn = create_engine.return_value.connect.return_value.__enter__.return_value
            table_rows = Mock()
            table_rows.fetchall.return_value = [("order",)]
            preview_rows = Mock()
            preview_rows.keys.return_value = ["id"]
            preview_rows.fetchall.return_value = [(1,)]
            conn.execute.side_effect = [table_rows, preview_rows]

            preview = structured_source._preview_table_from_connection(row, table_name="ORDER", limit=10)

        self.assertIsNotNone(preview)
        self.assertEqual(preview["name"], "order")
        self.assertEqual(str(conn.execute.call_args_list[1].args[0]), "SELECT * FROM `order` LIMIT 10")

    def test_build_url_postgres_and_sqlite(self) -> None:
        url = structured_source._build_url(
            {
                "db_type": "postgres",
                "host": "localhost",
                "port": 5432,
                "username": "user",
                "password": "secret",
                "database_name": "demo",
            }
        )
        self.assertIn("postgresql+psycopg2://", url)
        self.assertIn("statement_timeout", url)
        sqlite_url = structured_source._build_url(
            {
                "db_type": "sqlite",
                "host": "",
                "port": 0,
                "username": "",
                "password": "",
                "database_name": "data.db",
            }
        )
        self.assertEqual(sqlite_url, "sqlite:///data.db")

    def test_build_url_unsupported_type(self) -> None:
        with self.assertRaises(HTTPException):
            structured_source._build_url({"db_type": "oracle"})

    def test_list_workspace_tables_dedupes_casefold(self) -> None:
        rows = [{"id": 1}, {"id": 2}]
        with patch(
            "app.structured_source.list_workspace_connections",
            return_value=(1, rows),
        ), patch(
            "app.structured_source._list_tables_from_connection",
            side_effect=[["Users", "Orders"], ["orders", "Items"]],
        ):
            tables = structured_source.list_workspace_tables()
            self.assertEqual(tables, ["Users", "Orders", "Items"])

    def test_list_workspace_connections_keeps_all_rows(self) -> None:
        rows = [
            {"id": 3, "db_type": "mysql", "host": "h", "port": 3306, "username": "u", "password": "p", "database_name": "d"},
            {"id": 2, "db_type": "mysql", "host": "h", "port": 3306, "username": "u", "password": "p2", "database_name": "d"},
        ]
        with patch("app.structured_source.resolve_workspace_id", return_value=9), patch(
            "app.structured_source.fetch_all",
            return_value=rows,
        ):
            ws_id, result = structured_source.list_workspace_connections(9)
        self.assertEqual(ws_id, 9)
        self.assertEqual(result, rows)

    def test_list_workspace_connections_filters_by_connection_id(self) -> None:
        with patch("app.structured_source.resolve_workspace_id", return_value=9), patch(
            "app.structured_source.fetch_all",
            return_value=[{"id": 2}],
        ) as fetch_all:
            ws_id, result = structured_source.list_workspace_connections(9, connection_id=2)
        self.assertEqual(ws_id, 9)
        self.assertEqual(result, [{"id": 2}])
        args = fetch_all.call_args.args
        self.assertEqual(args[1], (9, 2))

    def test_list_workspace_tables_raises_when_all_fail(self) -> None:
        rows = [{"id": 1}]
        with patch(
            "app.structured_source.list_workspace_connections",
            return_value=(1, rows),
        ), patch(
            "app.structured_source._list_tables_from_connection",
            side_effect=SQLAlchemyError("boom"),
        ):
            with self.assertRaises(SQLAlchemyError):
                structured_source.list_workspace_tables(raise_on_error=True)

    def test_preview_workspace_table_errors(self) -> None:
        with patch(
            "app.structured_source.list_workspace_connections",
            return_value=(1, []),
        ):
            with self.assertRaises(HTTPException) as ctx:
                structured_source.preview_workspace_table("table")
            self.assertEqual(ctx.exception.status_code, 400)

        with patch(
            "app.structured_source.list_workspace_connections",
            return_value=(1, [{"id": 1}]),
        ):
            with self.assertRaises(HTTPException) as ctx:
                structured_source.preview_workspace_table("bad-name")
            self.assertEqual(ctx.exception.status_code, 400)
