#!/usr/bin/env python3
"""Apply the demo's SQL DDL files to a target workspace, catalog-parametrized.

The .sql files in this repo use a ``${catalog}`` placeholder instead of a
hardcoded catalog, so the same DDL deploys to any workspace. This runner
substitutes the placeholder and executes each statement on a SQL warehouse via
the Databricks SDK (Statement Execution API) — covered by the standard auth env
(DATABRICKS_HOST / DATABRICKS_TOKEN / DATABRICKS_CONFIG_PROFILE).

Usage:
    DEMO_CATALOG=my_catalog DEMO_WAREHOUSE_ID=abc123 \\
        python apply_sql.py ops_functions.sql ops_functions_drift.sql
    # preview the exact statements without executing:
    python apply_sql.py --dry-run ops_functions.sql

Config (env):
    DEMO_CATALOG        target catalog substituted for ${catalog} (default dataops_catalog)
    DEMO_WAREHOUSE_ID   SQL warehouse id to run the DDL on (required unless --dry-run)
    DATABRICKS_CONFIG_PROFILE / DATABRICKS_HOST+TOKEN   standard SDK auth
"""
import argparse
import os
import sys

CATALOG = os.environ.get("DEMO_CATALOG", "dataops_catalog")


def split_statements(sql: str) -> list[str]:
    """Split a SQL script into statements on top-level ``;``.

    A character scanner that ignores ``;`` inside single-quoted string literals
    (``''`` escapes), inside ``$$``-quoted bodies (e.g. a metric view's YAML), and
    inside ``--`` line comments — so a semicolon in a COMMENT string or a YAML body
    does NOT split a statement. Multi-statement files then execute one statement
    per call as the Statement Execution API requires.
    """
    out, buf = [], []
    in_str = False      # inside a '...' string literal
    in_comment = False  # inside a -- line comment (until newline)
    in_dollar = False   # inside a $$...$$ body
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        two = sql[i:i + 2]
        if in_comment:
            buf.append(ch)
            if ch == "\n":
                in_comment = False
            i += 1
            continue
        if in_str:
            buf.append(ch)
            if ch == "'":
                if two == "''":   # escaped quote
                    buf.append(sql[i + 1])
                    i += 2
                    continue
                in_str = False
            i += 1
            continue
        if not in_dollar and two == "--":
            in_comment = True
            buf.append(two)
            i += 2
            continue
        if two == "$$":
            in_dollar = not in_dollar
            buf.append(two)
            i += 2
            continue
        if ch == "'" and not in_dollar:
            in_str = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";" and not in_dollar:
            stmt = _clean("".join(buf))
            if stmt:
                out.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    stmt = _clean("".join(buf))
    if stmt:
        out.append(stmt)
    return out


def _clean(stmt: str) -> str:
    """Drop pure -- comment lines and blank lines; return '' if nothing remains."""
    lines = [ln for ln in stmt.splitlines() if not ln.lstrip().startswith("--")]
    return "\n".join(lines).strip()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("files", nargs="+", help=".sql files to apply (relative or absolute)")
    ap.add_argument("--dry-run", action="store_true", help="print substituted statements, do not execute")
    args = ap.parse_args()

    statements = []
    for path in args.files:
        with open(path) as fh:
            sql = fh.read().replace("${catalog}", CATALOG)
        for stmt in split_statements(sql):
            statements.append((path, stmt))

    print(f"[apply_sql] catalog={CATALOG} files={len(args.files)} statements={len(statements)}")

    if args.dry_run:
        for path, stmt in statements:
            print(f"\n-- ===== {path} =====\n{stmt};")
        return 0

    warehouse_id = os.environ.get("DEMO_WAREHOUSE_ID")
    if not warehouse_id:
        print("[apply_sql] DEMO_WAREHOUSE_ID is required (or pass --dry-run).", file=sys.stderr)
        return 2

    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    for path, stmt in statements:
        label = stmt.splitlines()[0][:80]
        print(f"[apply_sql] {path}: {label} ...")
        resp = w.statement_execution.execute_statement(
            warehouse_id=warehouse_id, statement=stmt, wait_timeout="50s"
        )
        state = resp.status.state.value if resp.status and resp.status.state else "UNKNOWN"
        if state != "SUCCEEDED":
            err = getattr(resp.status, "error", None)
            print(f"[apply_sql] FAILED ({state}): {err}", file=sys.stderr)
            return 1
    print("[apply_sql] all statements SUCCEEDED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
