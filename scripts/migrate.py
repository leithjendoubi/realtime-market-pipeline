"""Apply the idempotent schema files to a running database (make migrate).

    uv run python -m scripts.migrate

Files in sql/init/ run only on an empty volume. A volume that already holds recorded data gets
version 2 from here instead; nothing is dropped or rewritten. The script compares the catalog
before and after, so it says whether anything changed.
"""

from __future__ import annotations

from pathlib import Path

import psycopg

from common.settings import load_settings

SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "init"
# Only files that are safe to run again. 001 and 002 are not, and never change.
MIGRATIONS = ("003_treasury.sql",)

CATALOG_SQL = """
select 'column', table_schema, table_name, column_name || ' ' || data_type || ' ' || is_nullable
from information_schema.columns where table_schema in ('public', 'ops', 'treasury')
union all
select 'constraint', n.nspname, coalesce(t.relname, ''),
       c.conname || ' ' || pg_get_constraintdef(c.oid)
from pg_constraint c join pg_namespace n on n.oid = c.connamespace
left join pg_class t on t.oid = c.conrelid where n.nspname in ('public', 'ops', 'treasury')
union all
select 'index', schemaname, tablename, indexdef
from pg_indexes where schemaname in ('public', 'ops', 'treasury')
union all
select 'grant', n.nspname, c.relname, coalesce(c.relacl::text, '')
from pg_class c join pg_namespace n on n.oid = c.relnamespace
where n.nspname in ('public', 'ops', 'treasury') and c.relkind in ('r', 'p')
union all
select 'schema', nspname, '', coalesce(nspacl::text, '')
from pg_namespace where nspname in ('public', 'ops', 'treasury')
union all
select 'default_grant', n.nspname, d.defaclobjtype::text, d.defaclacl::text
from pg_default_acl d join pg_namespace n on n.oid = d.defaclnamespace
"""

CatalogEntry = tuple[str, str, str, str]


def catalog(conn: psycopg.Connection) -> set[CatalogEntry]:
    return set(conn.execute(CATALOG_SQL).fetchall())


def main() -> None:
    s = load_settings()
    with psycopg.connect(s.postgres_dsn, connect_timeout=10) as conn:
        before = catalog(conn)
        for name in MIGRATIONS:
            conn.execute((SQL_DIR / name).read_text(encoding="utf-8"))
            print(f"applied {name}")
        after = catalog(conn)
    added, removed = after - before, before - after
    for kind, schema, table, detail in sorted(added):
        print(f"  + {kind} {schema}.{table} {detail}")
    for kind, schema, table, detail in sorted(removed):
        print(f"  - {kind} {schema}.{table} {detail}")
    print(f"MIGRATE added={len(added)} removed={len(removed)} changed={bool(added or removed)}")


if __name__ == "__main__":
    main()
