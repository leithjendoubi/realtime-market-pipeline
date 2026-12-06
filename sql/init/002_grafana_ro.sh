#!/bin/sh
# Read-only role for Grafana. A .sh (not .sql) because the password comes from the environment
# (GRAFANA_DB_PASSWORD) and must not be committed.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v ro_password="$GRAFANA_DB_PASSWORD" -v db="$POSTGRES_DB" <<'SQL'
create role grafana_ro login password :'ro_password';
grant connect on database :"db" to grafana_ro;
grant usage on schema public, ops to grafana_ro;
grant select on all tables in schema public, ops to grafana_ro;
alter default privileges in schema public grant select on tables to grafana_ro;
alter default privileges in schema ops grant select on tables to grafana_ro;
SQL
echo "grafana_ro: created"
