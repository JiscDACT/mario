# Running SQL-based tests

The SQL tests run against a Postgres database containing the `orders.csv` dataset
as `dev.superstore`.

By default, if Docker is available, `test/conftest.py` starts a throwaway
`postgres:14` container the first time a SQL test needs it, loads `orders.csv`, sets
`CONNECTION_STRING`, and removes the container when the pytest session ends. The
database is never started for runs that don't include SQL tests. Set
`MARIO_TEST_POSTGRES_IMAGE` to use a different image.

To use your own database instead, load `orders.csv` into it as `dev.superstore` and set
`CONNECTION_STRING` in your pytest environment variables. If `CONNECTION_STRING` is
set, no container is started. If neither is available the SQL tests are skipped.