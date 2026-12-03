"""
Starts a throwaway Postgres container for the SQL tests.

The database is only started if a collected test refers to CONNECTION_STRING, and
only if CONNECTION_STRING is not already set (in which case that database is used
as-is). If Docker isn't available the SQL tests skip as before.
"""
import inspect
import os
import shutil
import subprocess
import time

import pandas as pd
import pytest

POSTGRES_IMAGE = os.environ.get("MARIO_TEST_POSTGRES_IMAGE", "postgres:14")
ORDERS_PATH = os.path.join(os.path.dirname(__file__), "fixtures", "orders.csv")

_container_id = None
_started = False


def _docker(*args):
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _wait_for_database(engine, timeout=60):
    from sqlalchemy import text

    deadline = time.time() + timeout
    while True:
        try:
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
            return
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(1)


def _start_database():
    global _container_id
    from sqlalchemy import create_engine, text

    _container_id = _docker(
        "run", "-d", "--rm",
        "-e", "POSTGRES_PASSWORD=mario",
        "-e", "POSTGRES_DB=mario",
        "-p", "127.0.0.1::5432",
        POSTGRES_IMAGE,
    )
    port = _docker("port", _container_id, "5432/tcp").splitlines()[0].rsplit(":", 1)[1]
    connection_string = f"postgresql+psycopg2://postgres:mario@127.0.0.1:{port}/mario"

    engine = create_engine(connection_string)
    _wait_for_database(engine)

    # The container restarts once during initialisation, so wait until it's stable
    time.sleep(2)
    _wait_for_database(engine)

    with engine.begin() as connection:
        connection.execute(text("CREATE SCHEMA dev"))
    orders = pd.read_csv(ORDERS_PATH, encoding="utf-8-sig")
    for column in ("Order Date", "Ship Date"):
        orders[column] = pd.to_datetime(orders[column], format="%d/%m/%Y")
    orders.to_sql("superstore", engine, schema="dev", index=False)
    engine.dispose()
    return connection_string


def _stop_database():
    global _container_id
    if _container_id:
        subprocess.run(["docker", "rm", "-f", _container_id], capture_output=True, check=False)
        _container_id = None


def pytest_configure(config):
    # Mario's own tests must never rely on the legacy specification shapes (ADR 0005)
    config.addinivalue_line("filterwarnings", "error::FutureWarning")


def pytest_runtest_setup(item):
    global _started
    if _started or os.environ.get("CONNECTION_STRING"):
        return
    function = getattr(item, "function", None)
    if function is None or "CONNECTION_STRING" not in inspect.getsource(function):
        return
    if not shutil.which("docker"):
        return
    _started = True
    try:
        os.environ["CONNECTION_STRING"] = _start_database()
    except Exception as e:  # noqa: BLE001 - always clean up the container, then report
        _stop_database()
        os.environ.pop("CONNECTION_STRING", None)
        pytest.fail(f"Could not start test database: {e}", pytrace=False)


def pytest_sessionfinish(session, exitstatus):
    if _container_id:
        _stop_database()
        os.environ.pop("CONNECTION_STRING", None)
