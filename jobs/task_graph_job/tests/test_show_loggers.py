"""task_graph_job: records of the `show_loggers` Python loggers (default `airflow.task`) reach a python step's stdout."""
import logging
import pathlib
import sys

TESTS_DIR = pathlib.Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import test_task_graph_job as base  # noqa: E402

mod = base.mod
HERE = "test_show_loggers"


def log_table():
    logging.getLogger("airflow.task").info("| planet | temp |\n| mars | -60 |")
    logging.getLogger("other.logger").info("not shown by default")
    return "ok"


def _step():
    return {"id": "report", "type": "python", "callable_path": f"{HERE}:log_table"}


def test_default_shows_airflow_task_records_in_stdout(capfd):
    job = base.component([_step()]).build_job(str(TESTS_DIR))
    assert job.execute_in_process().success
    out = capfd.readouterr().out
    assert "INFO - | planet | temp |\n| mars | -60 |" in out
    assert "not shown by default" not in out


def test_logger_state_is_put_back_after_the_step():
    logger = logging.getLogger("airflow.task")
    before = (logger.level, list(logger.handlers))
    job = base.component([_step()]).build_job(str(TESTS_DIR))
    assert job.execute_in_process().success
    assert (logger.level, list(logger.handlers)) == before


def test_other_loggers_and_none(capfd):
    job = base.component([_step()], show_loggers=["other.logger"]).build_job(str(TESTS_DIR))
    assert job.execute_in_process().success
    out = capfd.readouterr().out
    assert "INFO - not shown by default" in out and "| planet |" not in out

    job = base.component([_step()], show_loggers=[]).build_job(str(TESTS_DIR))
    assert job.execute_in_process().success
    out = capfd.readouterr().out
    assert "| planet |" not in out and "not shown by default" not in out


def test_default_is_airflow_task():
    assert base.component([_step()]).show_loggers == ["airflow.task"]
