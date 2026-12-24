"""Callables for test_partitions.py, imported by plain name so the test and the job share SEEN."""
SEEN = {}


def record(dag_run, ds, logical_date):
    SEEN.update(key=dag_run.partition_key, ds=ds, start=dag_run.data_interval_start, end=dag_run.data_interval_end,
                logical=logical_date)
    return dag_run.partition_key
