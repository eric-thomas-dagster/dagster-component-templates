"""Callables for test_partitions.py, imported by plain name so the test and the job share SEEN."""
SEEN = {}


def takes_key(partition_key):
    SEEN["key"] = partition_key


def takes_nothing():
    SEEN["called"] = True
