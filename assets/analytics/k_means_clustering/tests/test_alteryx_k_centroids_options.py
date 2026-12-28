"""algorithm='kmedians', standardize and n_init on KMeansClusteringComponent (Alteryx
K-Centroids: K-Medians, z-score / unit-interval standardization, starting seeds)."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _blobs():
    # three well separated groups of 4 points; one outlier inside group "c" pulls a mean, not a median
    pts = [(0, 0), (0, 1), (1, 0), (1, 1), (10, 10), (10, 11), (11, 10), (11, 11),
           (20, 0), (20, 1), (21, 0), (21, 4)]
    return pd.DataFrame(pts, columns=["x", "y"])


def _run(mod, df, **kwargs):
    comp = mod.KMeansClusteringComponent(asset_name="km", upstream_asset_key="raw",
                                         feature_columns=["x", "y"], **kwargs)
    asset_def = list(comp.build_defs(load_context=None).assets)[0]

    @dg.asset(name="raw")
    def raw():
        return df

    result = dg.materialize([asset_def, raw])
    assert result.success
    return result.output_for_node("km"), result.asset_materializations_for_node("km")[0].metadata


def _partition(labels):
    groups = {}
    for i, lab in enumerate(labels):
        groups.setdefault(lab, set()).add(i)
    return sorted(map(frozenset, groups.values()), key=min)


def test_kmedians_finds_the_groups_and_l1_distance(mod):
    out, md = _run(mod, _blobs(), n_clusters=3, algorithm="kmedians", standardize="none",
                   include_distance=True, n_init=5)
    assert _partition(out["cluster"]) == [frozenset(range(0, 4)), frozenset(range(4, 8)), frozenset(range(8, 12))]
    # median centre of group 3 is (20.5, 0.5): the outlier (21, 4) is 0.5 + 3.5 = 4 away in L1
    assert out["cluster_distance"].iloc[11] == pytest.approx(4.0)
    assert md["inertia"].value == pytest.approx(float(out["cluster_distance"].sum()))


def test_kmedians_seeded(mod):
    a, _ = _run(mod, _blobs(), n_clusters=3, algorithm="kmedians", random_state=3)
    b, _ = _run(mod, _blobs(), n_clusters=3, algorithm="kmedians", random_state=3)
    assert a["cluster"].tolist() == b["cluster"].tolist()


def test_unit_interval_and_kmeans_n_init(mod):
    out, _ = _run(mod, _blobs(), n_clusters=3, standardize="unit_interval", n_init=10)
    assert _partition(out["cluster"]) == [frozenset(range(0, 4)), frozenset(range(4, 8)), frozenset(range(8, 12))]


def test_bad_algorithm(mod):
    comp = mod.KMeansClusteringComponent(asset_name="km", upstream_asset_key="raw",
                                         feature_columns=["x", "y"], algorithm="neural_gas")
    asset_def = list(comp.build_defs(load_context=None).assets)[0]

    @dg.asset(name="raw")
    def raw():
        return _blobs()

    with pytest.raises(Exception, match="algorithm"):
        dg.materialize([asset_def, raw])
