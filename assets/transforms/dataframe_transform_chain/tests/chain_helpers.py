"""Callables referenced by tests as 'chain_helpers:<function>' (the tests dir is put on sys.path)."""
import pandas as pd


def ssis_trim_upper(df, column="name"):
    """SSIS: ISNULL(name) ? "N/A" : UPPER(TRIM(name))"""
    return df[column].map(lambda v: "N/A" if pd.isna(v) else str(v).strip().upper())


def is_big(df, threshold=100):
    return df["price"] >= threshold


def add_two_columns(df):
    return df.assign(price_x2=df["price"] * 2, price_x3=df["price"] * 3)
