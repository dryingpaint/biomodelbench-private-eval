"""Constant wiring control for the 59-channel synthetic fixture, not a baseline."""
import pandas as pd


def predict(df):
    return pd.DataFrame({"cell_key": df.cell_key.tolist(), "expression": [[0.0] * 59 for _ in df.index]})
