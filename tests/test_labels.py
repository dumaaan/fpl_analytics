import numpy as np
import pandas as pd

from dashboard.labels import add_display_columns, set_pieces, status_label


def _players() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 3, 4],
        "team": [1, 1, 2, 3],
        "status": ["a", "d", "i", "x"],
        "chance_of_playing_next_round": [np.nan, 75.0, 0.0, np.nan],
        "penalties_order": [1.0, np.nan, np.nan, 2.0],
        "corners_and_indirect_freekicks_order": [2.0, np.nan, np.nan, np.nan],
        "direct_freekicks_order": [np.nan, np.nan, np.nan, 1.0],
    })


def test_status_label():
    assert status_label(_players()).tolist() == ["Available", "Doubtful 75%", "Injured", "Unknown"]


def test_set_pieces():
    assert set_pieces(_players()).tolist() == ["Pens 1 · Corners 2", "", "", "Pens 2 · FKs 1"]


def test_next_fixtures_is_empty_without_upcoming_fixtures():
    out = add_display_columns(_players(), pd.DataFrame())
    assert out["next_fixtures"].tolist() == ["", "", "", ""]
    assert list(out.columns[-3:]) == ["status_label", "set_pieces", "next_fixtures"]
