"""Tests for public/common. The tests load the package folder with fused.load, as a user does."""

import os

import fused
import pandas as pd
import pytest

gpd = pytest.importorskip("geopandas")
shapely = pytest.importorskip("shapely")

PACKAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "public", "common")


@pytest.fixture(scope="module")
def common():
    return fused.load(PACKAGE)


def test_add_utm_area_with_duplicate_index(common):
    small = gpd.GeoDataFrame(geometry=[shapely.box(-122.42, 37.77, -122.41, 37.78)], crs="EPSG:4326")
    large = gpd.GeoDataFrame(geometry=[shapely.box(-122.50, 37.70, -122.30, 37.85)], crs="EPSG:4326")
    gdf = pd.concat([small, large])
    assert list(gdf.index) == [0, 0]

    result = common.add_utm_area(gdf.copy())

    expected = gdf.to_crs("EPSG:32610").area.to_list()
    assert result["utm_area_sqm"].to_list() == pytest.approx(expected)


def test_add_utm_area_keeps_row_order_across_zones(common):
    gdf = gpd.GeoDataFrame(
        geometry=[shapely.box(-122.42, 37.77, -122.41, 37.78), shapely.box(-74.01, 40.70, -74.00, 40.71)],
        index=[5, 5],
        crs="EPSG:4326",
    )

    result = common.add_utm_area(gdf.copy())

    assert result["utm_epsg"].to_list() == [32610, 32618]
    expected = [gdf.iloc[[0]].to_crs("EPSG:32610").area.iloc[0], gdf.iloc[[1]].to_crs("EPSG:32618").area.iloc[0]]
    assert result["utm_area_sqm"].to_list() == pytest.approx(expected)
