import importlib

import pytest


@pytest.fixture
def app_module(lake_env):
    return importlib.import_module("weather_dash.app")


def pages():
    from weather_dash.pages import (
        air_quality,
        extremes,
        overview,
        pipeline,
        seasonality,
        warming,
    )

    return overview, warming, seasonality, extremes, air_quality, pipeline


def test_server_serves_index_and_layout(app_module):
    client = app_module.server.test_client()
    assert client.get("/").status_code == 200
    assert client.get("/_dash-layout").status_code == 200


def test_page_names_its_language_and_labels_the_theme_switch(app_module):
    """Screen readers pick a voice from <html lang>, and announce the Light/Dark radios as a
    named group rather than two bare options."""
    client = app_module.server.test_client()
    assert '<html lang="en">' in client.get("/").get_data(as_text=True)
    assert '"aria-label":"Colour theme"' in client.get("/_dash-layout").get_data(as_text=True)


def test_pages_registered(app_module):
    import dash

    assert [p["path"] for p in sorted(dash.page_registry.values(), key=lambda p: p["order"])] == [
        "/",
        "/warming",
        "/seasonality",
        "/extremes",
        "/air-quality",
        "/pipeline",
    ]


def test_every_page_renders_with_empty_lakehouse(app_module):
    overview, warming, seasonality, extremes, air_quality, pipeline = pages()
    for page in pages():
        page.layout()
    kpis, fig = overview.render("light")
    assert kpis == [] and fig.layout.annotations[0].text.startswith("No data yet")
    assert (
        warming.render("light", ["vienna"], [2000, 2005])
        .layout.annotations[0]
        .text.startswith("No data yet")
    )
    band, heat = seasonality.render("dark", "vienna", 2004)
    assert band.layout.annotations and heat.layout.annotations
    ext, ridge = extremes.render("light", ["vienna"], [2000, 2005], "vienna")
    assert ext.layout.annotations and ridge.layout.annotations
    kpis, aqi, pollutants = air_quality.render("light", ["vienna"], "vienna")
    assert kpis == [] and aqi.layout.annotations[0].text.startswith("No air-quality data yet")
    assert pollutants.layout.annotations
    grid, dq, stats = pipeline.render("light", 0)
    assert dq.layout.annotations


def test_pages_render_data(app_module, gold_lake):
    overview, warming, seasonality, extremes, air_quality, pipeline = pages()
    kpis, fig = overview.render("light")
    assert len(kpis) == 3 and fig.data[0].type == "scattergeo"
    assert warming.render("dark", ["vienna", "london"], [2000, 2005]).data[-1].type == "heatmap"
    band, heat = seasonality.render("light", "vienna", 2004)
    assert band.data[-1].name == "2004" and heat.data[0].type == "heatmap"
    ext, ridge = extremes.render("light", ["vienna"], [2000, 2005], "vienna")
    assert len(ext.data) == 3 and len(ridge.data) == 4
    kpis, aqi, pollutants = air_quality.render("dark", ["vienna", "london"], "london")
    assert len(kpis) == 2 and len(aqi.data) == 2 and len(pollutants.data) == 4
    grid, dq, stats = pipeline.render("light", 1)
    assert grid.data[0].type == "heatmap"
    assert [t.name for t in dq.data] == ["passed", "failed (soft)"]
    assert "weather_hourly" in str(stats)


def test_seasonality_layout_offers_data_years(app_module, gold_lake):
    _, _, seasonality, _, _, _ = pages()
    assert "2004" in str(seasonality.layout())


def test_default_cities_prefer_cities_with_data():
    import pandas as pd
    from weather_dash.layout import default_cities

    cities = pd.DataFrame(
        {
            "id": ["singapore", "cairo", "vienna", "london", "yakutsk"],
            "climate": ["tropical", "arid", "temperate", "temperate", "continental"],
        }
    )
    # demo data: Cairo has none, London (not Vienna) is the temperate city with data
    assert default_cities(cities, {"singapore", "london", "yakutsk"}) == [
        "singapore",
        "london",
        "yakutsk",
    ]
    assert default_cities(cities, set()) == ["singapore", "cairo", "vienna", "yakutsk"]


def test_assets_are_compressed(app_module):
    client = app_module.server.test_client()
    r = client.get("/", headers={"Accept-Encoding": "gzip"})
    assert r.headers.get("Content-Encoding") == "gzip"  # plotly.js is 4.8 MB uncompressed


def test_callbacks_survive_values_the_layout_never_offers(app_module, gold_lake):
    # Dash does not check a dropdown's value against its options: a stale URL, an old
    # browser tab or a crafted request can send anything.
    overview, warming, seasonality, extremes, air_quality, pipeline = pages()
    assert warming.render("dark", ["atlantis", "vienna"], None) is not None
    assert all(f is not None for f in air_quality.render("dark", ["atlantis"], "atlantis"))
    assert warming.render("dark", None, [2000, 2005]) is not None
    ext, ridge = extremes.render("light", ["atlantis"], None, "atlantis")
    assert ext is not None and ridge is not None
    band, heat = seasonality.render("light", "atlantis", None)
    assert band is not None and heat is not None


def _walk(node):
    yield node
    kids = getattr(node, "children", None)
    for k in kids if isinstance(kids, list) else [kids]:
        if k is not None and not isinstance(k, str):
            yield from _walk(k)


def test_every_chart_is_a_named_figure_and_every_page_dropdown_has_a_label(app_module):
    """A screen reader meets each Plotly chart as a figure with a name saying what it shows,
    and each page-level dropdown inside a <label> with visible text, like the shared filters."""
    from dash import dcc, html

    for page in pages():
        tree = list(_walk(page.layout()))
        graphs = [n for n in tree if isinstance(n, dcc.Graph)]
        figures = [n for n in tree if getattr(n, "role", None) == "figure"]
        assert graphs and len(figures) == len(graphs), page.__name__
        for fig in figures:
            assert len(getattr(fig, "aria-label", "")) > 20, page.__name__
            assert isinstance(fig.children, dcc.Graph)
        for label in [n for n in tree if isinstance(n, html.Label)]:
            assert isinstance(label.children[0], html.Span) and label.children[0].children
        labelled = {id(c) for n in tree if isinstance(n, html.Label) for c in n.children}
        for dd in [n for n in tree if isinstance(n, dcc.Dropdown)]:
            assert id(dd) in labelled, f"{page.__name__}: {dd.id}"
