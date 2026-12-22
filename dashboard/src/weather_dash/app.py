"""Dash entry point: `gunicorn weather_dash.app:server`."""

from dash import Dash, Input, Output

from weather_dash import layout

app = Dash(
    __name__,
    use_pages=True,
    pages_folder="",
    title="Weather Lakehouse",
    suppress_callback_exceptions=True,
    compress=True,  # gzip: plotly.js alone is 4.8 MB uncompressed
)

from weather_dash.pages import (  # noqa: E402,F401
    air_quality,
    extremes,
    overview,
    pipeline,
    seasonality,
    warming,
)

app.layout = layout.shell
app.clientside_callback(
    "function(t) { document.documentElement.dataset.theme = t; return t; }",
    Output("theme-applied", "data"),
    Input("theme", "value"),
)
# Dash's page template has no lang; screen readers pick their voice from it.
app.index_string = app.index_string.replace("<html>", '<html lang="en">', 1)
server = app.server
