import dash
from dash import Input, Output, callback, dcc, html

from weather_dash import data, figures
from weather_dash.layout import chart, default_cities, labelled


def layout(**_):
    cities = data.get_cities()
    picks = default_cities(cities)
    return html.Div(
        [
            html.H2("Air quality"),
            html.P(
                f"Hourly European Air Quality Index and pollutants for the last "
                f"{data.AIR_QUALITY_DAYS} days (CAMS, refreshed daily). Uses the city filter; "
                "the year range does not apply.",
                className="lede",
            ),
            html.Div(id="aq-kpis", className="kpis"),
            chart("aq-fig", "Hourly European Air Quality Index per city, over the index bands"),
            html.Div(
                className="controls",
                children=[
                    labelled(
                        "City",
                        dcc.Dropdown(
                            id="aq-city",
                            clearable=False,
                            value=picks[0] if picks else None,
                            options=[{"label": r.name, "value": r.id} for r in cities.itertuples()],
                        ),
                    ),
                ],
            ),
            chart("aq-pollutants", "Hourly PM2.5, PM10, nitrogen dioxide and ozone for one city"),
        ]
    )


def render(theme, city_ids, pollutant_city):
    lake, cities = data.get_lakehouse(), data.get_cities()
    city_ids, _ = data.selection(city_ids, None, cities)
    aq = data.recent_air_quality(lake)
    msg = "No air-quality data yet. It is fetched with each pipeline run."
    if aq.empty:
        return [], figures.empty_figure(msg, theme), figures.empty_figure(msg, theme)
    kpis = [
        html.Div(
            className="kpi",
            style={"borderLeft": f"6px solid {k['color']}"},
            children=[
                html.Span(k["label"], className="kpi-label"),
                html.Strong(k["value"], className="kpi-value"),
                html.Span(k["detail"], className="kpi-detail"),
            ],
        )
        for k in figures.air_quality_kpis(aq, cities, city_ids)
    ]
    fig = figures.air_quality_figure(
        aq, cities, city_ids, theme, message="No air-quality data for this selection"
    )
    pollutants = figures.pollutants_figure(
        aq, cities, pollutant_city, theme, message="No air-quality data for this city"
    )
    return kpis, fig, pollutants


dash.register_page(__name__, path="/air-quality", name="Air quality", order=4, layout=layout)
callback(
    Output("aq-kpis", "children"),
    Output("aq-fig", "figure"),
    Output("aq-pollutants", "figure"),
    Input("theme", "value"),
    Input("f-cities", "value"),
    Input("aq-city", "value"),
)(render)
