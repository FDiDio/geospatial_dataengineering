"""
The explorer page of the dashboard, app.py: a map of the dbt marts on H3 hexagons, and the weather of any
place on demand.

The map shows the days ingested in the warehouse DUCKDB_PATH, by default output/warehouse.duckdb.
The weather of a place, searched by name or coordinates or clicked on the map, on any day since 1940,
comes from the ERA5 archive of Open-Meteo, the altitude of its H3 cell from the Copernicus elevation model.
Its day and month compare with their 1991-2020 normals (normals.py).
"""

import calendar
import math
import os
import sys
from datetime import date

import altair as alt
import duckdb
import h3
import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dashboard import archive, forecast, icons, maps, normals, phone, places, queries, terrain
from dashboard.queries import DEFAULT_WAREHOUSE, LAYERS, REGIONS, colorize, scale_colors

WORLD = "World"
SERIES_COLOR = {"light": "#2a78d6", "dark": "#3987e5"}
# The second series of a chart, the gusts beside the wind, the feels-like beside the temperature: orange against the
# blue, dashed besides
SECOND_COLOR = {"light": "#c4501f", "dark": "#f08a5f"}
# The sunshine, in amber, and the clouds, in gray
SUN_COLOR = {"light": "#d99a06", "dark": "#f5b82e"}
CLOUD_COLOR = {"light": "#9aa5b1", "dark": "#6b7684"}
# The accent of the map, as RGB: the hexagon under the pointer and the one of the place
ACCENT = {"light": [42, 120, 214], "dark": [57, 135, 229]}
# Outlines of the clickable hexagons, and the muted ink and grid lines of the charts
GRID = {"light": [40, 50, 70, 45], "dark": [220, 225, 235, 40]}
MUTED = {"light": "#5b6573", "dark": "#a3acb9"}
CHART_GRID = {"light": "#e9ecf0", "dark": "#273039"}
# Height of the map, in pixels: on a phone, shorter, so that the page around it is easy to scroll
MAP_HEIGHT = {"desktop": 580, "phone": 380}
# Width of a metric tile, in pixels: tiles of a fixed width wrap onto new rows in a narrow window, where
# columns would squeeze them and Streamlit would cut their labels and values short
TILE_WIDTH = 220
MONTHS = list(calendar.month_abbr)[1:]

theme = getattr(getattr(st.context, "theme", None), "type", None) or "light"
language = getattr(st.context, "locale", None) or "en"
warehouse = os.environ.get("DUCKDB_PATH", DEFAULT_WAREHOUSE)


@st.cache_data(ttl=300, show_spinner=False)
def load(path: str, query: str, *args):
    """
    Run a dashboard query on a short-lived read-only connection, caching the result.

    DuckDB lets a single process write a database file: a dashboard holding a connection
    open would block the dbt runs, so the connection is closed after every query.
    """
    with queries.connect(path) as con:
        return getattr(queries, query)(con, *args)


@st.cache_data(ttl=86400, show_spinner=False)
def search_places(query: str, language: str) -> list[places.Place]:
    """Places matching a name, cached: the geocoder allows one request per second."""
    return places.search(query, language)


@st.cache_data(ttl=86400, show_spinner=False)
def name_of(latitude: float, longitude: float, language: str) -> str | None:
    return places.reverse(latitude, longitude, language)


@st.cache_data(ttl=86400, show_spinner="Loading the weather of the place…")
def load_reanalysis(latitude: float, longitude: float, period: archive.Period, fields: tuple) -> archive.Weather:
    """
    ERA5 for a place. The fields fetched are part of the cache key: a server still running when they
    change does not serve its cached weather without them.
    """
    return archive.fetch(latitude, longitude, *period, archive.ERA5)


@st.cache_data(ttl=3600, show_spinner="Loading the forecast of the place…")
def load_operational(latitude: float, longitude: float, period: archive.Period, fields: tuple) -> archive.Weather:
    """ECMWF IFS for a place, its forecast renewed a few times a day."""
    return archive.fetch(latitude, longitude, *period, archive.IFS)


def load_weather(
    latitude: float, longitude: float, first: date, last: date, now: pd.Timestamp
) -> tuple[archive.Weather | None, list[str]]:
    """
    Weather of a place from its first to its last day: ERA5, then ECMWF IFS up to the end of its forecast, with the
    errors of the sources that failed. Each source is cached on its own: one failing does not hide the other, and
    the failure is not cached, so that the next run asks again.
    """
    era5, ifs = archive.periods(first, last, now)
    weathers: dict[str, archive.Weather] = {}
    errors = []
    for source, period, loader in [(archive.ERA5, era5, load_reanalysis), (archive.IFS, ifs, load_operational)]:
        if period is None:
            continue
        try:
            weathers[source.name] = loader(latitude, longitude, period, tuple(archive.HOURLY))
        except archive.REQUEST_ERRORS as error:
            errors.append(f"{'historical data' if source == archive.ERA5 else 'recent data and forecast'}: {error}")
    if not weathers:
        return None, errors
    return archive.combine(weathers.get(archive.ERA5.name), weathers.get(archive.IFS.name), now), errors


@st.cache_data(max_entries=100, show_spinner=f"Loading the {normals.PERIOD} normals of the place…")
def load_normal_month(latitude: float, longitude: float, month: int, fields: tuple) -> pd.DataFrame:
    """The days of a month in the years of the normal period at a place: they never change, kept as long as possible."""
    return normals.month_days(latitude, longitude, month)


@st.cache_data(show_spinner=False)
def cell_altitude(cell: str) -> terrain.Altitude:
    return terrain.cell_altitude(cell)


def measure(value: float | None, unit: str) -> str:
    return "–" if pd.isna(value) else f"{value:.1f} {unit}"


def styled(chart, height: int, title: str):
    """A chart in the look of the dashboard: its title on the left, no frame, light grid lines."""
    return (
        chart.properties(height=height, title=alt.TitleParams(title, anchor="start", fontSize=14, offset=12))
        .configure_view(stroke=None)
        .configure_axis(
            domain=False,
            ticks=False,
            labelPadding=6,
            labelColor=MUTED[theme],
            titleColor=MUTED[theme],
            gridColor=CHART_GRID[theme],
        )
    )


def from_zero(values: pd.Series, minimum: float = 1.0) -> alt.Scale:
    """A scale from 0 to at least the minimum: on a dry day, the precipitation would get a scale of no range."""
    top = values.max()
    return alt.Scale(domain=[0, max(minimum, 0.0 if pd.isna(top) else float(top))], nice=True)


def tile(label: str, value: str, **kwargs) -> None:
    """A metric in a bordered tile of TILE_WIDTH."""
    st.metric(label, value, border=True, width=TILE_WIDTH, **kwargs)


def take_click() -> None:
    """
    A click on the map: its point is the new place, written in the place field before it is drawn, and its
    hexagon gives the size of the place's. The map stays where the visitor has it.
    """
    click = maps.clicked((st.session_state.get("map") or {}).get("click"))
    if click is not None:
        latitude, longitude, resolution = click
        sizes = queries.PLACE_RESOLUTIONS
        st.session_state["place_query"] = places.format_coordinates(latitude, longitude)
        st.session_state["hexagons"] = min(max(resolution, sizes[0]), sizes[-1])
        st.session_state["map_clicked"] = True


def take_day() -> None:
    """A click on a day of the forecast: it becomes the day of the page, in the day field before it is drawn."""
    chosen = forecast.clicked((st.session_state.get("forecast") or {}).get("day"))
    if chosen is not None:
        st.session_state["day"] = chosen


def recenter() -> None:
    st.session_state["recenter"] = True


def popup(
    place: places.Place, near: str | None, weather: archive.Weather | None, today: pd.Series | None, day: date
) -> tuple[str, list[str], str | None]:
    """
    The title, lines and icon of the popup of the place on the map: its name, the day, its sky and its main values,
    how warm or cold it feels among them, beside the animated icon of its weather.
    """
    title = near.split(",")[0] if near else place.short_name
    lines = [f"{day:%a %d %b %Y}"]
    if weather is None:
        lines.append("Weather unavailable, try again in a moment")
    elif today is None:
        lines.append("This day is not complete yet")
    else:
        icon = icons.url(today["weather_code"], animated=True)
        emoji, label = archive.sky(today["weather_code"])
        lines += [
            label if icon else f"{emoji} {label}",
            f"High {measure(today['temperature_max_c'], '°C')} · Low {measure(today['temperature_min_c'], '°C')}",
        ]
        feels_low, feels_high = today.get("feels_like_min_c"), today.get("feels_like_max_c")
        if pd.notna(feels_low) and pd.notna(feels_high):
            lines.append(f"Feels like {feels_low:.1f} to {feels_high:.1f} °C")
        lines.append(f"Precipitation {measure(today['precipitation_mm'], 'mm')}")
        return title, lines, icon
    return title, lines, None


def show_statistics(statistics: pd.Series) -> None:
    """The averages, extremes and totals of a period, as tiles."""
    with st.container(horizontal=True):
        tile("Average high", measure(statistics["temperature_max_mean_c"], "°C"))
        tile("Average low", measure(statistics["temperature_min_mean_c"], "°C"))
        tile("Average", measure(statistics["temperature_mean_c"], "°C"))
        tile("Highest", measure(statistics["temperature_max_c"], "°C"))
        tile("Lowest", measure(statistics["temperature_min_c"], "°C"))
        tile("Total precipitation", measure(statistics["precipitation_mm"], "mm"))
        tile(
            "Wet days",
            f"{statistics['wet_days']} of {statistics['days']}",
            help=f"Days with at least {archive.WET_DAY_MM:g} mm of precipitation",
        )
        tile("Average wind", measure(statistics["wind_speed_mean_kmh"], "km/h"), help=WIND_HELP)
        tile("Strongest gust", measure(statistics["wind_gusts_max_kmh"], "km/h"))
        tile("Total sunshine", measure(statistics["sunshine_h"], "h"), help=SUNSHINE_HELP)
        tile("Average humidity", measure(statistics["humidity_mean_pct"], "%"), help=HUMIDITY_HELP)


def show_against_normal(actual: pd.Series, normal: pd.Series) -> None:
    """
    The statistics of some days against their normal (normals.normal_of_days), as tiles: the differences of their
    averages and totals, and the share of the normal precipitation.
    """
    with st.container(horizontal=True):
        for label, statistic in [
            ("Average high", "temperature_max_mean_c"),
            ("Average low", "temperature_min_mean_c"),
            ("Average", "temperature_mean_c"),
        ]:
            tile(
                f"{label} vs normal",
                f"{forecast.signed(actual[statistic] - normal[statistic])} °C",
                delta=f"{actual[statistic]:.1f} °C, normal {normal[statistic]:.1f} °C",
                delta_color="off",
                delta_arrow="off",
            )
        total, usual = actual["precipitation_mm"], normal["precipitation_mm"]
        tile(
            "Precipitation of normal",
            "–" if usual == 0 else f"{100 * total / usual:.0f} %",
            delta=f"{total:.1f} of {usual:.1f} mm",
            delta_color="off",
            delta_arrow="off",
        )
        tile(
            "Wet days vs normal",
            f"{forecast.signed(actual['wet_days'] - normal['wet_days'])} days",
            delta=f"{actual['wet_days']:.0f}, normal {normal['wet_days']:.1f}",
            delta_color="off",
            delta_arrow="off",
            help=f"Days with at least {archive.WET_DAY_MM:g} mm of precipitation",
        )
        tile(
            "Sunshine vs normal",
            f"{forecast.signed(actual['sunshine_h'] - normal['sunshine_h'])} h",
            delta=f"{actual['sunshine_h']:.1f} of {normal['sunshine_h']:.1f} h",
            delta_color="off",
            delta_arrow="off",
        )


def show_month_against_normal(day: date, month: pd.Series, gone_by: pd.Series, normal_days: pd.DataFrame) -> None:
    """
    The month of a day against that month in the normal period: its days gone by against the same calendar days, and
    the whole month of the normal period while some of its days are still to come.
    """
    days_in_month = calendar.monthrange(day.year, day.month)[1]
    calendar_normals = normals.calendar_normals(normal_days)
    count = len(gone_by)
    st.markdown(
        f"**{day:%B %Y} against {day:%B} {normals.PERIOD}**"
        + (
            ""
            if count == days_in_month
            else f": its {count} day{'s' if count > 1 else ''} gone by, against the same days"
        )
    )
    show_against_normal(month, normals.normal_of_days(calendar_normals, gone_by))
    if count < days_in_month:
        whole = normals.normal_of_days(
            calendar_normals, [date(day.year, day.month, number) for number in range(1, days_in_month + 1)]
        )
        st.caption(
            f"The whole of {day:%B} in {normals.PERIOD}: an average high of {whole['temperature_max_mean_c']:.1f} °C "
            f"and low of {whole['temperature_min_mean_c']:.1f} °C, {whole['precipitation_mm']:.1f} mm of precipitation "
            f"on {whole['wet_days']:.1f} wet days, {whole['sunshine_h']:.1f} h of sunshine."
        )


def show_period_charts(
    data: pd.DataFrame,
    x: str,
    domain: list,
    selected: object,
    low: str,
    high: str,
    tooltip: list,
    titles: list[str],
    normal: pd.DataFrame | None = None,
) -> None:
    """
    Charts of a period, one column per day or month whether it has data or not, the selected one marked
    by a dashed rule: a bar from the low to the high temperature, under the icon of the weather of each day
    when the data has one, the precipitation, the mean wind and the sunshine. The normal high and low of each column,
    if given (normal_high, normal_low), are gray dashes.
    """
    axis = alt.X(
        f"{x}:O",
        title=None,
        scale=alt.Scale(domain=domain, paddingInner=0.35),
        axis=alt.Axis(labelAngle=0, labelOverlap=True),
    )
    marker = alt.Chart(pd.DataFrame({x: [selected]})).mark_rule(strokeDash=[4, 4], opacity=0.5).encode(x=f"{x}:O")
    temperature = (
        alt.Chart(data)
        .mark_bar(color=SERIES_COLOR[theme], cornerRadius=4)
        .encode(
            x=axis,
            # Room above the highest bar for its icon
            y=alt.Y(f"{low}:Q", title="°C", scale=alt.Scale(zero=False, padding=20 if "icon" in data else 0)),
            y2=f"{high}:Q",
            tooltip=tooltip,
            **by_source(data, legend=True),
        )
    )
    if "icon" in data:
        images = (
            alt.Chart(data)
            .mark_image(width=24, height=24, yOffset=-15)
            .encode(x=axis, y=f"{high}:Q", url="icon:N", tooltip=tooltip)
        )
        temperature = temperature + images
    if normal is not None:
        dashes = alt.Chart(normal).mark_tick(color=MUTED[theme], thickness=2)
        for column, title in [("normal_high", "Normal high"), ("normal_low", "Normal low")]:
            temperature = temperature + dashes.encode(
                x=axis,
                y=alt.Y(f"{column}:Q", title="°C"),
                tooltip=[
                    alt.Tooltip(f"{x}:O", title=" "),
                    alt.Tooltip(f"{column}:Q", format=".1f", title=f"{title} {normals.PERIOD} °C"),
                ],
            )
    st.altair_chart(styled(temperature + marker, 240, titles[0]), width="stretch")
    if normal is not None:
        st.caption(f"Gray dashes: the {normals.PERIOD} normal high and low of each day.")
    precipitation = (
        alt.Chart(data)
        .mark_bar(color=SERIES_COLOR[theme], cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=axis,
            y=alt.Y("precipitation_mm:Q", title="mm", scale=from_zero(data["precipitation_mm"])),
            tooltip=tooltip,
            **by_source(data, legend=False),
        )
    )
    st.altair_chart(styled(precipitation + marker, 160, titles[1]), width="stretch")
    wind = (
        alt.Chart(data)
        .mark_bar(color=SERIES_COLOR[theme], cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=axis, y=alt.Y("wind_speed_mean_kmh:Q", title="km/h"), tooltip=tooltip, **by_source(data, legend=False)
        )
    )
    st.altair_chart(styled(wind + marker, 160, titles[2]), width="stretch")
    sunshine = (
        alt.Chart(data)
        .mark_bar(color=SUN_COLOR[theme], cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=axis,
            y=alt.Y("sunshine_h:Q", title="h", scale=from_zero(data["sunshine_h"])),
            tooltip=tooltip,
            **by_source(data, legend=False),
        )
    )
    st.altair_chart(styled(sunshine + marker, 160, titles[3]), width="stretch")


# The sources of the weather as the page names them, in plain words: the models are named in the credits
SOURCE_NAMES = {archive.ERA5.name: "Historical", archive.IFS.name: "Recent", archive.FORECAST: "Forecast"}
SOURCE_BADGES = {
    archive.ERA5.name: ":green-badge[:material/verified: Historical data]",
    archive.IFS.name: ":blue-badge[:material/update: Recent data, not final yet]",
    archive.FORECAST: ":orange-badge[:material/online_prediction: Forecast]",
}
# The sources of the days in the charts: the same hue, lighter for the last days and lighter still for the
# forecast. Vega-Lite spreads an opacity over the sources evenly between the two ends of its range.
SOURCE_OPACITY = alt.Scale(domain=list(SOURCE_NAMES.values()), range=[1.0, 0.3])


def by_source(data: pd.DataFrame, legend: bool) -> dict:
    """The encoding of the source of each day of a chart, when its days come from more than one."""
    if "source" not in data or data["source"].nunique() < 2:
        return {}
    return {
        "opacity": alt.Opacity(
            "source:N", scale=SOURCE_OPACITY, legend=alt.Legend(title=None, orient="top") if legend else None
        )
    }


TEMPERATURE_COLUMN = st.column_config.NumberColumn(format="%.1f °C")
DIFFERENCE_COLUMN = st.column_config.NumberColumn(format="%+.1f °C")
PRECIPITATION_COLUMN = st.column_config.NumberColumn(format="%.1f mm")
WIND_COLUMN = st.column_config.NumberColumn(format="%.0f km/h")
SUNSHINE_COLUMN = st.column_config.NumberColumn(format="%.1f h")
PERCENT_COLUMN = st.column_config.NumberColumn(format="%.0f %%")
WIND_HELP, SUNSHINE_HELP, HUMIDITY_HELP = forecast.WIND_HELP, forecast.SUNSHINE_HELP, forecast.HUMIDITY_HELP

try:
    dates = load(warehouse, "available_dates")
except duckdb.Error:  # no warehouse yet
    dates = []

clicked_now = st.session_state.pop("map_clicked", False)

with st.sidebar:
    st.header(":material/public: Weather")
    place = None
    place_query = st.text_input(
        "Place",
        key="place_query",
        placeholder="A city or coordinates, e.g. Milano or 45.46, 9.19",
        help="A name, looked up on OpenStreetMap (Nominatim), or latitude and longitude in degrees. "
        "You can also click the map.",
    ).strip()
    coordinates = places.parse_coordinates(place_query) if place_query else None
    if coordinates is not None:
        place = places.at(*coordinates)
    elif place_query:
        matches: list[places.Place] | None
        try:
            matches = search_places(place_query, language)
        except (OSError, ValueError) as error:
            st.warning(f"Place search unavailable: {error}")
            matches = None
        if matches == []:
            st.warning(f"No place found for “{place_query}”.")
        elif matches:
            place = matches[0] if len(matches) == 1 else st.selectbox("Matches", matches, format_func=lambda p: p.label)
            if place is not None:
                st.caption(f":material/location_on: {place.latitude:.6f}, {place.longitude:.6f}")
    # Its default in the session, where a click on a day of the forecast writes too (take_day)
    st.session_state.setdefault("day", dates[-1] if dates else date.today())
    day = st.date_input(
        "Day",
        key="day",
        min_value=archive.FIRST_DAY,
        max_value=archive.last_forecast_day(),
        help="A place has the weather of any day since 1940 and the forecast of the next two weeks; "
        "the map has colors on the ingested days",
    )
    if dates:
        layer_key = st.radio("Layer", list(LAYERS), format_func=lambda key: LAYERS[key].label)
        layer = LAYERS[layer_key]
    area = st.selectbox(
        "Area",
        [WORLD, *REGIONS],
        disabled=place is not None,
        help="Where the map looks when no place is chosen",
    )
    bbox = queries.place_window(place.latitude, place.longitude) if place else REGIONS.get(area)
    st.caption(
        "Weather: ERA5 reanalysis (Copernicus), then ECMWF IFS for the last days and the forecast, via "
        "Open-Meteo · Altitude: Copernicus DEM 90 m · Places: © OpenStreetMap contributors · Icons: Meteocons by "
        "Bas Milius"
    )
    # On a phone the sidebar, open for the search, covers the page: it closes once a new place is chosen, to show
    # its weather
    if place is not None and st.session_state.get("shown_place") != place:
        st.session_state["shown_place"] = place
        st.session_state["places_shown"] = st.session_state.get("places_shown", 0) + 1
        st.html(phone.close_sidebar(st.session_state["places_shown"]), unsafe_allow_javascript=True)

st.title("Weather anywhere")
st.caption(
    "Search a place or click the map: the weather of any day since 1940, and the forecast for the next two weeks."
)
# On phones the sidebar, with the search, starts closed behind the » at the top left (app.py shows this there only)
st.html(
    '<div class="phone-only" style="font-size: 0.9rem; font-weight: 600">'
    "Tap » at the top left to search a place and choose the day.</div>"
)

on_map = day in dates
# The size of the hexagons around a place, chosen above the map: read before its widget, from the last run
resolution = st.session_state.setdefault("hexagons", queries.PLACE_RESOLUTION)
if dates and not on_map:
    st.caption(f"The map has colors on the ingested days only, from {dates[0]:%d %b %Y} to {dates[-1]:%d %b %Y}.")

if on_map:
    kpis = load(warehouse, "headline", day)
    with st.container(horizontal=True):
        tile("Global mean temperature", measure(kpis["global_mean_c"], "°C"))
        tile("Hottest cell", measure(kpis["hottest_c"], "°C"))
        tile("Coldest cell", measure(kpis["coldest_c"], "°C"))
        tile("Cells in a heatwave", f"{kpis['heatwave_cells']:,}")
        tile("Extreme rain cells", f"{kpis['extreme_precipitation_cells']:,}")

    values = load(
        warehouse, "layer_values", day, layer_key, bbox, resolution if place else queries.ZOOM_RESOLUTION
    ).copy()
    values["color"] = colorize(values["value"], layer, theme)
    values["value_text"] = values["value"].map(lambda v: f"{v:,.1f} {layer.unit}")

# The hexagon of the place, of the size chosen above the map
cell = h3.latlng_to_cell(place.latitude, place.longitude, resolution) if place else None

if place is not None:
    view = (place.latitude, place.longitude), maps.zoom_for(resolution, place.latitude)
elif bbox is None:
    view = maps.WORLD_VIEW
else:
    lat_min, lat_max, lon_min, lon_max = bbox
    # The area across most of the map: each zoom level halves the degrees it spans
    view = ((lat_min + lat_max) / 2, (lon_min + lon_max) / 2), math.log2(360 / (lon_max - lon_min)) + 0.5

# The map moves to a searched place, a new hexagon size or area, and on Recenter: to its view whenever the number
# of the view changes. After a click it stays where the visitor has it.
recentered = st.session_state.pop("recenter", False)
if (place, bbox, resolution) != st.session_state.get("viewed") or recentered:
    st.session_state["viewed"] = (place, bbox, resolution)
    if recentered or not clicked_now:
        st.session_state["views"] = st.session_state.get("views", 0) + 1
        st.session_state["view"] = view

# The weather of the place, before the map: its popup sums it up. Its year, and its next days from yesterday in UTC,
# the day before the first day of any time zone: from the year when it holds them, without asking again.
weather: archive.Weather | None = None
weather_errors: list[str] = []
upcoming: archive.Weather | None = None
today = None
month: pd.Series | None = None
near = None
utc_now = pd.Timestamp.now(tz="UTC")
if place is not None and cell is not None:
    year_end = min(date(day.year, 12, 31), archive.last_forecast_day())
    weather, weather_errors = load_weather(place.latitude, place.longitude, date(day.year, 1, 1), year_end, utc_now)
    first_upcoming = (utc_now - pd.Timedelta(days=1)).date()
    if weather is not None and first_upcoming.year == day.year and year_end == archive.last_forecast_day():
        upcoming = weather
    else:
        upcoming, _ = load_weather(
            place.latitude, place.longitude, first_upcoming, archive.last_forecast_day(), utc_now
        )
    if place.kind == "coordinates":
        try:
            near = name_of(place.latitude, place.longitude, language)
        except (OSError, ValueError):
            near = None
    if weather is not None:
        daily, hourly = weather.daily, weather.hourly
        # The statistics of the month and the year are of the days gone by: the forecast is left out
        past = daily[daily["source"] != archive.FORECAST]
        selected = daily[daily["date"].dt.date == day]
        published = hourly[hourly["time"].dt.date == day]
        month_days = daily[daily["date"].dt.month == day.month]
        month_past = past[past["date"].dt.month == day.month]
        month = None if month_past.empty else archive.summary(month_past)
        today = None if selected.empty else selected.iloc[0]

with st.container(horizontal=True, vertical_alignment="bottom", gap="medium"):
    st.segmented_control(
        "Hexagons",
        queries.PLACE_RESOLUTIONS,
        required=True,
        format_func=queries.hexagon_size,
        key="hexagons",
        disabled=place is None,
        help="Size of the hexagon of a place, from corner to corner, where the map zooms to; a click on the map takes "
        "the size of its hexagon. The altitude is of the hexagon. The weather is of the point itself, whatever the "
        "size: from the nearest point of the weather model (28 km apart for the past, 9 km for the forecast), its "
        "temperature brought to the altitude of the point.",
    )
    st.button("Recenter", icon=":material/my_location:", on_click=recenter)

on_phone = phone.is_phone()
cells = (
    [
        {"h3": h3_index, "color": color, "text": text}
        for h3_index, color, text in zip(values["h3"], values["color"], values["value_text"], strict=True)
    ]
    if on_map
    else []
)
maps.show(
    maps.data(
        theme,
        GRID[theme],
        ACCENT[theme],
        st.session_state["view"],
        st.session_state["views"],
        MAP_HEIGHT["phone" if on_phone else "desktop"],
        on_phone,
        place=None if place is None or cell is None else (place.latitude, place.longitude, cell),
        values=cells,
        popup=popup(place, near, weather, today, day) if place is not None else ("", (), None),
    ),
    key="map",
    on_click=take_click,
)
st.caption(
    ":material/touch_app: Click a hexagon for the weather there. Zoom in for smaller hexagons, out for larger ones."
)

if on_map:
    # Legend: the color scale of the layer with its bounds and, for diverging scales, its midpoint
    gradient = ", ".join(scale_colors(layer, theme))
    labels = [f"{layer.low:g}", f"{layer.center:g}", f"{layer.high:g}"] if layer.scale == "diverging" else [
        f"{layer.low:g}", f"{(layer.low + layer.high) / 2:g}", f"≥ {layer.high:g}"
    ]  # fmt: skip
    st.markdown(
        f"""
        <div style="max-width:420px">
          <div style="font-size:0.85rem">{layer.label} ({layer.unit})</div>
          <div style="height:12px;border-radius:4px;background:linear-gradient(to right, {gradient})"></div>
          <div style="display:flex;justify-content:space-between;font-size:0.8rem;opacity:0.75">
            {"".join(f"<span>{label}</span>" for label in labels)}
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    if layer.events and values.empty:
        st.caption("No cell is affected on this day.")

if place is not None and cell is not None:
    altitude: terrain.Altitude | None
    try:
        altitude = cell_altitude(cell)
    except (OSError, ValueError, KeyError):
        altitude = None
    # The 1991-2020 normals of the month of the day, for the day and its month: not without the weather of the place,
    # as Open-Meteo would fail them too
    normal_days: pd.DataFrame | None = None
    normal_error = None
    if weather is not None:
        try:
            normal_days = load_normal_month(place.latitude, place.longitude, day.month, tuple(archive.HOURLY))
        except archive.REQUEST_ERRORS as error:
            normal_error = str(error)
    day_normal = None if normal_days is None else normals.day_normal(normal_days, day)

    # Keyed: the button of the map's popup scrolls here
    with st.container(border=True, key="place"):
        st.subheader(place.short_name)
        if place.kind == "coordinates":
            st.caption(f"Near {near}" if near else "No named place here.")
        else:
            st.caption(place.name)
        # The exact coordinates of the place, in decimal degrees to copy (a code block has a copy button)
        # and in degrees, minutes and seconds
        with st.container(horizontal=True, vertical_alignment="center"):
            st.code(f"{place.latitude:.6f}, {place.longitude:.6f}", language=None, width="content")
            st.markdown(f":blue-badge[:material/location_on: {places.format_dms(place.latitude, place.longitude)}]")

        badges = [f":gray-badge[:material/hexagon: {h3.cell_area(cell, 'km^2'):,.0f} km² hexagon]"]
        if weather is not None:
            badges.append(f":gray-badge[:material/schedule: {weather.timezone}]")
        if today is not None:
            badges.insert(0, SOURCE_BADGES[today["source"]])
        st.markdown(" ".join(badges))

        if weather_errors:
            missing = "Weather of the place unavailable" if weather is None else "Part of the weather is missing"
            st.warning(f"{missing}, try again in a moment. {'; '.join(weather_errors)}")
        if weather is not None and selected.empty and published.empty:
            st.info("No data of this place on this day yet.")
        elif weather is not None and selected.empty:
            st.info(
                f"This day is not complete yet: the data reach {published['time'].max():%H:%M} here, so its "
                "high, low and precipitation would be wrong. Its hours so far are below and in the Day tab."
            )
        if normal_error:
            st.caption(f"The {normals.PERIOD} normals are unavailable, try again in a moment. {normal_error}")

        # The day of the page as a weather app shows it: now when it is today, its parts and hours, the next days, a
        # day clicked there becoming the day of the page, and its details
        at_a_glance = forecast.data(
            upcoming,
            weather,
            day,
            utc_now,
            SERIES_COLOR[theme],
            theme == "dark",
            phone.is_phone(),
            month=month,
            altitude=altitude,
            normal=day_normal,
        )
        if at_a_glance is not None:
            forecast.show(at_a_glance, key="forecast", on_day=take_day)
        if at_a_glance is None or not at_a_glance["days"]:
            st.caption("The forecast of the next days is unavailable, try again in a moment.")
        if weather is not None:
            # The grid point of the model of the day: the forecast comes from ECMWF IFS. Open-Meteo brings its
            # temperatures to the altitude of the place.
            model = archive.ERA5.name if today is None else today["source"]
            model = archive.IFS.name if model == archive.FORECAST else model
            lat, lon, elevation = weather.points.get(model, (weather.latitude, weather.longitude, weather.elevation))
            st.caption(
                f"{day:%A %d %B %Y}, local time ({weather.timezone}). Values of the nearest point of the weather "
                f"model, {lat:.2f}° {lon:.2f}°, the temperatures brought to the altitude of the place, "
                f"{elevation:.0f} m. Feels like: the wind chill in the cold wind, the heat index in the heat, else "
                "the air temperature."
            )

    if weather is not None:
        # The day first, open by default, then its month and its year
        day_tab, month_tab, year_tab = st.tabs(
            [
                f":material/schedule: Day · {day:%d %b %Y}",
                f":material/calendar_month: Month · {day:%B %Y}",
                f":material/bar_chart: Year · {day:%Y}",
            ]
        )
        on_day = alt.Tooltip("date:T", format="%a %d %b", title="Day")

        with month_tab:
            days_in_month = calendar.monthrange(day.year, day.month)[1]
            if month_days.empty:
                st.caption(f"No day of {day:%B %Y} is published completely yet.")
            else:
                if month is None:
                    st.caption(f"The statistics of {day:%B %Y} wait for its first day gone by.")
                else:
                    if normal_days is not None:
                        show_month_against_normal(day, month, month_past["date"].dt.date, normal_days)
                    show_statistics(month)
                # The normal of each day of the month: the mean of the days around it in each year of the period
                day_normals = (
                    None
                    if normal_days is None
                    else pd.DataFrame(
                        [
                            {"day": number, **normals.day_normal(normal_days, date(day.year, day.month, number))}
                            for number in range(1, days_in_month + 1)
                        ]
                    ).rename(
                        columns={
                            "temperature_max_c": "normal_high",
                            "temperature_min_c": "normal_low",
                            "temperature_mean_c": "normal_mean",
                        }
                    )[["day", "normal_high", "normal_low", "normal_mean"]]
                )
                skies = [archive.sky(code) for code in month_days["weather_code"]]
                month_days = month_days.assign(
                    day=month_days["date"].dt.day,
                    direction=month_days["wind_direction_deg"].map(archive.compass),
                    icon=[icons.url(code) for code in month_days["weather_code"]],
                    sky=[f"{icon} {label}" for icon, label in skies],
                    source=month_days["source"].map(SOURCE_NAMES),
                )
                show_period_charts(
                    month_days,
                    "day",
                    list(range(1, days_in_month + 1)),
                    day.day,
                    "temperature_min_c",
                    "temperature_max_c",
                    [
                        on_day,
                        alt.Tooltip("sky:N", title="Sky"),
                        alt.Tooltip("temperature_max_c:Q", format=".1f", title="High °C"),
                        alt.Tooltip("temperature_mean_c:Q", format=".1f", title="Average °C"),
                        alt.Tooltip("temperature_min_c:Q", format=".1f", title="Low °C"),
                        alt.Tooltip("feels_like_max_c:Q", format=".1f", title="Feels like, highest °C"),
                        alt.Tooltip("feels_like_min_c:Q", format=".1f", title="Feels like, lowest °C"),
                        alt.Tooltip("precipitation_mm:Q", format=".1f", title="Precipitation mm"),
                        alt.Tooltip("sunshine_h:Q", format=".1f", title="Sunshine h"),
                        alt.Tooltip("humidity_mean_pct:Q", format=".0f", title="Humidity %"),
                        alt.Tooltip("wind_speed_mean_kmh:Q", format=".0f", title="Wind km/h"),
                        alt.Tooltip("direction:N", title="Wind from"),
                        alt.Tooltip("wind_gusts_max_kmh:Q", format=".0f", title="Strongest gust km/h"),
                        alt.Tooltip("source:N", title="Source"),
                    ],
                    ["Daily weather and temperature, low to high", "Daily precipitation", "Daily mean wind",
                     "Daily sunshine"],
                    day_normals,
                )  # fmt: skip
                if day_normals is not None:
                    month_days = month_days.merge(day_normals, on="day", how="left")
                    month_days["versus_normal"] = month_days["temperature_mean_c"] - month_days["normal_mean"]
                normal_columns = [] if day_normals is None else ["normal_high", "normal_low", "versus_normal"]
                st.dataframe(
                    month_days[
                        [
                            "date",
                            "sky",
                            "temperature_max_c",
                            "temperature_mean_c",
                            "temperature_min_c",
                            *normal_columns,
                            "feels_like_max_c",
                            "feels_like_min_c",
                            "precipitation_mm",
                            "sunshine_h",
                            "humidity_mean_pct",
                            "cloud_cover_mean_pct",
                            "wind_speed_mean_kmh",
                            "direction",
                            "wind_gusts_max_kmh",
                            "source",
                        ]
                    ].rename(
                        columns={
                            "date": "Day",
                            "sky": "Sky",
                            "temperature_max_c": "High",
                            "temperature_mean_c": "Average",
                            "temperature_min_c": "Low",
                            "normal_high": "Normal high",
                            "normal_low": "Normal low",
                            "versus_normal": "Average vs normal",
                            "feels_like_max_c": "Feels like high",
                            "feels_like_min_c": "Feels like low",
                            "precipitation_mm": "Precipitation",
                            "sunshine_h": "Sunshine",
                            "humidity_mean_pct": "Humidity",
                            "cloud_cover_mean_pct": "Clouds",
                            "wind_speed_mean_kmh": "Wind",
                            "direction": "Wind from",
                            "wind_gusts_max_kmh": "Gusts",
                            "source": "Source",
                        }
                    ),
                    hide_index=True,
                    column_config={
                        "Day": st.column_config.DateColumn(format="ddd D MMM"),
                        "High": TEMPERATURE_COLUMN,
                        "Average": TEMPERATURE_COLUMN,
                        "Low": TEMPERATURE_COLUMN,
                        "Normal high": TEMPERATURE_COLUMN,
                        "Normal low": TEMPERATURE_COLUMN,
                        "Average vs normal": DIFFERENCE_COLUMN,
                        "Feels like high": TEMPERATURE_COLUMN,
                        "Feels like low": TEMPERATURE_COLUMN,
                        "Precipitation": PRECIPITATION_COLUMN,
                        "Sunshine": SUNSHINE_COLUMN,
                        "Humidity": PERCENT_COLUMN,
                        "Clouds": PERCENT_COLUMN,
                        "Wind": WIND_COLUMN,
                        "Gusts": WIND_COLUMN,
                    },
                )
                counts = month_days["source"].value_counts()
                st.caption(
                    " · ".join(
                        f"{counts[name]} {name.lower()} days" for name in SOURCE_NAMES.values() if name in counts
                    )
                    + (f" · {days_in_month - len(month_days)} days to come" if len(month_days) < days_in_month else "")
                    + ". The statistics leave the forecast out."
                )

        with year_tab:
            if past.empty:
                st.caption(f"No day of {day:%Y} is published completely yet.")
            else:
                show_statistics(archive.summary(past))
                months = archive.monthly(past)
                months["name"] = [MONTHS[first_day.month - 1] for first_day in months["month"]]
                show_period_charts(
                    months,
                    "name",
                    MONTHS,
                    MONTHS[day.month - 1],
                    "temperature_min_mean_c",
                    "temperature_max_mean_c",
                    [
                        alt.Tooltip("month:T", format="%B %Y", title="Month"),
                        alt.Tooltip("temperature_max_mean_c:Q", format=".1f", title="Average high °C"),
                        alt.Tooltip("temperature_mean_c:Q", format=".1f", title="Average °C"),
                        alt.Tooltip("temperature_min_mean_c:Q", format=".1f", title="Average low °C"),
                        alt.Tooltip("temperature_max_c:Q", format=".1f", title="Highest °C"),
                        alt.Tooltip("temperature_min_c:Q", format=".1f", title="Lowest °C"),
                        alt.Tooltip("precipitation_mm:Q", format=".0f", title="Precipitation mm"),
                        alt.Tooltip("wind_speed_mean_kmh:Q", format=".0f", title="Average wind km/h"),
                        alt.Tooltip("wind_gusts_max_kmh:Q", format=".0f", title="Strongest gust km/h"),
                        alt.Tooltip("sunshine_h:Q", format=".0f", title="Sunshine h"),
                        alt.Tooltip("humidity_mean_pct:Q", format=".0f", title="Average humidity %"),
                    ],
                    ["Monthly temperature, average low to average high", "Monthly precipitation", "Monthly mean wind",
                     "Monthly sunshine"],
                )  # fmt: skip
                st.dataframe(
                    months.drop(columns="month")[["name", *archive.STATISTICS]].rename(
                        columns={
                            "name": "Month",
                            "temperature_max_mean_c": "Average high",
                            "temperature_min_mean_c": "Average low",
                            "temperature_mean_c": "Average",
                            "temperature_max_c": "Highest",
                            "temperature_min_c": "Lowest",
                            "precipitation_mm": "Precipitation",
                            "wet_days": "Wet days",
                            "wind_speed_mean_kmh": "Average wind",
                            "wind_gusts_max_kmh": "Strongest gust",
                            "sunshine_h": "Sunshine",
                            "humidity_mean_pct": "Average humidity",
                            "days": "Days",
                        }
                    ),
                    hide_index=True,
                    column_config={
                        "Sunshine": st.column_config.NumberColumn(format="%.0f h"),
                        "Average humidity": PERCENT_COLUMN,
                        "Average high": TEMPERATURE_COLUMN,
                        "Average low": TEMPERATURE_COLUMN,
                        "Average": TEMPERATURE_COLUMN,
                        "Highest": TEMPERATURE_COLUMN,
                        "Lowest": TEMPERATURE_COLUMN,
                        "Precipitation": PRECIPITATION_COLUMN,
                        "Average wind": WIND_COLUMN,
                        "Strongest gust": WIND_COLUMN,
                    },
                )

        with day_tab:
            # Hours of the local clock, as text: a time given to the charts would be shown in the time zone
            # of the browser. On the day clocks go back, the repeated hour also names its time zone.
            # The icon of the weather of each hour, the moon at night
            skies = [
                archive.sky(code, by_day=is_day == 1)
                for code, is_day in zip(published["weather_code"], published["is_day"], strict=True)
            ]
            hours = published.assign(
                hour=published["time"].dt.strftime("%H"),
                label=published["time"].dt.strftime("%H:%M %Z"),
                icon=[
                    icons.url(code, by_day=is_day == 1)
                    for code, is_day in zip(published["weather_code"], published["is_day"], strict=True)
                ],
                sky=[f"{icon} {label}" for icon, label in skies],
                sunshine_min=published["sunshine_s"] / 60,
                source=published["source"].map(SOURCE_NAMES),
            )
            repeated = hours["hour"].duplicated(keep=False)
            hours.loc[repeated, "hour"] = hours.loc[repeated, "label"]
            plotted = hours[["hour", "temperature_c", "feels_like_c", "precipitation_mm", "icon", "sky"]]
            hour = alt.X("hour:O", sort=None, title=f"Hour ({weather.timezone})", axis=alt.Axis(labelAngle=0))
            # Today, a dashed rule at the current hour, the forecast on its right
            local_now = pd.Timestamp.now(tz=weather.timezone)
            now_hour = local_now.strftime("%H")
            now = alt.Chart(pd.DataFrame({"hour": [now_hour]})).mark_rule(strokeDash=[4, 4], opacity=0.6)
            marks_now = day == local_now.date() and now_hour in set(hours["hour"])

            def with_now(chart):
                return chart + now.encode(x="hour:O") if marks_now else chart

            charts = st.columns(2)
            # The temperature, solid, under the icon of the weather of each hour, and how it feels, dashed
            temperatures = plotted.melt(
                id_vars=["hour", "icon", "sky"],
                value_vars=["temperature_c", "feels_like_c"],
                var_name="series",
                value_name="celsius",
            )
            names = ["Temperature", "Feels like"]
            temperatures["series"] = temperatures["series"].map(
                dict(zip(["temperature_c", "feels_like_c"], names, strict=True))
            )
            temperature = (
                alt.Chart(temperatures)
                .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=48))
                .encode(
                    x=hour,
                    # Room above the highest point for its icon
                    y=alt.Y("celsius:Q", title="°C", scale=alt.Scale(zero=False, padding=20)),
                    color=alt.Color(
                        "series:N",
                        scale=alt.Scale(domain=names, range=[SERIES_COLOR[theme], SECOND_COLOR[theme]]),
                        legend=alt.Legend(title=None, orient="top", symbolType="stroke"),
                    ),
                    strokeDash=alt.StrokeDash(
                        "series:N", scale=alt.Scale(domain=names, range=[[1, 0], [5, 4]]), legend=None
                    ),
                    tooltip=[
                        alt.Tooltip("hour:O", title="Hour"),
                        alt.Tooltip("sky:N", title="Sky"),
                        alt.Tooltip("series:N", title=" "),
                        alt.Tooltip("celsius:Q", format=".1f", title="°C"),
                    ],
                )
            )
            images = (
                alt.Chart(temperatures[temperatures["series"] == names[0]])
                .mark_image(width=22, height=22, yOffset=-16)
                .encode(x=hour, y="celsius:Q", url="icon:N")
            )
            charts[0].altair_chart(
                styled(with_now(temperature + images), 260, "Hourly weather, temperature and how it feels"),
                width="stretch",
            )
            precipitation = (
                alt.Chart(plotted)
                .mark_bar(color=SERIES_COLOR[theme], cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
                .encode(
                    x=hour,
                    y=alt.Y("precipitation_mm:Q", title="mm", scale=from_zero(plotted["precipitation_mm"])),
                    tooltip=[
                        alt.Tooltip("hour:O", title="Hour"),
                        alt.Tooltip("precipitation_mm:Q", format=".2f", title="mm"),
                    ],
                )
            )
            charts[1].altair_chart(styled(with_now(precipitation), 240, "Hourly precipitation"), width="stretch")

            # The wind, solid, and the gusts, dashed, with arrows on the wind pointing where it blows: a ↓ for a
            # wind from the north, turned clockwise by its direction
            winds = hours[["hour", "wind_speed_kmh", "wind_gusts_kmh", "wind_direction_deg"]].assign(
                direction=hours["wind_direction_deg"].map(archive.compass)
            )
            series = winds.melt(
                id_vars="hour", value_vars=["wind_speed_kmh", "wind_gusts_kmh"], var_name="series", value_name="kmh"
            )
            series["series"] = series["series"].map({"wind_speed_kmh": "Wind", "wind_gusts_kmh": "Gusts"})
            names = ["Wind", "Gusts"]
            lines = (
                alt.Chart(series)
                .mark_line(strokeWidth=2)
                .encode(
                    x=hour,
                    y=alt.Y("kmh:Q", title="km/h"),
                    color=alt.Color(
                        "series:N",
                        scale=alt.Scale(domain=names, range=[SERIES_COLOR[theme], SECOND_COLOR[theme]]),
                        legend=alt.Legend(title=None, orient="top", symbolType="stroke"),
                    ),
                    strokeDash=alt.StrokeDash(
                        "series:N", scale=alt.Scale(domain=names, range=[[1, 0], [5, 4]]), legend=None
                    ),
                )
            )
            arrows = (
                alt.Chart(winds)
                .mark_text(text="↓", fontSize=17, fontWeight="bold", color=SERIES_COLOR[theme])
                .encode(
                    x=hour,
                    y="wind_speed_kmh:Q",
                    angle=alt.Angle("wind_direction_deg:Q", scale=None),
                    tooltip=[
                        alt.Tooltip("hour:O", title="Hour"),
                        alt.Tooltip("wind_speed_kmh:Q", format=".0f", title="Wind km/h"),
                        alt.Tooltip("direction:N", title="From"),
                        alt.Tooltip("wind_gusts_kmh:Q", format=".0f", title="Gusts km/h"),
                    ],
                )
            )
            st.altair_chart(
                styled(with_now(lines + arrows), 220, "Hourly wind and gusts, the arrows pointing where it blows"),
                width="stretch",
            )

            # The humidity, solid, and the cloud cover, dashed, on the same 0-100 % scale
            moisture = hours[["hour", "humidity_pct", "cloud_cover_pct"]].melt(
                id_vars="hour", var_name="series", value_name="percent"
            )
            moisture["series"] = moisture["series"].map({"humidity_pct": "Humidity", "cloud_cover_pct": "Clouds"})
            names = ["Humidity", "Clouds"]
            humidity_clouds = (
                alt.Chart(moisture)
                .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=36))
                .encode(
                    x=hour,
                    y=alt.Y("percent:Q", title="%", scale=alt.Scale(domain=[0, 100])),
                    color=alt.Color(
                        "series:N",
                        scale=alt.Scale(domain=names, range=[SERIES_COLOR[theme], CLOUD_COLOR[theme]]),
                        legend=alt.Legend(title=None, orient="top", symbolType="stroke"),
                    ),
                    strokeDash=alt.StrokeDash(
                        "series:N", scale=alt.Scale(domain=names, range=[[1, 0], [5, 4]]), legend=None
                    ),
                    tooltip=[
                        alt.Tooltip("hour:O", title="Hour"),
                        alt.Tooltip("series:N", title=" "),
                        alt.Tooltip("percent:Q", format=".0f", title="%"),
                    ],
                )
            )
            st.altair_chart(styled(with_now(humidity_clouds), 200, "Hourly humidity and cloud cover"), width="stretch")
            if marks_now:
                st.caption(f"Now, {local_now:%H:%M}, is the dashed line: the hours after it are a forecast.")
            st.dataframe(
                hours.assign(direction=winds["direction"])[
                    [
                        "label",
                        "sky",
                        "temperature_c",
                        "feels_like_c",
                        "precipitation_mm",
                        "humidity_pct",
                        "cloud_cover_pct",
                        "sunshine_min",
                        "wind_speed_kmh",
                        "direction",
                        "wind_gusts_kmh",
                        "source",
                    ]
                ].rename(
                    columns={
                        "label": "Hour",
                        "sky": "Sky",
                        "temperature_c": "Temperature",
                        "feels_like_c": "Feels like",
                        "precipitation_mm": "Precipitation",
                        "humidity_pct": "Humidity",
                        "cloud_cover_pct": "Clouds",
                        "sunshine_min": "Sunshine",
                        "wind_speed_kmh": "Wind",
                        "direction": "Wind from",
                        "wind_gusts_kmh": "Gusts",
                        "source": "Source",
                    }
                ),
                hide_index=True,
                column_config={
                    "Temperature": TEMPERATURE_COLUMN,
                    "Feels like": TEMPERATURE_COLUMN,
                    "Precipitation": st.column_config.NumberColumn(format="%.2f mm"),
                    "Humidity": PERCENT_COLUMN,
                    "Clouds": PERCENT_COLUMN,
                    "Sunshine": st.column_config.NumberColumn(format="%.0f min"),
                    "Wind": WIND_COLUMN,
                    "Gusts": WIND_COLUMN,
                },
            )
            if selected.empty and not published.empty:
                st.caption(f"Published so far: the hours up to {published['time'].max():%H:%M %Z}.")

        st.caption(
            "Weather of the place: ERA5 reanalysis of the Copernicus Climate Change Service, then the ECMWF IFS "
            "model for the days ERA5 has not published yet and the forecast, served by "
            "[Open-Meteo](https://open-meteo.com) under CC BY 4.0. Altitude: Copernicus DEM GLO-90."
        )

if dates:
    st.subheader("Global mean temperature")
    series = load(warehouse, "global_daily_temperature")
    line = (
        alt.Chart(series)
        .mark_line(strokeWidth=2, color=SERIES_COLOR[theme])
        .encode(
            x=alt.X("date:T", title=None),
            y=alt.Y("temperature_mean_c:Q", title="°C", scale=alt.Scale(zero=False)),
            tooltip=[
                alt.Tooltip("date:T", format="%d %b %Y"),
                alt.Tooltip("temperature_mean_c:Q", format=".2f", title="°C"),
            ],
        )
    )
    selected_day = alt.Chart(series[series["date"] == day]).mark_rule(strokeDash=[4, 4], opacity=0.5)
    st.altair_chart(
        styled(line + selected_day.encode(x="date:T"), 220, "Area-weighted mean of the ingested days"),
        width="stretch",
    )

if on_map:
    with st.expander("Data of the map"):
        st.dataframe(values.drop(columns=["color"]), hide_index=True)
