"""
The climate normals of a place: its means over 1991-2020, the standard normal period of the WMO, which Copernicus uses
for the anomalies of ERA5. Open-Meteo has no normals, and counts each two weeks of a request as a call: thirty years of
a place cost about 790 of its 10,000 calls a day. So the normals of a month come from that month of each year of the
period, a week more on either side for the days near its ends: about 100 calls, and a request a third of the size of
archive.fetch's, its FIELDS only.

The normal of a calendar day is the mean of the days WINDOW_DAYS on either side of it in each year, 450 days: the 30
values of the day alone would be noisy. The normal of some days, the days gone by of a month, is that of their own
calendar days: the mean of their means, the sum of their totals.
"""

import calendar
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import pandas as pd

from dashboard import archive

FIRST_YEAR, LAST_YEAR = 1991, 2020
YEARS = range(FIRST_YEAR, LAST_YEAR + 1)
PERIOD = f"{FIRST_YEAR}–{LAST_YEAR}"
WINDOW_DAYS = 7
# The requests of a month at once, about 3.5 calls each: Open-Meteo refuses too many concurrent requests
WORKERS = 3
# The fields of an hour the normals need: an answer a third of the size of archive.HOURLY, for as many calls
FIELDS = {"temperature_2m": "temperature_c", "precipitation": "precipitation_mm", "sunshine_duration": "sunshine_s"}
# The values of a day that have a normal
DAILY = ["temperature_max_c", "temperature_mean_c", "temperature_min_c", "precipitation_mm", "sunshine_h"]
# The statistics of a period that have a normal (archive.STATISTICS): its averages, of a value of its days, and its
# totals
AVERAGES = {
    "temperature_max_mean_c": "temperature_max_c",
    "temperature_min_mean_c": "temperature_min_c",
    "temperature_mean_c": "temperature_mean_c",
}
TOTALS = {"precipitation_mm": "precipitation_mm", "wet_days": "wet", "sunshine_h": "sunshine_h"}


def month_window(year: int, month: int) -> tuple[date, date]:
    """The days of a month of a year, WINDOW_DAYS more on either side."""
    first, last = date(year, month, 1), date(year, month, calendar.monthrange(year, month)[1])
    return first - timedelta(days=WINDOW_DAYS), last + timedelta(days=WINDOW_DAYS)


def days_between(latitude: float, longitude: float, start: date, end: date) -> pd.DataFrame:
    """
    The DAILY values of the local days of a place from start to end, from ERA5, as archive.fetch makes them; the days
    it does not have completely are left out.
    """
    hours, _ = archive.local_hours(latitude, longitude, start, end, archive.ERA5, FIELDS)
    days = hours.groupby(hours["time"].dt.date.rename("date")).agg(
        temperature_max_c=("temperature_c", "max"),
        temperature_mean_c=("temperature_c", "mean"),
        temperature_min_c=("temperature_c", "min"),
        precipitation_mm=("precipitation_mm", "sum"),
        sunshine_s=("sunshine_s", "sum"),
        hours=("time", "count"),
    )
    days = days[days["hours"] >= 23].reset_index()
    return days.assign(date=pd.to_datetime(days["date"]), sunshine_h=days["sunshine_s"] / 3600)[["date", *DAILY]]


def month_days(latitude: float, longitude: float, month: int) -> pd.DataFrame:
    """The days of a month in each year of the period at a place, WINDOW_DAYS more on either side, from ERA5."""
    with ThreadPoolExecutor(WORKERS) as pool:
        years = list(pool.map(lambda year: days_between(latitude, longitude, *month_window(year, month)), YEARS))
    return pd.concat(years, ignore_index=True)


def calendar_normals(days: pd.DataFrame) -> pd.DataFrame:
    """The normal of each calendar day, from its values in the years of the period, by (month, day); wet, a share."""
    dates = days["date"].dt
    wet = days.assign(wet=days["precipitation_mm"] >= archive.WET_DAY_MM)
    return wet.groupby([dates.month.rename("month"), dates.day.rename("day")])[[*DAILY, "wet"]].mean()


def day_normal(days: pd.DataFrame, day: date) -> pd.Series:
    """The normal of the calendar day of a day: the means of the days WINDOW_DAYS around it in each year."""
    dates = days["date"]
    distances = []
    # Near the new year the window of a year reaches into the one before or after; 28 February stands in for 29
    for shift in (-1, 0, 1):
        years = dates.dt.year + shift
        last = years.map(lambda year: calendar.monthrange(year, day.month)[1])
        centers = pd.to_datetime(pd.DataFrame({"year": years, "month": day.month, "day": last.clip(upper=day.day)}))
        distances.append((dates - centers).abs())
    near = pd.concat(distances, axis=1).min(axis=1) <= pd.Timedelta(days=WINDOW_DAYS)
    return days.loc[near, DAILY].mean()


def normal_of_days(normals: pd.DataFrame, dates: Iterable[date]) -> pd.Series:
    """
    The normal of some days, from the calendar_normals of their calendar days: the mean of their normal temperatures,
    the sum of the rest, as the statistics of AVERAGES and TOTALS.
    """
    days = normals.reindex([(day.month, day.day) for day in dates])
    return pd.Series(
        {name: days[column].mean() for name, column in AVERAGES.items()}
        | {name: days[column].sum() for name, column in TOTALS.items()}
    )
