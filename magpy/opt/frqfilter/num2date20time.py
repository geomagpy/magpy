# -*- coding: utf-8 -*-
"""
num2date20time -- Gregorianische "zerotime"-Zeitstempel
========================================================

Wandelt Zeitpunkte (``datetime.datetime``, ``numpy.datetime64``, Listen oder
Arrays davon) in einen Gleitkomma-Zeitstempel in **Sekunden** um, der auf dem
(proleptischen) gregorianischen Kalender beruht, und wieder zurück.

Definition der Zeitachse ("zerotime")
-------------------------------------
::

    zerotime = (Tagesnummer) * 86400 + Stunde * 3600 + Minute * 60 + Sekunde

    Tagesnummer = Anzahl der Tage aller vollen Jahre 0 .. Jahr-1
                + Anzahl der Tage aller vollen Monate des laufenden Jahres
                + (Tag im Monat - 1)

Der Nullpunkt liegt also **exakt am Beginn des Jahres 0** (proleptisch
gregorianisch, astronomische Jahreszählung; das Jahr 0 entspricht 1 v. Chr.
und ist ein Schaltjahr mit 366 Tagen)::

    0000-01-01 00:00:00  ->           0.0
    0000-12-31 00:00:00  ->    31536000.0   (365 Tage)
    0001-01-01 00:00:00  ->    31622400.0   (366 Tage)
    1970-01-01 00:00:00  -> 62167219200.0   (719528 Tage)

Das entspricht ``(date.toordinal() + 365) * 86400 + Sekunden des Tages``
und ``numpy.datetime64(t) - numpy.datetime64('0000-01-01')``.

Python-``datetime`` kennt kein Jahr 0 (``datetime.MINYEAR == 1``). Zeitpunkte
im Jahr 0 lassen sich daher nur als ``numpy.datetime64`` übergeben, z.B.
``date_to_zerotime(numpy.datetime64('0000-01-01'))``. Die Rückrechnung
liefert sie mit ``zerotime_to_date(z, as_datetime64=True)``.

ACHTUNG beim Vergleich mit alten, gespeicherten zerotime-Werten:

* **Nullpunkt (V3.2):** Die alte Version (und V3.0/V3.1 dieses Moduls)
  setzte ``0.0`` auf "0000-12-31" (``toordinal() * 86400``). Neue Werte sind
  daher für **alle** Zeitpunkte um genau 365 Tage (31536000 s) größer.
* **Schaltjahresregel:** wegen Fehler 1 unten fehlten der alten Version
  zusätzlich die Schalttage der Jahre 400, 800, 1200, 1600 und 2000. Für
  Zeitpunkte ab dem 1.3.2000 sind neue Werte gegenüber der alten Version
  daher insgesamt um 370 Tage (31968000 s) größer, zwischen 1.3.1600 und
  29.2.2000 um 369 Tage.

Zeitdifferenzen innerhalb eines Datensatzes ändert der Nullpunkt nicht. Zur
Rückrechnung immer ``zerotime_to_date`` / ``STAMPTODATE`` aus *diesem*
Modul verwenden.

Schaltregeln (gregorianischer Kalender)
---------------------------------------
* Jahre, die durch 4 teilbar sind, sind Schaltjahre (Februar = 29 Tage),
* außer Jahre, die durch 100 teilbar sind (1700, 1800, 1900, 2100 ...),
* außer Jahre, die durch 400 teilbar sind - die sind doch Schaltjahre
  (1600, 2000, 2400 ...).

Mittlere Jahreslänge: 365.2425 Tage.

Was berücksichtigt wird und was nicht
-------------------------------------
* Schaltjahre: ja (siehe oben, inkl. 100/400-Regel).
* Stunden, Minuten, Sekunden und Mikrosekunden: ja.
* Zeitzonen: zeitzonenbehaftete ``datetime``-Objekte (z.B. aus
  ``matplotlib.dates.num2date``) werden vorher nach UTC umgerechnet;
  zeitzonenlose Objekte werden als UTC interpretiert.
* Schaltsekunden: **nein**. Python-``datetime`` und ``numpy.datetime64``
  kennen keine Sekunde 60; die Skala ist - wie POSIX-Zeit - eine
  UTC-Skala ohne Schaltsekunden (jeder Tag hat genau 86400 s).
* Auflösung: Werte liegen bei ca. 6.4e10 s; ein float64 hat dort eine
  Auflösung von ca. 8 Mikrosekunden.

Behobene Fehler der Vorgängerversion
------------------------------------
1. Falsche Schaltjahresregel ``(J%4==0 or J%400==0) and J%100!=0``:
   das Jahr 2000 (und 1600, 2400) wurde als Gemeinjahr gezählt.
2. Bei Listen wurde der Jahres-Offset nur aus dem frühesten Jahr der Liste
   berechnet und für *alle* Elemente verwendet - über einen Jahreswechsel
   hinweg sprang die Zeit dadurch um ein Jahr zurück.
3. Das Ergebnis wurde sortiert (``sort(temp)``) und passte dadurch nicht
   mehr zur Reihenfolge der Eingabe.
4. Multiprocessing-Pool: stürzte auf Rechnern mit nur einem physischen Kern
   ab (``Pool(processes=0)``), lieferte bei großen Datenmengen
   ``TimeoutError`` (``res.get(timeout=2)``), brach bei Listen mit weniger
   Elementen als CPU-Kernen ab (leere Teil-Arrays -> ``ValueError`` in
   ``min()``) und funktionierte nur, wenn
   das Modul exakt unter dem Namen ``num2date20time`` importiert wurde.
   Die Berechnung ist jetzt vektorisiert (numpy) und um Größenordnungen
   schneller als der Pool.
5. Der Modul-Docstring versprach Schaltsekunden, die nie berechnet wurden.

Öffentliche Funktionen
----------------------
``is_leap_year(year)``             Schaltjahr? (skalar oder Array)
``days_in_month(year, month)``     Tage im Monat
``date_to_zerotime(t)``            Zeitpunkt(e) -> zerotime [s]
``zerotime_to_date(z)``            zerotime [s] -> ``datetime`` (UTC, naiv);
                                   ``as_datetime64=True`` -> numpy.datetime64
                                   (auch für das Jahr 0)
``NUM2DATE20TIME(t)``              rückwärtskompatibler Name für
                                   ``date_to_zerotime`` (liefert immer ein
                                   ``numpy.ndarray``, wie bisher)
``STAMPTODATE(z)``                 rückwärtskompatibler Name für
                                   ``zerotime_to_date``

Beispiel
--------
>>> import datetime
>>> date_to_zerotime(datetime.datetime(2000, 3, 1)) - date_to_zerotime(datetime.datetime(2000, 2, 28))
172800.0
>>> zerotime_to_date(date_to_zerotime(datetime.datetime(2024, 2, 29, 23, 59, 59, 500000)))
datetime.datetime(2024, 2, 29, 23, 59, 59, 500000)
>>> import numpy
>>> date_to_zerotime(numpy.datetime64('0000-01-01T00:00:00'))
0.0
>>> date_to_zerotime(datetime.datetime(1, 1, 1))
31622400.0
>>> print(zerotime_to_date(0.0, as_datetime64=True))
0000-01-01T00:00:00.000000
"""
import datetime as _dt

import numpy as np

__all__ = ['is_leap_year', 'days_in_month', 'date_to_zerotime',
           'zerotime_to_date', 'NUM2DATE20TIME', 'STAMPTODATE',
           'SECONDS_PER_DAY']

SECONDS_PER_DAY = 86400

# Tage vor dem 1. des Monats (Index 0 = Januar) in einem Gemeinjahr
_DAYS_BEFORE_MONTH = np.array([0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334],
                              dtype=np.int64)
_DAYS_IN_MONTH = np.array([31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31], dtype=np.int64)

# Tagesnummer (siehe Docstring) des 1970-01-01, Ursprung von numpy.datetime64
_DAYNUMBER_1970 = 719528


def is_leap_year(year):
    """Gregorianische Schaltjahresregel (4/100/400). Skalar oder Array."""
    year = np.asarray(year, dtype=np.int64)
    leap = (year % 4 == 0) & ((year % 100 != 0) | (year % 400 == 0))
    return bool(leap) if leap.ndim == 0 else leap


def days_in_month(year, month):
    """Anzahl Tage im Monat ``month`` (1-12) des Jahres ``year``."""
    year = np.asarray(year, dtype=np.int64)
    month = np.asarray(month, dtype=np.int64)
    days = _DAYS_IN_MONTH[month - 1] + ((month == 2) & is_leap_year(year))
    return int(days) if days.ndim == 0 else days


def _days_before_year(year):
    """Anzahl Tage aller vollen Jahre 0 .. year-1 (gregorianisch; das
    Jahr 0 ist ein Schaltjahr). Die Brüche zählen die Schaltjahre in
    [0, year-1]."""
    y = np.asarray(year, dtype=np.int64)
    return 365 * y + (y + 3) // 4 - (y + 99) // 100 + (y + 399) // 400


def _to_datetime64(t):
    """Beliebige Zeitangabe(n) -> 1-D numpy.datetime64[us]-Array (UTC)."""
    def _naive_utc(d):
        if isinstance(d, _dt.datetime) and d.tzinfo is not None:
            d = d.astimezone(_dt.timezone.utc).replace(tzinfo=None)
        return d

    if isinstance(t, np.ndarray) and np.issubdtype(t.dtype, np.datetime64):
        return np.atleast_1d(t).astype('datetime64[us]').ravel()
    items = np.atleast_1d(np.asarray(t, dtype=object)).ravel()
    out = np.empty(items.shape, dtype='datetime64[us]')
    for i, d in enumerate(items):
        if isinstance(d, np.datetime64):
            out[i] = d.astype('datetime64[us]')
        elif isinstance(d, _dt.datetime):
            out[i] = np.datetime64(_naive_utc(d), 'us')
        elif isinstance(d, _dt.date):
            out[i] = np.datetime64(_dt.datetime(d.year, d.month, d.day), 'us')
        else:
            raise TypeError('Unsupported time value {!r} ({}); use datetime.datetime '
                            'or numpy.datetime64'.format(d, type(d).__name__))
    return out


def date_to_zerotime(t):
    """
    Zeitpunkt(e) in zerotime-Sekunden umrechnen.

    Parameters
    ----------
    t : datetime.datetime | datetime.date | numpy.datetime64 | Liste/Array davon

    Returns
    -------
    float für einen skalaren Eingabewert, sonst ``numpy.ndarray`` (float64)
    in derselben Reihenfolge und Form wie die Eingabe.
    """
    scalar = np.ndim(t) == 0 and not isinstance(t, (list, tuple))
    shape = np.shape(t)
    d64 = _to_datetime64(t)

    # Kalenderbestandteile explizit bestimmen
    year = d64.astype('datetime64[Y]').astype(np.int64) + 1970
    month = d64.astype('datetime64[M]').astype(np.int64) % 12 + 1
    day = (d64.astype('datetime64[D]') - d64.astype('datetime64[M]')).astype(np.int64) + 1
    usec_of_day = (d64 - d64.astype('datetime64[D]')).astype(np.int64)

    # Tagesnummer nach gregorianischen Schaltregeln
    daynumber = (_days_before_year(year)
                 + _DAYS_BEFORE_MONTH[month - 1]
                 + ((month > 2) & is_leap_year(year))
                 + (day - 1))
    zerotime = daynumber.astype(np.float64) * SECONDS_PER_DAY + usec_of_day / 1e6

    if scalar:
        return float(zerotime[0])
    return zerotime.reshape(shape) if shape else zerotime


def zerotime_to_date(z, as_datetime64=False):
    """
    zerotime-Sekunden -> ``datetime.datetime`` (UTC, ohne tzinfo).

    Mikrosekunden werden gerundet. Skalar -> ein ``datetime``;
    Array/Liste -> ``numpy.ndarray`` (dtype=object) mit ``datetime``-Objekten.

    ``as_datetime64=True`` liefert stattdessen ``numpy.datetime64[us]``; damit
    sind auch Zeitpunkte im Jahr 0 (``z < 31622400``) darstellbar, die
    Python-``datetime`` nicht kennt.
    """
    scalar = np.ndim(z) == 0
    zarr = np.atleast_1d(np.asarray(z, dtype=np.float64))
    days = np.floor(zarr / SECONDS_PER_DAY)
    rest = zarr - days * SECONDS_PER_DAY            # exakt, keine Auslöschung
    usec = ((days.astype(np.int64) - _DAYNUMBER_1970) * SECONDS_PER_DAY * 10**6
            + np.round(rest * 1e6).astype(np.int64))
    d64 = usec.astype('datetime64[us]')
    if as_datetime64:
        return d64[0] if scalar else d64.reshape(np.shape(z))
    dates = d64.astype(object)
    if not all(isinstance(d, _dt.datetime) for d in dates):
        raise OverflowError('zerotime outside the range of datetime.datetime '
                            '(0001-01-01 .. 9999-12-31); use as_datetime64=True')
    if scalar:
        return dates[0]
    return dates.reshape(np.shape(z))


def NUM2DATE20TIME(isodatetuple):
    """Rückwärtskompatibel: wie ``date_to_zerotime``, liefert aber immer ein
    ``numpy.ndarray`` (0-dimensional bei skalarer Eingabe) - wie die alte Version,
    jedoch **unsortiert** (Reihenfolge der Eingabe bleibt erhalten)."""
    return np.asarray(date_to_zerotime(isodatetuple), dtype=np.float64)


def STAMPTODATE(zerotime):
    """Rückwärtskompatibel: Umkehrung von ``NUM2DATE20TIME``."""
    return zerotime_to_date(zerotime)


if __name__ == '__main__':
    import doctest
    import sys
    result = doctest.testmod(verbose=False)
    if result.failed:
        sys.exit(1)
    print('doctests ok')
