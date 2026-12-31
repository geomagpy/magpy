#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
mr.py -- MultiRead: einheitlicher Leser für geomagnetische Zeitreihen
=====================================================================

Version 3.2 (Refactoring von MR V2.0, auf geomagpy aufbauend)

Das Modul stellt die Klasse :class:`MR` bereit. Sie liest Zeitreihen aus
unterschiedlichen Quellen und gibt sie immer in derselben Form zurück::

    zerotime : numpy.ndarray, shape (n,)
        Zeitstempel in Sekunden auf der gregorianischen "zerotime"-Skala
        (siehe Modul ``num2date20time``).
    data     : numpy.ndarray, shape (Kanäle, n)
        Messwerte, eine Zeile pro Kanal/Spalte.

Seit V3.1 übernimmt **geomagpy** alles, was es bereits kann: Dateien lesen
und Formate erkennen (``read``), Zusammenfügen (``append_streams``),
Zuschneiden (``trim``), Duplikate/Sortierung, Flags, INTERMAGNET-Filter,
LEMI-Kompensation (``compensation``), äquidistantes Neuabtasten mit
Lückenerkennung (``resample``) und den Datenbankzugriff. ``mr.py`` enthält
nur noch, was magpy nicht abdeckt:

* die Suche nach Tagesdateien in Unterordnern (``magpy.read`` sucht nicht
  rekursiv) und die Zuordnung mehrerer Sensoren über Dateinamen-Präfixe,
* Parser für Textformate, die magpy nicht (richtig) erkennt: WIK-LEMI025-txt,
  Tihany ``.scT``, Fürstenfeldbruck ``.MAS`` und PicoLog,
* MiniSEED über obspy,
* die Supergradiometer-Logik (3 Sensor-Tripel, Sensorpositionen) und
  **das gemeinsame Zeitraster mehrerer Sensoren: dafür hat magpy kein
  1:1-Gegenstück** (``merge_streams``, ``subtract_streams``, ``timerange``
  decken nur Teile ab). mr.py kombiniert ``resample(period)`` je Sensor mit
  dem Beschneiden auf den gemeinsamen Zeitbereich,
* die Umrechnung auf zerotime,
* einheitliche Magnetfeld-Einheiten (Option ``unit``, Standard nT).

Einheiten
---------
Alle Magnetfeldwerte werden in derselben Einheit ausgegeben, gewählt mit
``unit='nT'`` (Standard), ``'pT'`` oder ``'T'`` (SI). Die Quelldaten sind in
nT, nur ``GradRead``/``AbsRead``/``dBGrad`` (GP20S3) liefern pT (``MR.SOURCE_UNIT``).
Nicht-magnetische Spalten (Temperatur, Winkel, Kp) bleiben unverändert;
PicoLog liefert V bzw. mit ``distances`` V/m, MiniSeed Counts bzw. V. Die
Einheit jeder Ausgabezeile steht in ``DataUnits``.

Unterstützte Quellen (``sensortype``)
-------------------------------------
============== ===================================== =======================
sensortype     Daten                                 Methode
============== ===================================== =======================
GradRead       GP20S3-Gradiometer, Tripel NS/EW/V    ``read_gradiometer``
AbsRead        GP20S3, wählbare Tripel/Spalten       ``AbsRead``
GFZKpRead      Kp-Index des GFZ Potsdam              ``read_kp``
WICDefDataRead definitive Daten Conrad-Obs. (WIC)    ``read_wic_definitive``
MiniSeed       MiniSEED-Daten (obspy)                ``read_miniseed``
IAGAtxt        IAGA, Thule, Tihany, FUR, LEMI025-txt ``read_ascii``
mpascii        MagPy-ASCII-Dateien                   ``read_ascii``
picologtxt     Spannungsmessung mit PicoLog          ``read_picolog``
dBGrad         Supergradiometer aus MySQL            ``read_db_gradiometer``
mpstream       vorhandener magpy ``DataStream``      ``read_stream``
============== ===================================== =======================

Seit V3.2 entfallen ``VarioRead`` (LEMI036/LEMI025), ``G823A``,
``GSM90``/``GSM19`` und ``dBVario``: diese Daten liest magpy direkt
(``magpy.stream.read`` inkl. ``DataStream.compensation(skipdelta=False)``
für die LEMI-Kompensation (``DataDeltaValues`` und danach Abzug von
``DataCompensationX/Y/Z`` x 1000 nT) und ``use_sectime`` bei schlechtem GPS, bzw.
``magpy.core.database.DataBank.read`` für die MySQL-Tabellen). Ein so
gelesener Stream lässt sich über ``sensortype='mpstream'`` weiterverarbeiten
(siehe Beispiel).

Gemeinsamer Ablauf
------------------
Jeder Leser erzeugt zuerst einen magpy ``DataStream`` und gibt ihn an
dieselbe Kette weiter::

    Dateien finden -> magpy.read bzw. eigener Parser -> append_streams
      -> (flags, filter) -> trim (wie magpy: endtime ausgeschlossen)
      -> removeduplicates/sorting
      -> resample(period) -> Spalten wählen -> zerotime

Abhängigkeiten
--------------
geomagpy (2.x empfohlen, 1.x mit Einschränkungen), numpy; obspy nur für
MiniSeed; matplotlib nur für magpy-1-Zeitspalten.

Beispiel
--------
>>> from mr import MR                                         # doctest: +SKIP
>>> import datetime as dt
>>> from magpy.stream import read
>>> lemi = read('/data/lemi/LEMI036_1_0002_2019-08-24.cdf').compensation(skipdelta=False)
>>> reader = MR(starttime=dt.datetime(2019, 8, 24),
...             endtime=dt.datetime(2019, 8, 24, 1),
...             sensortype='mpstream', data=lemi, ColList=['x', 'y', 'z'])
>>> zerotime, data = reader.GetData()
>>> reader.datetime[0], reader.DataColNames, reader.stationinfo
"""
import logging
import os
import re
import sys
from datetime import datetime, timedelta
from fnmatch import fnmatch

import numpy as np

try:
    from .num2date20time import date_to_zerotime, zerotime_to_date
except ImportError:
    from num2date20time import date_to_zerotime, zerotime_to_date

__all__ = ['MR', 'MRError', 'calendar_days', 'parse_text_file', 'arrays_to_stream']
__version__ = '3.2'

log = logging.getLogger('mr')
if not log.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter('%(name)s %(levelname)s: %(message)s'))
    log.addHandler(_h)
log.setLevel(logging.WARNING)

# --------------------------------------------------------------------------
# Konstanten
# --------------------------------------------------------------------------
mue0 = 4.0e-7 * np.pi
pico = 1e-12
nano = 1e-9
#: Faktor zur Umrechnung nach Tesla
UNIT_FACTOR = {'T': 1.0, 'nT': 1e-9, 'pT': 1e-12}
#: magpy-Spalten, die ohne Einheitenangabe als Magnetfeld gelten
MAGNETIC_KEYS = ('x', 'y', 'z', 'f', 'dx', 'dy', 'dz', 'df')
micro = 1e-6
trafofacE = 1e-6        # Volt / Digit (MiniSeed)
eledist = 60.0          # Elektrodenabstand [m], sofern beide gleich sind

# --------------------------------------------------------------------------
# Abhängigkeiten
# --------------------------------------------------------------------------
try:                                    # nur für MiniSeed
    from obspy import read as opread, Stream, UTCDateTime
    HAVE_OBSPY = True
except ImportError:                     # pragma: no cover
    HAVE_OBSPY = False


def _import_magpy():
    """magpy-``stream``-Modul laden. Bevorzugt eine lokale (angepasste)
    ``stream.py`` im übergeordneten ``magpy``-Verzeichnis dieser Datei, sonst
    das installierte ``magpy.stream``. Liefert (stream_modul, version)."""
    here = os.path.dirname(os.path.abspath(__file__))
    idx = here.rfind('magpy')
    local = here[:idx + 5] if idx >= 0 else None
    if local and os.path.isfile(os.path.join(local, 'stream.py')):
        sys.path.insert(0, local)
        try:
            import stream as mpstream     # noqa: E402  (lokale magpy-Kopie)
        finally:
            sys.path.remove(local)
    else:
        from magpy import stream as mpstream
    version = str(getattr(mpstream, 'magpyversion', None)
                  or getattr(sys.modules.get('magpy'), '__version__', '1'))
    return mpstream, version


mpstream, magpyversion = _import_magpy()
log.disabled = False      # magpy (logging.config) deaktiviert bereits angelegte Logger
magpyver = '2' if magpyversion.startswith('2') else '1'
read, DataStream = mpstream.read, mpstream.DataStream


class MRError(Exception):
    """Fehler beim Lesen/Verarbeiten von Daten in :class:`MR`."""


# ==========================================================================
# Kleine Hilfsfunktionen
# ==========================================================================
def _as_list(value):
    """None -> [], str -> [str], iterierbar -> list."""
    if value is None:
        return []
    if isinstance(value, (str, bytes)):
        return [value]
    return list(value)


def calendar_days(start, end):
    """Alle Kalendertage (``datetime.date``) von ``start`` bis ``end`` inkl."""
    if end < start:
        raise MRError('endtime ({}) is before starttime ({})'.format(end, start))
    d0 = start.date() if isinstance(start, datetime) else start
    d1 = end.date() if isinstance(end, datetime) else end
    return [d0 + timedelta(days=i) for i in range((d1 - d0).days + 1)]


_DATE_SUFFIX = re.compile(r'((?:19|20)\d{2}([-_]?)(?:0[1-9]|1[0-2])\2(?:0[1-9]|[12]\d|3[01]))[_-]?$')


#: vollständiges Datum irgendwo im Text (YYYYMMDD, YYYY-MM-DD, YYYY_MM_DD)
_DATE_ANYWHERE = re.compile(r'(?<!\d)(?:19|20)\d{2}[-_.]?(?:0[1-9]|1[0-2])[-_.]?(?:0[1-9]|[12]\d|3[01])(?!\d)')


def is_filename_filter(srcstr):
    """True, wenn ``SrcStr`` als reiner Dateinamen-Filter gilt: er enthält
    einen Platzhalter (``*``, ``?``) oder ein vollständiges Datum. Dann wird
    **nur** nach Dateien gesucht, deren Name dazu passt; das Datum aus
    ``starttime``/``endtime`` wird nicht mehr in das Suchmuster eingesetzt.

    >>> is_filename_filter('GP20S3*2017-08-15'), is_filename_filter('LEMI036_1_0002_')
    (True, False)
    """
    s = srcstr if isinstance(srcstr, str) else ''
    return '*' in s or '?' in s or bool(_DATE_ANYWHERE.search(s))


def _strip_date_suffix(prefix):
    """Ein angehängtes Datum (YYYY-MM-DD / YYYYMMDD) vom Suchstring entfernen,
    damit ``SrcStr`` mit oder ohne Datum angegeben werden kann."""
    m = _DATE_SUFFIX.search(prefix)
    return prefix[:m.start(1)] if m else prefix


def _times_to_zerotime(times):
    """magpy-Zeitspalte -> zerotime. Unterstützt datetime/datetime64 (magpy 2)
    und matplotlib-datenum-Floats (magpy 1)."""
    times = np.asarray(times)
    if times.size and isinstance(times.flat[0], (float, int, np.floating, np.integer)):
        from matplotlib.dates import num2date
        times = num2date(times.astype(float))
    return np.asarray(date_to_zerotime(times), dtype=float)


#: Zeitstempel in Dateinamen, genaueste Form zuerst. Trenner: _ - . : T oder nichts.
_FILENAME_STAMPS = [re.compile(p) for p in (
    r'(?<!\d)(\d{4})[-_.]?(\d{2})[-_.]?(\d{2})[-_T ]?(\d{2})[-_.:]?(\d{2})[-_.:]?(\d{2})(?!\d)',
    r'(?<!\d)(\d{4})[-_.]?(\d{2})[-_.]?(\d{2})[-_T ]?(\d{2})[-_.:]?(\d{2})(?!\d)',
    r'(?<!\d)(\d{4})[-_.]?(\d{2})[-_.]?(\d{2})(?!\d)',
)]


def _start_from_filename(name):
    """Ersten gültigen Zeitpunkt (Datum, optional Uhrzeit) aus einem
    Dateinamen lesen, sonst ``None``. Ungültige Ziffernfolgen (z.B. Sekunde
    60 oder eine Seriennummer) werden übersprungen statt einen Fehler
    auszulösen.

    >>> _start_from_filename('PLog_2016_02_01_103000.txt')
    datetime.datetime(2016, 2, 1, 10, 30)
    >>> _start_from_filename('wik_20160201_1030.txt')
    datetime.datetime(2016, 2, 1, 10, 30)
    >>> _start_from_filename('picolog_0815_999999.txt') is None
    True
    """
    for pattern in _FILENAME_STAMPS:
        for m in pattern.finditer(name):
            try:
                t = datetime(*map(int, m.groups()))
            except ValueError:
                log.warning('%s: %r is not a valid date/time, ignored', name, m.group(0))
                continue
            if 1900 <= t.year <= 2200:
                return t
    return None


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return np.nan


def arrays_to_stream(times, values, columns, header=None):
    """
    Arrays in einen magpy ``DataStream`` packen, damit eigene Parser dieselbe
    magpy-Kette (trim, resample, ...) nutzen können.

    Spaltennamen, die keine magpy-KEYLIST-Schlüssel sind, werden der Reihe
    nach auf ``var1`` .. ``var5`` gelegt; der Originalname steht dann in
    ``header['col-varN']``.
    """
    stream = DataStream()
    keys = stream.KEYLIST
    arr = [np.asarray([]) for _ in keys]
    times = list(times)
    if magpyver == '1':
        from matplotlib.dates import date2num
        arr[0] = np.asarray(date2num(times), dtype=float)
    else:
        arr[0] = np.asarray(times, dtype=object)
    values = np.asarray(values, dtype=float).reshape(len(times), -1)
    free = iter(['var1', 'var2', 'var3', 'var4', 'var5'])
    hdr = dict(header or {})
    for i, name in enumerate(columns):
        key = name if name in keys and name not in ('time', 'sectime') else next(free)
        arr[keys.index(key)] = values[:, i]
        hdr.setdefault('col-' + key, name)
    stream.ndarray = np.asarray(arr, dtype=object)
    stream.header.update(hdr)
    return stream


# ==========================================================================
# Parser für Textformate, die magpy nicht (richtig) liest.
# Jeder liefert dict(times=[datetime], values=(n, ncol), columns=[...], header={})
# IAGA-2002 und MagPy-ASCII liest magpy.read selbst (siehe parse_text_file).
# ==========================================================================
def _parse_lemi025_txt(lines, filename=None):
    """WIK-LEMI025-Textexport, eine Zeile pro Messung, durch Leerzeichen
    getrennt: ``YYYY MM DD hh mm ss[.fff] X Y Z [weitere Spalten]``.
    Gelesen werden nur X, Y, Z (Spalten 7-9). magpy erkennt LEMI-Text nur mit
    genau 13 Spalten (``isLEMIHF``), daher eigener Parser."""
    times, values = [], []
    for line in lines:
        tok = line.split()
        if len(tok) < 9 or not tok[0].isdigit():
            continue
        times.append(datetime(int(tok[0]), int(tok[1]), int(tok[2]), int(tok[3]),
                              int(tok[4])) + timedelta(seconds=float(tok[5])))
        values.append([_to_float(v) for v in tok[6:9]])
    return dict(times=times, values=np.array(values, dtype=float).reshape(-1, 3),
                columns=['x', 'y', 'z'], header={'SensorID': 'WIK-LEMI025'})


def _parse_hms_xyz(lines, filename=None):
    """Tagesdateien des ungarischen Observatoriums Tihany (IAGA-Code THY),
    Endung ``.scT``: Kopfzeile ``%hh %mm %ss X Y Z``, danach Zeilen
    ``hh mm ss X Y Z``. Das Datum steht nur im Dateinamen, Muster
    ``MONDDYY`` (z.B. ``JAN0120.scT`` = 1.1.2020). magpy ordnet diese Dateien
    einem falschen Format zu, daher eigener Parser."""
    head = lines[0].split()
    idx = [i for i, c in enumerate(head) if not c.startswith('%')]
    columns = [head[i].lower() for i in idx]
    base = os.path.splitext(os.path.basename(filename or ''))[0]
    try:
        day = datetime.strptime(base[:7].upper(), '%b%d%y')
    except ValueError:
        raise MRError('Cannot derive date from file name {!r} (expected e.g. JAN0120.scT)'
                      .format(filename))
    times, values = [], []
    for line in lines[1:]:
        tok = line.split()
        if len(tok) < len(head):
            continue
        times.append(day + timedelta(hours=int(tok[0]), minutes=int(tok[1]),
                                     seconds=float(tok[2])))
        values.append([_to_float(tok[i]) for i in idx])
    return dict(times=times, values=np.array(values, dtype=float).reshape(-1, len(columns)),
                columns=columns, header={'SensorID': 'THY', 'StationIAGAcode': 'THY',
                                         'StationName': 'Tihany'})


#: FUR-Spaltenkopf (erstes Zeichen) -> (magpy-Schlüssel, Name, Einheit)
FUR_COLUMNS = {
    'D': ('var1', 'D', 'arcmin'),          # Deklination in Bogenminuten
    'H': ('var2', 'H', 'nT'),
    'Z': ('z', 'Z', 'nT'),
    'F': ('f', 'F_GSM', 'nT'),             # gemessene Totalintensität GSM90
    'r': ('var3', 'F_calc', 'nT'),         # sqrt(H^2 + Z^2)
    'd': ('df', 'F_diff', 'nT'),           # F_calc - F_GSM
    'x': ('x', 'X', 'nT'),                 # cos(D) * H
    'y': ('y', 'Y', 'nT'),                 # sin(D) * H
    'i': ('var4', 'I', 'deg'),             # Inklination arctan(Z/H)
    'T': ('t1', 'T_house', 'degC'),        # Temperatur Variationshaus
}


def _parse_fur_mas(lines, filename=None):
    """Observatorium Fürstenfeldbruck (FUR), Sekundendaten ``.MAS``.

    Aufbau (Beispiel ``FR20140209.MAS``)::

        01x:,DateiName   :,FR20140209.MAS, berechnet, FR090214.SEK, ...
        02 : Standort    :,N=48°09.90', E=11°16.60', Höhe=572,
        ...                                   (49 nummerierte Kopfzeilen)
        ST hh:mm:ss DDDDD.DD HHHHH.HH ZZZZZ.ZZ FFFFF.FF rrrrr.rr ddddd.dd ...
        FR 00:00:00   156.36 20959.80 43422.63    30.98 48216.57-48185.59 ...

    * Die Zeile mit ``XXYYYYMMDD.MAS`` liefert Datum und Stationskürzel XX
      (``FR``); eine Datei kann mehrere solcher Tagesblöcke enthalten.
    * Datenzeilen beginnen mit XX, die Uhrzeit ``hh:mm:ss`` ist UTC.
    * Feste Spaltenbreite: Zellen werden an den Leerzeichen der ``ST``-Zeile
      getrennt, weil Werte mit negativem Vorzeichen direkt aneinander stoßen
      (``48216.57-48185.59``).
    * Spalten -> magpy-Schlüssel siehe ``FUR_COLUMNS``: x, y, z, f liegen
      damit wie bei anderen Observatorien in x, y, z, f; D [arcmin], H,
      F_calc, I [deg] in var1-var4, F_diff in df, Haustemperatur in t1.
    * Das GSM90 tastet nur mit 0.2 Hz ab; in den Sekunden dazwischen steht in
      F ein Platzhalter (z.B. 30.98) und F_diff ist dort ohne Bedeutung. Die
      Rohwerte werden unverändert übernommen (bewusst kein Filter).
    """
    header_lines, times, values = [], [], []
    day, abbr, cuts, time_col, cols = None, None, None, None, []
    for line in lines:
        pos = line.rfind('.MAS')
        if pos > 0 and not (abbr and line.startswith(abbr)):
            day = datetime.strptime(line[pos - 8:pos], '%Y%m%d')
            abbr = line[pos - 10:pos - 8]
            header_lines.append(line)
            continue
        if abbr and cuts and line.startswith(abbr):
            cells = [line[a:b] for a, b in zip(cuts[:-1], cuts[1:])]
            try:
                hh, mm, ss = cells[time_col].strip().split(':')
            except (IndexError, ValueError, TypeError):
                continue
            times.append(day + timedelta(hours=int(hh), minutes=int(mm), seconds=float(ss)))
            values.append([_to_float(cells[i]) if i < len(cells) else np.nan for i, _ in cols])
            continue
        header_lines.append(line)
        if line.startswith('ST '):
            cuts = [0] + [i for i, ch in enumerate(line) if ch == ' '] + [len(line)]
            time_col, cols = None, []
            for i, name in enumerate(line.split(' ')):
                if name.startswith('hh'):
                    time_col = i
                elif name and name[0] in FUR_COLUMNS:
                    cols.append((i, FUR_COLUMNS[name[0]]))
    keys = [c[1][0] for c in cols]
    vals = np.array(values, dtype=float).reshape(-1, len(keys))
    hdr = {'SensorID': 'FUR', 'StationIAGAcode': 'FUR', 'StationName': 'Fuerstenfeldbruck',
           'DataComments': ' | '.join(header_lines[:3])}
    for _, (key, name, unit) in cols:
        hdr['col-' + key] = name
        hdr['unit-col-' + key] = unit
    return dict(times=times, values=vals, columns=keys, header=hdr)


def _detect_own_format(first_line):
    """Eigenen Parser wählen, oder None -> magpy.read übernimmt."""
    if 'IAGA-2002' in first_line or 'MagPy' in first_line:
        return None                                     # kann magpy
    if first_line.startswith('%hh %mm %ss'):
        return _parse_hms_xyz
    if first_line.rfind('.MAS') > 0:
        return _parse_fur_mas
    if first_line[:2] == '20' or first_line.rstrip().endswith(('1 65', '1 60', '1 80')):
        return _parse_lemi025_txt
    return None


def parse_text_file(filename):
    """Textdatei lesen: eigene Formate über die Parser oben, alles andere
    (IAGA-2002, MagPy-ASCII, ...) über ``magpy.read``. Liefert einen
    ``DataStream``."""
    try:
        with open(filename, encoding='utf-8') as fh:
            lines = fh.read().splitlines()
    except UnicodeDecodeError:
        with open(filename, encoding='latin-1') as fh:
            lines = fh.read().splitlines()
    if not lines:
        raise MRError('Empty file: {}'.format(filename))
    parser = _detect_own_format(lines[0])
    if parser is None:
        stream = read(filename)
        if stream is None or len(stream) == 0:
            raise MRError('magpy could not read {} (first line: {!r})'.format(
                filename, lines[0][:60]))
        return stream
    res = parser(lines, filename)
    return arrays_to_stream(res['times'], res['values'], res['columns'], res['header'])


# ==========================================================================
# Die Leserklasse
# ==========================================================================
class MR:
    """
    MultiRead -- liest Zeitreihen verschiedener Quellen in ein einheitliches
    Format ``(zerotime, data)``.

    Parameters
    ----------
    starttime, endtime : datetime.datetime
        Zeitbereich (UTC). Wie bei magpy ``trim``: ``starttime`` wird
        eingeschlossen, ``endtime`` **ausgeschlossen** (``start <= t < end``).
        Optional für ``mpstream`` und wenn ``SrcStr`` ein Dateinamen-Filter
        ist (dann wird nicht beschnitten, wenn beide fehlen).
    sensortype : str
        Art der Quelle, siehe ``MR.SENSORTYPES`` bzw. Modul-Docstring.
    path : str
        Basisverzeichnis; wird rekursiv nach passenden Dateien durchsucht.
    SrcStr : str | list[str]
        Dateinamens-Präfix bzw. Suchstring (Sensorname). Zwei Arten:

        * **Präfix** ohne ``*``/``?`` und ohne Datum (z.B. ``'LEMI036_1_0002_'``,
          ``'wic'``): gesucht werden die Tagesdateien ``<Präfix><Datum>`` für
          alle Tage von ``starttime`` bis ``endtime``.
        * **Dateinamen-Filter** mit ``*`` (beliebig viele Zeichen), ``?`` (ein
          Zeichen) oder einem vollständigen Datum (z.B.
          ``'GP20S3*2017-08-15'``, ``'PLog*2016_02_0?'``): gelesen werden
          **genau** die Dateien unter ``path``, deren Dateiname dazu passt
          (Ordnernamen zählen nicht); es wird kein Datum aus
          ``starttime``/``endtime`` eingesetzt. ``starttime``/``endtime`` sind
          dann optional und beschneiden nur noch die gelesenen Daten.
 Standardwerte siehe
        ``MR.DEFAULT_SEARCH``. Für ``picologtxt``: es werden nur Dateien
        gelesen, deren **Dateiname** diesen Text enthält (Groß-/Kleinschreibung
        beachtet), z.B. ``SrcStr='2016_02_01'``. Platzhalter: ``*`` beliebig
        viele Zeichen, ``?`` genau ein Zeichen, z.B. ``'PLog*2016_02_0?'``.
    channels : str | list[str]
        Dateiendung (``'bin'``, ``'cdf'``, ``'dsec.sec'`` ...) bzw. bei
        MiniSeed Teilstrings der Kanaldateien (``''`` = alle). Default ``'bin'``.
    ColList : list[str]
        Zu lesende magpy-Spalten (z.B. ``['x', 'y', 'z']``); leer = alle
        numerischen Spalten, die nicht ausschließlich NaN enthalten.
    TrF, TrFVal : bool, float
        MiniSeed: Volt/Digit-Faktor anwenden (Default 1e-6).
    ApplyFlags, flagpath : bool, str
        magpy-Flags aus ``flagpath`` anwenden.
    InterMagFilter : bool
        magpy-Filter nach INTERMAGNET-Empfehlung anwenden (``stream.filter()``).
    data : magpy.stream.DataStream
        Eingabestream für ``sensortype='mpstream'``.
    hostip, usr, pw, db : str
        MySQL-Zugang für ``dBGrad``.
    db_fallback_hosts : sequence of str
        Hosts, die nacheinander probiert werden, wenn ``hostip`` nicht
        erreichbar ist (Default wie bisher: Backup-Server, dann localhost).
    resample : bool | float
        True (Default): mit ``magpy.resample`` auf ein äquidistantes Raster mit
        der dominanten Abtastperiode legen (Lücken bleiben NaN).
        Zahl: diese Periode in Sekunden. False: Originalzeitstempel.
    sensposfile : str
        Pfad zu ``SuperGradPos.npy`` (Sensorpositionen der Gradiometer).
    unit : {'nT', 'pT', 'T'}
        Einheit aller Magnetfeldwerte in ``data`` (Standard ``'nT'``,
        ``'T'`` = SI). Gilt für alle Leser außer PicoLog, MiniSeed und Kp.
    triplets : list[str]
        Nur ``AbsRead``: zu lesende GP20S3-Tripel aus ``'NS'``, ``'EW'``,
        ``'V'`` (Standard alle).
    distances : sequence of 3 float
        Nur ``picologtxt``: Elektrodenabstand in m je Kanal; die Ausgabe ist
        dann V/m statt V.
    verbose : bool
        Fortschrittsmeldungen ausgeben.

    Attributes (nach ``GetData``)
    -----------------------------
    zerotime : ndarray (n,)        Zeitstempel [s], siehe num2date20time
    data : ndarray (Kanäle, n)     Messwerte
    datetime : ndarray (n,)        Zeitstempel als ``datetime`` (UTC)
    stream : DataStream            verarbeiteter magpy-Stream (nicht MiniSeed)
    DataColNames : list[str]       Namen der Zeilen von ``data``
    DataUnits : list[str]          Einheit jeder Zeile von ``data``
    stationinfo                    Sensor-/Stationsinformation
    HeaderInfo : list[tuple]       (Spalte, Name) aus dem Dateikopf
    sensname : list[tuple]         (Spalte, Einheit) aus dem Dateikopf
    sensPos : ndarray | None       Gradiometer-Sensorpositionen
    files : list[str]              tatsächlich gelesene Dateien
    """

    #: sensortype -> Name der Lesemethode
    SENSORTYPES = {
        'GradRead': 'read_gradiometer',
        'AbsRead': 'AbsRead',
        'GFZKpRead': 'read_kp',
        'WICDefDataRead': 'read_wic_definitive',
        'MiniSeed': 'read_miniseed',
        'IAGAtxt': 'read_ascii',
        'mpascii': 'read_ascii',
        'picologtxt': 'read_picolog',
        'dBGrad': 'read_db_gradiometer',
        'mpstream': 'read_stream',
    }

    #: entfernte sensortypes -> Hinweis auf den Ersatz
    _MAGPY_HINT = ('read the file with magpy.stream.read(...) (plus .compensation(skipdelta=False) '
                   'for LEMI) and pass it with sensortype="mpstream", data=stream')
    REMOVED_SENSORTYPES = {
        'SingleAbsRead': 'use sensortype="AbsRead" with triplets=["NS"] '
                         '(or "EW", "V") and ColList',
        'VarioRead': _MAGPY_HINT, 'G823A': _MAGPY_HINT,
        'GSM90': _MAGPY_HINT, 'GSM19': _MAGPY_HINT,
        'dBVario': 'read the table with magpy.core.database.DataBank(...).read(table) '
                   'and pass it with sensortype="mpstream", data=stream',
    }

    #: Standard-Suchstrings, falls kein ``SrcStr`` angegeben ist
    DEFAULT_SEARCH = {
        'GradRead': 'GP20S3', 'AbsRead': 'GP20S3',
        'GFZKpRead': 'gfzkp', 'WICDefDataRead': 'wic',
        'IAGAtxt': '', 'mpascii': '', 'picologtxt': '', 'MiniSeed': '',
    }

    #: Die drei Supergradiometer (Reihenfolge = Reihenfolge der Ausgabezeilen)
    GRADIOMETER_SENSORS = (('NS', 'GP20S3NS_012201_0001_'),
                           ('EW', 'GP20S3EW_111201_0001_'),
                           ('V', 'GP20S3V_911005_0001_'))

    DB_FALLBACK_HOSTS = ('138.22.188.191', '127.0.0.1')

    #: Einheit der Magnetfeldwerte in den Quelldaten. Alle anderen
    #: Magnetfeld-Quellen liefern nT; None = keine Magnetfelddaten (keine
    #: Umrechnung mit ``unit``).
    SOURCE_UNIT = {'GradRead': 'pT', 'AbsRead': 'pT', 'dBGrad': 'pT',
                   'GFZKpRead': None, 'MiniSeed': None, 'picologtxt': None}

    _MONTHS = ('JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN',
               'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC')

    # ------------------------------------------------------------------
    def __init__(self, starttime=None, endtime=None, sensortype=None, path='.',
                 SrcStr=None, channels='bin', ColList=None, TrF=False,
                 TrFVal=trafofacE, ApplyFlags=False, flagpath=None,
                 InterMagFilter=False, data=None, hostip=None, usr=None, pw=None,
                 db=None, db_fallback_hosts=DB_FALLBACK_HOSTS, resample=True,
                 sensposfile=None, unit='nT', distances=None, triplets=None,
                 verbose=False):
        if sensortype in self.REMOVED_SENSORTYPES:
            raise MRError('sensortype {!r} was removed: {}'.format(
                sensortype, self.REMOVED_SENSORTYPES[sensortype]))
        if sensortype not in self.SENSORTYPES:
            raise MRError('Unknown sensortype {!r}. Valid: {}'.format(
                sensortype, ', '.join(sorted(self.SENSORTYPES))))
        if sensortype == 'mpstream' and data is None:
            raise MRError('sensortype "mpstream" needs the keyword "data" (a DataStream)')
        if unit not in UNIT_FACTOR:
            raise MRError('unit must be one of {}'.format(sorted(UNIT_FACTOR)))
        if distances is not None and (len(distances) != 3
                                      or any(float(d) <= 0 for d in distances)):
            raise MRError('distances must be three positive values in metres')
        if ApplyFlags and not flagpath:
            raise MRError('ApplyFlags=True needs "flagpath"')
        if starttime is not None and endtime is not None and endtime < starttime:
            raise MRError('endtime is before starttime')
        if (sensortype != 'mpstream' and not is_filename_filter(SrcStr)
                and (starttime is None or endtime is None)):
            raise MRError('starttime and endtime are required (optional only for '
                          'mpstream or when SrcStr is a file name filter with * or a date)')

        self.starttime, self.endtime = starttime, endtime
        self.sensortype = sensortype
        self.path = os.path.abspath(path)
        self.SearchString = SrcStr if SrcStr is not None else self.DEFAULT_SEARCH.get(sensortype, '')
        self.filetype = channels
        self.ColList = list(ColList or [])
        self.trafofac, self.trafoval = bool(TrF), TrFVal
        self.ApplyFlags, self.flagpath = bool(ApplyFlags), flagpath
        self.InterMagFilter = bool(InterMagFilter)
        self.stream = data
        self.dbIP, self.dbUsr, self.dbPswd, self.dbName = hostip, usr, pw, db
        self.db_fallback_hosts = tuple(db_fallback_hosts or ())
        self.resample = resample
        self.sensposfile = sensposfile
        self.unit = unit
        self.triplets = list(triplets) if triplets else None
        self.distances = None if distances is None else [float(d) for d in distances]
        if verbose:
            log.setLevel(logging.INFO)

        # Ergebnisse
        self.zerotime = self.datetime = None
        self.data = data if sensortype == 'mpstream' else None   # rückwärtskompatibel
        self.sensPos = None
        self.stationinfo = None
        self.HeaderInfo, self.sensname, self.DataColNames = [], [], []
        self.DataUnits = []
        self.files = []
        self._all_files = None

    def __repr__(self):
        return 'MR(sensortype={!r}, starttime={}, endtime={}, path={!r})'.format(
            self.sensortype, self.starttime, self.endtime, self.path)

    # ==================================================================
    # Öffentliche Schnittstelle
    # ==================================================================
    def GetData(self):
        """Daten für ``sensortype`` lesen. Rückgabe: ``(zerotime, data)``."""
        reader = getattr(self, self.SENSORTYPES[self.sensortype])
        log.info('Reading %s from %s to %s', self.sensortype, self.starttime, self.endtime)
        reader()
        return self.zerotime, self.data

    @property
    def days(self):
        """Alle Kalendertage im Zeitbereich (für Dateinamensmuster)."""
        return calendar_days(self.starttime, self.endtime)

    def Positions(self):
        """Gauß-Krüger-Koordinaten der Supergradiometer-Sensoren aus
        ``SuperGradPos.npy`` (bisheriger Inhalt: Kurzname, Rechtswert,
        Hochwert, Höhe für N, S, NS, E, EW, W, TB, TA, B). None, falls nicht
        gefunden. Gesucht wird: ``sensposfile``, neben dem magpy-Ordner
        (bisheriger Ort), neben ``mr.py``, im Datenpfad."""
        here = os.path.dirname(os.path.abspath(__file__))
        idx = here.rfind('magpy')
        candidates = [self.sensposfile,
                      os.path.join(os.path.dirname(here[:idx].rstrip(os.sep)), 'SuperGradPos.npy')
                      if idx >= 0 else None,
                      os.path.join(here, 'SuperGradPos.npy'),
                      os.path.join(self.path, 'SuperGradPos.npy')]
        for cand in candidates:
            if cand and os.path.isfile(cand):
                return np.load(cand, allow_pickle=True)
        log.warning('SuperGradPos.npy not found - sensPos is None')
        return None

    # ------------------------------------------------------------------
    # Supergradiometer
    # ------------------------------------------------------------------
    def read_gradiometer(self, columns=None, triplets=None):
        """
        **Supergradiometer GEM Systems GP20S3** (sensortype ``GradRead``).

        Das GP20S3 ist ein Absolutfeld-Messgerät aus drei Sensor-Tripeln
        NS, EW und V. Jedes Tripel besteht aus drei Absolutfeld-Sensoren;
        seine Datei enthält die drei Absolutwerte und die drei daraus
        berechneten Differenzen (Gradienten) in pT. ``GradRead`` liest alle
        drei Tripel mit allen (bzw. den in ``ColList`` gewählten) Spalten;
        einzelne Tripel und Spalten liest :meth:`AbsRead`.
        Tagesdateien (magpy-Format)::

            <path>/**/GP20S3NS_012201_0001_YYYY-MM-DD.<channels>
            <path>/**/GP20S3EW_111201_0001_YYYY-MM-DD.<channels>
            <path>/**/GP20S3V_911005_0001_YYYY-MM-DD.<channels>

        (``channels`` z.B. ``'bin'`` oder ``'cdf'``). Alle magpy-Formate sind
        möglich, die Erkennung macht ``magpy.read``. Ist ``SrcStr`` kein
        Teilstring der Standardnamen, wird ``SrcStr`` für alle drei verwendet.

        Die pT-Werte werden in ``unit`` umgerechnet (Standard nT).

        **Gemeinsames Zeitraster (kein 1:1-Gegenstück in magpy):** jedes
        Tripel wird mit ``DataStream.resample(keys, period)`` auf dieselbe
        (gröbste) Abtastperiode gelegt und danach auf den gemeinsamen
        Zeitbereich beschränkt, siehe :meth:`_finish_multi`. ``data``-Zeilen: alle
        gewählten Spalten von NS, dann EW, dann V (``DataColNames`` z.B.
        ``NS_x``); ohne ``ColList`` also 3 x (3 Absolutwerte + 3 Differenzen).
        ``sensPos`` aus :meth:`Positions`.
        """
        columns = self.ColList if columns is None else columns
        sensors = self._gradiometer_sensors(triplets)
        streams = []
        for _, default in sensors:
            if self._filter_mode():              # SrcStr filtert, Sensorname trennt NS/EW/V
                files = self._find_substring_files(self.SearchString, '.' + self.filetype,
                                                   must_contain=default.rstrip('_'))
            else:
                prefix = default if self._use_default(default) else self.SearchString
                files = self._find_files(self._day_patterns(prefix, '%Y-%m-%d',
                                                            '.' + self.filetype))
            streams.append(self._prepare_stream(self._read_files(files)))
        self._finish_multi(streams, columns, sensors)
        self.sensPos = self.Positions()
        return self.zerotime, self.data

    def AbsRead(self):
        """
        **GP20S3-Absolutwerte, wählbare Tripel und Spalten** (sensortype
        ``AbsRead``, ersetzt das frühere ``SingleAbsRead``).

        * ``triplets``: welche Tripel gelesen werden, z.B. ``['NS']`` für ein
          einzelnes Tripel oder ``['NS', 'V']``; Standard alle drei.
        * ``ColList``: welche Spalten; Standard ``['x', 'y', 'z']``.

        Sonst wie :meth:`read_gradiometer` (pT -> ``unit``, gemeinsames
        Raster bei mehreren Tripeln). Beispiel: nur Spalte x des NS-Tripels::

            MR(sensortype='AbsRead', triplets=['NS'], ColList=['x'], ...)
        """
        return self.read_gradiometer(columns=self.ColList or ['x', 'y', 'z'],
                                     triplets=self.triplets)

    def _gradiometer_sensors(self, triplets):
        """Auswahl aus ``GRADIOMETER_SENSORS`` nach Tripel-Kürzel."""
        if not triplets:
            return self.GRADIOMETER_SENSORS
        labels = [label for label, _ in self.GRADIOMETER_SENSORS]
        unknown = [t for t in triplets if t not in labels]
        if unknown:
            raise MRError('Unknown triplets {}; valid: {}'.format(unknown, labels))
        return tuple(sp for sp in self.GRADIOMETER_SENSORS if sp[0] in triplets)

    # ------------------------------------------------------------------
    # Indizes und definitive Daten
    # ------------------------------------------------------------------
    def read_kp(self):
        """
        **Kp-Index des GFZ Potsdam** (sensortype ``GFZKpRead``): monatliche
        CDF-Dateien vom GFZ ``<SrcStr>YYYYMM.cdf`` (Standard ``gfzkp``,
        ``channels='cdf'``), z.B. ``gfzkp202001.cdf``, gelesen mit
        ``magpy.read``. Kp-Werte im 3-Stunden-Raster; welche magpy-Spalte Kp
        enthält, steht im Dateikopf (``HeaderInfo``).
        """
        files = self._select_files('%Y%m', '.' + self.filetype)
        return self._finish(self._prepare_stream(self._read_files(files)), self.ColList)

    def read_wic_definitive(self):
        """
        **Definitive Observatoriumsdaten des Conrad-Observatoriums (WIC)**:
        IAGA-2002-Tagesdateien ``wicYYYYMMDDd<ext>.<ext>`` mit ``channels``
        = ``'sec'`` (Sekundenwerte, ``wic20200101dsec.sec``) oder ``'min'``
        (Minutenwerte, ``wic20200101dmin.min``). Spalten x, y, z, f [nT];
        Fehlwerte (88888/99999) setzt magpy auf NaN. Definitive Daten haben
        keine Sensorangaben; ``stationinfo`` enthält daher SensorID,
        DataComments und IAGA-Code aus dem Header.
        """
        ext = self.filetype.lstrip('.')
        files = self._select_files('%Y%m%d', 'd{0}.{0}'.format(ext))
        return self._finish(self._prepare_stream(self._read_files(files)), self.ColList)

    # ------------------------------------------------------------------
    # Textdateien
    # ------------------------------------------------------------------
    def read_ascii(self):
        """
        **Textdateien verschiedener Observatorien** (sensortypes ``IAGAtxt``
        und ``mpascii``). Das Format wird je Datei an der ersten Zeile
        erkannt:

        ====================== ===================== ==========================
        Format                 erkannt an            gelesen von
        ====================== ===================== ==========================
        IAGA-2002              ``IAGA-2002`` im Kopf magpy.read
        MagPy-ASCII, Thule THL ``MagPy`` in Zeile 1  magpy.read
        WIK-LEMI025-txt        beginnt mit ``20``    ``_parse_lemi025_txt``
        Tihany (THY), .scT     ``%hh %mm %ss X Y Z`` ``_parse_hms_xyz``
        Fürstenfeldbruck (FUR) ``....MAS`` in Z. 1   ``_parse_fur_mas``
        ====================== ===================== ==========================

        Dateinamen: ``<SrcStr><YYYYMMDD><channels>`` oder
        ``<SrcStr><YYYY-MM-DD><channels>``. Beispiele:

        * IAGA-2002 WIC: ``SrcStr='wic'``, ``channels='dsec.sec'``
          (``wic20200101dsec.sec``)
        * Thule/Qaanaaq (THL), Grönland: ``SrcStr=''``, ``channels='_thl.sec'``
          (``2015-01-22_thl.sec``). MagPy-ASCII mit Kopf ``# MagPy - ASCII``,
          Spalten x, y, z, f [nT], t1, t2 [°C]. Laut
          ``DataSensorOrientation: hdz`` enthalten x, y, z die Komponenten
          H, D, Z (Header-Eintrag in ``stream.header``).
        * Fürstenfeldbruck: ``SrcStr='FR'``, ``channels='.MAS'``
          (``FR20140209.MAS``)

        Beginnt ``SrcStr``
        mit einem Monatskürzel (``JAN`` ...), wird ``MONDDYY<channels>``
        gesucht (Tihany: ``SrcStr='JAN'``, ``channels='.scT'`` findet z.B.
        ``JAN0120.scT``). Da jede Datei zuerst ein magpy-Stream
        wird, wirken Flags und INTERMAGNET-Filter auf alle Formate.
        """
        prefix = _strip_date_suffix(self.SearchString)
        if self._filter_mode():
            patterns = None
        elif prefix[:3].upper() in self._MONTHS:
            patterns = ['*' + d.strftime('%b%d%y').upper() + self.filetype for d in self.days]
        else:                                    # YYYYMMDD (IAGA) und YYYY-MM-DD (THL)
            patterns = (self._day_patterns(prefix, '%Y%m%d', self.filetype)
                        + self._day_patterns(prefix, '%Y-%m-%d', self.filetype))
        files = (self._find_substring_files(self.SearchString, self.filetype)
                 if patterns is None else self._find_files(patterns, endswith=True))
        stream = self._prepare_stream(self._read_files(files, reader=parse_text_file))
        hdr = stream.header
        self.stationinfo = str(hdr.get('StationIAGAcode') or hdr.get('SensorID') or 'UNKNOWN')
        return self._finish(stream, self.ColList)

    def read_picolog(self):
        """
        **Geoelektrische Spannungsmessung mit PicoLog** (sensortype
        ``picologtxt``): PicoLog-Datenlogger mit externem Board zur passiven
        Spannungsmessung (floating potential). Die drei Kanäle sind
        Elektrodenpaare mit jeweils unterschiedlichem Abstand.

        Tab-getrennter Textexport mit Kopfzeilen (``Time``, ``ms`` ...) und
        Zeilen ``<ms seit Start>\\t<Kanal1>\\t<Kanal2>\\t<Kanal3>`` in mV mit
        Dezimalkomma. Ausgabe als Spalten dx, dy, dz (= Kanal 1-3), Zeit in s:

        * ohne ``distances``: Spannung in V,
        * mit ``distances=[d1, d2, d3]`` (Elektrodenabstände in m je Kanal):
          elektrische Feldstärke in V/m (Kanal i geteilt durch d_i).

        Die Option ``unit`` wirkt hier nicht (keine Magnetfelddaten).
        Der Startzeitpunkt wird aus dem Dateinamen gelesen, z.B.
        ``YYYY_MM_DD_HHMMSS``, ``YYYY_MM_DD_HH_MM_SS``, ``YYYYMMDD_HHMMSS``,
        ``YYYY-MM-DDTHH:MM:SS`` oder nur ``YYYY_MM_DD`` (siehe
        :func:`_start_from_filename`). Nur gültige Kalenderzeitpunkte werden
        übernommen; fehlt ein solcher, wird ``starttime`` verwendet (mit
        Warnung).

        Dateisuche: alle Dateien unter ``path`` (rekursiv), deren
        **Dateiname** den Text ``SrcStr`` enthält und auf ``.<channels>``
        endet; Ordnernamen zählen nicht. ``*`` und ``?`` sind Platzhalter
        (beliebig viele bzw. genau ein Zeichen). Ohne ``SrcStr``: alle
        ``*.<channels>``. Beispiele ``SrcStr='2016_02_01'``,
        ``SrcStr='PLog*2016_02_0?'``.
        Ein Steuerzeichen am Zeilenanfang (Logger-Export) wird entfernt.
        Werte außerhalb des Messbereichs (``Over Voltage``) werden zu NaN,
        die übrigen Kanäle der Zeile bleiben erhalten. Die Kanalnamen der
        Kopfzeile (z.B. ``Channel 1``, ``Channel 3``, ``Channel 5``) stehen in
        ``HeaderInfo``; ``DataColNames`` bleibt ``dx, dy, dz``.
        """
        ext = self.filetype if self.filetype.startswith('.') else '.' + self.filetype

        def value(cell):
            """mV-Zelle -> V; 'Over Voltage' u.ä. (Messbereich überschritten) -> NaN."""
            try:
                return float(cell.replace(',', '.')) / 1000.0
            except ValueError:
                return np.nan

        def parse(f):
            t0 = _start_from_filename(os.path.basename(f))
            if t0 is None:
                if self.starttime is None:
                    raise MRError('{}: no start time in file name; give starttime'.format(f))
                log.warning('%s: no valid start time in file name, using starttime %s',
                            os.path.basename(f), self.starttime)
                t0 = self.starttime
            rows, names, overload = [], None, 0
            with open(f, encoding='utf-8', errors='replace') as fh:
                for line in fh:
                    line = ''.join(ch for ch in line if ch.isprintable() or ch == '\t').strip()
                    cells = [c.strip() for c in line.split('\t')]
                    if names is None and cells[0].lower() == 'time' and len(cells) >= 4:
                        names = cells[1:4]           # z.B. Channel 1, Channel 3, Channel 5
                        continue
                    if len(cells) < 4 or not cells[0].isdigit():
                        continue                     # Kopf-/Einheitenzeilen
                    vals = [value(c) for c in cells[1:4]]
                    overload += sum(np.isnan(v) for v in vals)
                    rows.append([int(cells[0]) / 1000.0] + vals)
            if not rows:
                raise MRError('No PicoLog data rows in {}'.format(f))
            if overload:
                log.warning('%s: %d values out of range (e.g. "Over Voltage") -> NaN',
                            os.path.basename(f), overload)
            rows = np.array(rows, dtype=float).reshape(-1, 4)
            times = [t0 + timedelta(seconds=s) for s in rows[:, 0]]
            header = {'SensorID': 'PICOLOG'}
            for key, name in zip(('dx', 'dy', 'dz'), names or ()):
                header['col-' + key] = name
            return arrays_to_stream(times, rows[:, 1:], ['dx', 'dy', 'dz'], header)

        files = self._find_substring_files(self.SearchString, ext)
        stream = self._prepare_stream(self._read_files(files, reader=parse))
        self.stationinfo = 'WIK-PICOLOG'
        return self._finish(stream, self.ColList or ['dx', 'dy', 'dz'])

    # ------------------------------------------------------------------
    # MiniSeed (obspy)
    # ------------------------------------------------------------------
    def read_miniseed(self):
        """
        **MiniSEED-Daten** (sensortype ``MiniSeed``), gelesen mit obspy;
        typischerweise Digitizer-Rohdaten in Digits (mit ``TrF=True`` mal
        ``TrFVal`` in Volt). Dateiauswahl: Pfad enthält einen der Strings aus
        ``SrcStr`` (z.B. Stationsname ``'e604616'``) und einen aus ``channels``
        (z.B. ``['pri0', 'pri1']``, ``''`` = alle). Liegen die Dateien in
        Tag-des-Jahres-Ordnern (``.../DDD/...``, SDS-ähnlich), werden nur die
        Ordner des Zeitbereichs gelesen. Traces gleicher ID werden
        zusammengefügt (``Stream.merge``), konstante Traces verworfen, alle auf
        denselben Start und dieselbe Länge gebracht. ``DataColNames`` sind die
        Trace-IDs (NET.STA.LOC.CHA). Kein magpy-Stream und kein Resampling
        (MiniSEED ist bereits äquidistant).
        """
        if not HAVE_OBSPY:
            raise MRError('obspy is required for MiniSeed')
        search = [s for s in _as_list(self.SearchString) if s] or ['']
        chans = [c for c in _as_list(self.filetype) if c] or ['']
        files = [f for f in self._walk()
                 if any(s in f for s in search) and any(c in f for c in chans)]
        doys = ['/{:03d}/'.format(d.timetuple().tm_yday) for d in self.days]
        if any(any(d in f for d in doys) for f in files):
            files = [f for f in files if any(d in f for d in doys)]
        if not files:
            raise MRError('No MiniSeed files found for {} / {}'.format(search, chans))
        self.files = sorted(set(files))

        st = Stream()
        for f in self.files:
            try:
                st += opread(f)
            except Exception as ex:          # z.B. keine MiniSeed-Datei
                log.info('Skipping %s: %s', f, ex)
        try:
            st.merge(method=1, fill_value='interpolate')
        except Exception as ex:
            log.warning('Could not merge traces: %s', ex)
        st.trim(UTCDateTime(self.starttime), UTCDateTime(self.endtime))

        traces = [tr for tr in st if tr.stats.npts > 1 and np.nanstd(tr.data) != 0.0]
        if not traces:
            raise MRError('No usable MiniSeed traces in time range')
        tstart = max(tr.stats.starttime for tr in traces)
        for tr in traces:
            tr.trim(starttime=tstart, nearest_sample=True)
        traces = [tr for tr in traces if tr.stats.npts > 1]
        if not traces:
            raise MRError('MiniSeed traces do not overlap in time')
        n = min(tr.stats.npts for tr in traces)
        ref = min(traces, key=lambda tr: tr.stats.npts)
        t = date_to_zerotime(ref.stats.starttime.datetime) + np.arange(n) * ref.stats.delta
        d = np.vstack([tr.data[:n].astype(float) for tr in traces])
        if self.endtime is not None:          # obspy schließt endtime ein, magpy nicht
            keep = t < date_to_zerotime(self.endtime)
            t, d = t[keep], d[:, keep]
        if self.trafofac:
            d = d * self.trafoval
        self.stationinfo = [ref.stats.network, ref.stats.station, ref.stats.channel]
        unit = 'V' if self.trafofac else 'counts'
        return self._set_result(t, d, [tr.id for tr in traces], [unit] * len(traces))

    # ------------------------------------------------------------------
    # Datenbank und vorhandener Stream
    # ------------------------------------------------------------------
    def read_db_gradiometer(self):
        """
        **Supergradiometer aus der MySQL-Datenbank** (sensortype ``dBGrad``):
        Tabellen ``GP20S3NS_012201_0001_0001``, ``GP20S3EW_111201_0001_0001``,
        ``GP20S3V_911005_0001_0001`` (magpy-Datenbankschema), gelesen über
        ``magpy.core.database.DataBank.read`` (magpy 2) bzw. ``readDB``
        (magpy 1). Weiter wie :meth:`read_gradiometer` (gemeinsames Raster);
        Quelleinheit pT (GP20S3), Ausgabe in ``unit`` (Standard nT). Fehlt ein
        Sensor, werden seine Zeilen mit NaN gefüllt.
        """
        conn = self._connect_db()
        streams = []
        try:
            for _, sensor in self.GRADIOMETER_SENSORS:
                try:
                    streams.append(self._db_read(conn, sensor + '0001')
                                   .removeduplicates().sorting())
                except Exception as ex:
                    log.warning('Sensor %s not available: %s', sensor, ex)
                    streams.append(None)
        finally:
            self._close_db(conn)
        if all(s is None for s in streams):
            raise MRError('No gradiometer data available in database')
        self._finish_multi(streams, self.ColList)
        self.sensPos = self.Positions()
        return self.zerotime, self.data

    def read_stream(self):
        """
        **Vorhandener magpy-DataStream** (sensortype ``mpstream``, Keyword
        ``data``): wird wie eine gelesene Datei weiterverarbeitet (Zeitbereich
        nur, wenn ``starttime``/``endtime`` gesetzt sind). ``stationinfo`` =
        [SensorID, DataComments, StationIAGAcode] aus dem Header.
        """
        stream = self.stream
        hdr = stream.header
        self.stationinfo = [hdr.get('SensorID'), hdr.get('DataComments'),
                            hdr.get('StationIAGAcode')]
        if self.starttime is not None and self.endtime is not None:
            stream = self._prepare_stream(stream)
        else:
            stream = stream.removeduplicates().sorting()
        return self._finish(stream, self.ColList)

    # ==================================================================
    # Rückwärtskompatible Namen (V2.0)
    # ==================================================================
    def GradRead(self):
        self.read_gradiometer(); return self.zerotime, self.data, self.sensPos

    def dBRead(self):
        self.read_db_gradiometer(); return self.zerotime, self.data, self.sensPos

    SeedRead = read_miniseed
    picologtxt = read_picolog
    IAGAtxtRead = read_ascii
    MPascii = read_ascii
    GFZKpRead = read_kp
    WICDefDataRead = read_wic_definitive
    MPStreamRead = read_stream

    # ==================================================================
    # Bausteine, die magpy nicht bietet
    # ==================================================================
    def _use_default(self, default):
        """Bisherige Regel: ist ``SrcStr`` ein Teilstring des Standardnamens,
        wird der Standardname verwendet, sonst ``SrcStr``."""
        s = self.SearchString or ''
        return len(s) < len(default) and s in default

    def _filter_mode(self):
        """``SrcStr`` ist ein Dateinamen-Filter (siehe :func:`is_filename_filter`)."""
        return is_filename_filter(self.SearchString)

    def _select_files(self, datefmt, suffix):
        """Tagesdateien ``*<SrcStr><Datum><suffix>`` aus ``starttime``/``endtime``
        oder - wenn ``SrcStr`` ein Dateinamen-Filter ist - alle Dateien, deren
        Name zu ``SrcStr`` passt und auf ``suffix`` endet."""
        if self._filter_mode():
            return self._find_substring_files(self.SearchString, suffix)
        return self._find_files(self._day_patterns(self.SearchString, datefmt, suffix))

    def _day_patterns(self, prefix, datefmt, suffix):
        """fnmatch-Muster ``*<prefix><Datum><suffix>`` für alle Tage."""
        prefix = _strip_date_suffix(prefix or '')
        pats = ['*{}{}{}'.format(prefix, d.strftime(datefmt), suffix) for d in self.days]
        return list(dict.fromkeys(pats))

    def _walk(self):
        """Alle Dateien unter ``path``, rekursiv (magpy.read kann das nicht)."""
        if self._all_files is None:
            if not os.path.isdir(self.path):
                raise MRError('Path does not exist: {}'.format(self.path))
            self._all_files = sorted(os.path.join(root, name)
                                     for root, _, names in os.walk(self.path)
                                     for name in names)
        return self._all_files

    def _find_substring_files(self, text, ext, must_contain=None):
        """Dateien unter ``path``, deren Dateiname (ohne Ordner) ``text``
        enthält und auf ``ext`` endet (Endung ohne Beachtung der
        Groß-/Kleinschreibung). Platzhalter in ``text``: ``*`` = beliebig
        viele Zeichen, ``?`` = genau ein Zeichen (z.B. ``'2016_02_0?'`` oder
        ``'PLog*2016_02'``); alle anderen Zeichen gelten wörtlich.
        ``must_contain``: zusätzlich nötiger Namensteil (z.B. Sensorname)."""
        if text and ('*' in text or '?' in text):
            rx = re.compile(''.join('.*' if c == '*' else '.' if c == '?' else re.escape(c)
                                    for c in text))
            match = lambda name: rx.search(name) is not None
        else:
            match = lambda name: not text or text in name
        found, seen = [], set()
        for f in self._walk():
            name = os.path.basename(f)
            if (name.lower().endswith(ext.lower()) and match(name)
                    and (not must_contain or must_contain in name) and name not in seen):
                seen.add(name)
                found.append(f)
        if not found:
            raise MRError('No files matching {!r}{} and ending with {!r} found below {}'
                          .format(text or '', ' and containing {!r}'.format(must_contain)
                                  if must_contain else '', ext, self.path))
        self.files = found
        log.info('%d files found', len(found))
        return found

    def _find_files(self, patterns, endswith=False):
        """Dateien finden, deren Pfad einem der Muster entspricht. Gleiche
        Dateinamen in verschiedenen Ordnern werden nur einmal gelesen."""
        found, seen = [], set()
        for pat in patterns:
            for f in self._walk():
                name = os.path.basename(f)
                ok = f.endswith(pat.lstrip('*')) if endswith else fnmatch(f, pat)
                if ok and name not in seen:
                    seen.add(name)
                    found.append(f)
        if not found:
            raise MRError('No files matching {} found below {}'.format(
                patterns[:3] + (['...'] if len(patterns) > 3 else []), self.path))
        self.files = found
        log.info('%d files found', len(found))
        return found

    def _read_files(self, files, reader=None, per_file=None):
        """Dateien mit ``magpy.read`` (oder ``reader``) lesen, optional
        ``per_file`` anwenden, mit ``append_streams`` zusammenfügen. Header
        aus der ersten Datei; setzt ``stationinfo``."""
        reader = reader or read
        streams = []
        for f in files:
            st = reader(f)
            streams.append(per_file(st) if per_file else st)
        streams = [s for s in streams if len(s) > 0] or streams[:1]
        header = dict(streams[0].header)
        if len(streams) == 1:
            stream = streams[0]
        else:
            append = getattr(mpstream, 'append_streams', None) or mpstream.appendStreams
            stream = append(streams)
        stream.header = header
        if 'SensorName' in header:
            self.stationinfo = [header.get('SensorName'), header.get('SensorSerialNum'),
                                header.get('SensorRevision')]
        elif 'SensorID' in header:
            self.stationinfo = [header.get('SensorID'), header.get('DataComments', ''),
                                header.get('StationIAGAcode', '')]
        else:
            parts = str(self.SearchString).split('_')
            self.stationinfo = [parts[0], '_'.join(parts[1:-1]), '']
        return stream

    def _prepare_stream(self, stream):
        """magpy-Kette: Flags, INTERMAGNET-Filter, ``trim`` mit magpy-Standard
        (``starttime <= t < endtime``, ``endtime`` ausgeschlossen), Duplikate
        entfernen, sortieren."""
        if self.ApplyFlags:
            stream = self._apply_flags(stream)
        if self.InterMagFilter:
            stream = stream.filter()
        span = ''
        if stream.length()[0]:
            t = zerotime_to_date(_times_to_zerotime(stream.ndarray[0]))
            span = ' (data read: {} .. {})'.format(min(t), max(t))
        if self.starttime is not None or self.endtime is not None:
            stream = stream.trim(starttime=self.starttime, endtime=self.endtime)
        if stream.length()[0] == 0:
            raise MRError('No data between {} and {}{}. Check starttime/endtime and the '
                          'date in the file names.'.format(self.starttime, self.endtime, span))
        return stream.removeduplicates().sorting()

    def _apply_flags(self, stream):
        """Flags aus ``flagpath`` mit den magpy-Funktionen anwenden."""
        if magpyver == '2':
            from magpy.core import flagging
            flags = flagging.load(self.flagpath, begin=self.starttime, end=self.endtime)
            return flags.apply_flags(stream, mode='drop') if len(flags) > 0 else stream
        flaglist = mpstream.loadflags(self.flagpath, begin=self.starttime, end=self.endtime)
        if self.ColList:                           # Flags auf alle gewählten Spalten
            flaglist = [[f[0], f[1], col] + list(f[3:7]) for col in self.ColList for f in flaglist]
        return stream.flag(flaglist).remove_flagged()

    def _columns(self, stream, columns):
        """Gewünschte bzw. alle numerischen Spalten (``stream.variables()``)."""
        numeric = stream.KEYLIST[1:16]           # x .. df, ohne flag/typ/sectime
        available = [k for k in stream.variables() if k in numeric]
        if columns:
            wanted = list(columns)
        else:                                    # alle Spalten, die nicht nur NaN sind
            wanted = [k for k in available
                      if np.any(np.isfinite(np.asarray(stream._get_column(k), dtype=float)))]
        missing = [c for c in wanted if c not in available]
        if missing:
            log.warning('Columns %s not in stream - skipped', missing)
        wanted = [c for c in wanted if c in available]
        if not wanted:
            raise MRError('None of the requested columns {} contain data (available: {})'
                          .format(columns, available))
        return wanted

    def _period(self, streams):
        """Zielperiode: ``resample`` als Zahl, sonst die gröbste dominante
        Abtastperiode (``get_sampling_period``) der Streams."""
        if not isinstance(self.resample, bool):
            return float(self.resample)
        return max(float(s.get_sampling_period()) for s in streams)

    def _conversion(self, stream, keys):
        """Umrechnungsfaktor und Ausgabeeinheit je Spalte.

        Magnetfeldspalten (Header-Einheit nT/pT/T, oder ohne Einheit eine der
        ``MAGNETIC_KEYS``) werden von ``SOURCE_UNIT`` (Standard nT) in
        ``self.unit`` umgerechnet. Andere Spalten (Temperatur, Winkel, ...)
        bleiben unverändert. PicoLog: V bzw. V/m mit ``distances``."""
        if self.sensortype == 'picologtxt':
            if self.distances:
                return [1.0 / d for d in self.distances[:len(keys)]], ['V/m'] * len(keys)
            return [1.0] * len(keys), ['V'] * len(keys)
        src = self.SOURCE_UNIT.get(self.sensortype, 'nT')
        factors, units = [], []
        for k in keys:
            u = (stream.get_key_unit(k) or '').strip()
            magnetic = u in UNIT_FACTOR or (not u and k in MAGNETIC_KEYS)
            if src and magnetic:
                factors.append(UNIT_FACTOR[src] / UNIT_FACTOR[self.unit])
                units.append(self.unit)
            else:
                factors.append(1.0)
                units.append(u)
        return factors, units

    def _arrays(self, stream, keys):
        """zerotime und (Kanäle, n)-Array in der gewünschten Einheit. Spalten,
        die ``resample`` wegen reiner NaN-Werte entfernt hat, werden als
        NaN-Zeile zurückgegeben."""
        t = _times_to_zerotime(stream.ndarray[0])
        factors, units = self._conversion(stream, keys)
        rows = []
        for k, fac in zip(keys, factors):
            col = np.asarray(stream._get_column(k), dtype=float)
            rows.append(col * fac if col.size == t.size else np.full(t.size, np.nan))
        return t, np.vstack(rows), units

    def _finish(self, stream, columns):
        """Spalten wählen, optional ``magpy.resample``, Ergebnis setzen."""
        keys = self._columns(stream, columns)
        self.HeaderInfo = [(k, stream.get_key_name(k)) for k in keys]
        self.sensname = [(k, stream.get_key_unit(k)) for k in keys]
        if self.resample is not False:
            stream = stream.resample(keys, period=self._period([stream]))
        self.stream = stream
        t, d, units = self._arrays(stream, keys)
        names = [stream.header.get('col-' + k, k) if k.startswith('var') else k for k in keys]
        names = [k if n in ('', '-') else n for k, n in zip(keys, names)]
        return self._set_result(t, d, names, units)

    def _finish_multi(self, streams, columns, sensors=None):
        """Mehrere Sensoren auf ein gemeinsames Zeitraster bringen.

        .. important::
           **magpy hat dafür kein 1:1-Gegenstück.** ``merge_streams``,
           ``subtract_streams`` und ``timerange()`` decken nur Teile ab.
           Diese Methode setzt die Funktion deshalb aus magpy-Bausteinen
           zusammen:

           1. jeden Sensor mit ``DataStream.resample(keys, period)`` auf die
              gröbste gemeinsame Abtastperiode bringen (magpy legt das Raster
              auf volle Perioden, daher stimmen die Zeitpunkte überein),
           2. auf den gemeinsamen Zeitbereich (Schnittmenge der Zeitpunkte)
              beschränken.

        Fehlende Sensoren (None) -> NaN-Zeilen. Wird immer resampelt, auch
        bei ``resample=False``."""
        present = [s for s in streams if s is not None]
        keysets = [self._columns(s, columns) for s in present]
        period = self._period(present)
        series = [self._arrays(s.resample(k, period=period), k)
                  for s, k in zip(present, keysets)]
        common = series[0][0]
        for t, _, _ in series[1:]:
            common = np.intersect1d(common, t)
        if common.size < 2:
            raise MRError('Sensors do not overlap in time')
        rows, names, units, it = [], [], [], iter(zip(series, keysets))
        for (label, _), s in zip(sensors or self.GRADIOMETER_SENSORS, streams):
            if s is None:
                rows.append(np.full((len(keysets[0]), common.size), np.nan))
                names += ['{}_{}'.format(label, k) for k in keysets[0]]
                units += series[0][2]
                continue
            (t, d, u), keys = next(it)
            rows.append(d[:, np.isin(t, common)])
            names += ['{}_{}'.format(label, k) for k in keys]
            units += u
        return self._set_result(common, np.vstack(rows), names, units)

    def _set_result(self, t, d, names, units=None):
        self.zerotime = np.asarray(t, dtype=float)
        self.data = np.atleast_2d(np.asarray(d, dtype=float))
        self.DataColNames = list(names)
        self.DataUnits = list(units) if units is not None else [''] * len(self.DataColNames)
        self.datetime = zerotime_to_date(self.zerotime)
        log.info('%d samples x %d channels', self.zerotime.size, self.data.shape[0])
        return self.zerotime, self.data

    # ------------------------------------------------------------------
    # Datenbank (Verbindung mit Fallback-Hosts; Lesen macht magpy)
    # ------------------------------------------------------------------
    def _connect_db(self):
        """Mit ``hostip`` verbinden, sonst nacheinander die Fallback-Hosts."""
        errors = []
        for host in [self.dbIP] + [h for h in self.db_fallback_hosts if h != self.dbIP]:
            if not host:
                continue
            try:
                if magpyver == '2':
                    from magpy.core import database
                    conn = database.DataBank(host=host, user=self.dbUsr,
                                             password=self.dbPswd, database=self.dbName)
                else:
                    from magpy.database import mysql
                    conn = mysql.connect(host=host, user=self.dbUsr,
                                         passwd=self.dbPswd, db=self.dbName)
                log.info('Connected to database on %s', host)
                self.dbIP = host
                return conn
            except Exception as ex:
                errors.append('{}: {}'.format(host, ex))
        raise MRError('No database connection possible: ' + '; '.join(errors))

    def _db_read(self, conn, table):
        if magpyver == '2':
            return conn.read(table, starttime=self.starttime, endtime=self.endtime)
        from magpy.database import readDB
        return readDB(conn, table, starttime=self.starttime, endtime=self.endtime)

    @staticmethod
    def _close_db(conn):
        try:
            (getattr(conn, 'db', None) or conn).close()
        except Exception:
            pass
