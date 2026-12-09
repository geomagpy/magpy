"""
MagPy
NOAA ACE & RTSW input filter
Updated by Roman Leonhardt October 2024 / Extended 2026
- contains test and read function
"""

from magpy.stream import DataStream, merge_streams, magpyversion
import os
import re
import numpy as np
from datetime import datetime, timezone
import dateutil.parser as dparser
from magpy.core.methods import testtime, test_timestring
import json
import logging

logger = logging.getLogger(__name__)

KEYLIST = DataStream().KEYLIST


def isNOAAACE(filename):
    """
    Checks whether a file is NOAA ACE format.
    """
    try:
        with open(filename, "rt") as fi:
            temp1 = fi.readline()
            temp2 = fi.readline()
            temp3 = fi.readline()
    except Exception:
        return False
    try:
        if not temp1.startswith(':'):
            return False
        if 'NOAA' not in temp3:
            return False
    except Exception:
        return False
    logger.info("format_noaa: Found ACE file %s" % filename)
    return True


def readNOAAACE(filename, headonly=False, **kwargs):
    """
    Reading NOAA Ace format data.
    ACE data streams use following key formats:
        1min Data:
        ----------
        *MAG:
        Bx [nT]                                 x
        By [nT]                                 y
        Bz [nT]                                 z
        Bt [nT]                                 f
        Lat [degrees +/- 90.0]                  t1
        Lon [degrees 0.0 - 360.0]               t2
        *SWEPAM:
        Proton density [p/cc]                   var1
        Bulk solar wind speed [km/s]            var2
        Ion temperature [degrees K]             var3

        5min data:
        ----------
        *SIS:
        Integral proton flux > 10 MeV [p/cs2-sec-ster]                          x
        Integral proton flux > 30 MeV [p/cs2-sec-ster]                          y
        *EPAM:
        Differential Electron 38-53 Flux [particles/cm2-s-ster-MeV]             z
        Differential Electron 175-315 Flux [particles/cm2-s-ster-MeV]           f
        Differential Proton 47-68 keV Flux [particles/cm2-s-ster-MeV]           var1
        Differential Proton 115-195 keV Flux [particles/cm2-s-ster-MeV]         var2
        Differential Proton 310-580 keV Flux [particles/cm2-s-ster-MeV]         var3
        Differential Proton 795-1193 keV Flux [particles/cm2-s-ster-MeV]        var4
        Differential Proton 1060-1900 keV Flux [particles/cm2-s-ster-MeV]       var5
    """
    starttime = kwargs.get('starttime')
    endtime = kwargs.get('endtime')
    cleandata = kwargs.get('cleandata')
    getfile = True
    tmpdaystring = ''
    daystring = ''
    KEYLIST = DataStream().KEYLIST

    if cleandata is None:
        cleandata = True

    fh = open(filename, 'rt')
    stream = DataStream()
    if stream.header is None:
        headers = {}
    else:
        headers = stream.header

    splitpath = os.path.split(filename)
    try:
        splitname = splitpath[1].split('_')
        if len(splitname) == 3:
            tmpdaystring = datetime.strftime(datetime.now(timezone.utc).replace(tzinfo=None), '%Y%m%d')
            datatype = splitpath[1].split('_')[1]
        elif len(splitname) == 4:
            tmpdaystring = splitpath[1].split('_')[0]
            datatype = splitpath[1].split('_')[2]
        elif len(splitname) == 5:
            tmpdaystring = splitpath[1].split('_')[1]
            datatype = splitpath[1].split('_')[2]
        elif len(splitname) == 6:
            tmpdaystring = splitpath[1].split('_')[2]
            datatype = splitpath[1].split('_')[2]
        daystring = re.findall(r'\d+', tmpdaystring)[0]
        day = datetime.strftime(datetime.strptime(daystring, "%Y%m%d"), "%Y-%m-%d")
        if starttime:
            if not datetime.strptime(day, '%Y-%m-%d') >= datetime.strptime(datetime.strftime(testtime(starttime), '%Y-%m-%d'), '%Y-%m-%d'):
                getfile = False
        if endtime:
            if not datetime.strptime(day, '%Y-%m-%d') <= datetime.strptime(datetime.strftime(testtime(endtime), '%Y-%m-%d'), '%Y-%m-%d'):
                getfile = False
    except Exception:
        if splitpath[0] == '/tmp':
            pass
        else:
            logger.warning("Could not identify typical NOAA date in %s. Reading all ..." % daystring)
        getfile = True

    if getfile:
        array = [[] for key in KEYLIST]
        indtime = KEYLIST.index('time')
        indx = KEYLIST.index('x')
        indy = KEYLIST.index('y')
        indz = KEYLIST.index('z')
        indf = KEYLIST.index('f')
        indt1 = KEYLIST.index('t1')
        indt2 = KEYLIST.index('t2')
        indvar1 = KEYLIST.index('var1')
        indvar2 = KEYLIST.index('var2')
        indvar3 = KEYLIST.index('var3')
        indvar4 = KEYLIST.index('var4')
        indvar5 = KEYLIST.index('var5')
        indstr1 = KEYLIST.index('str1')

        logger.info('readNOAAACE: Reading %s' % (filename))

        for line in fh:
            if line.isspace():
                continue
            elif line.startswith(':'):
                pass
            elif line.startswith('#'):
                if line.startswith('# Units:'):
                    unitline = line.replace('# Units:', '')
                    unitelem = unitline.split()
                    unit = unitelem[-1]
                    colname = ''
                    keytypes = ['time', 'str1']
                    for i in range(len(unitelem) - 1):
                        colname += unitelem[i]
                    if colname == 'Protondensity':
                        headers['col-var1'] = colname
                        headers['unit-col-var1'] = unit
                    if colname == 'Bulkspeed':
                        headers['col-var2'] = 'Solar wind speed'
                        headers['unit-col-var2'] = unit
                    if colname == 'Iontempeturedegrees':
                        headers['col-var3'] = 'Ion temperature'
                        headers['unit-col-var3'] = unit
                    if colname == 'protonflux':
                        headers['col-x'] = 'Integral Proton flux > 10 MeV'
                        headers['col-y'] = 'Integral Proton flux > 30 MeV'
                        headers['unit-col-x'] = unit
                        headers['unit-col-y'] = unit
                    if colname == 'DifferentialFlux':
                        headers['col-z'] = 'Diff Electron flux 38-53'
                        headers['col-f'] = 'Diff Electron flux 175-315'
                        headers['unit-col-z'] = unit
                        headers['unit-col-f'] = unit
                        headers['col-var1'] = 'Diff Proton flux 47-68 keV'
                        headers['col-var2'] = 'Diff Proton flux 115-195 keV'
                        headers['col-var3'] = 'Diff Proton flux 310-580 keV'
                        headers['col-var4'] = 'Diff Proton flux 795-1193 keV'
                        headers['col-var5'] = 'Diff Proton flux 1060-1900 keV'
                        headers['unit-col-var1'] = unit
                        headers['unit-col-var2'] = unit
                        headers['unit-col-var3'] = unit
                        headers['unit-col-var4'] = unit
                        headers['unit-col-var5'] = unit
                    if colname == 'Bx,By,Bz,Btin':
                        headers['col-x'] = 'Bx'
                        headers['col-y'] = 'By'
                        headers['col-z'] = 'Bz'
                        headers['col-f'] = 'Bt'
                        headers['unit-col-x'] = 'nT'
                        headers['unit-col-y'] = 'nT'
                        headers['unit-col-z'] = 'nT'
                        headers['unit-col-f'] = 'nT'
                        headers['col-t1'] = 'Lat'
                        headers['col-t2'] = 'Lon'
                        headers['unit-col-t1'] = 'degrees'
                        headers['unit-col-t2'] = 'degrees'
            elif headonly:
                continue
            else:
                nanval = np.nan
                dataelem = line.split()
                date = datetime(int(dataelem[0]), int(dataelem[1]), int(dataelem[2]), int(dataelem[3][:2]), int(dataelem[3][2:]))
                status = int(dataelem[6])
                array[indstr1].append(status)
                array[indtime].append(date)
                if cleandata:
                    usedata = (status == 0)
                else:
                    usedata = True

                if usedata:
                    if datatype == 'swepam':
                        array[indvar1].append(float(dataelem[7]) if float(dataelem[7]) > -9999 else nanval)
                        array[indvar2].append(float(dataelem[8]) if float(dataelem[8]) > -9999 else nanval)
                        array[indvar3].append(float(dataelem[9]) if float(dataelem[9]) > -9999 else nanval)
                    elif datatype == 'sis':
                        array[indx].append(float(dataelem[7]) if float(dataelem[7]) > -9999 else nanval)
                        if float(dataelem[8]) == 0:
                            keytypes.append('y')
                            array[indy].append(float(dataelem[9]) if float(dataelem[9]) > -9999 else nanval)
                        else:
                            array[indy].append(nanval)
                    elif datatype == 'mag':
                        array[indx].append(float(dataelem[7]) if float(dataelem[7]) > -9999 else nanval)
                        array[indy].append(float(dataelem[8]) if float(dataelem[8]) > -9999 else nanval)
                        array[indz].append(float(dataelem[9]) if float(dataelem[9]) > -9999 else nanval)
                        array[indf].append(float(dataelem[10]) if float(dataelem[10]) > -9999 else nanval)
                        array[indt1].append(float(dataelem[11]) if float(dataelem[11]) > -9999 else nanval)
                        array[indt2].append(float(dataelem[12]) if float(dataelem[12]) > -9999 else nanval)
                    elif datatype == 'epam':
                        array[indz].append(float(dataelem[7]) if float(dataelem[7]) > -9999 else nanval)
                        array[indf].append(float(dataelem[8]) if float(dataelem[8]) > -9999 else nanval)
                        if float(dataelem[9]) == 0:
                            array[indvar1].append(float(dataelem[10]) if float(dataelem[10]) > -9999 else nanval)
                            array[indvar2].append(float(dataelem[11]) if float(dataelem[11]) > -9999 else nanval)
                            array[indvar3].append(float(dataelem[12]) if float(dataelem[12]) > -9999 else nanval)
                            array[indvar4].append(float(dataelem[13]) if float(dataelem[13]) > -9999 else nanval)
                            array[indvar5].append(float(dataelem[14]) if float(dataelem[14]) > -9999 else nanval)
                        else:
                            for idx_v in [indvar1, indvar2, indvar3, indvar4, indvar5]:
                                array[idx_v].append(nanval)
                else:
                    if datatype == 'swepam':
                        for idx_v in [indvar1, indvar2, indvar3]:
                            array[idx_v].append(nanval)
                    elif datatype == 'sis':
                        array[indx].append(nanval)
                        array[indy].append(nanval)
                    elif datatype == 'mag':
                        for idx_v in [indx, indy, indz, indf, indt1, indt2]:
                            array[idx_v].append(nanval)
                    elif datatype == 'epam':
                        for idx_v in [indz, indf, indvar1, indvar2, indvar3, indvar4, indvar5]:
                            array[idx_v].append(nanval)
    fh.close()

    if datatype == 'swepam':
        keytypes = ['time', 'str1', 'var1', 'var2', 'var3']
    elif datatype == 'sis':
        keytypes = ['time', 'str1', 'x', 'y']
    elif datatype == 'mag':
        keytypes = ['time', 'str1', 'x', 'y', 'z', 'f', 't1', 't2']
    elif datatype == 'epam':
        keytypes = ['time', 'str1', 'z', 'f', 'var1', 'var2', 'var3', 'var4', 'var5']

    for key in keytypes:
        array[KEYLIST.index(key)] = np.asarray(array[KEYLIST.index(key)], dtype=object)

    headers["DataFormat"] = "NOAATXT"

    return DataStream(header=headers, ndarray=np.asarray(array, dtype=object))


def isRTSW(filename):
    """
    Checks whether a file is NOAA SWPC Real-Time Solar Wind (RTSW) JSON format
    (e.g., rtsw_wind_1m.json or rtsw_mag_1m.json).
    """
    try:
        with open(filename, 'r', encoding='utf-8') as jsonfile:
            j = json.load(jsonfile)
    except Exception:
        return False

    if not isinstance(j, list) or len(j) == 0 or not isinstance(j[0], dict):
        return False

    first = j[0]
    if 'time_tag' not in first:
        return False

    # Exclude GOES X-Ray JSON
    if 'flux' in first and 'electron_correction' in first:
        return False

    # Check for RTSW plasma (wind) or magnetic field (mag) keys
    plasma_keys = {'proton_speed', 'proton_density', 'proton_temperature'}
    mag_keys = {'bx_gsm', 'by_gsm', 'bz_gsm', 'bt'}
    if plasma_keys.intersection(first.keys()) or mag_keys.intersection(first.keys()):
        logger.info("format_noaa: Found NOAA RTSW JSON file %s" % filename)
        return True

    return False


def readRTSW(filename, headonly=False, starttime=None, endtime=None, active_only=True, debug=False, **kwargs):
    """
    Reads NOAA SWPC Real-Time Solar Wind (RTSW) JSON files:
    - Plasma: https://services.swpc.noaa.gov/json/rtsw/rtsw_wind_1m.json
    - Mag:    https://services.swpc.noaa.gov/json/rtsw/rtsw_mag_1m.json

    Key assignment follows MagPy NOAA/ACE conventions:
        *MAG (rtsw_mag_1m.json):
            bx_gsm [nT]              -> x
            by_gsm [nT]              -> y
            bz_gsm [nT]              -> z
            bt [nT]                  -> f
            lat_gsm [deg]            -> t1
            lon_gsm [deg]            -> t2
        *PLASMA (rtsw_wind_1m.json):
            proton_density [cm^-3]   -> var1
            proton_speed [km/s]      -> var2
            proton_temperature [K]   -> var3
        *METADATA:
            source (e.g. DSCOVR/ACE) -> str1
    """
    header = {}
    array = [[] for _ in KEYLIST]

    with open(filename, 'r', encoding='utf-8') as jsonfile:
        dataset = json.load(jsonfile)

    if not dataset or not isinstance(dataset, list):
        return DataStream(header=header)

    sample = dataset[0]
    is_mag = any(k in sample for k in ('bx_gsm', 'by_gsm', 'bz_gsm', 'bt'))
    is_plasma = any(k in sample for k in ('proton_speed', 'proton_density', 'proton_temperature'))

    header['DataFormat'] = 'NOAARTSW'
    header['StationInstitution'] = 'NOAA SWPC'
    header['StationID'] = 'NOAA'

    # Field mapping: (json_key, magpy_key, display_name, unit)
    field_map = []
    if is_mag:
        header['SensorName'] = 'RTSW_MAG'
        header['SensorType'] = 'Magnetometer'
        field_map.extend([
            ('bx_gsm', 'x', 'Bx', 'nT'),
            ('by_gsm', 'y', 'By', 'nT'),
            ('bz_gsm', 'z', 'Bz', 'nT'),
            ('bt', 'f', 'Bt', 'nT'),
            ('lat_gsm', 't1', 'Lat', 'deg'),
            ('lon_gsm', 't2', 'Lon', 'deg'),
        ])
    if is_plasma:
        header['SensorName'] = 'RTSW_PLASMA' if not is_mag else 'RTSW_COMBINED'
        header['SensorType'] = 'SolarWindPlasma' if not is_mag else 'SolarWind'
        field_map.extend([
            ('proton_density', 'var1', 'Proton density', 'cm^-3'),
            ('proton_speed', 'var2', 'Solar wind speed', 'km/s'),
            ('proton_temperature', 'var3', 'Ion temperature', 'K'),
        ])

    active_fields = []
    for json_key, magpy_key, col_name, unit in field_map:
        if json_key in sample:
            header['col-' + magpy_key] = col_name
            header['unit-col-' + magpy_key] = unit
            active_fields.append((json_key, KEYLIST.index(magpy_key)))

    has_source = 'source' in sample
    if has_source:
        header['col-str1'] = 'Source'

    # Sort chronologically (RTSW feeds are typically newest-first)
    def parse_ts(entry):
        ts_str = entry.get('time_tag', '')
        dt = test_timestring(str(ts_str))
        if isinstance(dt, datetime):
            return dt.replace(tzinfo=None)
        return dparser.parse(str(ts_str)).replace(tzinfo=None)

    valid_entries = []
    sources_seen = set()
    st_dt = testtime(starttime) if starttime else None
    et_dt = testtime(endtime) if endtime else None

    for row in dataset:
        if not isinstance(row, dict) or 'time_tag' not in row:
            continue
        if active_only and ('active' in row) and (row.get('active') is False):
            continue
        try:
            dt = parse_ts(row)
        except Exception:
            continue
        if st_dt and dt < st_dt:
            continue
        if et_dt and dt > et_dt:
            continue
        valid_entries.append((dt, row))
        if has_source and row.get('source'):
            sources_seen.add(str(row.get('source')))

    valid_entries.sort(key=lambda item: item[0])

    if sources_seen:
        src_label = "_".join(sorted(sources_seen))
        header['SensorDataLogger'] = src_label
        #header['SensorID'] = "{}_{}_0001".format(header.get('SensorName', 'RTSW'), src_label)
        header['SensorID'] = "{}_0001".format(header.get('SensorName', 'RTSW_OTHER'))
        header['DataID'] = "{}_0001".format(header.get('SensorID',"RTSW_OTHER_0001"))

    if not headonly:
        ind_time = KEYLIST.index('time')
        ind_str1 = KEYLIST.index('str1')

        for dt, row in valid_entries:
            array[ind_time].append(dt)
            if has_source:
                array[ind_str1].append(str(row.get('source', '')))
            for json_key, col_idx in active_fields:
                val = row.get(json_key)
                if val is None:
                    array[col_idx].append(np.nan)
                else:
                    try:
                        fval = float(val)
                        array[col_idx].append(np.nan if fval <= -9999 else fval)
                    except (ValueError, TypeError):
                        array[col_idx].append(np.nan)

    used_indices = [KEYLIST.index('time')] + [idx for _, idx in active_fields]
    if has_source:
        used_indices.append(KEYLIST.index('str1'))

    for idx in used_indices:
        array[idx] = np.asarray(array[idx], dtype=object)

    if debug:
        logger.debug("readRTSW: Loaded %d records from %s", len(valid_entries), filename)

    return DataStream([], header, np.asarray(array, dtype=object))


def isDSCOVR(filename):
    """
    Checks whether a file is DSCOVR JSON format.
    """
    try:
        jsonfile = open(filename, 'r')
        j = json.load(jsonfile)
    except:
        return False
    try:
        if j.get("domain").get("type") == 'Domain':
            # Found Coverage json - use separate filter
            return False
    except:
        pass
    # j is a list of dictionaries in case of GOES
    try:
        if j[0].get("flux",'') and j[0].get("electron_correction",''):
            # FOUND GOES data
            return False
    except:
        pass
    return True


def readDSCOVR(filename, headonly=False, **kwargs):
    """
    Reading DSCVR JSON format data.
    Please note: DSCVR data is obsolete - I keep this library for old data
    """
    stream = DataStream()
    header = {}
    array = [[] for key in KEYLIST]

    with open(filename, 'r') as jsonfile:
        dataset = json.load(jsonfile)
        logger.info('Read: %s, Format: %s ' % (filename, "JSON"))

        fillkeys = ['var1', 'var2', 'var3', 'var4', 'var5', 'x', 'y', 'z', 'f']
        datakeys = dataset[0]
        keydict = {}

        for i, key in enumerate(datakeys):
            if 'time' in key:
                keydict[i] = 'time'
            elif key == 'density':
                keydict[i] = 'var1'
                fillkeys.pop(fillkeys.index('var1'))
            elif key == 'speed':
                keydict[i] = 'var2'
                fillkeys.pop(fillkeys.index('var2'))
            elif key == 'temperature':
                keydict[i] = 'var3'
                fillkeys.pop(fillkeys.index('var3'))
            elif 'bx' in key.lower():
                keydict[i] = 'x'
                fillkeys.pop(fillkeys.index('x'))
            elif 'by' in key.lower():
                keydict[i] = 'y'
                fillkeys.pop(fillkeys.index('y'))
            elif 'bz' in key.lower():
                keydict[i] = 'z'
                fillkeys.pop(fillkeys.index('z'))
            elif 'bt' in key.lower():
                keydict[i] = 'f'
                fillkeys.pop(fillkeys.index('f'))
            else:
                try:
                    keydict[i] = fillkeys.pop(0)
                except IndexError:
                    logger.warning(
                        "CAUTION! Out of available keys for data. {} will not be contained in stream.".format(key))
                    print("CAUTION! Out of available keys for data. {} will not be contained in stream.".format(key))

            if 'time' in key:
                data = [test_timestring(str(x[i])) for x in dataset[1:]]
            else:

                data = [np.nan if x[i] is None else float(x[i]) for x in dataset[1:]]
            array[KEYLIST.index(keydict[i])] = data
            header['col-' + keydict[i]] = key
            if keydict[i] == 'var1' and key == 'density':
                header['unit-col-var1'] = "cm^-3"
            elif keydict[i] == 'var2' and key == 'speed':
                header['unit-col-var2'] = "km/s"
            elif keydict[i] == 'var3':
                header['unit-col-var3'] = "K"
            elif keydict[i] in ['x','y','z','f']:
                 header['unit-col-'+keydict[i]] = "nT"
            elif keydict[i] in ['var1','var2']:
                 header['unit-col-'+keydict[i]] = "deg"
            else:
                 header['unit-col-' + keydict[i]] = ''

    for idx, elem in enumerate(array):
        array[idx] = np.asarray(array[idx], dtype=object)

    stream = DataStream([], header, np.asarray(array, dtype=object))

    return stream


def isXRAY(filename):
    """
    Checks whether a file is GOES XRAY JSON format.
    """
    try:
        jsonfile = open(filename, 'r')
        j = json.load(jsonfile)
    except Exception:
        return False
    try:
        if j.get("domain").get("type") == 'Domain':
            return False
    except Exception:
        pass
    try:
        if j[0].get("flux", '') and j[0].get("electron_correction", ''):
            pass
        else:
            return False
    except Exception:
        return False
    return True


def readXRAY(filename, headonly=False, **kwargs):
    """
    Reads GOES X-ray JSON data (e.g. xrays-6-hour.json).
    """
    debug = kwargs.get('debug')
    array1 = [[] for key in KEYLIST]
    array2 = [[] for key in KEYLIST]
    header = {}
    sat = 0

    header['SensorName'] = 'XRS'
    header['SensorGroup'] = 'GOES SolarSatellite'
    header['SensorType'] = 'XRS'

    with open(filename, 'r') as jsonfile:
        data = json.load(jsonfile)
        logger.info('Read: %s, Format: %s ' % (filename, "JSON"))

        if debug:
            print("DEBUG", data)
        pos1 = KEYLIST.index('x')
        pos2 = KEYLIST.index('var1')
        for element in data:
            if element.get('energy') == '0.1-0.8nm':
                date = dparser.parse(element.get('time_tag'))
                array1[0].append(date.replace(tzinfo=None))
                array1[pos1].append(float(element.get('flux')))
                array1[pos1 + 1].append(float(element.get('observed_flux')))
                array1[pos1 + 2].append(float(element.get('electron_correction')))
                array1[pos1 + 3].append(int(element.get('electron_contaminaton')))
                sat = element.get('satellite')
            else:
                date = dparser.parse(element.get('time_tag'))
                array2[0].append(date.replace(tzinfo=None))
                array2[pos2].append(float(element.get('flux')))
                array2[pos2 + 1].append(float(element.get('observed_flux')))
                array2[pos2 + 2].append(float(element.get('electron_correction')))
                array2[pos2 + 3].append(int(element.get('electron_contaminaton')))
                sat = element.get('satellite')
        header['SensorDataLogger'] = 'GOES{}'.format(sat)
        header['SensorID'] = "{}_{}_0001".format(header.get('SensorName'), header.get('SensorDataLogger'))
        header['col-x'] = '0.1-0.8nm'
        header['unit-col-x'] = 'Watts/mw'
        header['col-y'] = 'observed_flux'
        header['col-z'] = 'electron_correction'
        header['col-f'] = 'electron_contaminaton'
        header['col-var1'] = '0.05-0.4nm'
        header['unit-col-var1'] = 'Watts/mw'
        header['col-var2'] = 'observed_flux'
        header['col-var3'] = 'electron_correction'
        header['col-var4'] = 'electron_contamination'
        stream1 = DataStream(header=header, ndarray=np.asarray([np.asarray(el) for el in array1], dtype=object))
        stream2 = DataStream(header=header, ndarray=np.asarray([np.asarray(el) for el in array2], dtype=object))

        return merge_streams(stream1, stream2)


if __name__ == '__main__':
    import subprocess

    print()
    print("----------------------------------------------------------")
    print("TESTING: NOAA RTSW FORMAT LIBRARY")
    print("THIS IS A TEST RUN OF THE NOAA RTSW LIBRARY (PLASMA & MAG).")
    print("----------------------------------------------------------")
    print()

    errors = {}
    successes = {}
    testrun = 'NOAARTSWTEST'
    t_start_test = datetime.now(timezone.utc).replace(tzinfo=None)

    # Sample payloads matching https://services.swpc.noaa.gov/json/rtsw/rtsw_wind_1m.json & rtsw_mag_1m.json
    sample_wind = [
        {
            "time_tag": "2026-12-09T10:02:00",
            "active": True,
            "source": "DSCOVR",
            "proton_speed": 435.2,
            "proton_density": 4.8,
            "proton_temperature": 98500.0
        },
        {
            "time_tag": "2026-12-09T10:01:00",
            "active": True,
            "source": "DSCOVR",
            "proton_speed": 431.0,
            "proton_density": 5.1,
            "proton_temperature": 96200.0
        },
        {
            "time_tag": "2026-12-09T10:01:00",
            "active": False,
            "source": "ACE",
            "proton_speed": 429.5,
            "proton_density": 5.0,
            "proton_temperature": 95000.0
        }
    ]

    sample_mag = [
        {
            "time_tag": "2026-12-09T10:02:00",
            "active": True,
            "source": "DSCOVR",
            "bt": 6.45,
            "bx_gsm": -2.10,
            "by_gsm": 4.80,
            "bz_gsm": -3.75,
            "lat_gsm": -35.5,
            "lon_gsm": 113.6
        },
        {
            "time_tag": "2026-12-09T10:01:00",
            "active": True,
            "source": "DSCOVR",
            "bt": 6.20,
            "bx_gsm": -1.95,
            "by_gsm": 4.60,
            "bz_gsm": -3.60,
            "lat_gsm": -35.4,
            "lon_gsm": 112.9
        }
    ]

    try:
        wind_file = os.path.join('/tmp', '{}_wind.json'.format(testrun))
        mag_file = os.path.join('/tmp', '{}_mag.json'.format(testrun))

        with open(wind_file, 'w', encoding='utf-8') as f:
            json.dump(sample_wind, f)
        with open(mag_file, 'w', encoding='utf-8') as f:
            json.dump(sample_mag, f)

        ts = datetime.now(timezone.utc).replace(tzinfo=None)

        if not isRTSW(wind_file) or not isRTSW(mag_file):
            raise Exception("isRTSW failed to recognize RTSW JSON files")
        if isXRAY(wind_file) or isNOAAACE(wind_file):
            raise Exception("False positive in isXRAY or isNOAAACE for RTSW file")

        wind_stream = readRTSW(wind_file)
        mag_stream = readRTSW(mag_file)
        combined_stream = merge_streams(mag_stream, wind_stream)
        te = datetime.now(timezone.utc).replace(tzinfo=None)

        # Verify active filtering & chronological sorting (10:01 first, 10:02 second)
        if len(wind_stream) != 2 or len(mag_stream) != 2:
            raise Exception("Unexpected record count after active_only filtering")

        idx_x = KEYLIST.index('x')
        idx_z = KEYLIST.index('z')
        idx_var1 = KEYLIST.index('var1')
        idx_var2 = KEYLIST.index('var2')

        if not np.isclose(combined_stream.ndarray[idx_x][0], -1.95):
            raise Exception("Mag Bx chronological value mismatch")
        if not np.isclose(combined_stream.ndarray[idx_z][1], -3.75):
            raise Exception("Mag Bz chronological value mismatch")
        if not np.isclose(combined_stream.ndarray[idx_var1][0], 5.1):
            raise Exception("Plasma proton_density mismatch")
        if not np.isclose(combined_stream.ndarray[idx_var2][1], 435.2):
            raise Exception("Plasma proton_speed mismatch")

        successes['NOAARTSW'] = (
            "Version: {}, NOAARTSW (Mag + Plasma merge): {} s".format(
                magpyversion, round((te - ts).total_seconds(), 5)
            )
        )
    except Exception as excep:
        errors['NOAARTSW'] = str(excep)
        print(datetime.now(timezone.utc).replace(tzinfo=None), "--- ERROR in library NOAARTSW.")

    t_end_test = datetime.now(timezone.utc).replace(tzinfo=None)
    time_taken = t_end_test - t_start_test
    print(datetime.now(timezone.utc).replace(tzinfo=None),
          "- Stream testing completed in {} s. Results below.".format(time_taken.total_seconds()))

    print()
    print("----------------------------------------------------------")
    del_test_files = 'rm -f {}*'.format(os.path.join('/tmp', testrun))
    subprocess.call(del_test_files, shell=True)
    for item in successes:
        print("{} :     {}".format(item, successes.get(item)))
    if not errors:
        print("0 errors! Great! :)")
    else:
        print(len(errors), "errors were found in the following functions:")
        print(" {}".format(list(errors.keys())))
        print()
        for item in errors:
            print(item + " error string:")
            print("    " + errors.get(item))
    print()
    print("Good-bye!")
    print("----------------------------------------------------------")