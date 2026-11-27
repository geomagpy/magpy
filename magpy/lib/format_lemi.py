'''
Path:                   magpy.lib.format_lemi
Part of package:        stream (read/write)
Type:                   Input filter, part of read library

PURPOSE:
        Auxiliary input filter for Lemi data.

CONTAINS:
        isLEMIBIN:      (Func) Checks if file is LEMI format binary file.
        readLEMIBIN:    (Func) Reads current LEMI data format binary files.
        isLEMIBIN1:     (Func) Checks if file is LEMI format data file.
        readLEMIBIN1:   (Func) Reads outdated LEMI data format binary files.
        isLEMIHF:       (Func) Checks if file is LEMI format data file.
        readLEMIHF:     (Func) Reads outdated LEMI data format text files.

DEPENDENCIES:
        None.

CALLED BY:
        magpy.lib.magpy_formats
'''
from io import open

import sys
sys.path.insert(1,'/home/leon/Software/magpy/') # should be magpy2
from magpy.stream import DataStream, read, subtract_streams, join_streams, magpyversion, example4
from magpy.core.methods import testtime, extract_date_from_string, is_number, dictdiff
from magpy.core import flagging
from datetime import datetime, timedelta, timezone
import struct
import os
import re
import numpy as np
import logging
logger = logging.getLogger(__name__)



def h2d(x):
    '''
    Hexadecimal to decimal (for format LEMIBIN2)
    Because the binary for dates is in binary-decimal, not just binary.
    '''
    y = int(x/16)*10 + x%16
    return y

def isLEMIHF(filename):
    '''
    Checks whether a file is ASCII Lemi txt file format.
    '''
    try:
        with open(filename, "rt") as fi:
            temp = fi.readline()
    except:
        return False
    try:
        elem = temp.split()
        if len(elem) == 13:
            try:
                testtime = datetime.strptime(elem[0]+'-'+elem[1]+'-'+elem[2],'%Y-%m-%d')
            except:
                return False
        else:
            return False
    except:
        return False

    #logger.info("format_lemi: Found Lemi 10Hz ascii file %s." % filename)
    return True


def isLEMIBIN1(filename):
    '''
    Checks whether a file is Binary Lemi file format.
    '''
    try:
        with open(filename, "rb") as fi:
            temp = fi.read(32)
        #temp = open(filename, 'rb').read(32)
        data= struct.unpack('<4cb6B11Bcbbhhhb', temp)
    except:
        return False

    try:
        if not data[0].decode('ascii') == 'L':
            return False
        if not data[22].decode('ascii') in (['A','P']):
            return False
    except:
        return False

    #logger.info("format_lemi: Found Lemi 10Hz binary file %s." % filename)
    return True


def isLEMIBIN(filename):
    '''
    Checks whether a file is Binary Lemi025 file format. (2nd format. Used at Conrad Observatory.)
    '''
    try:
        with open(filename, 'rb') as fi:
            temp = fi.read(169)
        if temp[:20].decode('ascii').startswith("LemiBin"):
            return True
        else:
            data= struct.unpack('<4cb6B8hb30f3BcB6hL', temp)
    except:
        return False

    try:
        if not data[0].decode('ascii') == 'L':
            return False
        if not data[53].decode('ascii') in (['A','P']):
            return False
    except:
        return False

    print ("Reading a Lemi Binary format")
    #logger.info("format_lemi: Found Lemi 10Hz binary file %s." % filename)
    return True


def readLEMIHF(filename, headonly=False, **kwargs):
    '''
    Reading IAGA2002 LEMI format data.
    '''

    starttime = kwargs.get('starttime')
    endtime = kwargs.get('endtime')
    getfile = True
    KEYLIST = DataStream().KEYLIST

    fh = open(filename, 'rt')
    # read file and split text into channels
    stream = DataStream()
    array = [[] for key in KEYLIST]
    # Check whether header information is already present
    headers = {}
    data = []
    key = None

    xpos = KEYLIST.index('x')
    ypos = KEYLIST.index('y')
    zpos = KEYLIST.index('z')
    t1pos = KEYLIST.index('t1')
    t2pos = KEYLIST.index('t2')
    var2pos = KEYLIST.index('var2')
    var3pos = KEYLIST.index('var3')

    # get day from filename (platform independent)
    # --------------------------------------
    splitpath = os.path.split(filename)
    tmpdaystring = splitpath[1].split('.')[0]
    daystring = re.findall(r'\d+',tmpdaystring)[0]
    if len(daystring) >  8:
        daystring = daystring[:8]
    try:
        day = datetime.strftime(datetime.strptime(daystring, '%Y%m%d'),'%Y-%m-%d')
        # Select only files within eventually defined time range
        if starttime:
            if not datetime.strptime(day,'%Y-%m-%d') >= datetime.strptime(datetime.strftime(testtime(starttime),'%Y-%m-%d'),'%Y-%m-%d'):
                getfile = False
        if endtime:
            if not datetime.strptime(day,'%Y-%m-%d') <= datetime.strptime(datetime.strftime(testtime(endtime),'%Y-%m-%d'),'%Y-%m-%d'):
                getfile = False
    except:
        logger.warning("readLEMIHF: Wrong dateformat in Filename %s." % filename)
        pass

    if getfile:
        logger.info('readLEMIHF: Reading %s...' % (filename))
        for line in fh:
            if line.isspace():
                # blank line
                continue
            elif headonly:
                # skip data for option headonly
                continue
            else:
                #row = LineStruct()
                elem = line.split()
                tim = datetime.strptime(elem[0]+'-'+elem[1]+'-'+elem[2]+'T'+elem[3]+':'+elem[4]+':'+elem[5],'%Y-%m-%dT%H:%M:%S.%f')
                #row.time = tim
                array[0].append(tim)
                array[xpos].append(float(elem[6]))
                array[ypos].append(float(elem[7]))
                array[zpos].append(float(elem[8]))
                if len(elem) > 8:
                    try:
                        array[t1pos].append(float(elem[9]))
                        array[t2pos].append(float(elem[10]))
                        array[var2pos].append(float(elem[11]))
                        array[var3pos].append(float(elem[12]))
                    except:
                        pass
        headers['col-x'] = 'x'
        headers['unit-col-x'] = 'nT'
        headers['col-y'] = 'y'
        headers['unit-col-y'] = 'nT'
        headers['col-z'] = 'z'
        headers['unit-col-z'] = 'nT'
        if len(elem) > 8:
            headers['col-t1'] = 'Tsens'
            headers['unit-col-t1'] = 'C'
            headers['col-t2'] = 'Tel'
            headers['unit-col-t2'] = 'C'
            headers['col-var2'] = 'VCC'
            headers['unit-col-var2'] = 'V'
            headers['col-var3'] = 'Index'
            headers['unit-col-var3'] = ''
    else:
        headers = stream.header
        stream =[]

    fh.close()

    for idx,ar in enumerate(array):
        if len(ar) > 0:
            array[idx] = np.asarray(array[idx],dtype=object)

    headers['DataFormat'] = 'Lviv-LEMI-Buffer'

    return DataStream(header=headers,ndarray=np.asarray(array,dtype=object))

"""
def readLEMIBIN(filename, headonly=False, **kwargs):
    '''
    Function for reading current data format of LEMI data.

    KWARGS:
        tenHz:          (bool) to use 10Hz data
        timeshift:      (float) providing a time shift, which is added to PC time column (usually NTP)

    COMPLETE DATA STRUCTURE:'<4cb6B8hb30f3BcBcc5hL'
     --TAG:            data[0:4]                # L025
     --TIME (LEMI):    2000+h2d(data[5]),h2d(data[6]),h2d(data[7]),h2d(data[8]),h2d(data[9]),h2d(data[10])
     --T (sensor):     data[11]/100.
     --T (electr.):    data[12]/100.
     --BIAS:           data[13],data[14],data[15]
     --BIAS FIELD:     data[16]/400.,data[17]/400.,data[18]/400.
     --(EMPTY)         data[19]
     --DATA1:          data[20]*1000.,data[21]*1000.,data[22]*1000.
     --DATA2:          data[23]*1000.,data[24]*1000.,data[25]*1000.
     --DATA3:          data[26]*1000.,data[27]*1000.,data[28]*1000.
     --DATA4:          data[29]*1000.,data[30]*1000.,data[31]*1000.
     --DATA5:          data[32]*1000.,data[33]*1000.,data[34]*1000.
     --DATA6:          data[35]*1000.,data[36]*1000.,data[37]*1000.
     --DATA7:          data[38]*1000.,data[39]*1000.,data[40]*1000.
     --DATA8:          data[41]*1000.,data[42]*1000.,data[43]*1000.
     --DATA9:          data[44]*1000.,data[45]*1000.,data[46]*1000.
     --DATA10:         data[47]*1000.,data[48]*1000.,data[49]*1000.
     --MODE:           data[50]         # Mode: 1, 2 or 3
     --FLASH % FREE:   data[51]
     --BATTERY (V):    data[52]
     --GPS STATUS:     data[53]         # A (active) or P (passive)
     --(EMPTY)         data[54]
     --TIME (PC):      2000+data[55],data[56],data[57],data[58],data[59],data[60],data[61]
    '''

    # Reading Lemi025 Binary format data.
    starttime = kwargs.get('starttime')
    endtime = kwargs.get('endtime')
    debug = kwargs.get('debug')
    getfile = True

    timeshift = kwargs.get('timeshift')
    gpstime = kwargs.get('gpstime')
    sectime = kwargs.get('sectime')
    KEYLIST = DataStream().KEYLIST

    #print "Reading LEMIBIN -- careful --- check time shifts and used time column (used during acquisition and read????)"
    timediff = []

    ## Moved the following into acquisition
    if not timeshift:
        timeshift = 0.0 # milliseconds and time delay (PC-GPS) are already considered in acquisition

    if not gpstime:
        gpstime = False # if true then PC time will be saved to the sectime column and gps time will occupy the time column

    # Check whether its the new (with ntp time) or old (without ntp) format
    temp = open(filename, 'rb').read(169)

    #if temp[:60].decode('ascii').startswith("LemiBin"):
    if temp[:60].startswith(b"LemiBin"):
        # current format
        sensorid = temp[:60].split()[1]
        sensorid = sensorid.decode('ascii')
        dataheader = True
        lemiformat = "current"
        packcode = '<4cb6B8hb30f3BcB6hL'
        linelength = 169
        stime = True
        if debug:
            print("SensorID", sensorid)
    else:
        # old format
        sensorid = "LEMI"
        dataheader = False
        data = struct.unpack('<4cb6B8hb30f3BcBcc5hL', temp)
        # if data[55] == 'L':
        if data[55] == b'L':
            lemiformat = "out-dated"
            packcode = '<4cb6B8hb30f3BcB'
            linelength = 153
            stime = False
        #elif data[0] == 'L' and data[55] != 'L':
        elif data[0] == b'L' and data[55] != b'L':
            lemiformat = "current (without header)"
            packcode = '<4cb6B8hb30f3BcB6hL'
            linelength = 169
            stime = True
        else:
            lemiformat = ""
            packcode = ""
            linelength = 0
            logger.error("readLEMIBIN: Something, somewhere, went very wrong.")

    errormsg = ""
    errorcnt = 0
    with open(filename, 'rb') as fh:
        stream = DataStream([],{})
        array = [[] for key in KEYLIST]

        data = []
        key = None

        theday = extract_date_from_string(filename)
        try:
            if starttime:
                if not theday[-1] >= datetime.date(testtime(starttime)):
                    getfile = False
            if endtime:
                if not theday[0] <= datetime.date(testtime(endtime)):
                    getfile = False
        except:
            getfile = True

        if getfile:
            logger.info("read: %s Format: Binary LEMI format (%s)." % (filename,lemiformat))

            if dataheader == True:
                junkheader = fh.readline()
                stream.header['SensorID'] = sensorid

            logger.info('readLEMIBIN: Reading %s...' % (filename))
            stream.header['col-x'] = 'x'
            stream.header['unit-col-x'] = 'nT'
            stream.header['col-y'] = 'y'
            stream.header['unit-col-y'] = 'nT'
            stream.header['col-z'] = 'z'
            stream.header['unit-col-z'] = 'nT'
            stream.header['col-t1'] = 'Ts'
            stream.header['unit-col-t1'] = 'deg'
            stream.header['col-t2'] = 'Te'
            stream.header['unit-col-t2'] = 'deg'
            stream.header['col-var2'] = 'Voltage'
            stream.header['unit-col-var2'] = 'V'
            stream.header['col-str1'] = 'GPS-Status'

            timediff = []

            line = fh.read(linelength)

            while len(line) > 0:
                try:
                    data= struct.unpack(str(packcode),line)
                except Exception as e:
                    logger.warning('readLEMIBIN: Error reading data. There is probably a broken line.')
                    logger.warning('readLEMIBIN: Error string: "%s"' % e)
                    logger.warning('readLEMIBIN: Aborting data read.')
                    line = ''
                bfx = data[16]/400.
                bfy = data[17]/400.
                bfz = data[18]/400.

                stream.header['DataCompensationX'] = bfx
                stream.header['DataCompensationY'] = bfy
                stream.header['DataCompensationZ'] = bfz

                # get GPSstate
                gpsstate = data[53]

                #if gpsstate == 'A':
                #if not sectime:
                if not gpsstate == 'P' or not sectime:    # Verify these condiditions - particulary when comparing bufferfile and mqtt transmission
                    try:
                        time = datetime(2000+h2d(data[5]),h2d(data[6]),h2d(data[7]),h2d(data[8]),h2d(data[9]),h2d(data[10]))  # Lemi GPS time
                        sectime = datetime(2000+data[55],data[56],data[57],data[58],data[59],data[60],data[61])+timedelta(microseconds=timeshift*1000.)                 # PC time
                        timediff.append((time-sectime).total_seconds()) #   (date2num(time)-date2num(sectime))*24.*3600.) # in seconds
                    except:
                        errormsg = "error occured when interpreting time stamp"
                        errorcnt += 1
                else:
                    time = None
                    try:
                        time = datetime(2000+data[55],data[56],data[57],data[58],data[59],data[60],data[61])+timedelta(microseconds=timeshift*1000.)                        # PC time
                    except:
                        logger.error("readLEMIBIN: Error reading line. Aborting read. (See docs.)")
                    try:
                        sectime = datetime(2000+h2d(data[5]),h2d(data[6]),h2d(data[7]),h2d(data[8]),h2d(data[9]),h2d(data[10]))  # Lemi GPS time
                        if time and sectime:
                            timediff.append((time-sectime).total_seconds()) #  (date2num(time)-date2num(sectime))*24.*3600.) # in seconds
                    except:
                        logger.warning("readLEMIBIN: Could not read secondary time column.")
    #--------------------TODO--------------------------------------------
    # This is usually an error that comes about during an interruption of data writing
    # that leads to only a partial line being written. Normal data usually follows if the
    # data logger starts up again within the same day.
    # ---> It can be remedied using an iterative search for the next appearing "L025" tag
    # in the binary data. See magpy/acquisition/lemiprotocol.py for an example of this
    # iterative search.
    #--------------------------------------------------------------------

                xpos = KEYLIST.index('x')
                ypos = KEYLIST.index('y')
                zpos = KEYLIST.index('z')
                t1pos = KEYLIST.index('t1')
                t2pos = KEYLIST.index('t2')
                var2pos = KEYLIST.index('var2')
                str1pos = KEYLIST.index('str1')
                secpos = KEYLIST.index('sectime')
                for i in range(10):
                    tim = time+timedelta(microseconds=(100000.*i))
                    array[0].append(tim)
                    array[xpos].append((data[20+i*3])*1000.)
                    array[ypos].append((data[21+i*3])*1000.)
                    array[zpos].append((data[22+i*3])*1000.)
                    array[t1pos].append(data[11]/100.)
                    array[t2pos].append(data[12]/100.)
                    array[var2pos].append(data[52]/10.)
                    array[str1pos].append(data[53])
                    sectim = sectime+timedelta(microseconds=(100000.*i))
                    array[secpos].append(sectim)

                line = fh.read(linelength)

    gpstime = True
    if gpstime and len(timediff) > 0:
        logger.info("readLEMIBIN2: Time difference (in sec) between GPS and PC (GPS-PC): {} sec +-{}".format(np.mean(timediff), np.std(timediff)))
        print("Time difference between GPS and PC (GPS-PC):", np.mean(timediff), np.std(timediff))

    if sectime:
        print("contains secondary time column with NTP time")

    if errormsg:
        print ("{}: {} times".format(errormsg,errorcnt))

    for idx,ar in enumerate(array):
        if len(ar) > 0:
            array[idx] = np.asarray(array[idx],dtype=object)

    stream.header['DataFormat'] = 'Lviv-LEMI'

    return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))
"""

def readLEMIBIN(filename, headonly=False, **kwargs):
    """
    Fast vectorized reader for LEMI025 binary data format using NumPy.
    """
    starttime = kwargs.get('starttime')
    endtime = kwargs.get('endtime')
    debug = kwargs.get('debug')
    timeshift = kwargs.get('timeshift') or 0.0
    gpstime = kwargs.get('gpstime') or False
    sectime_flag = kwargs.get('sectime')

    KEYLIST = DataStream().KEYLIST
    stream = DataStream([], {})
    array = [np.array([], dtype=object) for _ in KEYLIST]

    # Check date filter BEFORE opening/reading large binary files
    theday = extract_date_from_string(filename)
    try:
        if starttime and not (theday[-1] >= datetime.date(testtime(starttime))):
            return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))
        if endtime and not (theday[0] <= datetime.date(testtime(endtime))):
            return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))
    except Exception:
        pass

    with open(filename, 'rb') as fh:
        temp = fh.read(169)
        if len(temp) < 153:
            logger.error("readLEMIBIN: File %s too short or empty.", filename)
            return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))

        # Determine format and NumPy dtype
        if temp[:60].startswith(b"LemiBin"):
            sensorid = temp[:60].split()[1].decode('ascii')
            dataheader = True
            lemiformat = "current"
            linelength = 169
            has_pctime = True
            if debug:
                print("SensorID", sensorid)
        else:
            sensorid = "LEMI"
            dataheader = False
            data_check = struct.unpack('<4cb6B8hb30f3BcBcc5hL', temp)
            if data_check[55] == b'L':
                lemiformat = "out-dated"
                linelength = 153
                has_pctime = False
            elif data_check[0] == b'L' and data_check[55] != b'L':
                lemiformat = "current (without header)"
                linelength = 169
                has_pctime = True
            else:
                logger.error("readLEMIBIN: Unknown LEMI binary format in %s.", filename)
                return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))

        logger.info("read: %s Format: Binary LEMI format (%s).", filename, lemiformat)
        if dataheader:
            stream.header['SensorID'] = sensorid

        stream.header.update({
            'col-x': 'x', 'unit-col-x': 'nT',
            'col-y': 'y', 'unit-col-y': 'nT',
            'col-z': 'z', 'unit-col-z': 'nT',
            'col-t1': 'Ts', 'unit-col-t1': 'deg',
            'col-t2': 'Te', 'unit-col-t2': 'deg',
            'col-var2': 'Voltage', 'unit-col-var2': 'V',
            'col-str1': 'GPS-Status',
            'DataFormat': 'Lviv-LEMI'
        })

        if headonly:
            return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))

        # Seek back to start of binary records and read everything in one go
        fh.seek(0)
        if dataheader:
            fh.readline()
        raw_bytes = fh.read()

    # Truncate trailing incomplete record (e.g. from power interruption)
    n_records = len(raw_bytes) // linelength
    if len(raw_bytes) % linelength != 0:
        logger.warning(
            "readLEMIBIN: Trailing incomplete record in %s (%d extra bytes ignored).",
            filename, len(raw_bytes) % linelength
        )
    if n_records == 0:
        return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))

    raw_bytes = raw_bytes[:n_records * linelength]

    # Define structured NumPy dtype matching '<4cb6B8hb30f3BcB' (+ '6hL' for 169-byte format)
    base_fields = [
        ('tag', 'S4'),
        ('pad1', 'i1'),
        ('lemi_time', 'u1', (6,)),    # Y, M, D, h, m, s (BCD encoded)
        ('temps_bias', '<i2', (8,)),  # [0]=Ts, [1]=Te, [2..4]=bias, [5..7]=bias_field
        ('pad2', 'i1'),
        ('data', '<f4', (10, 3)),     # 10 samples x (X, Y, Z)
        ('mode', 'u1'),
        ('flash', 'u1'),
        ('batt', 'u1'),
        ('gps_state', 'S1'),
        ('pad3', 'u1'),
    ]
    if has_pctime:
        base_fields += [
            ('pc_ymdhms', '<i2', (6,)),
            ('pc_us', '<u4'),
        ]

    dt = np.dtype(base_fields)
    records = np.frombuffer(raw_bytes, dtype=dt)

    # Set compensation values from last record (matching original behavior)
    stream.header['DataCompensationX'] = float(records['temps_bias'][-1, 5]) / 400.0
    stream.header['DataCompensationY'] = float(records['temps_bias'][-1, 6]) / 400.0
    stream.header['DataCompensationZ'] = float(records['temps_bias'][-1, 7]) / 400.0

    # Vectorized BCD decoding: (byte >> 4) * 10 + (byte & 0x0F)
    lt = records['lemi_time'].astype(np.int32)
    lt_dec = (lt >> 4) * 10 + (lt & 0x0F)

    # Construct 1-second timestamps as datetime64[us]
    lemi_sec = np.array([
        datetime(2000 + int(y), int(m), int(d), int(H), int(M), int(S))
        for y, m, d, H, M, S in lt_dec
    ], dtype='datetime64[us]')

    # Expand 1-second timestamps to 10 Hz (+0, +100ms, ..., +900ms) via broadcasting
    subsec_offsets = (np.arange(10) * 100000).astype('timedelta64[us]')
    lemi_10hz = (lemi_sec[:, None] + subsec_offsets[None, :]).ravel()

    pc_10hz = None
    timediff = np.array([])
    if has_pctime:
        pt = records['pc_ymdhms']
        pus = records['pc_us']
        shift_us = int(round(timeshift * 1000.0))
        pc_sec = np.array([
            datetime(2000 + int(y), int(m), int(d), int(H), int(M), int(S), int(us))
            for (y, m, d, H, M, S), us in zip(pt, pus)
        ], dtype='datetime64[us]') + np.timedelta64(shift_us, 'us')

        pc_10hz = (pc_sec[:, None] + subsec_offsets[None, :]).ravel()
        timediff = (lemi_sec - pc_sec) / np.timedelta64(1, 's')

    # Vectorized scaling and reshaping from (N, 10, 3) -> (N*10,)
    xyz = records['data'].reshape(-1, 3) * 1000.0
    ts_10hz = np.repeat(records['temps_bias'][:, 0] / 100.0, 10)
    te_10hz = np.repeat(records['temps_bias'][:, 1] / 100.0, 10)
    volt_10hz = np.repeat(records['batt'] / 10.0, 10)
    gps_10hz = np.repeat(records['gps_state'].astype('U1'), 10)

    # Assign primary and secondary time columns (.astype(object) converts datetime64[us] to datetime.datetime)
    use_lemi_primary = True
    if has_pctime and sectime_flag and np.all(records['gps_state'] == b'P'):
        use_lemi_primary = False

    if use_lemi_primary:
        primary_time = lemi_10hz.astype(object)
        secondary_time = pc_10hz.astype(object) if pc_10hz is not None else None
    else:
        primary_time = pc_10hz.astype(object)
        secondary_time = lemi_10hz.astype(object)

    # Populate DataStream array using pre-looked-up indices
    array[0] = primary_time
    array[KEYLIST.index('x')] = xyz[:, 0].astype(object)
    array[KEYLIST.index('y')] = xyz[:, 1].astype(object)
    array[KEYLIST.index('z')] = xyz[:, 2].astype(object)
    array[KEYLIST.index('t1')] = ts_10hz.astype(object)
    array[KEYLIST.index('t2')] = te_10hz.astype(object)
    array[KEYLIST.index('var2')] = volt_10hz.astype(object)
    array[KEYLIST.index('str1')] = gps_10hz.astype(object)
    if secondary_time is not None:
        array[KEYLIST.index('sectime')] = secondary_time

    if len(timediff) > 0:
        logger.info(
            "readLEMIBIN2: Time difference (in sec) between GPS and PC (GPS-PC): %s sec +-%s",
            np.mean(timediff), np.std(timediff)
        )
        print("Time difference between GPS and PC (GPS-PC):", np.mean(timediff), np.std(timediff))

    if sectime_flag:
        print("contains secondary time column with NTP time")

    return DataStream(header=stream.header, ndarray=np.asarray(array, dtype=object))


def readLEMIBIN1(filename, headonly=False, **kwargs):
    '''
    Function for reading LEMI format data.
    NOTE: This function reads an outdated data format.
    Timeshift of ~0.3 seconds must be accounted for.
    (This timeshift is corrected for in current acquisition.lemiprotocol.)
    '''

    starttime = kwargs.get('starttime')
    endtime = kwargs.get('endtime')
    debug = kwargs.get('debug')
    getfile = True
    KEYLIST = DataStream().KEYLIST

    with open(filename, 'rb') as fh:
        # read file and split text into channels
        stream = DataStream()
        array = [[] for key in KEYLIST]
        # Check whether header infromation is already present
        headers = {}
        data = []
        key = None

        theday = extract_date_from_string(filename)
        try:
            if starttime:
                if not theday[-1] >= datetime.date(testtime(starttime)):
                    getfile = False
            if endtime:
                if not theday[0] <= datetime.date(testtime(endtime)):
                    getfile = False
        except:
            # Date format not recognized. Need to read all files
            getfile = True

        if getfile:
            logger.info('readLEMIBIN1: Reading %s' % (filename))
            headers['col-x'] = 'x'
            headers['unit-col-x'] = 'nT'
            headers['col-y'] = 'y'
            headers['unit-col-y'] = 'nT'
            headers['col-z'] = 'z'
            headers['unit-col-z'] = 'nT'


            xpos = KEYLIST.index('x')
            ypos = KEYLIST.index('y')
            zpos = KEYLIST.index('z')
            t1pos = KEYLIST.index('t1')
            t2pos = KEYLIST.index('t2')

            line = fh.read(32)
            #print (line, len(line))
            while len(line) > 0:
                data = struct.unpack("<4cb6B11Bcbbhhhb", line)
                data = [el.decode('ascii') if isinstance(el, bytes) else el for el in data]
                #data= struct.unpack("<4cb6B11Bcbbhhhb", line)
                #data = [el.decode('ascii') if isinstance(el, basestring) else el for el in data]
                bfx = data[-4]/400.
                bfy = data[-3]/400.
                bfz = data[-2]/400.
                headers['DataCompensationX'] = bfx
                headers['DataCompensationY'] = bfy
                headers['DataCompensationZ'] = bfz
                headers['SensorID'] = line[0:4].decode('ascii')
                newtime = []
                for i in range (5,11):
                    newtime.append(h2d(data[i]))
                currsec = newtime[-1]
                newtime.append(0.0)
                for i in range (0,30):
                    line = fh.read(16)
                    data= struct.unpack('<3f2h', line)
                    microsec = i/10.
                    if microsec >= 2:
                        secadd = 2.
                    elif microsec >= 1:
                        secadd = 1.
                    else:
                        secadd = 0.
                    newtime[-1] = microsec-secadd
                    newtime[-2] = currsec+secadd
                    time = datetime(2000+newtime[0],newtime[1],newtime[2],newtime[3],newtime[4],int(newtime[5]),int(newtime[6]*1000000))

                    array[0].append(time)
                    array[xpos].append((data[0])*1000.)
                    array[ypos].append((data[1])*1000.)
                    array[zpos].append((data[2])*1000.)
                    array[t1pos].append(data[3]/100.)
                    array[t2pos].append(data[4]/100.)

                line = fh.read(32)

    #print "Finished file reading of %s" % filename
    for idx,ar in enumerate(array):
        if len(ar) > 0:
            array[idx] = np.asarray(array[idx],dtype=object)

    headers['DataFormat'] = 'Lviv-LEMI-old'

    return DataStream(header=headers, ndarray=np.asarray(array,dtype=object))

if __name__ == '__main__':

    errors = {}
    successes = {}
    testrun = 'STREAMTESTFILE'
    t_start_test = datetime.now(timezone.utc).replace(tzinfo=None)

    # define testfiles and check whether they are existing - if not send a message
    lemibinfilename = "/home/leon/Cloud/Daten/MagPyTestFiles/datastreams/magpy/LEMI036_1_0002_2019-12-26.bin" # requires a modern bin file
    lemihffilename = "" # requires a IAGA2002 like 10Hz file
    lemibin1filename = "/home/leon/Cloud/Daten/MagPyTestFiles/datastreams/lemi/L025_066.B01"

    while True:
        testset = 'LEMIBIN'
        try:
            if not os.path.isfile(lemibinfilename):
                raise Exception("ERROR in validity test: file not existing - wrong test environment?")
            filename = os.path.join('/tmp','{}_{}_{}'.format(testrun, testset, datetime.strftime(t_start_test,'%Y%m%d-%H%M')))
            ts = datetime.now(timezone.utc).replace(tzinfo=None)
            succ2 = isLEMIBIN(lemibinfilename)
            dat = readLEMIBIN(lemibinfilename)
            te = datetime.now(timezone.utc).replace(tzinfo=None)
            # validity tests
            print (dat.stats())
            amount = len(dat)
            if not dat or not len(dat) > 0:
                 raise Exception("ERROR within data validity test")
            successes[testset] = (
                "Version: {}, {}: {}".format(magpyversion, testset, (te - ts).total_seconds()))
        except Exception as excep:
            errors[testset] = str(excep)
            print(datetime.now(timezone.utc).replace(tzinfo=None), "--- ERROR in library {}.".format(testset))
        testset = 'LEMIHF'
        try:
            if not os.path.isfile(lemihffilename):
                raise Exception("ERROR in validity test: file not existing - wrong test environment?")
            ts = datetime.now(timezone.utc).replace(tzinfo=None)
            succ2 = isLEMIHF(lemihffilename)
            dat = readLEMIHF(lemihffilename)
            te = datetime.now(timezone.utc).replace(tzinfo=None)
            # validity tests
            print (dat.stats())
            amount = len(dat)
            if not dat or not len(dat) > 0:
                 raise Exception("ERROR within data validity test")
            successes[testset] = (
                "Version: {}, {}: {}".format(magpyversion, testset, (te - ts).total_seconds()))
        except Exception as excep:
            errors[testset] = str(excep)
            print(datetime.now(timezone.utc).replace(tzinfo=None), "--- ERROR in library {}.".format(testset))
        testset = 'LEMIBIN1'
        try:
            if not os.path.isfile(lemibin1filename):
                raise Exception("ERROR in validity test: file not existing - wrong test environment?")
            ts = datetime.now(timezone.utc).replace(tzinfo=None)
            succ2 = isLEMIBIN1(lemibin1filename)
            dat = readLEMIBIN1(lemibin1filename)
            te = datetime.now(timezone.utc).replace(tzinfo=None)
            # validity tests
            print (dat.stats())
            amount = len(dat)
            if not dat or not len(dat) > 381509:
                 raise Exception("ERROR within data validity test")
            successes[testset] = (
                "Version: {}, {}: {}".format(magpyversion, testset, (te - ts).total_seconds()))
        except Exception as excep:
            errors[testset] = str(excep)
            print(datetime.now(timezone.utc).replace(tzinfo=None), "--- ERROR in library {}.".format(testset))

        break

    t_end_test = datetime.now(timezone.utc).replace(tzinfo=None)
    time_taken = t_end_test - t_start_test
    print(datetime.now(timezone.utc).replace(tzinfo=None), "- Stream testing completed in {} s. Results below.".format(time_taken.total_seconds()))

    print()
    print("----------------------------------------------------------")
    for item in successes:
        print ("{} :     {}".format(item, successes.get(item)))
    if errors == {}:
        print("0 errors! Great! :)")
    else:
        print(len(errors), "errors were found in the following functions:")
        print(" {}".format(errors.keys()))
        print()
        for item in errors:
                print(item + " error string:")
                print("    " + errors.get(item))
    print()
    print("Good-bye!")
    print("----------------------------------------------------------")
