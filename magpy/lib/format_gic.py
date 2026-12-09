from io import open
import sys
sys.path.insert(1, '/home/leon/Software/magpy/')  # should be magpy2
from magpy.stream import DataStream, magpyversion
from magpy.core.methods import testtime, extract_date_from_string
import csv
import numpy as np
import os
import re
import string
import logging
from datetime import datetime, timedelta, timezone
import dateutil.parser

KEYLIST = DataStream().KEYLIST
NUMKEYLIST = DataStream().NUMKEYLIST
logger = logging.getLogger(__name__)


def check_date(date_string):
    try:
        return dateutil.parser.parse(date_string.strip())
    except (ValueError, TypeError):
        return False


def isGIC(filename):
    """
    Checks whether a file is a headerless semicolon-separated time-series file
    (e.g., GIC07_20261203).
    """
    lines_to_check = 40
    try:
        with open(filename, newline='', encoding='utf-8', errors='ignore') as csvfile:
            start = csvfile.read(4096)
            if not all([c in string.printable or c.isprintable() for c in start]):
                return False
            if start.count(';') < 2:
                return False
    except Exception:
        return False

    try:
        with open(filename, newline='', encoding='utf-8', errors='ignore') as csv_file:
            csv_reader = csv.reader(csv_file, delimiter=';')
            datelst = []
            col_counts = set()
            for idx, row in enumerate(csv_reader):
                if idx >= lines_to_check:
                    break
                if not row or row[0].strip().startswith('#'):
                    continue
                if len(row) < 2:
                    return False
                dt = check_date(row[0])
                datelst.append(bool(dt))
                col_counts.add(len(row))

            # Every checked data line must start with a valid timestamp and have consistent columns
            if not datelst or not all(datelst) or len(col_counts) != 1:
                return False
    except Exception:
        return False

    logger.debug("format_gic: Found headerless semicolon file {}".format(filename))
    return True


def readGIC(filename, headonly=False, starttime=None, endtime=None,
            columnname=None, columnunits=None, sensorname="GICAUT", debug=False, **kwargs):
    """
    Reads headerless semicolon-separated files of the form:
    2026-12-03 00:00:00;-3.1;34.4404;383.959

    Parameters:
    -----------
    columnname : list of str, optional
        Names assigned to the data columns (excluding the timestamp column).
    columnunits : list of str, optional
        Units assigned to the data columns (excluding the timestamp column).
    """
    getfile = True
    theday = extract_date_from_string(filename)
    try:
        if starttime and theday:
            if not theday[-1] >= datetime.date(testtime(starttime)):
                getfile = False
        if endtime and theday:
            if not theday[0] <= datetime.date(testtime(endtime)):
                getfile = False
    except Exception:
        getfile = True

    if not getfile:
        return DataStream()

    fulldata = []
    comments = {}

    # Optional: extract station/sensor prefix from filename like "GIC07_20261203"
    base = os.path.basename(filename)
    match = re.match(r'^([A-Za-z0-9]+)_(\d{8})', base)
    if match:
        comments['DataID'] = "{}_{}_0001_0001".format(sensorname, match.group(1))
        comments['SensorID'] = "{}_{}_0001".format(sensorname, match.group(1))
        comments['StationID'] = match.group(1)[:3].upper()

    with open(filename, newline='', encoding='utf-8', errors='ignore') as csv_file:
        csv_reader = csv.reader(csv_file, delimiter=';')
        for row in csv_reader:
            if not row:
                continue
            first_cell = row[0].strip()
            if first_cell.startswith('#'):
                lin = ";".join(row).replace('#', '').strip()
                if ':' in lin:
                    k, v = lin.split(':', 1)
                    comments[k.strip()] = v.strip()
                continue

            dt = check_date(first_cell)
            if dt:
                dt_naive = dt.replace(tzinfo=None)
                if starttime and dt_naive < testtime(starttime):
                    continue
                if endtime and dt_naive > testtime(endtime):
                    continue
                data = [dt_naive] + [el.strip() for el in row[1:]]
                fulldata.append(data)

    if not fulldata:
        return DataStream(header=comments)

    # Transpose data into columns
    transp = list(zip(*fulldata))
    num_data_cols = len(transp) - 1

    # Assign keys from MagPy DataStream.KEYLIST (NUMKEYLIST first, fallback to strkeys)
    numkeys = list(NUMKEYLIST)
    strkeys = ['str1', 'str2', 'str3', 'str4']
    assign = {0: 'time'}
    numN = 0
    strN = 0

    array = [[] for _ in KEYLIST]
    array[0] = np.asarray(transp[0], dtype=object)

    for data_idx in range(num_data_cols):
        col_values = transp[data_idx + 1]
        # Clean empty values to nan for numerical test
        cleaned = [np.nan if elem == '' else elem for elem in col_values]
        try:
            arr = np.asarray(cleaned, dtype=float)
            key = numkeys[numN]
            numN += 1
        except (ValueError, TypeError):
            arr = np.asarray(col_values, dtype=object)
            key = strkeys[strN]
            strN += 1

        assign[data_idx + 1] = key
        pos = KEYLIST.index(key)
        array[pos] = arr

        # Set column name (from columnname list or default MagPy key)
        if columnname and data_idx < len(columnname) and columnname[data_idx]:
            comments['col-{}'.format(key)] = str(columnname[data_idx])
        else:
            comments['col-{}'.format(key)] = key

        # Set column unit if provided
        if columnunits and data_idx < len(columnunits) and columnunits[data_idx]:
            comments['unit-col-{}'.format(key)] = str(columnunits[data_idx])

    if debug:
        print("GIC import: Assigned columns ->", assign)

    if headonly:
        array = [[] for _ in KEYLIST]

    final_array = np.asarray([np.asarray(el, dtype=object) for el in array], dtype=object)
    return DataStream(header=comments, ndarray=final_array)


if __name__ == '__main__':
    import subprocess

    print()
    print("----------------------------------------------------------")
    print("TESTING: GIC / SEMICOLON FORMAT LIBRARY")
    print("THIS IS A TEST RUN OF THE HEADERLESS SEMICOLON LIBRARY.")
    print("All main methods will be tested. This may take a while.")
    print("----------------------------------------------------------")
    print()

    errors = {}
    successes = {}
    testrun = 'GIC07_20261203'
    t_start_test = datetime.now(timezone.utc).replace(tzinfo=None)

    # Create sample lines matching the three provided data layouts
    test_cases = {
        'GIC_3COLS': [
            "2026-12-03 00:00:00;-3.1;34.4404;383.959",
            "2026-12-03 00:00:01;-3.1;31.3932;380.9118",
            "2026-12-03 00:00:02;-3.1;16.1567;365.6753",
        ],
        'GIC_2COLS': [
            "2026-12-03 00:00:00;9.1;-513.9078",
            "2026-12-03 00:00:01;9.1;-531.9439",
            "2026-12-03 00:00:02;9.1;-516.9138",
            "2026-12-03 00:00:03;9.1;-513.9078",
        ],
        'GIC_5COLS': [
            "2026-12-03 00:00:00;-3.5;269.3436;43.975;48.297;40.6227",
            "2026-12-03 00:00:01;-3.5;290.2925;47.1379;43.3727;56.6265",
            "2026-12-03 00:00:02;-3.5;266.3508;52.3083;37.7288;42.3652",
            "2026-12-03 00:00:03;-3.5;306.7524;41.0773;57.5205;49.0886",
        ]
    }

    for testset, lines in test_cases.items():
        try:
            filename = os.path.join('/tmp', '{}_{}'.format(testrun, testset))
            with open(filename, 'w', encoding='utf-8') as f:
                f.write("\n".join(lines) + "\n")

            ts = datetime.now(timezone.utc).replace(tzinfo=None)
            if not isGIC(filename):
                raise Exception("isGIC failed to recognize valid file")

            # 1. Test default read (standard KEYLIST assignment)
            dat_default = readGIC(filename)
            if len(dat_default) != len(lines):
                raise Exception("Row count mismatch: expected {}, got {}".format(len(lines), len(dat_default)))

            # 2. Test custom columnname and columnunits
            custom_names = ['GIC_A', 'GIC_B', 'Temp', 'Volt1', 'Volt2']
            custom_units = ['A', 'A', 'degC', 'mV', 'mV']
            dat_custom = readGIC(filename, columnname=custom_names, columnunits=custom_units)
            te = datetime.now(timezone.utc).replace(tzinfo=None)

            # Verify first data column (key 'x') values and metadata
            expected_first_val = float(lines[0].split(';')[1])
            if not np.isclose(dat_custom.ndarray[1][0], expected_first_val):
                raise Exception("Data value mismatch in first data column")
            if dat_custom.header.get('col-x') != 'GIC_A' or dat_custom.header.get('unit-col-x') != 'A':
                raise Exception("Header metadata mismatch for columnname/columnunits")

            successes[testset] = (
                "Version: {}, {}: {} s (rows: {}, cols: {})".format(
                    magpyversion, testset, round((te - ts).total_seconds(), 5),
                    len(dat_custom), len(lines[0].split(';')) - 1
                )
            )
        except Exception as excep:
            errors[testset] = str(excep)
            print(datetime.now(timezone.utc).replace(tzinfo=None), "--- ERROR in library {}.".format(testset))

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