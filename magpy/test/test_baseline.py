#!/usr/bin/env python
"""
Test program to verify the correctness of Baseline determinations

version 1.1.0:

DESCRIPTION:
 Method loads baseline and variometer test data from testdata/baseline/,
 applies baseline adoption/correction with multiple fit functions (including
 split poly+mean, spline, and steffen), and compares the corrected variometer
 data against the original absolute measurements. Also verifies unrotated
 baseline adoption and BLV/IAF/IAGA export round-tripping.

RETURN:
 BOOL
 If all expected tests are satisfied then the test functions return "True".
 Details of the tests are printed to standard out.
"""

local = True
if local:
    import sys
    import os
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    if repo_root not in sys.path:
        sys.path.insert(1, repo_root)

import copy
import tempfile
import traceback
import numpy as np
from magpy.stream import read, date2num, subtract_streams

try:
    from deepdiff import DeepDiff
except ImportError:
    DeepDiff = None
    print("Deepdiff not installed - skipping indepth header analysis")


def test_baseline(testpath=None, debug=False):
    if not testpath:
        return False

    base = read(os.path.join(testpath, "ex_baseval.txt"))
    vario = read(os.path.join(testpath, "ex_variomin.cdf"))
    if debug:
        print("Reading basevalue data: {}, N={}".format(base.header.get("sensorid"), base.length()[0]))
        print("Reading variometer data: {}, N={}".format(vario.header.get("sensorid"), vario.length()[0]))

    # Apply the 2022 horizontal rotation extrapolated from ex_variomin.cdf's
    # DataRotationAlpha header (2015..2021 trend ends at -0.988, ~-0.128 deg/yr).
    vario = vario.rotation(alpha=-1.112)
    absxyz = base.copy().idf2xyz().trim(starttime=vario.timerange()[0], endtime=vario.timerange()[1])

    t_start, t_end = base._find_t_limits()
    meanabs = (date2num(t_end) - date2num(t_start)) / 2 + date2num(t_start)

    variants = [
        (
            "poly+mean",
            [
                {"fitfunc": "poly", "extradays": 0, "startabs": t_start, "endabs": meanabs},
                {"fitfunc": "mean", "extradays": 0, "startabs": meanabs, "endabs": t_end},
            ],
        ),
        ("spline", [{"fitfunc": "spline", "extradays": 0}]),
        ("steffen", [{"fitfunc": "steffen", "extradays": 0}]),
    ]

    val = True
    for label, specs in variants:
        v = vario.copy()
        testdict1 = copy.deepcopy(v.header)
        for spec in specs:
            v.baseline(base, debug=debug, **spec)
        v_bc = v.bc(debug=debug)
        if debug:
            print("Baseline correction ({}) done".format(label))
            testdict2 = copy.deepcopy(v_bc.header)
            if DeepDiff is not None:
                print("header differences after running baseline and bc", DeepDiff(testdict1, testdict2))

        varioxyz = v_bc.copy().hdz2xyz()
        teststream = subtract_streams(varioxyz, absxyz)
        if debug:
            print(teststream.ndarray)
        meanx = teststream.mean("x")
        meany = teststream.mean("y")
        meanz = teststream.mean("z")
        print("Mean differences ({}) between DI and BL corrected vario: {:.3f}, {:.3f}, {:.3f}".format(
            label, meanx, meany, meanz
        ))
        for comp, el in zip(("x", "y", "z"), (meanx, meany, meanz)):
            if np.isnan(el) or abs(el) > 1.0:
                print("  FAILED threshold for {} component ({}): {}".format(label, comp, el))
                val = False

    return val


def test_adoption(testpath=None, debug=False):
    if not testpath:
        return False

    ta = True
    base = read(os.path.join(testpath, "ex_baseval.txt"))
    if debug:
        print("Reading basevalue data: {}, N={}".format(base.header.get("sensorid"), base.length()[0]))
    vario = read(os.path.join(testpath, "ex_variomin.cdf"))
    if debug:
        print("Reading variometer data: {}, N={}".format(vario.header.get("sensorid"), vario.length()[0]))
    vario.baseline(base)  # bcfunc is automatically added to the header of vario
    final = vario.bc()
    dec = np.round(final.mean("y"), 2)
    if not dec == 5.94:
        print("expected declination of 5.94 not found: D={}".format(dec))
        ta = False
    else:
        print("baseline adoption: declination test fine")

    # Export test into a temporary directory that is cleaned up automatically.
    with tempfile.TemporaryDirectory() as exportpath:
        print("Exporting to", exportpath)
        print("Writing baseline ...")
        base.write(exportpath, format_type="BLV", deltaF="median")
        if debug:
            print(final.header.get("DataComponents"))
        print("Writing IAF ...")
        final.write(exportpath, format_type="IAF")
        if debug:
            print(final.header.get("DataComponents"))
        print("Writing IAGA ...")
        final.write(exportpath, format_type="IAGA")
        if debug:
            print(final.header.get("DataComponents"))
        finalxyz = final.copy().hdz2xyz()

        # Read data again and check differences.
        t3 = read(os.path.join(exportpath, "WIC22NOV.BIN"))
        s = subtract_streams(finalxyz, t3)
        th = 0.005  # IAF is rounded to 0.1 nT whereas finalxyz keeps float resolution.
        if abs(s.mean("x")) > th or abs(s.mean("y")) > th or abs(s.mean("z")) > th:
            print("IAF export contains something wrong or IAGA export modified data")
            ta = False
        else:
            print("export and content test successfully passed")
    return ta


if __name__ == "__main__":
    exepath = os.path.dirname(os.path.abspath(__file__))
    testpath = os.path.join(exepath, "testdata", "baseline")
    debug = False

    try:
        test1 = test_baseline(testpath=testpath, debug=debug)
    except Exception:
        traceback.print_exc()
        test1 = False

    try:
        test2 = test_adoption(testpath=testpath, debug=debug)
    except Exception:
        traceback.print_exc()
        test2 = False

    if all([test1, test2]):
        print("baseline test successfully finished")
        sys.exit(0)
    else:
        print("baseline test FAILED: test_baseline={}, test_adoption={}".format(test1, test2))
        sys.exit(1)
