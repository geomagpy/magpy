#!/usr/bin/env python3
# REVIEW-HINWEIS: Code nutzt f-Strings (Python >= 3.6), daher python3 statt python2 im Shebang.
#
# Legende der Review-Kommentare:
#   '# FIX (Review): ...'         -> Fehler gefunden und korrigiert (Original steht meist als Kommentar daneben)
#   '# ###### FRAGE (Review) ...' -> unsicher, Code wurde NICHT veraendert, nur kommentiert
# -*- coding: utf-8 -*-
"""
Created on Wed May 22 11:56:39 2019

@author: Niko Kompein

Freq. Filter

Filters given equidistantly sampled series's "A" with sampling interval "dt"
by frequency range selection.



major recommendation changes by anthropic - opus 5.5 2026-12-11
"""

import numpy as np
import sys
import math # FIX (Review): fuer math.isqrt in ArtExtendSpec
#sys.stdout.flush()
import scipy.signal as sg
#import scipy.fftpack as fft # replaced cause it old and obsolet by scipy.fft
import scipy.fft as fft
import scipy.interpolate as ipol
from scipy.optimize import curve_fit, minimize_scalar
from itertools import chain
import time
from statistics import mode
from scipy.signal.windows import dpss
from scipy.linalg import hankel

debug = False # Print every single output

import matplotlib.pyplot as plt
if( debug):
    print( 'pyplot imported as plt for debugging purposes')



"""
Felderweiterung (Field Augmentation) von Zeitreihen auf periodische 2**n-Laenge.
 
@author: Niko Kompein, Idea by Ramon Egli
Review-Ueberarbeitung: FRAGE-Stellen aufgeloest (Trendkorrektur auf b_avg,
1-Argument-Zweig angeglichen), Kern als eigenstaendige Funktion herausgeloest.
 
Verwendung
----------
Eigenstaendig:
    from fieldaugment import field_augment
    augt, augdata, i0, i1 = field_augment( tseries, aseries, axis = 1)
    augt, augdata, i0, i1 = field_augment( aseries, axis = 1, dt = 0.5)
 
Ueber die Klasse (Wrapper-Methode FIELDAUGMENT, ruft field_augment auf):
    obj.FIELDAUGMENT( tseries, aseries)
    obj.FIELDAUGMENT( aseries)          # tseries = arange( N)* self.dt
    benoetigt self.axis, optional self.debug und self.dt;
    setzt u.a. self.augt, self.augdata, self.orgStartInd, self.orgEndInd
 
Prinzip
-------
1. Spiegeln:  [ a reversed | a | a reversed ]  (Laenge 3N - 2), damit an den
   Uebergaengen zur Originalreihe keine Spruenge entstehen.
2. Mittigen Ausschnitt der Laenge pow2len = 2**ceil( log2( 1.5 N)) schneiden
   (hoechstens 3N - 2).
3. b_avg = Mittel aus b(0) und b(L) (Werte an den Raendern des Ausschnitts).
   Lineare Trendkorrektur in den Erweiterungsstuecken so, dass
       b(0) -> b_avg  und  b(L) -> b_avg,
   die Originalreihe a aber unveraendert bleibt (Ankerpunkte = erster/letzter
   Originalwert, dort Korrektur 0).
4. Optional: halbes Parzen-Fenster auf die Abweichung von b_avg in den
   Erweiterungsstuecken (Gewicht 1 am Original, ~0 am Rand). b(0) = b(L) = b_avg
   bleibt exakt erhalten, zusaetzlich laufen 1. und 2. Ableitung an den Raendern
   gegen 0 -> glatter periodischer Uebergang, kein Leakage durch den Rand.
 
Index-Konvention
----------------
orgStartInd ... Index des ersten Originalwerts im erweiterten Feld
orgEndInd   ... EXKLUSIV, d.h. augdata[ orgStartInd:orgEndInd] == aseries
                (entlang der Zeitachse), orgEndInd - orgStartInd == N
"""
import warnings
 
import numpy as np
 
try:  # scipy >= 1.1
    from scipy.signal.windows import parzen
except ImportError:  # sehr alte scipy-Versionen
    from scipy.signal import parzen
 
 
def _pow2_length( length):
    """Laenge 2**n >= 1.5 N, aber hoechstens 3N - 2 (Laenge der Spiegelreihe)."""
    three_length = 3* length - 2
    cutlen = int( 1.5* length)
    pow2len = 1
    while( pow2len < cutlen):
        pow2len *= 2
    while( pow2len > three_length):
        pow2len //= 2
    return pow2len
 
 
def field_augment( *args, axis = 1, dt = None, use_taper = True, debug = False,
                   return_info = False):
    """
    Erweitert eine oder mehrere Zeitreihen kuenstlich zu einer periodischen
    Reihe der Laenge 2**n.
 
    Parameter
    ---------
    *args       ... ( tseries, aseries) oder ( aseries,)
                    tseries: 1D-Zeitachse der Laenge N (aequidistant)
                    aseries: 1D (N,) oder 2D; Zeit entlang 'axis'
                    Ohne tseries wird tseries = arange( N)* dt erzeugt
                    (dt = 1.0, falls nicht angegeben).
    axis        ... Zeitachse von aseries (0 oder 1). Bei 1D-Eingabe ohne Bedeutung
                    fuer das Ergebnis (1D rein -> 1D raus).
    dt          ... Abtastintervall, nur genutzt wenn tseries fehlt.
    use_taper   ... Parzen-Glaettung der Erweiterungsstuecke um b_avg.
    debug       ... Diagnoseausgaben (und Plot, falls matplotlib vorhanden).
    return_info ... zusaetzlich dict mit dt, b_avg, pow2len, weights zurueckgeben.
 
    Rueckgabe
    ---------
    atseries, aaseries, orgStartInd, orgEndInd [, info]
        aaseries hat dieselbe Orientierung (bzw. 1D) wie aseries.
    """
    ###
    # ARGUMENTE
    ###
    if( len( args) == 2):
        tseries, aseries = args
    elif( len( args) == 1):
        tseries, aseries = None, args[0]
    else:
        raise TypeError( 'field_augment erwartet ( tseries, aseries) oder ( aseries,), '
                         'erhalten: {} Argumente'.format( len( args)))
    if( axis not in ( 0, 1)):
        raise ValueError( 'axis muss 0 oder 1 sein, erhalten: {}'.format( axis))
 
    aseries = np.asarray( aseries)
    is_one_dim = ( aseries.ndim == 1)
    if( is_one_dim):
        aseries = aseries[np.newaxis, :] if axis == 1 else aseries[:, np.newaxis]
    elif( aseries.ndim != 2):
        raise ValueError( 'aseries muss 1D oder 2D sein, ndim = {}'.format( aseries.ndim))
 
    # intern immer: Zeilen = Reihen, Spalten = Zeit
    work = aseries if axis == 1 else aseries.T
    if( not ( np.issubdtype( work.dtype, np.floating) or np.iscomplexobj( work))):
        work = work.astype( np.float64)  # int-Daten -> In-place-Operationen moeglich
    n_series, length = work.shape
    if( length < 2):
        raise ValueError( 'Zeitreihe braucht mindestens 2 Werte, erhalten: {}'.format( length))
 
    if( tseries is None):
        step = 1.0 if dt is None else float( dt)
        tseries = np.arange( length)* step
    else:
        tseries = np.asarray( tseries, dtype = np.float64).ravel()
        if( tseries.size != length):
            raise ValueError( 'Laenge von tseries ({}) passt nicht zur Zeitachse von '
                              'aseries ({})'.format( tseries.size, length))
    dt_ = ( tseries[-1] - tseries[0])/ float( length - 1)
 
    ###
    # SPIEGELN (3N - 2) UND MITTIG AUF 2**n SCHNEIDEN
    ###
    arev = work[:, ::-1]
    three_aseries = np.hstack( ( arev, work[:, 1:], arev[:, 1:]))
    three_length = three_aseries.shape[1]                      # == 3N - 2
    # Originalreihe beginnt in three_aseries bei Index length - 1
    three_t = tseries[0] + ( np.arange( three_length) - ( length - 1))* dt_
 
    pow2len = _pow2_length( length)
    remlen = three_length - pow2len
    first = remlen // 2
 
    aaseries = three_aseries[:, first:first + pow2len].copy()
    atseries = three_t[first:first + pow2len]
    orgStartInd = length - 1 - first
    orgEndInd = orgStartInd + length                           # exklusiv
    last_org = orgEndInd - 1                                   # letzter Originalwert
 
    n_ext_start = orgStartInd                                  # Samples vor dem Original
    n_ext_end = pow2len - orgEndInd                            # Samples nach dem Original
    if( n_ext_start == 0 or n_ext_end == 0):
        warnings.warn( 'field_augment: N = {} ist zu kurz fuer eine beidseitige '
                       'Erweiterung (vorne {}, hinten {} Samples). Die Seite ohne '
                       'Erweiterung erreicht b_avg nicht.'.format( length, n_ext_start, n_ext_end))
 
    ###
    # ZIELWERT b_avg UND LINEARE TRENDKORREKTUR
    #   vorne : Gerade von ( b(0) - b_avg) bei Index 0 auf 0 bei orgStartInd
    #   hinten: Gerade von 0 bei last_org auf ( b(L) - b_avg) bei Index L
    #   -> b(0) = b(L) = b_avg, Originalwerte unveraendert
    ###
    b0 = aaseries[:, 0].copy()
    bL = aaseries[:, -1].copy()
    b_avg = np.nanmean( np.vstack( ( b0, bL)), axis = 0)       # (n_series,)
 
    if( n_ext_start > 0):
        ramp = np.linspace( 1.0, 0.0, n_ext_start + 1)         # 1 bei Index 0, 0 bei orgStartInd
        aaseries[:, :orgStartInd + 1] -= ( b0 - b_avg)[:, np.newaxis]* ramp
    if( n_ext_end > 0):
        ramp = np.linspace( 0.0, 1.0, n_ext_end + 1)           # 0 bei last_org, 1 bei Index L
        aaseries[:, last_org:] -= ( bL - b_avg)[:, np.newaxis]* ramp
 
    ###
    # TAPER UM b_avg (halbe Parzen-Fenster, Gewicht 1 an den Ankerpunkten)
    ###
    if( use_taper):
        if( n_ext_start > 0):
            n_b = n_ext_start + 1
            w = parzen( 2* n_b - 1)[:n_b]                      # steigend, w[-1] == 1
            seg = aaseries[:, :n_b]
            aaseries[:, :n_b] = b_avg[:, np.newaxis] + ( seg - b_avg[:, np.newaxis])* w
        if( n_ext_end > 0):
            n_e = n_ext_end + 1
            w = parzen( 2* n_e - 1)[n_e - 1:]                  # fallend, w[0] == 1
            seg = aaseries[:, last_org:]
            aaseries[:, last_org:] = b_avg[:, np.newaxis] + ( seg - b_avg[:, np.newaxis])* w
        # Rand exakt setzen (Parzen-Randwert ist ~1e-9, nicht exakt 0)
        if( n_ext_start > 0):
            aaseries[:, 0] = b_avg
        if( n_ext_end > 0):
            aaseries[:, -1] = b_avg
 
    # FIX (Review 4): Leistungsgewichte fuer die Dichte-Skalierung
    #   Amplitudengewicht des stochastischen Anteils: 1 im Original, die
    #   halben Parzen-Fenster in den Erweiterungen (ohne use_taper: 1 ueberall).
    #   WindowScale = sqrt( mean( power_weights**2)) ( FFT) bzw. mit den
    #   DPSS-Tapern gewichtet ( Slepian). Die lineare Trendkorrektur ist
    #   deterministisch (nur tiefste Frequenzen) und bleibt unberuecksichtigt.
    power_weights = np.ones( pow2len)
    if( use_taper):
        if( n_ext_start > 0):
            power_weights[:n_ext_start] = parzen( 2* ( n_ext_start + 1) - 1)[:n_ext_start]
        if( n_ext_end > 0):
            power_weights[pow2len - n_ext_end:] = parzen( 2* ( n_ext_end + 1) - 1)[n_ext_end + 1:]

    # lineares Gewicht (vormals self.taper), Laenge exakt pow2len
    weights = np.hstack( ( np.linspace( 0.0, 1.0, n_ext_start, endpoint = False),
                           np.ones( length),
                           np.linspace( 1.0, 0.0, n_ext_end + 1)[1:]))
 
    if( debug):
        print( 'N = {}, pow2len = {}, three_length = {}'.format( length, pow2len, three_length))
        print( 'orgStartInd = {}, orgEndInd (exkl.) = {}'.format( orgStartInd, orgEndInd))
        print( 'Erweiterung vorne/hinten: {}/{}'.format( n_ext_start, n_ext_end))
        print( 'dt = {}, b_avg = {}'.format( dt_, b_avg))
        try:
            import matplotlib.pyplot as plt
            plt.plot( atseries, np.real( aaseries[0]), 'r', label = 'erweitert')
            plt.plot( tseries, np.real( work[0]), 'g--', label = 'original')
            plt.axhline( np.real( b_avg[0]), color = 'k', lw = 0.5, label = 'b_avg')
            plt.legend()
            plt.show()
        except ImportError:
            pass
 
    ###
    # RUECK IN EINGANGSORIENTIERUNG
    ###
    if( is_one_dim):
        aaseries = aaseries.ravel()
    elif( axis == 0):
        aaseries = aaseries.T
 
    if( return_info):
        info = { 'dt': dt_, 'b_avg': b_avg, 'pow2len': pow2len, 'weights': weights,
                 'power_weights': power_weights,
                 'n_series': n_series,
                 'n_ext_start': n_ext_start, 'n_ext_end': n_ext_end}
        return atseries, aaseries, orgStartInd, orgEndInd, info
    return atseries, aaseries, orgStartInd, orgEndInd



class FrqFilter:
    """
    FrqFilter, V2.0
    ===============

    Spektralanalyse und Frequenzfilterung aequidistant abgetasteter
    Zeitreihen (entwickelt fuer geomagnetische Daten, allgemein verwendbar).
    Spektren werden als zweiseitige Amplitudendichte in A/sqrt( Hz) in
    fftshift-Anordnung geliefert (A = Einheit der Daten, z.B. nT).
    Literatur: siehe Abschnitt LITERATUR am Ende, Verweise als [n].


    AENDERUNGEN V2.0 (Review 2026-12, anthropic opus 5.5)
    -------------------------------------------------------
    Skalierung und Transformation
    -- Dichte-Skalierung einheitlich: AmplitudeScale = sqrt( fmin* dt**2)/
       WindowScale; WindowScale = sqrt( mean( w**2)) (Hann ohne aug) bzw. aus
       den Leistungsgewichten der Augmentation ( self.AugPowerWeights) [1].
       Pruefung mit weissem Rauschen (Soll 1.00): FFT und Slepian 0.99-1.01
       auf dem jeweiligen Raster (nach Interpolation auf das Originalraster
       bei aug: einzelne FFT ~0.95, Varianzverlust der Interpolation).
    -- Inverse FFT korrekt: ifft( ifftshift( filtfdata))/ AmplitudeScale,
       Division durch das Hann-Fenster mit Untergrenze winfloor, ungueltige
       Randbereiche in self.filtvalid markiert; reelle Daten -> reelle Reihe.
    -- Mittelwert wird vor der FFT entfernt und in jeder Ausgabe-Zeitreihe
       wieder addiert; exakter Ausschnitt statt Interpolation in __Ret2OldLen__.
    -- __faxis__: Versatz +fmin aller f >= 0 entfernt (7.000 Hz erschien
       bei 7.033 Hz). Neu: self.fraxis (immer Hz), self.dcind; posind/negind
       nur f > 0 bzw. f < 0; bei PeriodAxis ist der DC-Bin inf.
    -- Namenskollision Methode/Attribut behoben: Spektren liegen in
       self.fdataFFT und self.fdataSlep (vorher self.fdata/ self.fdataMag,
       die die Methoden fdata()/ fdataMag() nach dem ersten Aufruf
       ueberdeckten). Wiederholte Aufrufe sind jetzt moeglich.
    Multitaper
    -- DPSS-Taper korrekt normiert (mean( v**2) = 1), NW = W (vorher 2 NW),
       eigenwertgewichtetes Mittel der Leistungen statt Median [2, 3, 4].
       self.slepScale entfaellt.
    -- Neu: __SlepGainToFFT__ uebertraegt einen Filter vom Slepian-Spektrum
       auf das FFT-Spektrum (relatives eps, auch fuer Daten in Tesla).
    -- Neu: SimsSlepian (Taper-Kreuzspektren je Komponente, ueber
       Zeitintervalle gemittelt; Kohaerenz als Tondetektor) [3, 5, 6, 7].
    -- Entfernt: fdataAng/ __MySlepianApproachAng__ (systematische Fehler).
    Filter
    -- lbub/exp-Fenster auf der echten |f|-Achse, symmetrisch fuer positive
       und negative Frequenzen; Grenzen bei PeriodAxis als Perioden.
    -- GetNoiseLevel: Anteil perc der hoechsten positiven Frequenzen,
       'mean' oder 'median' mit chi^2-Korrektur [3].
    Oberwellen
    -- Neu: SSAFilterSpec (Peaks auf die Grundwelle reduzieren, Oberwellen
       auf den Untergrund mit Zufallsphase) [8, 9, 10]. RemoveSubHarm nutzt
       jetzt SSAFilterSpec statt PCARotate (PCARotate mit -80 dB aenderte
       die Reihe praktisch nicht).
    DeSpike
    -- Kandidaten ueber den modifizierten Z-Score der 2. Differenz [11];
       ersetzt wird NUR, wenn ein Kandidat mehr als lvl von der Hilfsreihe
       abweicht. Default lvl = 3* 1.4826* MAD( diff( data)) [12].
       Vorher wurden mit Defaults ~17 % aller Samples ersetzt.
    -- rplval: 'nearest', 'zero', 'previous', 'next' entfernt (Warnung,
       'linear' wird verwendet); unbekannte Werte -> Fehler.
    -- DSpike() neu: DeSpike der mittelwertfreien Reihe ohne Seiteneffekt,
       1D-Eingabe ergibt 1D-Ausgabe.
    Sonstiges
    -- field_augment als eigenstaendige Funktion; liefert power_weights.
    -- 1D-Daten mit axis = 1 -> Abbruch mit MyException.
    -- AnaSig fuer axis = 0 und 1, mit und ohne aug.


    VERSIONSGESCHICHTE (kurz)
    -------------------------
    V1.8  Multitaper mit dynamischer Taperzahl [4]; PCARotate (in V2.0
          durch SSAFilterSpec ersetzt).
    V1.7  DeSpike fuer axis 0 und 1, Kandidaten aus Minima/ Maxima
          (in V2.0 durch Z-Score + Schwellwert ersetzt).
    V1.5  lbub-Filter; Field Augmentation fuer beide Achsen.
    V1.4  AmplitudeScale = sqrt( fmin* dt**2); t = arange( N)* dt.
    V1.2  Erste Fassung: FFT, Field Augmentation (Idee R. Egli, ZAMG),
          GetNoiseLevel, frqfilter.


    KONSTRUKTOR
    -----------
    FrqFilter( data, axis = 0, dt = 1.0, **optionen)

    data         numpy.ndarray, 1D oder 2D, aequidistant abgetastet, ohne NaN
                 (NaN/inf vorher mit DeSpike/ DSpike ersetzen).
    axis         Zeitachse: 0 -> data.shape = ( N, ncomp), 1 -> ( ncomp, N).
                 1D-Daten nur mit axis = 0 (sonst MyException).
    dt           Abtastintervall in s (Default 1.0).
    Optionen:
    aug          True: Field Augmentation vor der FFT (siehe field_augment),
                 kein Zeitfenster. False (Default): Hann-Fenster [13].
    PeriodAxis   True: faxis in Perioden (1/ f), lbub/exp-Grenzen ebenfalls
                 als Perioden. Default False.
    lbub         ( lb, ub, de): Bandfilter zwischen lb und ub.
    exp          ( ce, de): doppelseitiges Exponentialfenster um +-ce.
                 de = Steilheit: das Fenster faellt um D = exp( de) dB ueber
                 die Haelfte der positiven Bins [13]. de ~ 1 filtert kaum,
                 de ~ 8-10 ist ein harter Filter.
    kind         'pass' | 'block' (zusammen mit lbub oder exp).
    NumOfSlep    Anzahl Slepian-Taper fuer fdataMag (Default 5).
    DynSlep      True: Taperzahl adaptiv bestimmen [4].
    RemoveSubHarm True: Oberwellen vor fdata()/ fdataMag() mit SSAFilterSpec
                 entfernen.
    despike      True: DeSpike vor der FFT. Dazu:
      rplval     'mean' (Default, gewichtetes Mittel der Nachbarn),
                 'linear' | 'slinear' | 'quadratic' | 'cubic' (interp1d [14]),
                 'nan' oder eine Zahl.
      lvl        Schwellwert je Komponente (Skalar oder Liste, Einheit der
                 Daten). Default 3* 1.4826* MAD( diff( data)).
      despikeperc Anteil (0...1) der staerksten Kandidaten, die geprueft werden.
      percvals   [75, 25] (nur noch fuer Debug-Ausgaben verwendet).
    debug        True: Zwischenausgaben und Plots.
    Attribut (nach dem Konstruktor setzbar):
    KeepAugSpec  True: Spektren bei aug auf dem augmentierten Raster lassen
                 (keine Interpolation auf das Originalraster).


    ERGEBNIS-ATTRIBUTE
    ------------------
    faxis        Frequenzen (Hz) bzw. Perioden (s), fftshift-Anordnung.
    fraxis       Frequenzen in Hz, auch bei PeriodAxis.
    posind       Indizes mit f > 0;  negind: f < 0;  dcind: f = 0.
    fmin, fnyq   Frequenzaufloesung 1/( N dt) und Nyquistfrequenz 1/( 2 dt).
    fdataFFT     FFT-Spektrum (komplex, A/sqrt( Hz)), aus fdata().
    fdataSlep    Multitaper-Spektrum (Betrag aus Slepian, Phase der FFT),
                 aus fdataMag().
    filter       Filterfenster (gleiche Laenge wie faxis).
    filtfdata    gefiltertes Spektrum;  filtdata: gefilterte Zeitreihe
                 (Originallaenge, mit Mittelwert).
    filtvalid    ohne aug: False, wo das Hann-Fenster < winfloor war
                 (Raender; dort ist filtdata unzuverlaessig).
    AugPowerWeights Leistungsgewichte der Augmentation (None ohne aug).
    avg          Mittelwert je Komponente (wird in Zeitreihen re-addiert).


    BEISPIEL-DATEN (fuer alle Beispiele)
    ------------------------------------
        import numpy as np
        from frqfilter import FrqFilter, field_augment
        rng = np.random.default_rng( 0)
        dt = 0.1
        t = np.arange( 6000)* dt
        x = np.vstack( [ 20.0 + np.sin( 2* np.pi* 0.5* t + k)
                         + 0.3* np.sin( 2* np.pi* 1.5* t)
                         + 0.1* rng.standard_normal( t.size) for k in range( 3)])
        # x.shape = ( 3, 6000) -> axis = 1;  x.T mit axis = 0


    METHODEN
    --------
    fdata()
        FFT-Spektrum (A/sqrt( Hz)) mit Hann-Fenster oder Field Augmentation.
        Rueckgabe: faxis, fdataFFT (Form wie data). Quelle: [1], [13].
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True)
            faxis, S = F.fdata()
            fpk = faxis[F.posind][ np.argmax( np.abs( S[0, F.posind]))]   # 0.5 Hz

    fdataMag( )
        Multitaper-Spektrum (Slepian-Taper, NW = 5, NumOfSlep Taper,
        eigenwertgewichtet). Betrag mit geringerer Varianz als fdata();
        nicht invertierbar (zum Filtern siehe __SlepGainToFFT__).
        Rueckgabe: faxis, fdataSlep. Quelle: [2], [3], [4] (DynSlep).
        Beispiel:
            F = FrqFilter( data = x.T, axis = 0, dt = dt, NumOfSlep = 5)
            faxis, M = F.fdataMag()                # M.shape = ( 6000, 3)
            F = FrqFilter( data = x, axis = 1, dt = dt, DynSlep = True)
            faxis, M = F.fdataMag();  print( F.NumOfSlep)

    frqfilter()
        Filtert mit lbub oder exp ( kind = 'pass' | 'block') im FFT-Bereich
        und transformiert zurueck.
        Rueckgabe: faxis, filtfdata, filter, filtdata (filtdata mit
        Mittelwert, Originallaenge). Quelle: [1], [13].
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True,
                           lbub = ( 0.3, 0.8, 8.0), kind = 'pass')
            faxis, filtS, filt, y = F.frqfilter()  # nur 0.5 Hz bleibt
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True,
                           PeriodAxis = True, lbub = ( 1.25, 3.33, 8.0), kind = 'pass')
            faxis, filtS, filt, y = F.frqfilter()  # gleiches Band in Perioden
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True,
                           exp = ( 1.5, 8.0), kind = 'block')
            faxis, filtS, filt, y = F.frqfilter()  # 1.5 Hz entfernt

    GetNoiseLevel( data = None, perc = 0.05, stat = 'mean', dof = None)
        Rauschpegel (A/sqrt( Hz)) aus dem Anteil perc der hoechsten positiven
        Frequenzen. data = None: Multitaper-Spektrum (fdataSlep, wird bei
        Bedarf berechnet). stat = 'median' mit chi^2-Korrektur (dof = 2 fuer
        ein FFT-Spektrum, 2* NumOfSlep fuer fdataSlep). Rueckgabe: float.
        Quelle: [3] (Kap. 6, chi^2-Verteilung von Spektralschaetzern).
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt)
            noise = F.GetNoiseLevel( perc = 0.2, stat = 'median')
            faxis, S = F.fdata()
            noise_fft = F.GetNoiseLevel( data = S, perc = 0.2)
            # beide ~ 0.1* sqrt( dt) = 0.0316

    DeSpike()
        Ersetzt Spikes, NaN und inf in self.data (mit Mittelwert). Kandidaten
        aus FindPercMostOffSamples; ersetzt wird nur, wenn |Sample - Hilfsreihe|
        > lvl. Rueckgabe: despdata, newchgind (ersetzte Indizes je Komponente).
        Quelle: [11], [12], [14].
        Beispiel:
            xs = x.copy();  xs[:, 1234] += 8.0
            F = FrqFilter( data = xs, axis = 1, dt = dt, rplval = 'mean',
                           lvl = [ 1.0, 1.0, 1.0])
            y, idx = F.DeSpike()                   # idx -> [ 1234] je Komponente

    DSpike()      (neu)
        DeSpike der mittelwertfreien Reihe; self.data bleibt unveraendert,
        Ausgabe mit Mittelwert und in der Form der Eingabe (1D bleibt 1D).
        Rueckgabe: DeSpikedData, newchgind. Quelle: [11], [12].
        Beispiel:
            F = FrqFilter( data = xs, axis = 1, dt = dt, rplval = 'linear')
            y, idx = F.DSpike()
            F = FrqFilter( data = xs[0], dt = dt)
            y1, idx1 = F.DSpike()                  # y1.shape = ( 6000,)

    FindPercMostOffSamples( spikewidth = 5, zthresh = 1.5)
        Spike-Kandidaten: echte Extrema, deren 2. Differenz einen
        modifizierten Z-Score |0.6745 ( d2 - median)/ MAD| > zthresh hat,
        gruppiert ueber spikewidth Samples. Rueckgabe: Liste boolescher
        Masken je Komponente. Quelle: [11].
        Beispiel:
            F = FrqFilter( data = xs, axis = 1, dt = dt)
            cand = F.FindPercMostOffSamples( zthresh = 3.5)
            cand[0][1234]                          # True

    AnaSig()
        Analytisches Signal (Hilbert) der mittelwertfreien Reihe, optional
        mit aug gegen Randeffekte. Rueckgabe: Huellkurve |z|, Phase arg( z);
        self.Anadata = z + avg. Sinnvoll fuer schmalbandige Reihen, also
        nach einem Bandpass. Quelle: [15].
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True,
                           lbub = ( 0.3, 0.8, 8.0), kind = 'pass')
            faxis, filtS, filt, y = F.frqfilter()
            G = FrqFilter( data = y, axis = 1, dt = dt, aug = True)
            env, phase = G.AnaSig()                # env ~ 1.0

    SSAFilterSpec( mode = 'fundamental', f0 = None, peak_db = 10, fund_db = 15,
                   side_db = 3, edge_db = 3, rel_tol = 0.01, maxmiss = 2,
                   maxorder = None, basewin = None, base_rank = 3,
                   fill = 'noise', seed = 0, L = None, rank = None,
                   energy = None, threshold_db = None, alpha = 0.01)      (neu)
        Oberwellenfilter auf self.fdataFFT (nach __myFFTproc__): Untergrund
        aus gleitendem Median + SSA, Peaks ueber dem Untergrund werden zu
        Reihen k* f0 gruppiert; 'fundamental' laesst f0 stehen und senkt
        2 f0, 3 f0, ... auf den Untergrund ('noise': Zufallsphase).
        Weitere Modi: 'remove', 'extract', 'denoise'.
        Oberwellen muessen eine Fehlalarm-Schwelle (alpha je Reihe) aus der
        Rauschstatistik des Spektrums ueberschreiten (Exponentialverteilung
        der Leistung, Bonferroni ueber Fensterbreite und Ordnungen) [3].
        Ergebnis: self.filtfdataSSA, self.filtdataSSA, self.SSAInfo
        (je Komponente 'series' mit f0 und [( k, f_k)]).
        Quelle: [8], [9], [10].
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True)
            F.__myFFTproc__()
            F.SSAFilterSpec( mode = 'fundamental')
            F.__Ret2OldLen__()                     # filtdataSSA: Originallaenge + avg
            F.SSAInfo[0]['series'][0]['f0']        # ~ 0.5 Hz, nur Oberwelle k = 3
            # oder direkt: FrqFilter( ..., RemoveSubHarm = True).fdata()

    SimsSlepian( seglen = None, overlap = 0.5, W = 4, K = None,
                 bands_per_decade = 8, min_ratio = 0.999, prewhiten = 'ar1')   (neu)
        Je Komponente: K Slepian-Eigenspektren je Zeitintervall, daraus die
        K x K Taper-Kreuzspektralmatrix, gemittelt ueber die Intervalle (Sims-
        artige Mittelung). PSD = gewichtete Spur, Kohaerenz = lambda_max/ Spur:
        hoch fuer stationaere Toene, ~ 1/ K fuer Rauschen. 99 %-Schwelle per
        Monte Carlo, AR(1)-Prewhitening gegen Scheintoene in rotem Rauschen.
        Ausgaben in der Orientierung von data: SimsFaxis, SimsPSD, SimsAmp,
        SimsCoh, SimsOff, SimsCohCrit, SimsValid, SimsBand, SimsRho, SimsInfo.
        Quelle: [5] (Mittelung), [3], [6] (Multitaper, Eigenspektren),
        [7] (Rotes Rauschen, AR(1)-Hintergrund).
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt)
            F.SimsSlepian( seglen = 1024, W = 4)
            ton = F.SimsValid & ( F.SimsCoh[0] > F.SimsCohCrit)
            F.SimsFaxis[ ton]                      # Bins um 0.5 Hz und 1.5 Hz
            # (99 %-Schwelle: ~1 % der Rausch-Bins liegen ebenfalls darueber)

    PCARotate( TmSeries, L = None, rank = None, energy = None, threshold_db = None)
        SSA-Rekonstruktion einer Reihe aus den ausgewaehlten Komponenten.
        Rueckgabe: PCATmSeries, Maxind, Maxvecs, Maxvals, MaxVt,
        MaxApproxSerLen. Quelle: [8], [9].
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt)
            r = F.PCARotate( x[0] - x[0].mean(), rank = 4)
            glatt = r[0]                           # 2 Sinus = 4 Komponenten

    ArtExtendSpec( FrqSeries, L = None, rank = None, energy = None, threshold_db = None)
        SSA-Zerlegung einer Reihe (Kompatibilitaets-Wrapper).
        Rueckgabe: ind, U, s, Vt, H, N. Quelle: [8].
        Beispiel:
            ind, U, s, Vt, H, N = F.ArtExtendSpec( x[0] - x[0].mean(), L = 200,
                                                   energy = 0.99)

    GenerateHankel( Series, L)  /  diagonalAveragedArray( H)
        Trajektorienmatrix L x ( N - L + 1) bzw. Rueckweg durch Mittelung
        ueber die Antidiagonalen. Quelle: [8].
        Beispiel:
            H = F.GenerateHankel( x[0], 100)
            np.allclose( F.diagonalAveragedArray( H), x[0])   # True

    crossings_nonzero_all( data)
        Anzahl der Vorzeichenwechsel einer Reihe.
        Beispiel:
            n = F.crossings_nonzero_all( x[0] - x[0].mean())   # ~ 2* 0.5 Hz* 600 s

    ThomsonMultitaperAdj( Spektrum)
        Adaptive Bestimmung der Taperzahl (intern fuer DynSlep, nutzt EstSpec
        und EstWeigh). Rueckgabe: nOpt, EstSpec. Quelle: [4], [2].
        Beispiel:
            F = FrqFilter( data = x, axis = 1, dt = dt, DynSlep = True)
            faxis, M = F.fdataMag();  F.NumOfSlep

    FIELDAUGMENT( tseries, data)  /  field_augment( tseries, data, axis, dt)
        Field Augmentation: Spiegeln, Ausschnitt der Laenge 2**n >= 1.5 N,
        lineare Trendkorrektur der Erweiterung auf b_avg, halbe Parzen-
        Fenster an den Raendern [13]. Der Mittelwert wird in __myFFTproc__
        vorher entfernt. Die Erweiterung ist eine gespiegelte Kopie: Toene
        verlieren dadurch ihre Phasenkohaerenz ueber die volle Laenge.
        FIELDAUGMENT setzt zusaetzlich augt, augdata, orgStartInd,
        orgEndInd (exklusiv), fmin, AugPowerWeights.
        Rueckgabe: augt, augdata, orgStartInd, orgEndInd.
        Quelle: Idee R. Egli (ZAMG, pers. Mitteilung); Parzen-Fenster [13].
        Beispiel:
            xm = x - x.mean( axis = 1, keepdims = True)
            augt, augx, i0, i1 = field_augment( t, xm, axis = 1)
            np.allclose( augx[:, i0:i1], xm)       # True, augx.shape = ( 3, 16384)
            F = FrqFilter( data = x, axis = 1, dt = dt)
            augt, augx, i0, i1 = F.FIELDAUGMENT( t, xm)


    INTERNE METHODEN, die direkt genutzt werden koennen
    ---------------------------------------------------
    __myFFTproc__()            FFT -> self.fdataFFT (augmentierte Laenge). [1]
    __MySlepianApproachMag__( W = 5)  Multitaper -> self.fdataSlep. [2], [3]
    __SlepGainToFFT__( filtfdataMag = None, eps = 1e-12)      (neu)
        Gain G = |filtfdataMag|/ |fdataSlep| auf self.fdataFFT anwenden ->
        self.filtfdata. eps ist relativ zum Maximum je Komponente.
    __myInvFFTProc__( winfloor = 0.1)  filtfdata -> filtdata (mittelwertfrei).
    __WinCorr__( td, tax, winfloor = 0.1)   Hann-Fenster herausrechnen (ohne aug),
        genutzt von __myInvFFTProc__ und SSAFilterSpec.
    __Ret2OldLen__()  Spektren auf das Originalraster, Zeitreihen ausschneiden
        und avg addieren; bereits zurueckgefuehrte Arrays werden uebersprungen.
    Beispiel (Filter im Slepian-Spektrum festlegen, Zeitreihe ueber FFT):
            F = FrqFilter( data = x, axis = 1, dt = dt, aug = True)
            F.__MySlepianApproachMag__( W = 5)
            F.__myFFTproc__()                      # danach, gleiche Laenge
            F.filtfdataMag = np.where( np.abs( F.fraxis) > 1.0, 0.0, F.fdataSlep)
            F.__SlepGainToFFT__()
            F.__myInvFFTProc__()
            F.__Ret2OldLen__()                     # F.filtdata: Tiefpass 1 Hz


    LITERATUR
    ---------
    [1]  Heinzel, G., Ruediger, A., Schilling, R. (2002): Spectrum and
         spectral density estimation by the Discrete Fourier transform (DFT),
         including a comprehensive list of window functions and some new
         flat-top windows. Max-Planck-Institut fuer Gravitationsphysik,
         Hannover.
    [2]  Thomson, D. J. (1982): Spectrum estimation and harmonic analysis.
         Proceedings of the IEEE 70(9), 1055-1096.
    [3]  Percival, D. B., Walden, A. T. (1993): Spectral Analysis for
         Physical Applications: Multitaper and Conventional Univariate
         Techniques. Cambridge University Press.
    [4]  Karnik, S., Romberg, J., Davenport, M. A. (2021): Thomson's
         multitaper method revisited. arXiv:2103.11586.
    [5]  Sims, W. E., Bostick, F. X., Smith, H. W. (1971): The estimation of
         magnetotelluric impedance tensor elements from measured data.
         Geophysics 36(5), 938-942.
    [6]  Slepian, D. (1978): Prolate spheroidal wave functions, Fourier
         analysis, and uncertainty - V: The discrete case. Bell System
         Technical Journal 57(5), 1371-1430.
    [7]  Mann, M. E., Lees, J. M. (1996): Robust estimation of background
         noise and signal detection in climatic time series. Climatic Change
         33, 409-445.
    [8]  Golyandina, N., Nekrutkin, V., Zhigljavsky, A. (2001): Analysis of
         Time Series Structure: SSA and Related Techniques. Chapman & Hall/CRC.
    [9]  Vautard, R., Ghil, M. (1989): Singular spectrum analysis in nonlinear
         dynamics, with applications to paleoclimatic time series.
         Physica D 35, 395-424.
    [10] Jacobsen, E., Kootsookos, P. (2007): Fast, accurate frequency
         estimators. IEEE Signal Processing Magazine 24(3), 123-125
         (parabolische Peak-Interpolation in _refine_peak).
    [11] Iglewicz, B., Hoaglin, D. C. (1993): How to Detect and Handle
         Outliers. ASQC Quality Press (modifizierter Z-Score).
    [12] Rousseeuw, P. J., Croux, C. (1993): Alternatives to the median
         absolute deviation. Journal of the American Statistical Association
         88(424), 1273-1283 (MAD, Faktor 1.4826).
    [13] Harris, F. J. (1978): On the use of windows for harmonic analysis
         with the discrete Fourier transform. Proceedings of the IEEE 66(1),
         51-83 (Hann-, Parzen-, Exponential-/Poisson-Fenster).
    [14] Virtanen, P. et al. (2020): SciPy 1.0: fundamental algorithms for
         scientific computing in Python. Nature Methods 17, 261-272
         (scipy.interpolate.interp1d, scipy.signal).
    [15] Marple, S. L. (1999): Computing the discrete-time "analytic" signal
         via FFT. IEEE Transactions on Signal Processing 47(9), 2600-2603.
    """
    class MyException(Exception):
        """
        raise self.MyException("My Exception test is...")
        """
        pass
    
    
    
    def __init__( self, **kwargs):
        ###############
        # Defaults
        ###############
        self.PeriodAxis = False
        self.axis = 0
        self.dt = 1.0
        self.aug = False
        self.NumOfSlep = 5
        self.DynNumOfSlep = False
        self.debug = debug
        self.despike = False
        self.despikeperc = 1.0
        self.PercMostOffSamplesList = []
        self.percvals = [75, 25]
        self.RemoveSubHarm = False
        # FIX (Review 4): Leistungsgewichte der Augmentation (gesetzt in FIELDAUGMENT);
        # None = keine Augmentation -> WindowScale aus dem Zeitfenster
        self.AugPowerWeights = None
        # FIX (Review): Defaults fuer Filter-Parameter, sonst AttributeError in
        # frqfilter() / __lbubfilt__ / __expfilt__, wenn kein Filter angegeben wurde
        self.type = None
        self.kind = None
        self.lb, self.ub, self.ce, self.de = None, None, None, None

        
        ###############
        for item, value in kwargs.items():
            #if( not debug):
            #    print( 'item is: {}'.format( item))
            if( 'debug' == item):
                self.debug = value
        try:
            for item, value in kwargs.items():
                #if( not debug):
                #    print( 'item is: {}'.format( item))
                if( 'data' == item):
                    """
                    do .....
                    
                    set up data array A
                    """
                    self.data = value
                    if( self.debug):
                        print( 'self.data is: {}'.format( self.data))
                    
                    self.dim = np.ndim( self.data)
                    if( self.debug):
                        print( 'self.dim is: {}'.format( self.dim))
                    
                    self.shape = np.shape( self.data)
                    if( self.debug):
                        print( 'self.shape is: {}'.format( self.shape))
                if( 'axis' == item):
                    """
                    
                    
                    get axis to derive frequency axis from
                    """
                    self.axis = value
                    if( self.debug):
                        print( 'self.axis is: {}'.format( self.axis))
                if( item == 'despike'):
                    """
                    
                    
                    set despiking to True or False
                    """
                    self.despike = value
                    if( not isinstance( self.despike, bool)):
                        raise self.MyException( 'Despike switch not correctly set...')
                    for item, value in kwargs.items():
                        #if( not debug):
                        #    print( 'item is: {}'.format( item))
                        if( item == 'despikeperc'):
                            """
                            
                            setting percentage value of how much datapoints have to valid
                            to apply DeSpike
                            """
                            self.despikeperc = value
                            # FIX (Review): auch int (z.B. 1) zulassen und Bereich pruefen
                            #if( not isinstance( self.despikeperc, float)):
                            if( not isinstance( self.despikeperc, (int, float)) or isinstance( self.despikeperc, bool)):
                                raise self.MyException( 'Despikeperc is no float...')
                            self.despikeperc = float( self.despikeperc)
                            if( not ( 0.0 <= self.despikeperc <= 1.0)):
                                raise self.MyException( 'Despikeperc has to be between 0.0 and 1.0...')
                            if( self.debug):
                                print( 'self.despikeperc in __init__ routine: {}'.format( self.despikeperc))
                                #sys.exit()
                        if( 'percvals' == item):
                            """
                            
                            
                            get the parameters for inner quartile range
                            for Despiking routine
                            """
                            self.percvals = value
                            if( self.debug):
                                print( 'self.percvals is: {}'.format( self.percvals))
            #print( 'np.shape( self.data)', np.shape( self.data))
            #sys.exit()
            #plt.plot( self.data.flatten(), alpha = 0.3, label = 'self.data')
            #plt.plot( np.gradient( self.data, axis = self.axis).flatten(), alpha = 0.3, label = 'gradient of self.data in self.axis column')
            #plt.show()
            #print( 'np.shape( np.gradient( self.data, axis = self.axis))', np.shape( np.gradient( self.data, axis = self.axis)))
            #print( 'np.shape( np.nanstd( np.gradient( self.data, axis = self.axis), axis = self.axis) )', np.shape( np.nanstd( np.gradient( self.data, axis = self.axis), axis = self.axis) ))
            #print( 'np.nanstd( np.gradient( self.data, axis = self.axis), axis = self.axis)', np.nanstd( np.gradient( self.data, axis = self.axis), axis = self.axis))
            #sys.exit()
            ##################################################################
            # FIX (Review 4): Abbruch bei 1D-Daten mit axis = 1 (eine 1D-Reihe
            # hat nur die Achse 0) und bei ungueltiger Achse
            ##################################################################
            if( np.ndim( self.data) == 1 and self.axis != 0):
                raise self.MyException( '1D-Daten erfordern axis = 0 (uebergeben: axis = {}). '
                                        'Fuer Zeilen-Orientierung data = x[np.newaxis, :] mit axis = 1 verwenden.'.format( self.axis))
            if( np.ndim( self.data) not in ( 1, 2) or self.axis not in ( 0, 1)):
                raise self.MyException( 'data muss 1D oder 2D sein und axis 0 oder 1 (ndim = {}, axis = {})'.format( np.ndim( self.data), self.axis))
            ##################################################################
            # FIX (Review 4): Default-Schwellwert fuer DeSpike robust ueber den
            # MAD der ersten Differenz (sigma = 1.4826* MAD); die Standard-
            # abweichung wurde von den Spikes selbst aufgeblaeht.
            # Ein Sample wird nur ersetzt, wenn es mehr als lvl von der
            # interpolierten Hilfsreihe abweicht.
            ##################################################################
            dd = np.diff( self.data, axis = self.axis)
            mad = np.nanmedian( np.abs( dd - np.nanmedian( dd, axis = self.axis, keepdims = True)), axis = self.axis)
            self.lvl = 3.0* 1.4826* mad
            self.rplval = 'mean'
            # checking for special DeSpiking procedure parameters
            #############
            for item, value in kwargs.items():
                if( item == 'rplval'):
                    self.rplval = self.__check_rplval__( value)   # FIX (Review 4)
                    if( self.debug):
                        print( 'self.rplval is: {}'.format( self.rplval))
                if( item == 'lvl'):
                    self.lvl = value
                    if( self.debug):
                        print( 'self.lvl is: {}'.format( self.lvl))
                # FIX (Review): 'percvals' wurde bisher nur gelesen, wenn auch 'despike'
                # uebergeben wurde. DeSpike() kann aber auch direkt aufgerufen werden.
                if( item == 'percvals'):
                    self.percvals = value
            #############
                if( self.debug):
                    print( 'item is: {}'.format( item))
                if( 'dt' == item):
                    """
                    
                    derive frequency axis
                    
                    """
                    self.dt = float( value)
                    if( self.debug):
                        print( 'self.dt is: {}'.format( self.dt))
                    # FIX (Review): die abgeleiteten Groessen (len, t, fnyq, fmin, ...)
                    # werden jetzt NACH der Schleife berechnet, damit auch der Default
                    # dt = 1.0 funktioniert (vorher: AttributeError 'fmin', wenn dt
                    # nicht uebergeben wurde, obwohl dt laut Doku optional ist).
                if( False): # alter Block, siehe FIX oben
                    self.len = self.shape[self.axis]
                    self.baklen = self.len
                    self.augleng = self.len
                    #self.t = np.arange( 0, float( self.len)* self.dt, self.dt)
                    self.t = np.arange( 0, float( self.len))* self.dt
                    if( self.debug):
                        print( 'self.t is: {}'.format( self.t))
                    self.fnyq = 1.0/ 2.0/ self.dt
                    if( self.debug):
                        print( 'self.fnyq is: {}'.format( self.fnyq))
                    if( self.debug):
                        print( 'self.len is: {}'.format( self.len))
                    self.fmin = 1.0/ float( self.len)/ self.dt
                    if( self.debug):
                        print( 'self.fmin is: {}'.format( self.fmin))
                    self.slepScale = 2.0* self.fnyq#/ np.pi
                    if( self.debug):
                        print( 'self.slepScale is: {}'.format( self.slepScale))
                if( 'PeriodAxis' == item):
                    """
                    
                    Define wether a period axis should be used or a frequency axis
                    
                    """
                    self.PeriodAxis = value
                    if( self.debug):
                        print( 'self.PeriodAxis is: {}'.format( self.PeriodAxis))
                if( 'aug' == item):
                    """
                    
                    
                    get augmentation True or False flag
                    """
                    self.aug = value
                    #ce = value[0] # center frequency
                    #de = value[1] # damping decrement
                    if( self.debug):
                        print( 'self.aug is: {}'.format( self.aug))
                if( 'lbub'  == item):
                    """
                    
                    
                    get lower and upper boundary for filter and damping decrement
                    """
                    self.type = item
                    self.lb = ( value[0])
                    self.ub = ( value[1])
                    self.ce = ( None)
                    self.de = ( value[2])
                    #lb = value[0] # lower boundary frequency
                    #ub = value[1] # upper boundary frequency
                    #de = value[2] # damping decrement
                    if( self.debug):
                        print( 'self.lb, self.ub, self.ce, self.de are: {}, {}, {}, {}'.format( self.lb, self.ub, self.ce, self.de))
                if( 'exp' == item):
                    """
                    
                    
                    get centre frequency for filter and damping decrement
                    """
                    self.type = item
                    self.lb = ( None)
                    self.ub = ( None)
                    self.ce = ( value[0])
                    self.de = ( value[1])
                    #de = value[2] # damping decrement
                    #ce = value[0] # center frequency
                    if( self.debug):
                        print( 'self.lb, self.ub, self.ce, self.de are: {}, {}, {}, {}'.format( self.lb, self.ub, self.ce, self.de))
                if( 'kind' == item):
                    """
                    
                    
                    get passing or blocking behaviour of filter
                    """
                    self.kind = value
                    #ce = value[0] # center frequency
                    #de = value[1] # damping decrement
                    if( self.debug):
                        print( 'self.kind is: {}'.format( self.kind))
                if( 'DynSlep' == item):
                    """
                    
                    
                    get DynNumOfSlep of filter
                    """
                    self.DynNumOfSlep = value
                    #ce = value[0] # center frequency
                    #de = value[1] # damping decrement
                    if( self.debug):
                        print( 'self.DynNumOfSlep is: {}'.format( self.DynNumOfSlep))
                if( 'NumOfSlep' == item):
                    
                    """
                    
                    
                    get NumOfSlep of filter
                    """
                    self.NumOfSlep = value
                    #ce = value[0] # center frequency
                    #de = value[1] # damping decrement
                    if( self.debug):
                        print( 'self.NumOfSlep is: {}'.format( self.NumOfSlep))
                if( 'RemoveSubHarm' == item):
                    """
                    
                    
                    get RemoveSubHarm flag
                    """
                    self.RemoveSubHarm = value
                    #ce = value[0] # center frequency
                    #de = value[1] # damping decrement
                    if( self.debug):
                        print( 'self.RemoveSubHarm is: {}'.format( self.RemoveSubHarm))
            # FIX (Review): abgeleitete Groessen unabhaengig davon, ob dt uebergeben wurde
            self.len = self.shape[self.axis]
            self.baklen = self.len
            self.augleng = self.len
            self.t = np.arange( 0, float( self.len))* self.dt
            self.fnyq = 1.0/ 2.0/ self.dt
            self.fmin = 1.0/ float( self.len)/ self.dt
            self.slepScale = 2.0* self.fnyq#/ np.pi
            if( self.debug):
                print( 'self.len, self.fnyq, self.fmin, self.slepScale: {}, {}, {}, {}'.format( self.len, self.fnyq, self.fmin, self.slepScale))
            """
            empty list for despiked series to remember which samples where
            replaced by self.rplval
            """
            
            self.newchgind = []
            
            """
            FFT amplitude scaling factor
            """
            
            self.AmplitudeScale = np.sqrt( self.fmin* self.dt**2.0) # will be changed during AUGMENTATION
        except Exception as ex:
            """
            
            
            If everything goes wrong
            """
            print( 'Somethings wrong, exception is: {}'.format( ex))
            raise self.MyException(ex)
            #What to do if invalid parameters are passed
        return
    
    
    
    def crossings_nonzero_all(self, data):
        pos = data > 0
        npos = ~pos
        zerocrossings = ((pos[:-1] & npos[1:]) | (npos[:-1] & pos[1:])).nonzero()[0]
        return len( zerocrossings)
    
    
    
    def __faxis__( self):
        """
        Frequenzachse (fftshift-Anordnung, wie die Spektren).
        FIX (Review 4): Versatz entfernt. Bisher wurden alle f >= 0 um +fmin
        verschoben (DC-Bin als fmin beschriftet, 7.000 Hz erschien bei 7.033 Hz).
        Jetzt: exakte FFT-Frequenzen.
            self.fraxis ... Frequenzen in Hz (immer, auch bei PeriodAxis)
            self.faxis  ... Frequenzen oder bei PeriodAxis = True Perioden 1/ f
                            (DC-Bin -> inf)
            self.posind ... Indizes mit f > 0 (ohne DC)
            self.negind ... Indizes mit f < 0
            self.dcind  ... Index des DC-Bins (f = 0)
        """
        self.fmin = 1.0/ float( self.len)/ self.dt
        self.fnyq = 1.0/ 2.0/ self.dt
        self.fraxis = fft.fftshift( fft.fftfreq( self.len, self.dt))
        self.posind = np.flatnonzero( self.fraxis > 0.0)
        self.negind = np.flatnonzero( self.fraxis < 0.0)
        self.dcind = int( np.flatnonzero( self.fraxis == 0.0)[0])
        if( self.PeriodAxis):
            with np.errstate( divide = 'ignore'):
                self.faxis = 1.0/ self.fraxis             # DC -> inf
        else:
            self.faxis = self.fraxis.copy()
        if( self.debug):
            print( 'shapes of self.faxis, self.posind, self.negind are: {}, {}, {}'.format(
                   np.shape( self.faxis), np.shape( self.posind), np.shape( self.negind)))
        return


    def FindPercMostOffSamples(self, **kwargs):
        #self.debug = True
        if( self.debug): print('\nCalling FindPercMostOffSamples...')   # Review 5: nur mit debug
    
        cpu_float_info = np.finfo(np.longdouble) ### get actual size of smallest
        # float point number of CPU in use.
        # FIX (Review): self.__init__() ohne Argumente wuerde scheitern (kein 'data')
        # und alle bisherigen Einstellungen ueberschreiben -> entfernt.
        # FIX (Review): Liste bei jedem Aufruf neu anlegen. Vorher wurde bei
        # wiederholtem Aufruf (z.B. DeSpike() zweimal oder fdata() + fdataMag()
        # mit despike = True) an die alte Liste angehaengt und DeSpike() hat per
        # zip() die Ergebnisse des ERSTEN Aufrufs verwendet.
        self.PercMostOffSamplesList = []
    
        """
        Parameter fuer die Spike-Erkennung (kwargs > Attribut > Default)
        SpikeWidth: max. Breite eines Spikes in Samples; Extrema mit Abstand
                    <= SpikeWidth gehoeren zum selben Spike
        ZThresh:    Schwelle des modifizierten Z-Scores (Iglewicz & Hoaglin)
                    fuer die Vorauswahl der Spike-Kandidaten
                    
        Beide Zahlen stammen vom Modified Z-Score nach Iglewicz & Hoaglin (1993). Das ist eine robuste Variante des normalen Z-Scores.

        0,6745

        Der normale Z-Score teilt durch die Standardabweichung σ. Die wird aber von den Ausreißern selbst stark aufgebläht.
        Deshalb nimmt man stattdessen den MAD (Median der absoluten Abweichungen vom Median). Den beeinflussen Ausreißer kaum.
        Bei normalverteilten Daten gilt MAD ≈ 0,6745 · σ. Die 0,6745 ist das 75-%-Quantil der Standardnormalverteilung, in Python scipy.stats.norm.ppf(0.75).
        Mit 0.6745 * (x - median) / MAD rechnet man den MAD also auf σ um. Der Wert ist dann wie ein gewöhnlicher Z-Score zu lesen, also „wie viele σ weg vom Median“.

        Gleichwertig kannst du schreiben: sigma = 1.4826 * mad (1,4826 = 1/0,6745), dann z = (d2 - med) / sigma.

        1,5

        Das ist der Schwellwert. Iglewicz & Hoaglin empfehlen als Faustregel 3.5 für 5% Wir sind also sensitiver und begrenzen durch die Anwendung von self.despikeperc.
        Er entspricht grob „1,5 σ vom Median entfernt“. Bei reinem Normalrauschen liegen dort nur sehr wenige Punkte (etwa 13 %).
        Es ist keine physikalische Konstante, sondern ein Tuning-Parameter. 
        Ein kleinerer Wert (z. B. 1.2) findet mehr und schwächere Kandidaten, ein größerer (z. B. 5) nur sehr deutliche.

        Die 1,5 verändert also vor allem, aus wie vielen Spikes diese 13 % berechnet werden.
        """
        SpikeWidth = int( kwargs.get( 'spikewidth', getattr( self, 'spikewidth', 5)))
        #ZThresh = float( kwargs.get( 'zthresh', getattr( self, 'zthresh', 3.5))) # etwa stärkste 5% der spikes von denen self.sespikeperc dann noch die jeweilige prozent nimmt als max.
        ZThresh = float( kwargs.get( 'zthresh', getattr( self, 'zthresh', 1.5))) # etwa stärkste 13% der spikes von denen self.sespikeperc dann noch die jeweilige prozent nimmt als max.
    
        DiffData = np.diff( self.data, axis = self.axis)
        # FIX (Review): keepdims statt try/except. Bei axis = 0 und
        # (Anzahl Samples - 1) == Anzahl Kanaele hat der try-Zweig still
        # falsch gebroadcastet.
        DiffData = DiffData - np.nanmean( DiffData, axis = self.axis, keepdims = True)
    
        """
        DiffData am Ende durch Wiederholung des letzten Samples verlaengern,
        damit DiffData und self.data gleich lang sind.
        """
        if( self.axis == 1):
            DiffData = np.hstack( ( DiffData, DiffData[:, -1:] ) )
        if( self.axis == 0):
            DiffData = np.vstack( ( DiffData, DiffData[-1:, :] ) )
    
    
        if( self.debug):
            print( 'shape of self.data: {}'.format( np.shape( self.data)))
            print( 'shape of DiffData: {}'.format( np.shape( DiffData)))
            print( 'DiffData: {}'.format( DiffData))
            print( 'self.data: {}'.format( self.data))
            print( 'SpikeWidth: {}, ZThresh: {}'.format( SpikeWidth, ZThresh))
            print(f"Machine Epsilon (eps): {cpu_float_info.eps}")
            print(f"Number of Mantissa Bits: {cpu_float_info.nmant}")
            print(f"Smallest usable positive number (tiny): {cpu_float_info.tiny}")
    
        if( self.axis == 1):
            DiffData, self.data = DiffData.T, self.data.T
        for d, od in zip( DiffData.T, self.data.T):
            # check each column separately
            d = d - np.nanmedian( d)
            if( self.debug):
                print( 'd is: {}'.format( d))
    
            """
            Zweite Ableitung mit gleichen Indizes wie self.data:
            d[k] = od[k+1] - od[k]  ->  d2[k] = d[k] - d[k-1]
                                           = od[k+1] - 2*od[k] + od[k-1]
            Mittelwert und Median von d fallen in der Differenz heraus.
            d2[0] = 0 (kein Vorgaenger), d2[-1] = 0 (d am Ende wiederholt),
            erstes und letztes Sample werden daher nie markiert.
            d2 < 0 -> Maximum, d2 > 0 -> Minimum
            """
            d2 = np.hstack( ( 0.0, np.diff( d)))
    
            """
            Extrema in self.data --- same indices as self.data
            Echter Vorzeichenwechsel der ersten Ableitung von od
            (+ nach - oder - nach +). Plateaus (sign == 0) und NaN werden
            bewusst ausgeschlossen, da das Produkt dort nicht < 0 ist.
            """
            odSign = np.sign( np.diff( od))
            ExtCond = np.hstack( ( False, odSign[:-1]* odSign[1:] < 0, False)) \
                      & ( np.abs( d2) > 10.0* cpu_float_info.eps)
            ExtInd = np.argwhere( ExtCond).flatten()
    
            """
            Auffaellig spitze Extrema: robuster (modifizierter) Z-Score von d2
            0.6745 = 75%-Quantil der Standardnormalverteilung -> MAD in sigma
            """
            d2Med = np.nanmedian( d2)
            d2Mad = np.nanmedian( np.abs( d2 - d2Med))
            if( d2Mad > 0):
                z = 0.6745* ( d2 - d2Med)/ d2Mad
                CandInd = ExtInd[ np.abs( z[ ExtInd]) > ZThresh]
            else:
                CandInd = np.array( [], dtype = int)
    
            MaxCond = np.zeros( np.shape( od), dtype = bool)
            TopInd = np.array( [], dtype = int)
    
            if( CandInd.size):
                """
                Kandidaten mit Abstand <= SpikeWidth gehoeren zu einem Spike;
                Spitze des Spikes = Kandidat mit groesstem |d2|
                """
                Groups = np.split( CandInd, np.where( np.diff( CandInd) > SpikeWidth)[0] + 1)
                TipInd = np.array( [ g[ np.argmax( np.abs( d2[ g]))] for g in Groups])
    
                """
                Limit the returned amount of found spikes according to the
                percentage defined in self.despikeperc (staerkste nach |d2|)
                """
                TipSortedInd = np.argsort( np.abs( d2[ TipInd]))[::-1]
                LengthToPick = int( float( len( TipInd))* self.despikeperc)
                """
                If returned LengthToPick is too small take at least the
                strongest spike (vorher: alle Extrema)
                """
                if( LengthToPick == 0):
                    LengthToPick = 1
                TopInd = TipInd[ TipSortedInd[ :LengthToPick]]
                MaxCond[ TopInd] = True
    
                if( self.debug):
                    print( 'len( TipInd): {}'.format( len( TipInd)))
                    print( 'LengthToPick: {}'.format( LengthToPick))
    
                """
                Fusspunkte ergaenzen: naechstes Gegen-Extremum links und
                rechts innerhalb von SpikeWidth, damit Maximum UND Minimum
                eines Spikes markiert sind
                """
                for p in TopInd:
                    OppInd = ExtInd[ np.sign( d2[ ExtInd]) == -np.sign( d2[ p])]
                    LeftInd = OppInd[ ( OppInd < p) & ( OppInd >= p - SpikeWidth)]
                    RightInd = OppInd[ ( OppInd > p) & ( OppInd <= p + SpikeWidth)]
                    if( LeftInd.size):
                        MaxCond[ LeftInd[-1]] = True
                    if( RightInd.size):
                        MaxCond[ RightInd[0]] = True
    
            MaxInd = np.argwhere( MaxCond).flatten()
    
            """
            MaxDSortedList:  alle markierten Samples (Spitzen + Fusspunkte)
            MaxDDSortedList: nur die Spitzen, absteigend nach |d2| sortiert
            """
            MaxDSortedList = MaxInd
            MaxDDSortedList = TopInd
    
            if( self.debug):
                print( 'MaxDSortedList is: {}'.format( MaxDSortedList))
                print( 'MaxDDSortedList is: {}'.format( MaxDDSortedList))
                print( 'od[ MaxDSortedList] is: {}'.format( od[ MaxDSortedList]))
                print( 'd2[ MaxDDSortedList] is: {}'.format( d2[ MaxDDSortedList]))
    
                IsMax = d2[ MaxInd] < 0
                t = np.arange( 0, len( od))
                plt.close()
                plt.plot( t, od, alpha = 0.4, label = 'org')
                plt.plot( t + 0.5, d, alpha = 0.2, label = 'diff org  - unbiased')
                plt.plot( t[ MaxInd[ IsMax]], od[ MaxInd[ IsMax]], linestyle = ' ', marker = '^', alpha = 0.8, label = 'maxima')
                plt.plot( t[ MaxInd[ ~IsMax]], od[ MaxInd[ ~IsMax]], linestyle = ' ', marker = 'v', alpha = 0.8, label = 'minima')
                plt.grid( which = 'both')
                plt.legend( loc = 'best')
                plt.show()
    
            # FIX (Review): Zurueckgegeben wird jetzt nur die mit
            # self.despikeperc begrenzte Auswahl (Spitzen + Fusspunkte) als
            # boolean array, nicht mehr alle gefundenen Extrema.
            self.PercMostOffSamplesList.append( MaxCond)
    
        if( self.axis == 1):
            DiffData, self.data = DiffData.T, self.data.T
    
        if( self.debug): print('\nCalling FindPercMostOffSamples...done')   # Review 5: nur mit debug
        return self.PercMostOffSamplesList

    
    
    # FIX (Review 4): zulaessige Interpolationsarten fuer rplval
    # ( 'nearest', 'zero', 'previous', 'next' entfernt: Treppen-Interpolation,
    # sie wurden bisher akzeptiert, ersetzten aber nichts)
    RplIpolKinds = ( 'linear', 'slinear', 'quadratic', 'cubic')
    RplRemoved = ( 'nearest', 'zero', 'previous', 'next')

    def __check_rplval__( self, rplval):
        """
        rplval pruefen: 'mean', 'nan', eine Zahl oder eine Interpolationsart aus
        RplIpolKinds. Entfernte Optionen ( RplRemoved) -> Warnung und 'linear'.
        """
        if( isinstance( rplval, str)):
            r = rplval.lower()
            if( r in self.RplRemoved):
                warnings.warn( "rplval = '{}' wird nicht mehr unterstuetzt -> 'linear' wird verwendet".format( rplval))
                return 'linear'
            if( r in self.RplIpolKinds or r.startswith( 'mean') or r.startswith( 'na')):
                return r
            raise self.MyException( "rplval = '{}' ungueltig: erlaubt sind 'mean', 'nan', eine Zahl oder {}".format( rplval, self.RplIpolKinds))
        if( isinstance( rplval, ( int, float, np.integer, np.floating)) and not isinstance( rplval, bool)):
            return rplval
        raise self.MyException( 'rplval = {} ungueltig'.format( rplval))

    def DeSpike( self, **kwargs):
        #self.debug = True
        if( self.debug): print('\nCalling despiking data...')   # Review 5: nur mit debug
        #if( __name__ == "__main__"):
        #self.__init__(**kwargs)
        if( False):
            pass
            if( False):
                try:
                    for item, value in kwargs.items():
                        if( item == 'rplval'):
                            """
                            
                            setting alternative value for replacement type
                            """
                            self.rplval = value
                        if( item == 'lvl'):
                            """
                            
                            setting alternative level for which replacements are beeing
                            applied
                            """
                            self.lvl = value
                        if( item == 'despikeperc'):
                            """
                            
                            setting percentage value of how much datapoints have to valid
                            to apply DeSpike
                            """
                            self.despikeperc = value
                            if( self.despikeperc > 1.0):
                                raise self.MyException( 'Despikeperc has to be <= 1.0...')
                            if( not isinstance( self.despikeperc, float)):
                                raise self.MyException( 'Despikeperc is no float...')
                            else:
                                if( self.despikeperc >= 1.0):
                                    raise self.MyException( 'Despikeperc has to be below 1.0...')
                            if( self.debug):
                                print( 'self.despikeperc in DeSpike routine: {}'.format( self.despikeperc))
                                #sys.exit()
                                
                        if( item == 'data'):
                            """
                            
                            looking for special dataset
                            """
                            self.data = value
                            try:
                                for item, value in kwargs.items():
                                    if( item == 'dt'):
                                        """
                                        
                                        looking for special dataset timestamps
                                        """
                                        self.dt = float( value)
                                        if( self.debug):
                                            print( 'self.dt is: {}'.format( self.dt))
                                        self.len = self.shape[self.axis]
                                        #self.t = np.arange( 0, float( self.len)* self.dt, self.dt)
                                        self.t = np.arange( 0, float( self.len))* self.dt
                                        if( self.debug):
                                            print( 'self.t is: {}'.format( self.t))
                            except:
                                raise self.MyException( 'Got no timestamp for dataset...stopping!')
                        if( item == 'axis'):
                            """
                            
                            looking for special dataset
                            """
                            self.axis = value
                            if( self.debug):
                                print( 'self.axis is: {}'.format( self.axis))
                                #sys.exit()
                except Exception as ex:
                    raise self.MyException( ex)
                try:
                    rplval = self.rplval
                    lvl = self.lvl
                    if( self.debug):
                        print( 'lvl got from self.lvl')
                except Exception as ex:
                    raise self.MyException( ex)
        
        try:
            rplval = self.rplval
            lvl = self.lvl
            if( self.debug):
                print( 'lvl got from self.lvl')
        except Exception as ex:
            raise self.MyException( ex)
        # FIX (Review): scipy.interpolate.interp1d kennt nur Interpolations-
        # arten wie 'linear'/'cubic'. Mit dem Default rplval = 'mean' (oder 'nan'
        # bzw. einem float) stuerzte DeSpike() mit NotImplementedError ab, weil
        # rplval direkt als kind= uebergeben wurde. Fuer die Hilfsreihe
        # (IntpSeries) wird deshalb eine gueltige Interpolationsart verwendet.
        rplval = self.rplval = self.__check_rplval__( rplval)   # FIX (Review 4)
        if( isinstance( rplval, str) and rplval in self.RplIpolKinds):
            ipolkind = rplval
        else:
            ipolkind = 'linear'
        #gc.enable()
        ###########################
        # REPLACE SPIKES WITH DEFINED VALUES FOR VALUES ABOVE lvl
        ###########################
        #print('levels of signal variation which is acceptable:\n\t{}'.format( lvl))
        #chkData = np.gradient( self.data, axis = self.axis)
        self.shape = np.shape( self.data)
        #print( 'self.shape', self.shape)
        self.len = self.shape[self.axis]
        self.t = np.arange( 0, float( self.len))* self.dt
        
        #print( 'self.len', self.len)
        #print( 'np.shape( self.t)', np.shape( self.t))
        #sys.exit()
        # FIX (Review): 1D-Daten in 2D umwandeln (vorher ValueError bei N, M = ...)
        InputWas1D = ( np.ndim( self.data) == 1)   # FIX (Review 4): Ausgabe wieder 1D
        if( InputWas1D):
            self.data = np.atleast_2d( self.data)
            if( self.axis == 0):
                self.data = self.data.T
            self.shape = np.shape( self.data)
        N, M = np.shape( self.data)
        if( True):#self.debug):
            if( self.debug): print('shape of self.data is: {}x{}'.format( N, M))   # Review 5: nur mit debug
            if( self.debug): print( 'rplval', rplval)   # Review 5: nur mit debug
            if( self.debug): print( 'lvl', lvl)   # Review 5: nur mit debug
            #sys.exit()
        
        ####
        # USING the second derivative cause this one is nearly trend free and if
        # one artificially adds one sample at the beginning and one at the end
        # of this second derivative series, one gets a series which is equally
        # long as the original series, which simplifies the selection of 
        # sample-spikes
        ####
        Data = np.diff( np.diff( self.data, axis = self.axis), axis = self.axis)
        
        #print( 'np.shape( Data)', np.shape( Data))
        
        
        if( self.axis == 0):
            #Data = self.data.T
            if( self.debug):
                print('shape of Data after np.diff is: {}'.format( np.shape( Data)))
            if( self.debug):
                print('self.axis == 0 shape of Data after np.diff is: {}'.format( np.shape( Data)))
                print( 'shape of Data[-1,:] {}'.format( np.shape( Data[-1,:])))
                print( 'shape of Data {}'.format( np.shape( Data)))
                print( 'np.shape( np.atleast_2d( Data[-1,:])) {}'.format( np.shape( np.atleast_2d( Data[-1,:]))))
                print( 'np.atleast_2d( Data[-1,:]) {}'.format( np.atleast_2d( Data[-1,:])))
                print( 'np.atleast_2d( Data[0,:]) {}'.format( np.atleast_2d( Data[0,:])))
            
            #Data = np.hstack( ( Data.T, Data[-1,:]))
            Data = np.vstack( ( Data, np.atleast_2d( Data[-1,:])))
            if( self.debug):
                print('shape of Data after np.hstack( ( Data, Data[-1,:])) is: {}'.format( np.shape( Data)))
            Data = np.vstack( ( np.atleast_2d( Data[0,:]), Data))
            if( self.debug):
                print('shape of Data after np.vstack( ( np.atleast_2d( Data[0,:]), Data)) is: {}'.format( np.shape( Data)))
                #sys.exit()
            chkavgs = np.nanmedian( Data, axis = self.axis)
            if( self.debug):
                print('chkavgs are: {}'.format( chkavgs))
                #sys.exit()
            #Data = Data.T
            chgData = np.copy( self.data)
            #chkData = chkData.T
        elif( self.axis == 1):
            #Data = self.data
            if( debug):
                print('shape of Data after np.diff is: {}'.format( np.shape( Data)))
            if( debug):
                print('self.axis == 1 shape of Data after np.diff is: {}'.format( np.shape( Data)))
            Data = np.vstack( ( Data.T, Data[:,-1])).T
            Data = np.vstack( ( Data[:,0], Data.T)).T
            #print( 'np.shape( Data)', np.shape( Data))
            
            chkavgs = np.nanmedian( Data, axis = self.axis)
            chgData = np.copy( self.data)
        else:
            raise self.MyException( 'Axis for despiking is chosen to be {} but this axis is not available'.format( self.axis))
        if( self.debug):
            print('shape of Data after stacking is: {}'.format( np.shape( Data)))
            print('shape of ckgavgs after stacking is: {}'.format( np.shape( chkavgs)))
            print('shape of ckgData is: {}'.format( np.shape( chgData)))
        
        
        time = self.t ### need to be defined for later extra-/interpolation
        ####
        # for debugging purposes
        ####
        if( self.debug):
            
            try:
                try:
                    for k, el in enumerate( Data):
                        plt.plot( time, el, alpha = 0.2, label = 'No# {} data'.format( k))
                except:
                    for k, el in enumerate( Data.T):
                        plt.plot( time, el, alpha = 0.2, label = 'No# {} data'.format( k))
                plt.legend( loc = 'best')
                plt.grid( which = 'both')
                plt.show()
            except:
                print( 'shape of time is:\t{}'.format( np.shape( time)))
                print( 'shape of Data is:\t{}'.format( np.shape( Data)))
        if( self.debug):
            print( 'Data is:\t{}\ntime is:\t{}\nrplval is:\t{}\nlvl is:\t{}\n'.format( Data, time, rplval, lvl))
            print( 'shape of Data is:\t{}\nshape of time is:\t{}\n'.format( np.shape( Data), np.shape( time)))
            input()
            #sys.exit()
        
        
        
        ####
        # care for real and imaginary series' too
        ####
        #chkavgs = np.nanmean( chkData, axis = self.axis)
        if( np.isrealobj( self.data)):
            avgs = np.nanmedian( self.data, axis = self.axis)
            navgs = np.zeros( np.shape( avgs))
        elif( np.iscomplexobj( self.data)):
            avgs = np.nanmedian( self.data, axis = self.axis)
            navgs = np.zeros( np.shape( avgs), dtype = complex)
        for k, el in enumerate( avgs):
            if( np.isnan( el) or np.isinf( el)):
                navgs[k] = 0.0
            else:
                navgs[k] = avgs[k]
        avgs = navgs
        del navgs
        #N, M = np.shape( Data)
        
        
        
        #########
        # CONDITIONS BEEING TESTED
        #########
        
        
        changeind = [] # the ones which are NaN, infinite or just spikes in the series'
        mygoodind = [] # the ones which we want to keep as it is
        ####
        # lvl is the manually defined level above which a sample value has to be
        # to be a spike and therefore needs to be removed
        ####
        # FIX (Review 4): Schwellwert je Komponente (Skalar oder Liste/Array);
        # vorher lieferte zip() mit einem Skalar nur EINE Komponente
        ncomp = self.data.shape[1] if( self.axis == 0) else self.data.shape[0]
        LvlArr = np.ravel( np.asarray( lvl, dtype = float))
        LvlVec = np.broadcast_to( LvlArr if( LvlArr.size > 1) else LvlArr[0], ( ncomp,))
        self.FindPercMostOffSamples()
        
        if( self.axis == 1):
            # FIX (Review): enumerate, da k im Debug-Plot verwendet wird (vorher NameError);
            # np.atleast_1d, damit auch lvl als Liste/Skalar funktioniert
            for k, ( d, av, lv, a, od) in enumerate( zip( Data, chkavgs.T, LvlVec, np.array( self.PercMostOffSamplesList), self.data)):
                #changeind.append( np.where( np.logical_or( np.logical_or( np.abs( d - av) > lv, np.isnan( d)), np.isinf( d))))
                
                if( self.debug):
                    print( 'd is:\t{}\nav is:\t{}\nlv is:\t{}\n'.format( d, av, lv))
                    print( 'np.shape( d)', np.shape( d))
                """
                derive a mininum and maximum based on the standard deviation of the first difference of self.data
                added and subtracted to self.data but only bad indices where "a" is true and therefore
                bad indices of the first difference
                """
                goodcond = np.invert( a)
                # FIX (Review): NaN/Inf-Samples duerfen nicht als Stuetzstellen fuer
                # die Interpolation verwendet werden (sonst NaN in IntpSeries)
                goodcond = goodcond & np.isfinite( od)
                #DevGoodCond = 3.0* np.nanstd( d[goodcond])
                # FIX (Review): np.percentile auf leerem Array (keine Extrema gefunden)
                # bzw. mit NaN liefert NaN/Fehler -> nanpercentile + Fallback
                if( np.any( a & np.isfinite( d))):
                    q3, q1 = np.nanpercentile(d[a], self.percvals)
                else:
                    q3, q1 = np.nanpercentile(d, self.percvals)
                DevGoodCond = q3 - q1
                """
                deriving a smoothed timeseries from those samples not being a minima or maxima
                """
                IntpSeries = ipol.interp1d( time[ goodcond], od[ goodcond], bounds_error=False, kind=ipolkind, fill_value = 'extrapolate')(time) # FIX (Review): kind=ipolkind statt kind=rplval
                """
                Deriving a average o 3-element smoothing window of IntpSeries in order to care for
                big spikes in the series' which are not one sample only
                """
                # FIX (Review): rechter Nachbar war falsch: np.insert( x, -1, x[0])[1:]
                # fuegt x[0] VOR dem letzten Element ein, d.h. das vorletzte Sample
                # wurde mit x[0] statt mit x[-1] gemittelt. Korrekt: x[1:] + x[-1]
                #IntpSeries = ( np.insert( IntpSeries, 0, IntpSeries[0])[:-1] + IntpSeries + np.insert( IntpSeries, -1, IntpSeries[0])[1:])/3.0
                IntpSeries = ( np.insert( IntpSeries, 0, IntpSeries[0])[:-1] + IntpSeries + np.append( IntpSeries[1:], IntpSeries[-1]))/3.0
                if( self.debug): # FIX (Review): war if( True) -> Ausgabe bei jedem Aufruf
                    print( 'IntpSeries: {}'.format( IntpSeries))
                    print( 'IntpSeries contains any nan: {}'.format( np.any( np.isnan( IntpSeries))))
                """
                Derive an upper and lower bound for a confidence interval in between which samples are assumed to be trustworthy.
                """
                ######################################################
                # FIX (Review 4): Schwellwert lv (aus self.lvl) statt IQR der
                # zweiten Differenz. Ersetzt wird NUR, wenn ein Kandidat
                # mehr als lv von der Hilfsreihe (Interpolation ohne die
                # Kandidaten) abweicht.
                ######################################################
                DevGoodCond = float( np.real( lv))
                InptPlus = IntpSeries + DevGoodCond
                InptNega = IntpSeries - DevGoodCond
                
                if( self.debug):
                    print( 'DevGoodCond: {}'.format( DevGoodCond))
                    #plt.plot( time, InptPlus, alpha = 0.2, label = 'No# {} Plus data {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    #plt.plot( time, InptNega, alpha = 0.2, label = 'No# {} Nega data {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    
                    plt.fill_between(time, y1 = InptNega, y2 = InptPlus, alpha = 0.2, label = 'No# {} Nega data {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    plt.plot( time, od, alpha = 0.2, color = 'r', label = 'No# {} original data'.format( k))
                    plt.plot( time, IntpSeries, alpha = 0.3, color = 'g', label = 'No# {} IntpSeries {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    plt.legend( loc = 'best')
                    plt.grid( which = 'both')
                    plt.show()
                ##################################################################
                # ###### FRAGE (Review) - ANFANG ######
                # DevGoodCond ist der IQR der ZWEITEN Differenz (d) an den Extrema,
                # wird hier aber als Toleranzband um die ORIGINALREIHE (od)
                # verwendet. Fuer glatte Signale ist der IQR der 2. Differenz sehr
                # klein (~ (2*pi*f*dt)^2 * Amplitude) -> sehr viele Samples landen
                # ausserhalb des Bandes und werden ersetzt. Ist das so gewollt oder
                # sollte das Band z.B. aus dem IQR von ( od - IntpSeries ) kommen?
                ##################################################################
                f = ( od < InptNega ) | ( od > InptPlus )
                # ###### FRAGE (Review) - ENDE ######
                # Ja notwendig um sehr kleine peaks allenfalls auch zu markieren
                """
                end
                
                
                logical or to improve result of "a" selection
                """
                a = a & f   # FIX (Review 4): Kandidat UND ueber Schwellwert (vorher a | f)
                b = np.isnan( d) # checking for NaN values
                c = np.isinf( d) # checking for infinite values
                ####
                # NaN and infinite values are beeing replaced by the according
                # average mean values
                ####
                hind = np.argwhere( b | c).flatten()#[0]#.flatten()
                d[hind] = av
                
                ####
                # use the manually defined lvl values to check wether a sample
                # exceeds a given lv or dont. If lv is exceeded the sample will
                # be replaced by self.rplval
                ####
                #a = np.abs( d - av) > lv
                
                #a = ( np.abs( d - av) > lv) & a
                # FIX (Review 6): NaN/inf ueber die Daten selbst erkennen; die 2. Differenz
                # markierte sonst auch beide Nachbarn eines NaN/inf-Samples
                nf = np.invert( np.isfinite( od))
                boolnotvec = a | nf
                ####
                # for those samples where non of conditions b... beeing NaN, 
                # c...beeing a infinite or a ... exceeding a given level lv
                # is fullfilled keep it
                ####
                boolyesvec = np.invert( boolnotvec)
                if( self.debug and ( np.any( boolnotvec))):
                    print( 'boolnotvec:\t:{}'.format( boolnotvec))
                    print( 'boolyesvec:\t:{}'.format( boolyesvec))
                    print( 'len of boolnotvec:\t:{}'.format( len( [ f for f in boolnotvec if f == True])))
                    print( 'len of boolyesvec:\t:{}'.format( len( [ f for f in boolyesvec if f == False])))
                    #print( 'Press key to continue...')
                    #sys.stdin.readline()
                    #sys.exit()
                ####
                # extract to samples of the badind
                ####
                e = np.argwhere( boolnotvec).flatten()
                ####
                # extract the samples of the goodind
                ####
                f = np.argwhere( boolyesvec).flatten()
                #print( 'e is:\n\t{}'.format( e))
                if( self.debug and ( np.any( boolnotvec))):
                    print( '\n\n\nf\t=\t{}'.format( f))
                    
                changeind.append( e)
                mygoodind.append( f)
        if( self.axis == 0):
            # FIX (Review): enumerate, da k im Debug-Plot verwendet wird (vorher NameError);
            # np.atleast_1d, damit auch lvl als Liste/Skalar funktioniert
            for k, ( d, av, lv, a, od) in enumerate( zip( Data.T, chkavgs.T, LvlVec, np.array( self.PercMostOffSamplesList), self.data.T)):
                #changeind.append( np.where( np.logical_or( np.logical_or( np.abs( d - av) > lv, np.isnan( d)), np.isinf( d))))
                
                if( self.debug):
                    print( 'd is:\t{}\nav is:\t{}\nlv is:\t{}\n'.format( d, av, lv))
                    print( 'np.shape( d)', np.shape( d))
                    print( 'av', av, 'lv', lv)
                    #sys.exit()
                """
                derive a mininum and maximum based on the standard deviation of the first difference of self.data
                added and subtracted to self.data but only bad indices where "a" is true and therefore
                bad indices of the first difference
                """
                goodcond = np.invert( a)
                # FIX (Review): NaN/Inf-Samples duerfen nicht als Stuetzstellen fuer
                # die Interpolation verwendet werden (sonst NaN in IntpSeries)
                goodcond = goodcond & np.isfinite( od)
                #DevGoodCond = 3.0* np.nanstd( d[goodcond])
                # FIX (Review): np.percentile auf leerem Array (keine Extrema gefunden)
                # bzw. mit NaN liefert NaN/Fehler -> nanpercentile + Fallback
                if( np.any( a & np.isfinite( d))):
                    q3, q1 = np.nanpercentile(d[a], self.percvals)
                else:
                    q3, q1 = np.nanpercentile(d, self.percvals)
                DevGoodCond = q3 - q1
                """
                deriving a smoothed timeseries from those samples not being a minima or maxima
                """
                IntpSeries = ipol.interp1d( time[ goodcond], od[ goodcond], bounds_error=False, kind=ipolkind, fill_value = 'extrapolate')(time) # FIX (Review): kind=ipolkind statt kind=rplval
                """
                Deriving a average o 3-element smoothing window of IntpSeries in order to care for
                big spikes in the series' which are not one sample only
                """
                # FIX (Review): rechter Nachbar war falsch: np.insert( x, -1, x[0])[1:]
                # fuegt x[0] VOR dem letzten Element ein, d.h. das vorletzte Sample
                # wurde mit x[0] statt mit x[-1] gemittelt. Korrekt: x[1:] + x[-1]
                #IntpSeries = ( np.insert( IntpSeries, 0, IntpSeries[0])[:-1] + IntpSeries + np.insert( IntpSeries, -1, IntpSeries[0])[1:])/3.0
                IntpSeries = ( np.insert( IntpSeries, 0, IntpSeries[0])[:-1] + IntpSeries + np.append( IntpSeries[1:], IntpSeries[-1]))/3.0
                if( self.debug): # FIX (Review): war if( True) -> Ausgabe bei jedem Aufruf
                    print( 'IntpSeries: {}'.format( IntpSeries))
                    print( 'IntpSeries contains any nan: {}'.format( np.any( np.isnan( IntpSeries))))
                """
                Derive an upper and lower bound for a confidence interval in between which samples are assumed to be trustworthy.
                """
                ######################################################
                # FIX (Review 4): Schwellwert lv (aus self.lvl) statt IQR der
                # zweiten Differenz. Ersetzt wird NUR, wenn ein Kandidat
                # mehr als lv von der Hilfsreihe (Interpolation ohne die
                # Kandidaten) abweicht.
                ######################################################
                DevGoodCond = float( np.real( lv))
                InptPlus = IntpSeries + DevGoodCond
                InptNega = IntpSeries - DevGoodCond
                
                if( self.debug):
                    print( 'DevGoodCond: {}'.format( DevGoodCond))
                    #plt.plot( time, InptPlus, alpha = 0.2, label = 'No# {} Plus data {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    #plt.plot( time, InptNega, alpha = 0.2, label = 'No# {} Nega data {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    
                    plt.fill_between(time, y1 = InptNega, y2 = InptPlus, alpha = 0.2, label = 'No# {} Nega data {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    plt.plot( time, od, alpha = 0.2, color = 'r', label = 'No# {} original data'.format( k))
                    plt.plot( time, IntpSeries, alpha = 0.3, color = 'g', label = 'No# {} IntpSeries {} to {} percent'.format( k, self.percvals[0], self.percvals[1]))
                    plt.legend( loc = 'best')
                    plt.grid( which = 'both')
                    plt.show()
                ##################################################################
                # ###### FRAGE (Review) - ANFANG ######
                # DevGoodCond ist der IQR der ZWEITEN Differenz (d) an den Extrema,
                # wird hier aber als Toleranzband um die ORIGINALREIHE (od)
                # verwendet. Fuer glatte Signale ist der IQR der 2. Differenz sehr
                # klein (~ (2*pi*f*dt)^2 * Amplitude) -> sehr viele Samples landen
                # ausserhalb des Bandes und werden ersetzt. Ist das so gewollt oder
                # sollte das Band z.B. aus dem IQR von ( od - IntpSeries ) kommen?
                ##################################################################
                f = ( od < InptNega ) | ( od > InptPlus )
                # ###### FRAGE (Review) - ENDE ######
                """
                end
                
                
                logical or to improve result of "a" selection
                """
                a = a & f   # FIX (Review 4): Kandidat UND ueber Schwellwert (vorher a | f)
                b = np.isnan( d)
                c = np.isinf( d)
                hind = np.argwhere( b | c).flatten()#[0]#.flatten()
                d[hind] = av
                #a = np.abs( d - av) > lv
                
                #a = ( np.abs( d - av) > lv) & a
                # FIX (Review 6): NaN/inf ueber die Daten selbst erkennen; die 2. Differenz
                # markierte sonst auch beide Nachbarn eines NaN/inf-Samples
                nf = np.invert( np.isfinite( od))
                boolnotvec = a | nf
                boolyesvec = np.invert( boolnotvec)
                if( self.debug and ( np.any( boolnotvec))):
                    print( 'boolnotvec:\t:{}'.format( boolnotvec))
                    print( 'boolyesvec:\t:{}'.format( boolyesvec))
                    print( 'len of boolnotvec:\t:{}'.format( len( [ f for f in boolnotvec if f == True])))
                    print( 'len of boolyesvec:\t:{}'.format( len( [ f for f in boolyesvec if f == False])))
                    #print( 'Press key to continue...')
                    #sys.stdin.readline()
                    #sys.exit()
                e = np.argwhere( boolnotvec).flatten()
                f = np.argwhere( boolyesvec).flatten()
                #print( 'e is:\n\t{}'.format( e))
                if( self.debug and ( np.any( boolnotvec))):
                    print( '\n\n\nf\t=\t{}'.format( f))
                
                changeind.append( e)
                mygoodind.append( f)
        newchgind = np.array( changeind, dtype = 'object')
        mygoodind = np.array( mygoodind, dtype = 'object')
        if( self.debug):
            #print( 'np.shape( newchgind[k]) is: {}'.format( np.shape( newchgind[k])))
            print( 'np.shape( mygoodind) is: {}'.format( np.shape( mygoodind)))
            print( 'np.shape( newchgind) is: {}'.format( np.shape( newchgind)))
            #sys.exit()

        ####
        # for debugging purposes
        ####
        if( self.debug):
            
            try:
                try:
                    for k, ( el, badind, goodind) in enumerate( zip( self.data, newchgind, mygoodind)):
                        IntpSeries = ipol.interp1d( time[ goodind], el[ goodind], bounds_error=False, kind=rplval, fill_value = 'extrapolate')(time)
                        print( 'lvl: {}, badind: {}, badind value: {}'.format( lvl, badind, el[badind]))
                        plt.plot( time, el, alpha = 0.2, label = 'No# {} data'.format( k))
                        plt.plot( time, IntpSeries, alpha = 0.2, label = 'No# {} interpolated data'.format( k))
                        plt.plot( time[badind], el[badind], alpha = 0.7, linestyle = ' ', marker = 'x', markersize = 10, label = 'No# {} data badind'.format( k))
                        plt.legend( loc = 'best')
                        plt.grid( which = 'both')
                        plt.show()
                except:
                    for k, ( el, badind, goodind) in enumerate( zip( self.data.T, newchgind, mygoodind)):
                        IntpSeries = ipol.interp1d( time[ goodind], el[ goodind], bounds_error=False, kind=rplval, fill_value = 'extrapolate')(time)
                        print( 'lvl: {}, badind: {}, badind value: {}'.format( lvl, badind, el[badind]))
                        plt.plot( time, el, alpha = 0.2, label = 'No# {} data'.format( k))
                        plt.plot( time, IntpSeries, alpha = 0.2, label = 'No# {} interpolated data'.format( k))
                        plt.plot( time[badind], el[badind], alpha = 0.7, linestyle = ' ', marker = 'x', markersize = 10, label = 'No# {} data badind'.format( k))
                        plt.legend( loc = 'best')
                        plt.grid( which = 'both')
                        plt.show()

            except:
                print( 'shape of time is:\t{}'.format( np.shape( time)))
                print( 'shape of Data is:\t{}'.format( np.shape( Data)))
            print( 'Data is:\t{}\ntime is:\t{}\nrplval is:\t{}\nlvl is:\t{}\n'.format( Data, time, rplval, lvl))
            print( 'shape of Data is:\t{}\nshape of time is:\t{}\n'.format( np.shape( Data), np.shape( time)))
            #input()
            #sys.exit()
        
        checklenlist = list( chain( *newchgind))
        sumbadind = []
        if( len( checklenlist) >= 1):
            if( self.debug):
                print( 'checklenlist is:\t{}\n'.format( checklenlist))
                print( 'len of checklenlist is:\t{}\n'.format( len( checklenlist)))
                #sys.exit()
                if( self.debug):
                    if( self.axis == 1):
                        for k, el in enumerate( newchgind):
                            print( '\nData[{}]\t=\t{}'.format( k, chgData[k, el.astype(int)]))
                    if( self.axis == 0):
                        for k, el in enumerate( newchgind):
                            print( '\nData[{}]\t=\t{}'.format( k, chgData.T[k, el.astype(int)]))                    
                    #sys.stdin.readline()
            del a, b, c, e, f, boolnotvec, boolyesvec
            if( self.debug):
                print( 'rplval is: {} before'.format( rplval))
                print( 'type of rplval is: {} before'.format( type( rplval)))
            #print( 'shape of newchgind is:\n\t{}'.format( np.shape( newchgind)))
            #print( 'newchgind is:\n\t{}'.format( newchgind))
            if( np.prod( np.shape( newchgind)) > 0):
                if( isinstance( rplval, str)):
                    if( self.debug):
                        print( 'rplval is: {} after'.format( rplval))
                    if( str(rplval).startswith('mean')):
                        for k, ( ind, badind) in enumerate( zip( mygoodind, newchgind)):
                            if( len( ind) > 0):
                                #goodind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in newchgind[k]]
                                #print( 'average of goodind[{}] is:\n\t{}'.format( k, np.mean( d[ goodind])))
                                goodind = np.array( ind, dtype = int)
                            else:
                                goodind = np.arange( 0, [N, M][self.axis])
                            if( self.debug):
                                print( 'shape of goodind: {}'.format( np.shape( goodind)))
                            
                            #badind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in goodind]
                            # FIX (Review), mehrere Fehler im 'mean'-Zweig:
                            #  1) 'len( badind) > 1' -> ein einzelner Spike wurde nie ersetzt
                            #  2) chgData[k, el] indiziert immer Zeilen; fuer axis == 0 sind
                            #     die Reihen aber Spalten -> falsche Samples ersetzt
                            #  3) die while-Schleifen konnten auf -1 (= letztes Sample!) bzw.
                            #     auf Index N (IndexError) laufen, wenn am Rand kein gutes
                            #     Sample existiert; 'chkval not in goodind' ist zudem O(n)
                            #  -> Ersatz durch searchsorted auf den sortierten guten Indizes
                            badind = np.array( badind, dtype = int)
                            goodind = np.sort( np.array( goodind, dtype = int))
                            goodind = np.setdiff1d( goodind, badind)
                            series = chgData[k, :] if( self.axis == 1) else chgData[:, k]
                            if( len( badind) > 0 and len( goodind) > 0):
                                for el in badind:
                                    pos = np.searchsorted( goodind, el)
                                    lwind = goodind[pos - 1] if( pos > 0) else None
                                    upind = goodind[pos] if( pos < len( goodind)) else None
                                    if( self.debug):
                                        print( 'lwind: {}'.format( lwind))
                                        print( 'upind: {}'.format( upind))
                                    if( lwind is None):
                                        series[el] = series[upind]
                                    elif( upind is None):
                                        series[el] = series[lwind]
                                    else:
                                        wa = np.exp( -np.abs( float( el - lwind)))
                                        we = np.exp( -np.abs( float( el - upind)))
                                        series[el] = ( series[lwind]* wa + series[upind]* we)/ (wa+we)
                            if( self.debug):
                                print( 'replacing following indexed elements with mean:')
                                print( badind)
                                print( 'shape of chgData before change: {}'.format( np.shape( chgData)))
                            if( self.debug):
                                for n, el in enumerate( series[ badind]):
                                    if( True):
                                        print( '\nreplaced element[{}] is equal to avgs{}={}'.format(n, k, el))
                            sumbadind.append( badind) 
                    elif( str(rplval).lower().startswith('na')): # (vereinfacht, gleiche Logik)
                        for k, (ind, badind) in enumerate( zip( mygoodind, newchgind)):
                            if( len( ind) > 0):
                                #goodind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in newchgind[k]]
                                #print( 'average of goodind[{}] is:\n\t{}'.format( k, np.mean( d[ goodind])))
                                goodind = ind
                            else:
                                goodind = np.arange( 0, [N, M][self.axis])
                            # FIX (Review): achsenabhaengig indizieren (vorher immer Zeile k)
                            # und float-Array sicherstellen (NaN in int-Array nicht moeglich)
                            if( not np.issubdtype( chgData.dtype, np.inexact)):
                                chgData = chgData.astype( float)
                            badind = np.array( badind, dtype = int)
                            if( self.axis == 1):
                                chgData[ k, badind] = np.nan
                            else:
                                chgData[ badind, k] = np.nan
                            sumbadind.append( badind)
                    
                    
                    
                    elif( rplval in self.RplIpolKinds):   # FIX (Review 4): alle zulaessigen Interpolationsarten
                        if( np.isrealobj(chgData)):
                            temp = np.zeros( np.shape( chgData))
                        elif( np.iscomplexobj(chgData)):
                            temp = np.zeros( np.shape( chgData), dtype = complex)
                        if( self.axis == 1):
                            if( self.debug):
                                print( 'self.axis', self.axis)
                            for k, (d, ind, badind) in enumerate( zip( chgData, mygoodind, newchgind)):
                                ind = np.array( ind, dtype = int)
                                #print( 'k is: {}'.format( k))
                                #print( 'shape of d in Data is: {}'.format( np.shape( d)))
                                if( self.debug):
                                    #print( 'np.shape( newchgind[k]) is: {}'.format( np.shape( newchgind[k])))
                                    print( 'np.shape( mygoodind[{}]) is: {}'.format( k, np.shape( ind)))
                                #if( len( newchgind[k]) > 0):
                                if( np.nanmax( np.shape( ind)) > 0):
                                    #goodind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in newchgind[k]]
                                    #print( 'average of goodind[{}] is:\n\t{}'.format( k, np.mean( d[ goodind])))
                                    goodind = ind
                                    if( self.debug): print( 'for column {} there are {} good indices'.format( k, np.nanmax( np.shape( ind))))   # Review 5: nur mit debug
                                else:
                                    goodind = np.arange( 0, [N, M][self.axis])
                                #badind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in goodind]
                                sumbadind.append( badind)
                                if( self.debug):
                                    print( 'shape of goodind is: {}'.format( np.shape( goodind)))
                                    print( 'shape of d is: {}'.format( np.shape( d)))
                                    print( 'shape of time is: {}'.format( np.shape( time)))
                                    print( 'len( goodind) != [N, M][self.axis]', len( goodind) != [N, M][self.axis])
                                if( len( goodind) != [N, M][self.axis]):
                                    if( self.debug):
                                        print( 'shape of time:\t{}'.format( np.shape( time)))
                                        print( 'shape of goodind:\t{}'.format( np.shape( goodind)))
                                        print( 'shape of d:\t{}'.format( np.shape( d)))
                                        print( 'goodind:\t{}'.format( goodind))
                                    temp[k,:] = ipol.interp1d( time[ goodind], d[ goodind], bounds_error=False, kind=rplval, fill_value = 'extrapolate')(time)

                                else:
                                    temp[k, :] = d
                                    #pass
                                if( np.any( np.isnan( temp[k,:])) and self.debug):
                                    #print( "[{}]-th column has some nan's".format( k, d))
                                    print( 'Colums with nans:\n\n\n')
                                    for n, el in enumerate( temp[k,:]):
                                        if( np.isnan(el) or np.isinf( el)):
                                            print( '\n\tel[{}]\t=\t{}'.format( n, el))
                                            print( '\n\td[{}]\t=\t{}'.format( n, d[n]))
                                if( np.any( np.isnan( temp[k,:]))):
                                    #print( "[{}]-th column has some nan's".format( k, d))
                                    if( self.debug): print( 'Colums with nans...\n\n\n')   # Review 5: nur mit debug
                                    raise self.MyException( "[{}]-th column has some nan's for temp[k,:]: {}".format( k, d))
                                #input("Press Enter to continue...")
                            chgData = temp
                        if( self.axis == 0):
                            if( self.debug):
                                print( 'self.axis', self.axis)
                            for k, (d, ind, badind) in enumerate( zip( chgData.T, mygoodind, newchgind)):
                                ind = np.array( ind, dtype = int)
                                #print( 'k is: {}'.format( k))
                                #print( 'shape of d in Data is: {}'.format( np.shape( d)))
                                if( self.debug):
                                    #print( 'np.shape( newchgind[k]) is: {}'.format( np.shape( newchgind[k])))
                                    print( 'shape of d in chgData is: {}'.format( np.shape( d)))
                                    print( 'np.shape( mygoodind[{}]) is: {}'.format( k, np.shape( ind)))
                                #if( len( newchgind[k]) > 0):
                                if( np.nanmax( np.shape( ind)) > 0):
                                    #goodind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in newchgind[k]]
                                    #print( 'average of goodind[{}] is:\n\t{}'.format( k, np.mean( d[ goodind])))
                                    goodind = ind
                                    if( self.debug): print( 'for column {} there are {} good indices'.format( k, np.nanmax( np.shape( ind))))   # Review 5: nur mit debug
                                else:
                                    goodind = np.arange( 0, [N, M][self.axis])
                                #badind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in goodind]
                                sumbadind.append( badind)
                                if( self.debug):
                                    print( 'shape of goodind is: {}'.format( np.shape( goodind)))
                                    print( 'shape of d is: {}'.format( np.shape( d)))
                                    print( 'shape of time is: {}'.format( np.shape( time)))
                                    print( 'len( goodind) != [N, M][self.axis]', len( goodind) != [N, M][self.axis])
                                if( len( goodind) != [N, M][self.axis]):
                                    #if( str( rplval).startswith( 'linear')):
                                    #    pl = np.polyfit( time[ goodind], d[ goodind], 1)
                                    #elif( str( rplval).startswith( 'cubic')):
                                    #    pl = np.polyfit( time[ goodind], d[ goodind], 3)
                                    if( self.debug):
                                        print( 'shape of time:\t{}'.format( np.shape( time)))
                                        print( 'shape of goodind:\t{}'.format( np.shape( goodind)))
                                        print( 'shape of d:\t{}'.format( np.shape( d)))
                                    #temp[k,:] = ipol.interp1d( time[ goodind], d[ goodind], bounds_error=False, kind=rplval, fill_value = 'extrapolate')(time)
                                    temp[:, k] = ipol.interp1d( time[ goodind], d[ goodind], bounds_error=False, kind=rplval, fill_value = 'extrapolate')(time)
                                else:
                                    temp[:, k] = d
                                    #pass
                                if( np.any( np.isnan( temp[:, k])) and self.debug):
                                    #print( "[{}]-th column has some nan's".format( k, d))
                                    print( 'Colums with nans:\n\n\n')
                                    for n, el in enumerate( temp[:, k]):
                                        if( np.isnan(el) or np.isinf( el)):
                                            print( '\n\tel[{}]\t=\t{}'.format( n, el))
                                            print( '\n\td[{}]\t=\t{}'.format( n, d[n]))
                                if( np.any( np.isnan( temp[:, k]))):
                                    #print( "[{}]-th column has some nan's".format( k, d))
                                    if( self.debug): print( 'Colums with nans...\n\n\n')   # Review 5: nur mit debug
                                    raise self.MyException( "[{}]-th column has some nan's for temp[k,:]: {}".format( k, d))
                                #input("Press Enter to continue...")
                            chgData = temp
                        
                        
                        
                        del temp
                elif( isinstance( rplval, ( int, float)) and not isinstance( rplval, bool)): # FIX (Review): auch int zulassen
                    for k, ( ind, badind) in enumerate( zip( mygoodind, newchgind)):
                        if( len( ind) > 0):
                            goodind = ind
                        else:
                            goodind = np.arange( 0, [N, M][self.axis])
                        #badind = [f for f in np.arange( 0, [N, M][self.axis]) if f not in goodind]
                        # FIX (Review): achsenabhaengig indizieren (vorher immer Zeile k)
                        badind = np.array( badind, dtype = int)
                        if( self.axis == 1):
                            chgData[ k, badind] = rplval
                        else:
                            chgData[ badind, k] = rplval
                        # FIX (Review): vorher wurden einzelne ints angehaengt ->
                        # chain(*sumbadind) weiter unten -> TypeError 'int' not iterable
                        #for el in badind:
                        #    sumbadind.append( el)
                        sumbadind.append( badind)
                else:
                    #print( 'wrong replacement value...stopping!')
                    #print( "[{}]-th column has some nan's".format( k, d))
                    raise self.MyException( 'wrong replacement value:\t{}...stopping!'.format( rplval))
        else:
            if( self.debug): print('\nNo values to change...continuing\n')   # Review 5: nur mit debug
            #pass
        if( self.debug):
            if( self.axis == 1):
                for el, bl in zip( chgData, self.data):
                    plt.plot( self.t, el, label = 'despiked data')
                    plt.plot( self.t, bl, label = 'original data')
                    plt.legend( loc ='best')
                    plt.grid( which = 'both')
                    plt.show()
            elif( self.axis == 0):
                for el, bl in zip( chgData.T, self.data.T):
                    plt.plot( self.t, el, label = 'despiked data')
                    plt.plot( self.t, bl, label = 'original data')
                    plt.legend( loc ='best')
                    plt.grid( which = 'both')
                    plt.show()
                    
        #self.data = Data
        if( self.axis == 0):
            self.despdata = chgData
            #chkData = chkData.T
        elif( self.axis == 1):
            self.despdata = chgData
        else:
            raise self.MyException( 'Error during transposition to original dimensions with axis {}'.format( self.axis))
        if( self.debug):
            print( 'shape of despdata is now {}'.format( np.shape( self.despdata)))
        allchgindlen = len( list( chain(*sumbadind)))
        if( self.debug):
            print( '\n\n\n{} datasamples replaced by {} replacement value'.format( allchgindlen, rplval))
        #inloopvarlist = [f[0] for f in list( locals().iteritems())]
        #selectlist = ['DeSpikedData', 'changeind']
        #dellist = [f for f in inloopvarlist if f not in selectlist]
        #sys.exit()
        #for f in dellist:
        #    del f
        #gc.collect(2)
        #del gc.garbage[:]
        if( self.debug):
            print( 'displaying self.despdata...')
            print( 'self.despdata', self.despdata)
            plt.plot( self.despdata.flatten(), label = 'despiked data')
            plt.grid( which = 'both')
            plt.legend( loc = 'best')
            plt.show()
            print( 'displaying self.despdata...done')
        self.newchgind = newchgind
        if( InputWas1D):
            # FIX (Review 4): gleiche Form wie das Eingangssignal ( N,) statt ( N, 1);
            # self.data ebenfalls wieder 1D
            self.despdata = np.ravel( self.despdata)
            self.data = np.ravel( self.data)
            self.shape = np.shape( self.data)
        return self.despdata, self.newchgind
    
    
    
    def FIELDAUGMENT( self, *args):
        """
        Klassen-Wrapper um field_augment (gleiche Signatur wie bisher).
    
        Erwartet self.axis; nutzt optional self.debug und self.dt.
        Ohne tseries wird tseries = arange( N)* self.dt verwendet (1.0, falls kein self.dt).
        Setzt self.augt, self.augdata, self.orgStartInd, self.orgEndInd, self.len,
        self.fmin, self.AmplitudeScale, self.taper, self.augleng.
        """
        cls_dt = getattr( self, 'dt', None)
        atseries, aaseries, orgStartInd, orgEndInd, info = field_augment(
            *args, axis = self.axis, dt = cls_dt,
            debug = getattr( self, 'debug', False), return_info = True)
    
        if( cls_dt is None):
            self.dt = info['dt']
        elif( not np.isclose( cls_dt, info['dt'])):
            warnings.warn( 'FIELDAUGMENT: self.dt ({}) weicht vom Abtastintervall aus tseries '
                           '({}) ab; fmin wird mit self.dt berechnet.'.format( cls_dt, info['dt']))
    
        self.augt = atseries
        # bisheriges Verhalten beibehalten (siehe Hinweis im Review)
        if( aaseries.ndim == 2 and np.argmax( np.shape( aaseries)) != self.axis):
            self.augdata = aaseries.T
        else:
            self.augdata = aaseries
        self.orgStartInd = orgStartInd
        self.orgEndInd = orgEndInd
        self.len = len( self.augt)
        self.fmin = 1.0/ float( self.len)/ self.dt
        self.AmplitudeScale = np.sqrt( self.fmin* self.dt**2.0)
        self.taper = info['weights']
        self.AugPowerWeights = info['power_weights']   # FIX (Review 4): fuer WindowScale
        self.augleng = len( atseries)
        return atseries, aaseries, orgStartInd, orgEndInd
    
    
    
    def __myFFTproc__( self):
        self._Ret2OldDone = False   # neuer Durchlauf -> __Ret2OldLen__ darf wieder laufen
        if( self.despike):
            if( self.debug): print( 'Despiking data...')   # Review 5: nur mit debug
            self.DeSpike()
            self.data, changeind = self.despdata, self.newchgind
            if( self.debug):
                plt.close()
                plt.plot( self.t, self.data.T, alpha = 0.2, label = 'self.data after DeSpike routine')
                plt.show()

        # Zeitachse fuer numpy-Operationen: bei 1D-Daten immer 0
        # (nanmean/fft mit axis = 1 auf einer 1D-Reihe -> AxisError)
        tax = self.axis if( self.data.ndim == 2) else 0

        ######################################################################
        # FRAGE 1 (Review) - geloest:
        # Mittelwert wird IMMER abgezogen (mit und ohne Augmentation):
        #   - aug = False: kein DC-Leakage durch das Hann-Fenster
        #   - aug = True : unveraendert wie bisher
        # Rueckaddieren erfolgt beim Ruecktransformieren (__Ret2OldLen__) mit
        # dem Filterwert bei f = 0:  filtdata += self.avg * H( 0)
        # (Tiefpass: H( 0) = 1 -> DC bleibt; Hoch-/Bandpass: H( 0) = 0 -> DC weg)
        ######################################################################
        self.avg = np.nanmean( self.data, axis = tax, keepdims = True)
        if( self.aug):
            """ if there is some field augmentation applied"""
            self.FIELDAUGMENT( self.t, self.data - self.avg)
            if( self.debug): print( '\n\nField augmentation successfully applied')   # Review 5: nur mit debug
        else:
            """ if there is no field augmentation applied"""
            # orgEndInd EXKLUSIV, Slice [orgStartInd:orgEndInd]
            self.augt, self.augdata, self.orgStartInd, self.orgEndInd = \
                self.t, self.data - self.avg, 0, np.shape( self.data)[tax]
        if( self.debug):
            print( 'shape of self.t is:\t{}'.format( np.shape( self.t)))
            print( 'shape of self.augt is:\t{}'.format( np.shape( self.augt)))
            print( 'shape of self.augdata is:\t{}'.format( np.shape( self.augdata)))
            print( 'self.orgStartInd is:\t{}'.format( self.orgStartInd))
            print( 'self.orgEndInd is:\t{}'.format( self.orgEndInd))

        """
        derive frequency axis cause field-augmentation has to be concerned
        """
        self.len = np.shape( self.augt)[0]
        self.fnyq = 1.0/ 2.0/ self.dt
        self.fmin = 1.0/ float( self.len)/ self.dt   # Frequenzaufloesung, bleibt IMMER eine Frequenz
        if( self.debug):
            print( 'self.len is: {}'.format( self.len))
            print( 'self.fmin is: {}'.format( self.fmin))
        self.__faxis__()
        ######################################################################
        # FRAGE 2 (Review) - geloest:
        # self.fmin wird NICHT mehr mit min( faxis[posind]) ueberschrieben.
        # Frequenzachse: identisch mit 1/( len* dt) -> Zeile war ueberfluessig.
        # Periodenachse: Wert ist die kleinste Periode (2* dt) -> eigenes Attribut.
        ######################################################################
        self.faxis_min = np.min( self.faxis[self.posind])  # kleinste Frequenz bzw. Periode der Achse
        if( self.debug):
            print( 'self.faxis_min is: {}'.format( self.faxis_min))

        ######################################################################
        # FRAGE 3 (Review) - geloest:
        # Fensterkorrektur fuer Amplitudendichte (A/sqrt( Hz)): Division durch
        # sqrt( mean( w**2)). Ohne aug (Hann): Faktor sqrt( 0.375).
        # Mit aug: kein Fenster, aber Energiekorrektur der Erweiterungsstuecke
        # (siehe unten) -> Spektren mit/ohne aug vergleichbar.
        # Hann periodisch (sym = False), passend zur DFT.
        ######################################################################
        if( self.aug):
            taper = np.ones( ( self.len, ))
            # Korrektur der Augmentation: die geglaetteten Erweiterungs-
            # stuecke tragen weniger Energie als das Original (Dichte sonst ~10-16 %
            # zu klein). Skaliert so, dass die mittlere Leistung pro Sample der
            # augmentierten Reihe der des Originals entspricht (Parseval).
            # FIX (Review 3): Skalierung ueber das deterministische Leistungsgewicht
            # der Erweiterung (Parzen-Haelften) statt ueber die Energie der Daten.
            # Die Datenenergie enthaelt auch die Trendrampe der Augmentation, die
            # fast nur unter ~0.5 Hz liegt; die globale Korrektur hat diese Energie
            # allen Frequenzen abgezogen (Test N = 2000: Dichte ~18 % zu klein).
            pw = getattr( self, 'AugPowerWeights', None)
            if( pw is not None and len( pw) == self.len):
                self.WindowScale = np.sqrt( np.mean( np.asarray( pw, dtype = float)**2))
            else:
                org = self.data - self.avg
                e_org = np.nansum( np.abs( org)**2)/ org.shape[tax]
                e_aug = np.nansum( np.abs( self.augdata)**2)/ self.len
                self.WindowScale = np.sqrt( e_aug/ e_org) if( e_org > 0) else 1.0
        else:
            taper = sg.windows.hann( self.len, sym = False)
            self.WindowScale = np.sqrt( np.mean( taper**2))
        self.AmplitudeScale = np.sqrt( self.fmin* self.dt**2.0)/ self.WindowScale
        self.TimeWindow = None if( self.aug) else taper   # fuer __myInvFFTProc__

        # Fenster entlang der Zeitachse broadcasten
        if( self.augdata.ndim == 2):
            w = taper[:, np.newaxis] if( self.axis == 0) else taper[np.newaxis, :]
            self.taper = np.atleast_2d( taper).T   # bisherige Form (len, 1) beibehalten
        else:
            w = taper
            self.taper = taper
        if( self.debug):
            print( 'shape of self.taper is:\t{}'.format( np.shape( self.taper)))
        dummy = self.augdata* w # tapering
        if( self.debug):
            print( 'shape of product of self.augdata and taper is:\t{}'.format( np.shape( dummy)))
            print( 'shape of self.data:\t{}'.format( np.shape( self.data)))

        self.fdataFFT = fft.fft( dummy, axis = tax)* self.AmplitudeScale # Einheit A/sqrt( Hz)
        self.fdataFFT = fft.fftshift( self.fdataFFT, axes = tax)
        # FIX (Review): fft aendert die Orientierung nicht. Die fruehere
        # argmax( shape)-Abfrage hat z.B. bei axis = 1 und 700 Reihen x 500 Samples
        # (augmentiert 700 x 1024) faelschlich transponiert.
        assert( np.shape( self.fdataFFT) == np.shape( self.augdata))
        if( self.debug):
            print( 'shape of self.fdataFFT is:\t{}'.format( np.shape( self.fdataFFT)))
            print( 'shape of self.faxis is:\t{}'.format( np.shape( self.faxis)))
            if( self.fdataFFT.ndim == 1):
                plt.loglog( self.faxis[self.posind], np.abs( self.fdataFFT[self.posind]))
            elif( self.axis == 0):
                plt.loglog( self.faxis[self.posind], np.abs( self.fdataFFT[self.posind, :]))
            elif( self.axis == 1):
                plt.loglog( self.faxis[self.posind], np.abs( self.fdataFFT[:, self.posind]).T)
            plt.grid(True)
            plt.show()
        if( self.aug):
            self.taper = self.taper[self.orgStartInd: self.orgEndInd]
        return
    
    
    
    ##########################################################################
    # SSA (Singular Spectrum Analysis) im Spektralbereich
    #
    # Ziel von SSAFilterSpec: hervorstehende Peaks und ihre Oberwellen auf die
    # Grundharmonische reduzieren (f0 bleibt, 2 f0, 3 f0, ... werden auf den
    # Rauschuntergrund abgesenkt). Alle anderen Spektralanteile bleiben
    # unveraendert, die Ruecktransformation ist direkt mit self.data vergleichbar.
    #
    # Ablauf in SSAFilterSpec (mode = 'fundamental' / 'remove' / 'extract'):
    #   1. nur f >= 0 (bei reellen Daten), Betrag |X| und Phase getrennt
    #   2. Untergrund (Rauschboden) des log-Betragsspektrums: gleitender Median,
    #      geglaettet mit SSA (fuehrende Komponenten = Trend)
    #   3. Peaks = Bins, die um peak_db ueber dem Untergrund liegen
    #   4. Oberwellenreihen bilden: aufsteigend je Peak als Kandidat f0, Peaks bei
    #      k* f0 (k >= 2) mit Toleranz zuordnen; f0 per Least Squares nachfuehren
    #      (oder f0 vorgeben, auch als Liste)
    #   5. Bereich jeder Oberwelle (bis der Peak in den Untergrund faellt) auf den
    #      Untergrundbetrag setzen, ORIGINALPHASE behalten
    #   6. negative Frequenzen konjugiert gespiegelt -> reelle Zeitreihe
    #   7. Ruecktransformation wie bei den anderen Filtern -> filtdataSSA
    #      (__Ret2OldLen__ schneidet aus und addiert den Mittelwert wieder)
    #
    # FIX (Review 2): Die fruehere Variante hat SSA-Komponenten des Betrags-
    # spektrums ueber die Periode ihres Eigenvektors als "Oberwelle" markiert.
    # Bei realen Spektren trifft das Kriterium |q* f0bins - m| <= tol fuer
    # beliebig grosse m auf rund 20 % ALLER Komponenten zu (Rauschen, Trend),
    # deren Rekonstruktion wurde abgezogen -> breitbandige Daempfung um einige dB,
    # waehrend die Peaks nur um ~30 % sanken und f0 selbst mit entfernt wurde.
    ##########################################################################

    def GenerateHankel( self, Series, L):
        """Trajektorienmatrix L x ( N - L + 1)."""
        r = Series[ L - 1:]
        HankelMatrix = hankel( Series[ :L], r)
        return HankelMatrix

    

    def diagonalAveragedArray( self, H_matrix):
        """
        Vektorisierte Mittelung ueber die Antidiagonalen (Hankelisierung) fuer
        reelle und komplexe Matrizen. Laenge des Ergebnisses: L + K - 1.
        Reelle Eingabe -> reelle Ausgabe.
        """
        L, K = H_matrix.shape
        i, j = np.ogrid[:L, :K]
        indices = ( i + j).ravel()
        flat_H = H_matrix.ravel()
        counts = np.bincount( indices)
        sum_real = np.bincount( indices, weights = flat_H.real)
        if( np.iscomplexobj( H_matrix)):
            sum_imag = np.bincount( indices, weights = flat_H.imag)
            return ( sum_real + 1j* sum_imag)/ counts
        return sum_real/ counts

    # alter (falsch geschriebener) Name bleibt fuer Kompatibilitaet erhalten
    diagonalAvageredArray = diagonalAveragedArray

    

    def __SSA__( self, x, L = None, rank = None, energy = None, threshold_db = None,
                 f0bins = None, tol = 0.1):
        """
        SSA einer 1D-Reihe x.

        L            ... Fensterlaenge (Default: min( N//2, 1024)); fuer Oberwellen
                         muss L deutlich groesser als f0bins sein (>= 2-3 Perioden)
        Auswahl der Komponenten (erste zutreffende Regel):
          rank         ... die ersten 'rank' Komponenten
          energy       ... so viele, bis Anteil sum( s**2) >= energy (z.B. 0.99)
          threshold_db ... 20* log10( s/ s_max) >= threshold_db
                           (Default -80 dB = bisheriges log10( s/ s_max) >= -4)
        f0bins       ... Oberwellenabstand in Bins; markiert innerhalb der Auswahl
                         die Komponenten, deren Eigenvektor-Periode ~ f0bins/ m ist
        tol          ... zulaessige Abweichung in Vielfachen der Grundfrequenz
                         ( |q* f0bins - m| <= tol)
        """
        x = np.asarray( x)
        N = len( x)
        if( L is None):
            L = min( N// 2, 1024)
        L = int( np.clip( L, 2, N - 1))
        H = self.GenerateHankel( x, L)
        U, s, Vt = np.linalg.svd( H, full_matrices = False)

        smax = np.max( s) if( s.size) else 0.0
        if( smax == 0.0):
            ind = np.array( [], dtype = int)
        elif( rank is not None):
            ind = np.arange( min( int( rank), len( s)))
        elif( energy is not None):
            cum = np.cumsum( s**2)/ np.sum( s**2)
            ind = np.arange( min( np.searchsorted( cum, energy) + 1, len( s)))
        else:
            thr = -80.0 if( threshold_db is None) else float( threshold_db)
            with np.errstate( divide = 'ignore'):
                ind = np.flatnonzero( 20.0* np.log10( s/ smax) >= thr)

        harm = np.array( [], dtype = int)
        if( f0bins is not None and len( ind)):
            nfft = 16* L
            q = np.empty( len( ind))
            for k, i in enumerate( ind):
                u = U[:, i] - np.mean( U[:, i])
                spec = np.abs( np.fft.rfft( u, n = nfft))
                q[k] = ( np.argmax( spec[1:]) + 1)/ float( nfft)   # Quefrenz in Zyklen/ Bin
            m = q* float( f0bins)                                   # in Vielfachen der Grundquefrenz
            harm = ind[ ( np.round( m) >= 1) & ( np.abs( m - np.round( m)) <= tol)]

        return { 'U': U, 's': s, 'Vt': Vt, 'ind': ind, 'harm': harm, 'L': L, 'H': H, 'N': N}

    

    def __SSArecon__( self, res, idx, real = True):
        """Rekonstruktion aus den Komponenten idx (Diagonalmittelung)."""
        if( len( idx) == 0):
            return np.zeros( res['N'])
        Hr = ( res['U'][:, idx]* res['s'][idx]) @ res['Vt'][idx, :]
        out = self.diagonalAveragedArray( Hr)
        return np.real( out) if real else out

    

    def ArtExtendSpec( self, FrqSeries, L = None, rank = None, energy = None, threshold_db = None):
        """
        Kompatibilitaets-Wrapper (gleiche Rueckgabe wie bisher).
        FIX (Review): keine kuenstliche Verlaengerung auf eine Quadratzahl mehr -
        die Hankelmatrix braucht das nicht (sie war ohnehin L x ( N - L + 1)),
        und die angehaengten Spiegelwerte gingen in die SVD ein.
        """
        res = self.__SSA__( FrqSeries, L = L, rank = rank, energy = energy, threshold_db = threshold_db)
        ind = res['ind']
        return ind, res['U'][:, ind], res['s'][ind], res['Vt'][ind, :], res['H'], res['N']

    

    def PCARotate( self, TmSeries, L = None, rank = None, energy = None, threshold_db = None):
        """
        SSA-Rekonstruktion jeder Reihe (entlang self.axis) aus den ausgewaehlten
        Komponenten. Rueckgabe wie bisher:
            PCATmSeries, Maxind, Maxvecs, Maxvals, MaxVt, MaxApproxSerLen
        Reelle Eingabe -> reelle Ausgabe.
        """
        Series = np.asarray( TmSeries)
        bakShape = Series.shape
        is_real = np.isrealobj( Series)
        rows = np.atleast_2d( Series) if( Series.ndim == 1 or self.axis == 1) else Series.T

        Maxind, Maxvecs, Maxvals, MaxVt, MaxApproxSerLen = -1, None, None, None, None
        out = np.empty( rows.shape, dtype = rows.dtype if not is_real else np.float64)
        for k, x in enumerate( rows):
            res = self.__SSA__( x, L = L, rank = rank, energy = energy, threshold_db = threshold_db)
            out[k] = self.__SSArecon__( res, res['ind'], real = is_real)
            if( len( res['ind']) > Maxind):
                ind = res['ind']
                Maxind = len( ind)
                Maxvecs, Maxvals, MaxVt = res['U'][:, ind], res['s'][ind], res['Vt'][ind, :]
                MaxApproxSerLen = res['N']
        if( Series.ndim == 1):
            PCATmSeries = out[0]
        elif( self.axis == 1):
            PCATmSeries = out
        else:
            PCATmSeries = out.T
        assert( PCATmSeries.shape == bakShape)
        return PCATmSeries, Maxind, Maxvecs, Maxvals, MaxVt, MaxApproxSerLen


    
    @staticmethod # markiert nur die funktion direkt danach als eigenständige funktion, die nicht teil der klasse ist und somit keine self. parameter enthält
    def _refine_peak( y, i):
        """Parabolische Interpolation des Maximums von y um Index i (Bruchteil-Bin)."""
        if( i <= 0 or i >= len( y) - 1):
            return float( i)
        a, b, c = y[i - 1], y[i], y[i + 1]
        den = a - 2.0* b + c
        return float( i) if( den == 0) else i + 0.5* ( a - c)/ den

    

    def __SpecBaseline__( self, mag, basewin, base_rank):
        """
        Untergrund (Rauschboden) eines Betragsspektrums in dB:
        gleitender Median des log-Betrags (unempfindlich gegen Peaks), danach mit
        SSA geglaettet (Rekonstruktion aus den ersten base_rank Komponenten).
        """
        from scipy.ndimage import median_filter
        tiny = np.finfo( float).tiny
        ldb = 20.0* np.log10( np.maximum( mag, tiny))
        floor = np.max( ldb) - 300.0              # numerisch leere Bins begrenzen
        ldb = np.maximum( ldb, floor)
        base = median_filter( ldb, size = basewin, mode = 'nearest')
        if( base_rank and len( base) > 4):
            res = self.__SSA__( base, L = min( basewin, len( base)// 2), rank = base_rank)
            base = self.__SSArecon__( res, res['ind'])
        return ldb, base

    

    def __HarmSeries__( self, fpk, prom, tolfun, f0 = None, maxmiss = 2, maxorder = None,
                        fund_db = 15.0, harmthr = None, minfund = 0.0):
        """
        Peaks (Frequenzen in Bins, aufsteigend) zu Oberwellenreihen gruppieren.

        f0 = None : jeder noch freie Peak (aufsteigend) ist Kandidat fuer eine
                    Grundwelle, sofern er mindestens fund_db ueber dem Untergrund
                    liegt; Peaks bei k* f0 (k = 2, 3, ...) innerhalb tolfun( k, f0)
                    werden ihm zugeordnet, nach maxmiss fehlenden Ordnungen in Folge
                    endet die Reihe. Eine Reihe braucht mindestens eine Oberwelle.
        f0 gegeben: nur diese Grundwellen (Bins), Peak bei f0 selbst wird gesucht.
        harmthr   : FIX (Review 5) Funktion ( k, f0) -> Mindesthoehe (dB) einer
                    Oberwelle im Toleranzfenster (Fehlalarm-Schwelle, siehe
                    __HarmCleanSeg__); None -> nur peak_db.
        minfund   : FIX (Review 5) kleinste zulaessige Grundwelle in Bins
                    (nahe DC ist der Untergrund unzuverlaessig).
        Rueckgabe: Liste von dicts { 'f0': Bins, 'fund': Peakindex oder None,
                                     'harm': [( k, Peakindex), ...]}
        """
        npk = len( fpk)
        used = np.zeros( npk, dtype = bool)
        series = []
        if( f0 is None):
            cands = [ ( fpk[i], i) for i in range( npk) if( prom[i] >= fund_db and fpk[i] >= minfund)]
        else:
            cands = [ ( float( f), None) for f in np.atleast_1d( f0)]
        top = fpk[-1] if npk else 0.0
        for fc, ic in cands:
            if( ic is not None and used[ic]):
                continue
            fund = ic
            if( fund is None and npk):                 # vorgegebenes f0: Peak dort suchen
                j = int( np.argmin( np.abs( fpk - fc)))
                if( abs( fpk[j] - fc) <= tolfun( 1, fc) and not used[j]):
                    fund = j
            fest = fpk[fund] if fund is not None else fc
            harm, miss, k = [], 0, 2
            while( k* fest <= top + tolfun( k, fest) and miss <= maxmiss):
                if( maxorder is not None and k > maxorder):
                    break
                free = np.flatnonzero( ~used)
                if( fund is not None):
                    free = free[ free != fund]
                if( len( free) == 0):
                    break
                d = np.abs( fpk[free] - k* fest)
                hit = free[ d <= tolfun( k, fest)]
                if( harmthr is not None and len( hit)):
                    hit = hit[ prom[hit] >= harmthr( k, fest)]   # FIX (Review 5)
                if( len( hit)):
                    # alle Peaks im Toleranzfenster (breite/aufgespaltene Oberwelle,
                    # z.B. bei leichter Frequenzdrift)
                    harm.extend( ( k, j) for j in hit)
                    used[hit] = True
                    miss = 0
                    # f0 nachfuehren (Least Squares ueber Grundwelle und Oberwellen)
                    ks = np.array( [ 1] + [ h[0] for h in harm]) if fund is not None else np.array( [ h[0] for h in harm])
                    fs = np.array( ( [ fpk[fund]] if fund is not None else []) + [ fpk[h[1]] for h in harm])
                    fest = float( np.sum( ks* fs)/ np.sum( ks**2))
                else:
                    miss += 1
                k += 1
            if( f0 is None and len( harm) == 0):
                continue
            if( fund is not None):
                used[fund] = True
            for _, j in harm:
                used[j] = True
            series.append( { 'f0': fest, 'fund': fund, 'harm': harm})
        return series

    

    def __PeakRegion__( self, resid, i, edge_db, lobe, maxhalf):
        """Bins um Peak i, bis resid fuer >= lobe Bins unter edge_db bleibt."""
        n = len( resid)
        lo = i
        while( lo > 0 and i - lo < maxhalf and np.max( resid[ max( lo - lobe, 0):lo]) >= edge_db):
            lo -= 1
        hi = i
        while( hi < n - 1 and hi - i < maxhalf and np.max( resid[ hi + 1:hi + 1 + lobe]) >= edge_db):
            hi += 1
        return lo, hi

    

    def __HarmCleanSeg__( self, mag, f0bins, peak_db, fund_db, side_db, edge_db, basewin, base_rank,
                          lobe, rel_tol, maxmiss, maxorder, keep_fundamental, alpha = 0.01):
        """
        Ein Betragsspektrum (Index 0 = f = 0, aufsteigend) bereinigen.
        Rueckgabe: neuer Betrag, Untergrund (Betrag), Liste der Reihen.
        """
        ldb, base = self.__SpecBaseline__( mag, basewin, base_rank)
        resid = ldb - base
        pk, _ = sg.find_peaks( resid, height = peak_db, distance = max( lobe, 1))
        pk = pk[ pk > 0]                                     # DC nie als Peak
        # Nebenmaxima (Seitenkeulen, Schultern) einem Hauptpeak zuordnen: vom
        # hoechsten Peak abwaerts; ein kleinerer Peak in dessen Bereich gilt als
        # Seitenkeule, solange er unter der Seitenkeulen-Huelle liegt
        # (|sin( pi d)/( pi d)|, d in Hauptkeulenbreiten, + side_db Reserve).
        # Liegt er darueber, ist er ein eigener Peak (z.B. Oberwelle neben f0).
        order = pk[ np.argsort( -resid[pk])]
        keep = []
        side = np.zeros( len( resid), dtype = bool)
        for i in order:
            if( side[i]):
                continue
            keep.append( i)
            lo, hi = self.__PeakRegion__( resid, i, edge_db, lobe, len( resid))
            for j in pk[ ( pk >= lo) & ( pk <= hi) & ( pk != i)]:
                d = max( abs( j - i)/ float( lobe), 1.0)
                if( ldb[j] <= ldb[i] - 20.0* np.log10( np.pi* d) + side_db):
                    side[j] = True
        pk = np.sort( np.array( keep, dtype = int))
        # Bereich je Peak: bis resid unter edge_db faellt, hoechstens bis zum
        # Minimum zwischen zwei benachbarten (eigenen) Peaks
        regions = {}
        for m, i in enumerate( pk):
            lo, hi = self.__PeakRegion__( resid, i, edge_db, lobe, len( resid))
            if( m > 0):
                lo = max( lo, pk[m - 1] + int( np.argmin( resid[pk[m - 1]:i + 1])))
            if( m < len( pk) - 1):
                hi = min( hi, i + int( np.argmin( resid[i:pk[m + 1] + 1])))
            regions[i] = ( lo, hi)
        fpk = np.array( [ self._refine_peak( ldb, i) for i in pk])
        prom = resid[pk]
        tolfun = lambda k, f: max( 1.0* lobe, rel_tol* k* f)
        ######################################################################
        # FIX (Review 5): Fehlalarm-Schwelle fuer Oberwellen.
        # Bisher reichte peak_db (10 dB) ueber dem Untergrund. Rauschspitzen
        # erreichen in einem Spektrum mit einigen 1000 Bins aber 11-13 dB, und
        # das Toleranzfenster bei k* f0 ist bei rel_tol = 0.01 dutzende Bins
        # breit -> Scheinoberwellen (Test: 4. Oberwelle bei 1.99 Hz im
        # Beispielsignal 0.5 Hz + 1.5 Hz, ohne aug 6. und 9. Oberwelle).
        # Leistungsverhaeltnis r = 10**( resid/ 10) zum Untergrund ist fuer
        # Rauschen etwa exponentialverteilt: P( r > x) = exp( -x/ m).
        # m wird aus dem 99 %-Quantil der Daten geschaetzt (beruecksichtigt
        # auch die schwereren Raender des augmentierten Spektrums):
        #     m = q99( r)/ ln( 100)
        # Schwelle fuer Ordnung k (Fensterbreite nwin, bis zu kmax Ordnungen,
        # Fehlalarmwahrscheinlichkeit alpha je Reihe, Bonferroni):
        #     r_thr = m* ln( nwin* kmax/ alpha)
        ######################################################################
        r_all = 10.0**( resid[1:]/ 10.0)
        m_eff = max( np.percentile( r_all, 99.0)/ np.log( 100.0), 1.0/ np.log( 2.0))
        nbin = len( resid)
        def harmthr( k, f):
            nwin = 2.0* tolfun( k, f) + 1.0
            kmax = max( nbin/ max( f, 1.0), 1.0)
            r_thr = m_eff* np.log( nwin* kmax/ float( alpha))
            return max( peak_db, 10.0* np.log10( r_thr))
        fund_thr = max( fund_db, 10.0* np.log10( m_eff* np.log( nbin/ float( alpha))))
        series = self.__HarmSeries__( fpk, prom, tolfun, f0 = f0bins,
                                      maxmiss = maxmiss, maxorder = maxorder,
                                      fund_db = fund_thr, harmthr = harmthr,
                                      minfund = 3.0* lobe)
        basemag = 10.0**( base/ 20.0)
        newmag = mag.copy()
        removed = np.zeros( len( mag), dtype = bool)
        for s in series:
            targets = [ j for _, j in s['harm']]
            if( not keep_fundamental and s['fund'] is not None):
                targets.append( s['fund'])
            maxhalf = max( int( 0.5* s['f0']), lobe)          # nie bis zum Nachbarn
            s['bins'] = []
            for j in targets:
                lo, hi = regions[pk[j]]
                lo, hi = max( lo, pk[j] - maxhalf), min( hi, pk[j] + maxhalf)
                sl = slice( lo, hi + 1)
                newmag[sl] = np.minimum( mag[sl], basemag[sl])
                removed[sl] = True
                s['bins'].append( ( lo, hi))
            s['fund_bin'] = None if s['fund'] is None else float( fpk[s['fund']])
            s['harm_bins'] = [ ( k, float( fpk[j])) for k, j in s['harm']]
        return newmag, basemag, series, removed

    

    def SSAFilterSpec( self, mode = 'fundamental', f0 = None, peak_db = 10.0, fund_db = 15.0,
                       side_db = 3.0, edge_db = 3.0,
                       rel_tol = 0.01, maxmiss = 2, maxorder = None, basewin = None,
                       base_rank = 3, fill = 'noise', seed = 0,
                       L = None, rank = None, energy = None, threshold_db = None,
                       alpha = 0.01):
        """
        Oberwellenfilter auf self.fdataFFT (Aufruf nach __myFFTproc__, vor __Ret2OldLen__).

        mode = 'fundamental' ... hervorstehende Peaks auf die Grundharmonische
                                 reduzieren: 2 f0, 3 f0, ... werden auf den
                                 Untergrund abgesenkt, f0 bleibt (Standard)
               'remove'      ... wie 'fundamental', aber auch f0 entfernen
               'extract'     ... nur die Oberwellen (2 f0, 3 f0, ...) behalten,
                                 d.h. Differenz Original - 'fundamental'
               'denoise'     ... SSA-Rekonstruktion des Betragsspektrums aus den
                                 ausgewaehlten Komponenten (L, rank, energy,
                                 threshold_db; bisheriges PCARotate-Verhalten)

        f0        ... None: Grundwellen automatisch aus den Peaks bestimmen
                      (mehrere Reihen moeglich); sonst Grundfrequenz(en) in Hz,
                      Skalar oder Liste
        peak_db   ... Mindesthoehe einer Oberwelle ueber dem Untergrund in dB
        fund_db   ... Mindesthoehe einer Grundwelle ueber dem Untergrund in dB
                      (nur bei f0 = None; hoeher als peak_db, damit zufaellige
                      Rauschspitzen, die bis ~14 dB erreichen, keine Reihe bilden)
        side_db   ... Reserve (dB) ueber der Seitenkeulen-Huelle eines staerkeren
                      Peaks; darueber gilt ein Nachbarpeak als eigener Peak
        edge_db   ... Peakbereich endet, wenn der Peak unter edge_db ueber dem
                      Untergrund faellt
        rel_tol   ... relative Toleranz fuer k* f0 (mindestens eine Hauptkeulen-
                      breite); f0 wird mit jeder gefundenen Oberwelle nachgefuehrt.
                      Alle Peaks im Toleranzfenster gehoeren zur Oberwelle k.
                      Bei schwankender Drehzahl/Frequenz mindestens so gross wie
                      die relative Schwankung waehlen.
        maxmiss   ... so viele fehlende Ordnungen in Folge, dann endet eine Reihe
        alpha     ... ( Review 5) Fehlalarmwahrscheinlichkeit je Reihe: eine
                      Oberwelle muss zusaetzlich zu peak_db eine aus der
                      Rauschstatistik des Spektrums abgeleitete Schwelle
                      ueberschreiten (abhaengig von Fensterbreite und Anzahl
                      der Ordnungen); Grundwellen ebenso ( max mit fund_db).
                      Peaks unter 3 Hauptkeulenbreiten gelten nie als Grundwelle.
        maxorder  ... hoechste Ordnung k (None: bis Nyquist)
        basewin   ... Fenster (Bins) des gleitenden Medians fuer den Untergrund
                      (Default: 60 Hauptkeulenbreiten, mindestens 101; breiter
                      waehlen, wenn Peaks z.B. durch Frequenzdrift breit sind)
        base_rank ... SSA-Komponenten zum Glaetten des Untergrunds (0: aus)
        fill      ... Fuellung der entfernten Peakbereiche mit Untergrundbetrag und
                      'noise': Zufallsphase (Startwert seed, reproduzierbar) ->
                               Rest der Oberwelle auf Rauschniveau (Standard)
                      'floor': Originalphase -> kohaerenter Rest in Hoehe des
                               Untergrunds (~ -13 dB statt Rauschniveau)

        Ergebnis:
            self.filtfdataSSA ... gefiltertes Spektrum (wie self.fdataFFT: fftshift, Skalierung)
            self.filtdataSSA  ... Zeitreihe; __Ret2OldLen__ schneidet aus und
                                  addiert self.avg wieder -> direkt mit self.data vergleichbar
            self.SSAInfo      ... je Reihe: gefundene Oberwellenreihen in Hz
                                  ( f0, Grundwellenpeak, [( k, f_k), ...]),
                                  Untergrund ( Betrag) und Maske der geaenderten Bins
        """
        if( fill not in ( 'noise', 'floor')):
            raise ValueError( "fill muss 'noise' oder 'floor' sein")
        rng = np.random.default_rng( seed)
        if( mode not in ( 'fundamental', 'remove', 'extract', 'denoise')):
            raise ValueError( "mode muss 'fundamental', 'remove', 'extract' oder 'denoise' sein")

        F = self.fdataFFT
        tax = self.axis if( F.ndim == 2) else 0
        rows = np.atleast_2d( F) if( F.ndim == 1) else ( F if tax == 1 else F.T)
        n = rows.shape[1]
        c = n// 2                                   # Index von f = 0 im fftshift-Spektrum
        df = 1.0/ ( n* self.dt)
        f0bins = None if( f0 is None) else np.atleast_1d( np.asarray( f0, dtype = float))/ df
        is_real = np.isrealobj( self.augdata)
        # Hauptkeulenbreite in Bins: augmentierte Laenge / Originallaenge
        norg = max( int( self.orgEndInd - self.orgStartInd), 1)
        lobe = max( int( np.ceil( n/ float( norg))), 1)
        if( basewin is None):
            basewin = max( 60* lobe, 101)
        basewin = int( basewin) | 1                 # ungerade

        def clean( mag):
            return self.__HarmCleanSeg__( mag, f0bins, peak_db, fund_db, side_db, edge_db, basewin, base_rank,
                                          lobe, rel_tol, maxmiss, maxorder,
                                          keep_fundamental = ( mode != 'remove'), alpha = alpha)

        out = rows.copy()
        self.SSAInfo = []
        for r, X in enumerate( rows):
            # Segmente mit Index 0 = f = 0, aufsteigend |f|
            segs = [ ( np.arange( c, n), 1.0)]
            if( not is_real):
                segs.append( ( np.arange( c, -1, -1), -1.0))
            info = { 'series': [], 'baseline': [], 'removed': []}
            for idx, sgn in segs:
                seg = X[idx]
                mag = np.abs( seg)
                phase = np.exp( 1j* np.angle( seg))
                if( mode == 'denoise'):
                    res = self.__SSA__( mag, L = L, rank = rank, energy = energy,
                                        threshold_db = threshold_db)
                    newmag = np.clip( self.__SSArecon__( res, res['ind']), 0.0, None)
                    info['series'].append( { 'L': res['L'], 's': res['s'], 'ind': res['ind']})
                else:
                    newmag, basemag, series, removed = clean( mag)
                    for s in series:
                        info['series'].append( {
                            'f0': sgn* s['f0']* df,
                            'fund': None if s['fund_bin'] is None else sgn* s['fund_bin']* df,
                            'harm': [ ( k, sgn* fb* df) for k, fb in s['harm_bins']]})
                    info['baseline'].append( basemag)
                    info['removed'].append( removed)
                    if( fill == 'noise' and np.any( removed)):
                        phase = phase.copy()
                        phase[removed] = np.exp( 2j* np.pi* rng.random( np.count_nonzero( removed)))
                newseg = newmag* phase
                if( mode == 'extract'):
                    newseg = seg - newseg
                out[r, idx] = newseg
            if( is_real):
                k = np.arange( 1, n - c)
                out[r, c - k] = np.conj( out[r, c + k])     # Index 0 bei geradem n (-fnyq) bleibt original
                if( mode == 'extract' and c - k[-1] > 0):
                    out[r, 0] = 0.0                         # -fnyq gehoert nicht zu den Oberwellen
            self.SSAInfo.append( info)
            if( self.debug):
                for s in info['series']:
                    if( 'f0' in s):
                        print( 'Reihe {}: f0 = {:.4f} Hz, Oberwellen {}'.format(
                               r, s['f0'], [ ( k, round( f, 4)) for k, f in s['harm']]))

        filtf = out[0] if( F.ndim == 1) else ( out if tax == 1 else out.T)
        td = np.fft.ifft( np.fft.ifftshift( filtf, axes = tax), axis = tax)/ self.AmplitudeScale
        # FIX (Review 5): ohne aug ist das Spektrum Hann-gefenstert -> Fenster
        # herausrechnen (vorher blieb die Reihe gefenstert, Amplitude im Mittel 0.5)
        td, self.filtvalidSSA = self.__WinCorr__( td, tax)
        self.filtfdataSSA = filtf
        self.filtdataSSA = np.real( td) if( is_real) else td
        return self.filtdataSSA


    ###
    # end
    ###
    
    
    
    def EstSpec( self, alphak, SingleTaperPeriodgram):
        
        if( self.debug):
            print( 'starting EstSpec...')
            
            print( 'Input Variables are:...\nalphak: {}\nshape of SingleTaperPeriodgram: {}'.format( alphak, np.shape( SingleTaperPeriodgram)))
        """
        alphak ... are the weights being derived by EstWeigh, they are derived 
        from the eigenvalues from dpss ( ratios)
        """
        TaperedPeriodogramm = np.zeros( np.shape( SingleTaperPeriodgram), dtype = complex)
        if( False):
            alphakLen = len( alphak)
            
            alphak = np.hstack( ( np.zeros( ( len( SingleTaperPeriodgram) - alphakLen)), alphak[::-1]))
        for k, el in enumerate( alphak):
            TaperedPeriodogramm[k] = el* SingleTaperPeriodgram[k]
        if( self.debug):
            print( 'EstSpec...application of weights done...')
        UnWeigh = TaperedPeriodogramm#np.sqrt( np.abs( TaperedPeriodogramm* self.AmplitudeScale)**2.0)* self.slepScale#np.nansum( np.abs( TaperedPeriodogramm))
        #print( 'shape of UnWeigh: {}'.format( np.shape( UnWeigh)))
        #sys.exit()
        #Weigh = np.nansum( np.abs( alphak))
        Weigh = np.sqrt( np.nansum( np.abs( alphak)**2.0))
        EstSpec = UnWeigh/ Weigh
        return EstSpec
    
    
    def EstWeigh( self, EigVal, SingleTaperPeriodgram, MeanError, ApproxSerLen):
        #self.debug = True
        
        #print( 'shape of EigVal: {}'.format( np.shape( EigVal)))
        #print( 'shape of EigVal[1]: {}'.format( np.shape( EigVal[1])))
        #EigVal = np.hstack( ( EigVal[0], EigVal[1]))
        
        if( self.debug):
            print( 'starting EstWeigh...')
            
            print( 'Input Variables are:...\nEigval: {}\nshape of SingleTaperPeriodgram: {}\nMeanError: {}'.format( EigVal, np.shape( SingleTaperPeriodgram), MeanError))
            #print( 'shape of EigVal: {}'.format( np.shape( EigVal)))
            print( 'len EigVal: {}'.format( len( EigVal)))
            print( 'ApproxSerLen: {}'.format( ApproxSerLen))
        
        TaperedVarSq = np.zeros( ( np.max( np.shape( SingleTaperPeriodgram)), ), dtype = complex)
        TaperedVar = np.zeros( ( np.max( np.shape( SingleTaperPeriodgram)) , ), dtype = complex)
        OneMinEigvalMeanErr = np.zeros( ( np.max( np.shape( SingleTaperPeriodgram)) , ), dtype = complex)
        if( self.debug):
            print( 'shape of TaperedVarSq: {}'.format( np.shape( TaperedVarSq)))
            print( 'shape of TaperedVar: {}'.format( np.shape( TaperedVar)))
            print( 'shape of SingleTaperPeriodgram: {}'.format( np.shape( SingleTaperPeriodgram)))
        #FlatEigVal = EigVal
        #print( 'SingleTaperPeriodgram: {}'.format( SingleTaperPeriodgram))
        #cond = np.isfinite( SingleTaperPeriodgram.flatten())
        for k, el in enumerate( EigVal):
            if( self.debug):
                print( 'EigVal[{}]: {}'.format( k, el))
            
            TaperedVarSq = TaperedVarSq + el* SingleTaperPeriodgram**2.0
            #print( 'TaperedVarSq: {}'.format( k, TaperedVarSq))
            TaperedVar = TaperedVar + el* SingleTaperPeriodgram
            #print( 'TaperedVar: {}'.format( k, TaperedVar))
            OneMinEigvalMeanErr = OneMinEigvalMeanErr + (1.0 - el)* MeanError
        
        TaperedVarSq = TaperedVarSq.reshape( np.shape( SingleTaperPeriodgram))
        TaperedVar = TaperedVar.reshape( np.shape( SingleTaperPeriodgram))
        
        
        if( self.debug):
            print( 'shape of TaperedVarSq: {}'.format( np.shape( TaperedVarSq)))
            print( 'shape of TaperedVar: {}'.format( np.shape( TaperedVar)))
        """
        extend EigVal with zeros in order to ensure the cutting according to
        the length of ApproxSerLen
        """
        #print( 'length of FlatEigVal: {}, ApproxSerLen: {}'.format( len( FlatEigVal), ApproxSerLen))
        #print( 'int( np.sqrt( ApproxSerLen))', int( np.sqrt( ApproxSerLen)))
        #print( '( int( np.sqrt( ApproxSerLen)))**2.0', ( int( np.sqrt( ApproxSerLen)))**2.0)
        #EigVal = np.hstack( ( EigVal, np.zeros( ( int( np.sqrt( ApproxSerLen)) - len( EigVal)))))
        
        #FlatEigVal = np.hstack( ( EigVal, np.zeros( ( ApproxSerLen) - len( EigVal) )) )
        
        #print( 'length of FlatEigVal: {}, ApproxSerLen: {}'.format( len( FlatEigVal), ApproxSerLen))
        #FlatEigVal = np.diag( FlatEigVal).reshape( ApproxSerLen)[:len( SingleTaperPeriodgram)]
        #if( self.debug):#self.debug):
        #    print( 'shape of FlatEigVal: {}'.format( np.shape( FlatEigVal)))
        
        if( self.debug):
            print( 'shape of OneMinEigvalMeanErr: {}'.format( np.shape( OneMinEigvalMeanErr)))
        enumerator = TaperedVarSq
        denominator = ( TaperedVar + OneMinEigvalMeanErr)**2.0
        if( self.debug):
            print( 'nansum of enumerator in EigWeigh: {}'.format( np.nansum( enumerator)))
            print( 'nansum of denominator in EigWeigh: {}'.format( np.nansum( denominator)))
        EstWeigh = np.abs( enumerator/ denominator)#* float( len( enumerator))
        
        
        """
        normalize weights in order to always minimize that sample with the highest weight
        """
        # FIX (Review): np.argwhere auf 2D liefert (Zeile, Spalte)-Paare; .flatten()
        # mischt Zeilen- und Spaltenindizes -> falsche Elemente wurden 0 gesetzt.
        #cond = np.isnan( EstWeigh)
        #ind = np.argwhere( cond).flatten()
        #EstWeigh[:, ind] = 0.0
        EstWeigh[ ~np.isfinite( EstWeigh)] = 0.0
        EstWeigh = EstWeigh#/ np.nansum( np.abs( EstWeigh))#np.max( np.abs( EstWeigh))
        #EstWeigh = fft.ifft( fft.ifftshift( EstWeigh))
        #EstWeigh = EstWeigh* 0.3
        if( self.debug):
            print( 'EstWeigh after normalization: {}'.format( EstWeigh))
            #input()
        #self.debug = False
        return EstWeigh
    
    
    
    def ThomsonMultitaperAdj( self, SingleTaperPeriodgram):
        """
        
        
        
        Recommendation due to Google Gemini:
            https://share.google/aimode/yRAe46iEUNtSwHyxD
            
            
            ###########
            
            
            
            
            
            
            
            import numpy as np
            from scipy.signal.windows import dpss
            
            def thomson_adaptive_optimal_k(x, fs=1.0, nw=4.0, max_iter=100, tol=1e-4):
                ###
                Computes Thomson's Adaptive Multitaper PSD and dynamically determines
                the optimal number of tapers (K) actively contributing at each frequency bin.
                ###
                N = len(x)
                
                # 1. Initialize a broad pool of tapers up to the Shannon limit
                K_pool = int(2 * nw + 2)  # Include a couple extra to let the algorithm drop them
                tapers, eigenvalues = dpss(N, NW=nw, Kmax=K_pool, return_ratios=True)
                lambdas = eigenvalues[:, np.newaxis]  # Shape (K_pool, 1)
                
                # 2. Compute Eigencoefficients (FFT of tapered signals)
                tapered_signals = tapers * x[np.newaxis, :]
                frequencies = np.fft.rfftfreq(N, d=1/fs)
                Jk = np.fft.rfft(tapered_signals, n=N, axis=1) / np.sqrt(fs)
                Sk = np.abs(Jk) ** 2  # Shape (K_pool, len(frequencies))
                
                # 3. Variance and initial flat PSD guess
                sig2 = np.var(x)
                S_adaptive = np.mean(Sk, axis=0)
                
                # 4. Alternating Optimization Loop
                for iteration in range(max_iter):
                    S_old = S_adaptive.copy()
                    
                    # Calculate adaptive weights d_k(f)
                    numerator = lambdas * S_adaptive
                    denominator = numerator + (1.0 - lambdas) * sig2
                    weights = numerator / denominator  # Shape: (K_pool, len(frequencies))
                    
                    # Update adaptive PSD using the calculated weights
                    weights_sq = weights ** 2
                    S_adaptive = np.sum(weights_sq * Sk, axis=0) / np.sum(weights_sq, axis=0)
                    
                    # Check convergence
                    if np.max(np.abs(S_adaptive - S_old) / (S_old + 1e-12)) < tol:
                        break
                        
                # 5. DYNAMIC K EXTRACTION: Calculate the effective number of tapers
                # Using the "Equivalent Number of Tapers" equation derived from degrees of freedom:
                # K_eff(f) = (\\sum d_k(f))^2 / \\sum (d_k(f)^2)   # FIX (Review): '\\s' war ungueltige Escape-Sequenz (SyntaxWarning)
                # Alternatively, for strict Thomson windowing, sum the active weights directly:
                K_optimal_per_freq = np.sum(weights_sq, axis=0)
                
                # Apply standard one-sided PSD scaling
                S_adaptive[1:-1] *= 2.0
                S_adaptive /= fs
                        
                return frequencies, S_adaptive, K_optimal_per_freq
            
            # --- Verification ---
            if __name__ == "__main__":
                # Signal with a strong clean tone at 15Hz and broadband noise
                t = np.linspace(0, 5, 500)
                signal = np.sin(2 * np.pi * 15 * t) + np.random.normal(0, 2.0, len(t))
                
                freqs, psd, optimal_k = thomson_adaptive_optimal_k(signal, fs=100.0, nw=4.0)
                
                print(f"At the 15Hz signal peak, optimal tapers used: {optimal_k[np.argmin(np.abs(freqs-15))]:.2f}")
                print(f"At a noisy floor bin, optimal tapers used:     {optimal_k[np.argmin(np.abs(freqs-45))]:.2f}")

            
            
            
            
            
            !!! DO CHECK THAT
            
            
            
            
            
            
            
            ############
        
        """
        
        if( self.debug):
            print( 'starting ThomsonMultitaperAdj...')
            
            print( 'Input Variables are:...\nshape of SingleTaperPeriodgram: {}'.format( np.shape( SingleTaperPeriodgram)))
        #sc = 0.1
        ######################################################################
        # ###### FRAGE (Review) - ANFANG ######
        # EstWChg wird mit Zufallszahlen initialisiert (nicht reproduzierbar, kein
        # Seed). EstW wird in der Schleife zwar aktualisiert, aber nirgends mehr
        # zur Berechnung von EstSp verwendet (der Aufruf von self.EstSpec ist
        # auskommentiert) und am Ende nicht zurueckgegeben. Effektiv bestimmt nur
        # die Schleife ueber actNumOfSlep das Ergebnis. Ist das so gewollt?
        # Ausserdem: in ( ... ) * 0.5 + rand* 0.5 - 0.5 heben sich die
        # Konstanten auf -> EstWChg = rand* 0.5.
        ######################################################################
        InitWeigh = np.ones( (len( SingleTaperPeriodgram), ), dtype = complex)
        EstWChg = np.ones( (len( SingleTaperPeriodgram), ), dtype = float)*0.5 + ( np.random.sample( len( SingleTaperPeriodgram))*0.5) - 0.5#1e-2
        # ###### FRAGE (Review) - ENDE ######
        EstW = InitWeigh# - ( np.abs( np.random.sample( len( InitWeigh))* sc - 0.5)*0.2 + 1j* np.abs( np.random.sample( len( InitWeigh))* sc - 0.5)*0.2)
        #print( 'EstW: {}'.format( EstW))
        #EstSp = self.EstSpec( EstW, SingleTaperPeriodgram)
        
        actNumOfSlep = 2
        EstSp, ratios = self.__SlepProd__( actNumOfSlep, fft.ifft( fft.ifftshift( SingleTaperPeriodgram)) )
        
        if( self.debug):
            """
            Just for debugging 
            """
            
            print( 'self.augdata: {}'.format( self.augdata))
            print( ' fft.ifft( fft.ifftshift( SingleTaperPeriodgram)): {}'.format( fft.ifft( fft.ifftshift( SingleTaperPeriodgram))))
            El = fft.ifftshift( SingleTaperPeriodgram)
            print( 'El: {}'.format( El))
            El = fft.ifft( El).real#/ sg.windows.hann( len( SingleTaperPeriodgram), sym = False)
            print( 'np.shape( El)', np.shape( El))
            print( 'np.shape( self.augdata)', np.shape( self.augdata))
            
            
            El = np.stack( ( El,) * np.min( np.shape( self.augdata)), axis=0)
            El = El.reshape( np.shape( self.augdata))
            print( 'np.shape( El)', np.shape( El))
            #print( 'El: {}'.format( El))
            #sys.exit()
            
            #sys.exit()
            for k, ( el, rl) in enumerate( zip( El, self.augdata)):
                print( 'el: {}'.format( el))
                print( 'np.isnan( el): {}'.format( np.isnan( el)))
                print( 'rl: {}'.format( rl))
                print( 'np.isnan( rl): {}'.format( np.isnan( rl)))
                #print( 'np.shape( el)', np.shape( el))
                plt.plot( el/ np.std( el), alpha = 0.3, label = 'SingleTaperPeriodgram timeseries {} normalized'.format( k))
                plt.plot( rl/ np.std( rl), alpha = 0.3, label = 'self.augdata {} normalized'.format( k))
                plt.legend( loc = 'best')
                plt.grid( which = 'both')
                plt.show()
            sys.exit()     
            """
            end
            """
        N, M = np.shape( np.atleast_2d( SingleTaperPeriodgram))
        
        if( self.axis == 0):
            M = 1
        elif( self.axis == 1):
            N = 1
        
        if( self.debug):
            print( 'Length for dpss: {}'.format( [N, M][self.axis]))
            print( 'N, M', N, M)
        W = 5        
        BW = 2.* self.fmin* W 
        twoNW = float( self.len* self.dt* BW) # from scipy doc(https://docs.scipy.org/doc/scipy/reference/generated/scipy.signal.windows.dpss.html): Standardized half bandwidth corresponding to 2*NW = BW/f0 = BW*N*dt where dt is taken as 1
        if( self.debug):#self.debug):
            print( 'twoNW', twoNW)
        # ###### FRAGE (Review): identischer Aufruf wie wenige Zeilen oberhalb (gleiches
        # actNumOfSlep, gleiche Daten) -> doppelte Rechenzeit. Kann der erste entfallen?
        EstSp, ratios = self.__SlepProd__( actNumOfSlep, fft.ifft( fft.ifftshift( SingleTaperPeriodgram)) )
        EstSp = EstSp.flatten() # FIX (Review): 1D erzwingen (siehe unten)
        #_, ratios = dpss( [N, M][self.axis], twoNW, actNumOfSlep, norm = 'approximate', return_ratios = True)
        normedRatios = ratios/ np.max( ratios)
        lgRatios = np.log10( normedRatios)
        
        """
        keeping only those eigenvalues which at least contribute 10 percent
        """
        cond = lgRatios >= -1.0
        ratios = ratios[ np.argwhere( cond).flatten()]
        oldratios = ratios[:-1]
        if( self.debug):
            print( 'ratios: {}'.format( ratios))
        if( self.debug):
            plt.close()
            plt.plot( self.faxis[self.posind], np.abs( SingleTaperPeriodgram)[self.posind], alpha = 0.2, label = 'np.abs( SingleTaperPeriodgram)[self.posind]')
            plt.plot( self.faxis[self.posind], np.abs( EstSp.flatten())[self.posind], alpha = 0.2, label = 'np.abs( EstSp)[self.posind]')
            plt.legend( loc = 'best')
            plt.show()
        #sys.exit()
        #ind = np.argwhere( EstSp).flatten()
        if( self.debug):
            print( 'EstSpec returned EstSp with shape: {}'.format( np.shape( EstSp)))
        
        
        MnErr = np.abs( np.var( fft.ifft( fft.ifftshift( EstSp))))# - fft.ifft( fft.ifftshift( SingleTaperPeriodgram)) ))
        if( True):#self.debug):
            if( self.debug): print( 'Derived initial MnErr to: {}'.format( MnErr))   # Review 5: nur mit debug
        OldErr = 3.0* MnErr# + 10.0**(19.0)
        ErrorZero = OldErr
        OldOldErr = OldErr + 1.0
        
        k = 0
        SgnWeigh = np.sign( InitWeigh)
        OnePercCond = MnErr > ErrorZero* 1e-2
        
        
        
        """
        initialize poly
        """
        poly = np.array( [-1.0, 0.0], dtype = float)
        bakpoly = poly
        #poly = np.polyfit( np.arange( 0, 3), np.array( [0.0, 1.0, 2.0]), deg = 1)
        #print( 'poly: {}'.format( poly))
        #input()
        """
        check if percentage of errorchange drops below level ....ErrPercChg??
        """
        ErrPercChg = np.abs( MnErr - OldErr)/ OldErr *1.1
        OldErrPercChg = ErrPercChg + 1e-9
        
        
        #( ErrPercChg < OldErrPercChg) & 
        #while( ( OldErr > MnErr) & OnePercCond & ( ErrPercChg > 1e-9) & ( poly[1] < 0) & ( len( oldratios) < len( ratios)) | ( k < 3)):
        #
        while( ( OnePercCond & ( np.abs(OldErrPercChg - ErrPercChg) > 1e-3) & ( len( oldratios) < len( ratios)) & ( MnErr < OldOldErr)) | ( k < 3)): #  & ( np.sign( poly[0]) == np.sign( bakpoly[0]))
            if( self.debug):
                print( 'Iteration {}...'.format( k))
            bakEstSpec = np.copy( EstSp)
            bakEstW = np.copy( EstW)
            bakpoly = np.copy( poly)
            OldErrPercChg = ErrPercChg
            oldratios = ratios
            ErrPercChg = np.abs( MnErr - OldErr)/ OldErr
            if( self.debug):
                print( 'OldErrPercChg: {} - ErrPercChg: {}'.format( OldErrPercChg, ErrPercChg))
            k = k + 1
            actNumOfSlep = k + 1
            if( k >=2 ):
                errorArr = np.array( [ OldOldErr, OldErr, MnErr], dtype = float)
                #poly = np.polyfit( np.arange( 0, 3), errorArr, deg = 2)
                poly = np.polyfit( np.arange( 0, 3), errorArr, deg = 1)
                if( self.debug):
                    print( 'poly: {}'.format( poly))
                #input()
                
            # FIX (Review)-Hinweis: 'else: OldErr > MnErr' war eine wirkungslose Anweisung
            # (Vergleich ohne Zuweisung), baklenofInd wird nirgends verwendet.
            if( OldErr > MnErr):
                baklenofInd = len( ratios) + 1
            #else:
            #    OldErr > MnErr
            OldOldErr = OldErr
            OldErr = MnErr
            
            if( np.all( EstWChg == (0.0 +1j* 0.0))):
                EstW = EstW
            else:
                #EstW = EstW + 2.0* ( SgnWeigh* EstWChg)/ 3.0
                WChg = SgnWeigh* EstWChg/ 3.0#* np.sign( poly[0])
                if( self.debug):
                    print( 'SgnWeigh* EstWChg: {}'.format( WChg))
                EstW = EstW + WChg
                #EstW = EstWChg
            
            #print( 'shape of SingleTaperPeriodgram', np.shape( SingleTaperPeriodgram))
            #print( 'shape of EstSp', np.shape( EstSp))
            #EstSp = self.EstSpec( EstW, SingleTaperPeriodgram)
            #EstSp = self.EstSpec( EstW, EstSp.flatten())
            #EstSp, ratios = self.__SlepProd__( actNumOfSlep, fft.ifft( fft.ifftshift( EstSp.flatten())) )
            EstSp, ratios = self.__SlepProd__( actNumOfSlep, fft.ifft( fft.ifftshift( SingleTaperPeriodgram)) )
            EstSp = EstSp.flatten() # FIX (Review): 1D erzwingen, sonst bei axis == 0 (L,1) -> Broadcasting zu (L,L) in SgnWeigh/EstWeigh
            
            #SgnWeigh = np.sign( np.abs( SingleTaperPeriodgram) - np.abs( EstSp))* np.sign( poly[0])
            SgnWeigh = np.sign( bakpoly[0])* np.sign( poly[0])* np.sign( np.abs( SingleTaperPeriodgram) - np.abs( EstSp))#np.ones( ( len( SingleTaperPeriodgram), ), dtype = float)
            #SgnWeigh = -np.sign( OldErr - MnErr)* SgnWeigh
            
            #SgnWeigh = -np.sign( np.abs( bakEstSpec) - np.abs( EstSp))
            MnErr = np.abs( np.var( fft.ifft( fft.ifftshift( EstSp))))# - fft.ifft( fft.ifftshift( bakEstSpec)) ))
            if( self.debug):
                print( 'Derived new MnErr to: {}'.format( MnErr))
            
            #bakactlen = len( SingleTaperPeriodgram)
            
            if( self.debug):
                plt.close()
                plt.loglog( self.faxis[self.posind], np.abs( SingleTaperPeriodgram)[self.posind], alpha = 0.2, label = 'np.abs( SingleTaperPeriodgram)[self.posind]')
                plt.loglog( self.faxis[self.posind], np.abs( EstSp.flatten())[self.posind], alpha = 0.2, label = 'np.abs( EstSp)[self.posind] [{}]'.format( k))

                #plt.loglog( self.faxis[self.posind], np.abs( SingleTaperPeriodgram - EstSp.flatten())[self.posind], alpha = 0.2, label = 'np.abs( SingleTaperPeriodgram)[self.posind] - np.abs( EstSp)[self.posind] [{}]'.format( k))
                
                
                plt.legend( loc = 'best')
                plt.show()
            
            
            
            
            """
            end
            
            
            reduce to original length of frequency-series
            """
            
            #EstSp = EstSp[0, 0:bakactlen]
            
            
            #tapered, ratios = self.__SlepProd__( actNumOfSlep, fft.ifft( fft.ifftshift( EstSp)) )
            #_, ratios = dpss( [N, M][self.axis], twoNW, actNumOfSlep, norm = 'approximate', return_ratios = True)
            #print( 'ratios: {}'.format( ratios))
            normedRatios = ratios/ np.max( ratios)
            lgRatios = np.log10( normedRatios)
            
            """
            keeping only those eigenvalues which at least contribute 10 percent
            """
            cond = lgRatios >= -1.0
            ratios = ratios[ np.argwhere( cond).flatten()]
            if( self.debug):
                print( 'len of ratios: {}'.format( len(ratios)))
            #print( 'ratios: {}'.format( ratios.astype( float)))
            #tapered = tapered.flatten()
            #PCAFrqSeries = PCAFrqSeries[0, 0:bakactlen]
            if( self.debug):
                print( 'EspSp: {}'.format( EstSp))
                print( 'ratios: {}'.format( ratios))
                #print( 'shape of tapered: {}'.format( np.shape( tapered)))
            
            #print( 'shape of tapered: {}'.format( np.shape( tapered)))
            #print( 'shape of EstSp: {}'.format( np.shape( EstSp)))
            #sys.exit()
            #EstWChg = self.EstWeigh( ratios, tapered, MnErr, len( SingleTaperPeriodgram)).flatten()#[:len( SingleTaperPeriodgram)]
            EstWChg = self.EstWeigh( ratios, np.atleast_2d( EstSp), MnErr, len( SingleTaperPeriodgram)).flatten()#[:len( SingleTaperPeriodgram)]
            if( self.debug):
                print( 'EstWChg: {}'.format( EstWChg))
            #EstWChg = 2.0* EstWChg/ 3.0
            
            if( self.debug):
                print( 'OldErr > MnErr', OldErr > MnErr)
                print( 'OldErr', OldErr)
                print( 'MnErr', MnErr)
                print( '\n\nOnePercCond', OnePercCond)
                print( '( np.abs(OldErrPercChg - ErrPercChg) > 1e-3', np.abs(OldErrPercChg - ErrPercChg) > 1e-3)
                print( 'np.sign( poly[0]) == np.sign( bakpoly[0])', np.sign( poly[0]) == np.sign( bakpoly[0]))
                #print( 'len( oldratios) < len( ratios)', len( oldratios) < len( ratios))
                print( 'k < 3', k < 3)
            #input()
        """
        revert to old ... and therefore best found solution
        """
        EstW = bakEstW
        EstSp = bakEstSpec
        ind = oldratios
        
        
        
        if( self.debug):
            print( 'shape of EstWChg: {}'.format( np.shape( EstWChg)))
            print( 'shape of SingleTaperPeriodgram: {}'.format( np.shape( SingleTaperPeriodgram)))
        
        
        NumOfEigVals = len( ind)
        if( self.debug): print( 'final amount of slepians derived: {}'.format( NumOfEigVals))   # Review 5: nur mit debug
        #EstimateSpec = SingleTaperPeriodgram
        
        EstimateSpec = EstSp#EstimateSpec[ 0,:]
        tapered, _ = self.__SlepProd__( NumOfEigVals, fft.ifft( fft.ifftshift( SingleTaperPeriodgram)) )
        #tapered, _ = self.__SlepProd__( NumOfEigVals, fft.ifft( fft.ifftshift( EstimateSpec)) )
        """
        Average two samples to remove ringing behaviour in spectra
        """
        EstimateSpec = tapered
        ######################################################################
        # ###### FRAGE (Review) - ANFANG ######
        # Mittelung von Bin k und k+1 verschiebt das Spektrum um einen HALBEN
        # Frequenzbin nach unten (Peak bei f erscheint zwischen f und f + df,
        # wird aber f zugeordnet), und komplexe Werte benachbarter Bins mit
        # unterschiedlicher Phase loeschen sich teilweise aus. Symmetrisch und
        # ohne Verschiebung waere z.B. [0.25, 0.5, 0.25]:
        #     x = EstimateSpec.flatten()
        #     out = 0.25* np.hstack( ( x[0], x[:-1])) + 0.5* x + 0.25* np.hstack( ( x[1:], x[-1]))
        # Gewuenscht?
        ######################################################################
        out = EstimateSpec.flatten() + np.hstack( ( EstimateSpec.flatten()[1:], EstimateSpec.flatten()[-1]))#tapered.flatten()
        out = out/2.0
        # ###### FRAGE (Review) - ENDE ######
        """
        end
        """
        if( self.debug):
            plt.close()
            plt.loglog( self.faxis[self.posind], np.abs( SingleTaperPeriodgram)[self.posind], alpha = 0.2, label = 'np.abs( SingleTaperPeriodgram)[self.posind]')
            plt.loglog( self.faxis[self.posind], np.abs( out)[self.posind], alpha = 0.2, label = 'out[self.posind] [{}]'.format( NumOfEigVals))
            #plt.loglog( self.faxis[self.posind], np.abs( tapered.flatten())[self.posind], alpha = 0.2, label = 'tapered[self.posind] [{}]'.format( NumOfEigVals))

            #plt.loglog( self.faxis[self.posind], np.abs( SingleTaperPeriodgram - EstSp.flatten())[self.posind], alpha = 0.2, label = 'np.abs( SingleTaperPeriodgram)[self.posind] - np.abs( EstSp)[self.posind] [{}]'.format( k))
            
            plt.grid( which = 'both')
            plt.legend( loc = 'best')
            plt.show()
        #!!! there is a different spectra at the end of that call, when compared to the original spectra ... check if the same spectra a plotted
        """
        end ThomsonMultitaperAdj
        """
        return NumOfEigVals, out
    
    
    
    def __SlepTapers__( self, L, NW, n):
        """
        DPSS-Taper (n, L), normiert auf mittlere Leistung 1 (mean( v**2) = 1),
        und Konzentrationsverhaeltnisse. Gecacht, weil __SlepProd__ je Reihe
        aufgerufen wird.
        """
        key = ( int( L), float( NW), int( n))
        cache = self.__dict__.setdefault( '_dpss_cache', {})
        if( key not in cache):
            v, ratios = dpss( int( L), float( NW), int( n), return_ratios = True)  # L2-Norm 1
            v = np.atleast_2d( v)* np.sqrt( L)                                  # mean( v**2) = 1
            cache[key] = ( v, np.atleast_1d( ratios))
        return cache[key]

    

    def __SlepScale__( self, W = None, n = None):
        """
        AmplitudeScale fuer den Slepian-Ansatz, konsistent zu __myFFTproc__:
            sqrt( fmin* dt**2)/ WindowScale
        Ohne aug: WindowScale = 1 (die DPSS-Taper sind auf mean( v**2) = 1 normiert).
        Mit aug ( FIX Review 4): die Taper gewichten die Mitte (= Original) staerker
        als die Parzen-Erweiterungen; deshalb
            WindowScale = sqrt( sum_k r_k* mean( v_k**2* pw**2)/ sum_k r_k)
        mit pw = self.AugPowerWeights und r_k = Konzentrationsverhaeltnisse.
        W, n ... wie in __SlepProd__ (Default 5 bzw. self.NumOfSlep)
        """
        tax = self.axis if( np.ndim( self.augdata) == 2) else 0
        if( self.aug):
            pw = getattr( self, 'AugPowerWeights', None)
            if( pw is not None and len( pw) == self.len):
                pw2 = np.asarray( pw, dtype = float)**2
                NW = float( 5.0 if( W is None) else W)
                nn = max( int( np.ceil( self.NumOfSlep if( n is None) else n)), 1)
                v, ratios = self.__SlepTapers__( self.len, NW, nn)
                self.WindowScale = np.sqrt( np.sum( ratios* np.mean( v**2* pw2[np.newaxis, :], axis = 1))/ np.sum( ratios))
            else:
                warnings.warn( '__SlepScale__: keine AugPowerWeights -> WindowScale aus dem Energieverhaeltnis (ungenau)')
                org = self.data - self.avg
                e_org = np.nansum( np.abs( org)**2)/ org.shape[tax]
                e_aug = np.nansum( np.abs( self.augdata)**2)/ self.len
                self.WindowScale = np.sqrt( e_aug/ e_org) if( e_org > 0) else 1.0
        else:
            self.WindowScale = 1.0
        self.AmplitudeScale = np.sqrt( self.fmin* self.dt**2.0)/ self.WindowScale
        return self.AmplitudeScale
    def __SlepProd__( self, n, RefSpec, W = 5, weighted = True):
        """
        Multitaper-Amplitudendichte einer Reihe (A/sqrt( Hz), fftshift) mit der
        Phase der ungefensterten FFT.

        n        ... Anzahl Slepian-Taper (sinnvoll: n <= 2* W - 1)
        RefSpec  ... 1D-Zeitreihe (augmentiert, mittelwertfrei); trotz des Namens
                     eine Zeitreihe, nicht ein Spektrum
        W        ... Halbbandbreite in Frequenzaufloesungen: Glaettung +- W* fmin
        weighted ... Leistungen der Taper mit ihren Konzentrationsverhaeltnissen
                     (Eigenwerten) gewichten

        Rueckgabe: Spektrum in der Form von RefSpec bzw. ( L, 1) / ( 1, L), ratios
        """
        n = max( int( np.ceil( n)), 1)
        d = np.asarray( RefSpec).ravel()
        if( np.any( np.isnan( d))):
            raise self.MyException( 'Zeitreihe enthaelt NaN')
        L = len( d)

        self.len = np.shape( self.augt)[0]
        self.fnyq = 1.0/ 2.0/ self.dt
        self.fmin = 1.0/ float( self.len)/ self.dt
        if( L != self.len):
            raise ValueError( '__SlepProd__: Reihenlaenge {} != len( augt) {}'.format( L, self.len))

        ######################################################################
        # FRAGE (Review) - geloest: Bandbreite
        # scipy: dpss( M, NW, Kmax), NW = Zeit-Halbbandbreiten-Produkt, 2 NW = BW* N* dt.
        # Mit BW = 2* W* fmin ist N* dt* BW = 2 W -> das ist 2 NW, nicht NW.
        # Bisher wurde 2 W = 10 als NW uebergeben (doppelte Glaettung).
        # Jetzt NW = W: Glaettung +- W* fmin, gut konzentrierte Taper: 2 NW - 1.
        ######################################################################
        NW = float( W)
        if( n > int( 2* NW) - 1):
            warnings.warn( '__SlepProd__: {} Taper > 2 NW - 1 = {}; die hoeheren Taper sind schlecht '
                           'konzentriert (Leakage). W erhoehen oder n verringern.'.format( n, int( 2* NW) - 1))
        slep, ratios = self.__SlepTapers__( L, NW, n)
        if( self.debug):
            print( '__SlepProd__: L = {}, NW = {}, n = {}, ratios = {}'.format( L, NW, n, ratios))

        # Phase der ungefensterten FFT (exp( 1j* angle) vermeidet 0/0)
        phase = np.exp( 1j* np.angle( fft.fft( d)))

        ######################################################################
        # FRAGE (Review) - geloest: Mittelung
        # Mittelwert der Leistungen (mit Eigenwerten gewichtet) statt Median:
        # erwartungstreu. Der Median einer chi^2-Groesse ist zu klein (bei
        # 2 Freiheitsgraden Faktor ln 2 ~ 0.69 in der Leistung, d.h. -1.6 dB),
        # und dieser Faktor haengt bei wenigen Tapern auch noch von n ab.
        # self.slepScale entfaellt: die Taper sind auf mean( v**2) = 1 normiert,
        # damit gilt dieselbe Skalierung wie in __myFFTproc__.
        ######################################################################
        Y = fft.fft( slep* d[np.newaxis, :], axis = 1)* self.AmplitudeScale   # ( n, L)
        P = np.abs( Y)**2.0
        wts = ratios if( weighted) else np.ones( len( ratios))
        S = np.sum( wts[:, np.newaxis]* P, axis = 0)/ np.sum( wts)
        spec = fft.fftshift( np.sqrt( S)* phase)

        # FIX (Review): toten Block 'if( False):' (Kalibrierung per polyfit) entfernt.
        if( np.ndim( RefSpec) == 2):
            spec = spec.reshape( np.shape( RefSpec))
        return spec, ratios
 
    
 
    def __MySlepianApproachMag__( self, W = 5):
        """
        Multitaper-Spektrum (A/sqrt( Hz), fftshift) -> self.fdataSlep,
        gleiche Form und Orientierung wie self.augdata.

        Fuer die Ruecktransformation: self.filtfdata = ( gefiltertes) self.fdataSlep,
        dann __myInvFFTProc__ und __Ret2OldLen__ (wie bei __myFFTproc__).
        """
        self._Ret2OldDone = False   # neuer Durchlauf -> __Ret2OldLen__ darf wieder laufen
        if( self.despike):
            if( self.debug): print( 'Despiking data...')   # Review 5: nur mit debug
            self.DeSpike()
            self.data, changeind = self.despdata, self.newchgind

        tax = self.axis if( self.data.ndim == 2) else 0

        # FIX (Review): Mittelwert IMMER abziehen (wie __myFFTproc__). Bisher ohne
        # aug nicht -> __Ret2OldLen__ hat self.avg dann ein zweites Mal addiert.
        self.avg = np.nanmean( self.data, axis = tax, keepdims = True)
        if( self.aug):
            self.FIELDAUGMENT( self.t, self.data - self.avg)
        else:
            self.augt, self.augdata, self.orgStartInd, self.orgEndInd = \
                self.t, self.data - self.avg, 0, np.shape( self.data)[tax]

        self.len = np.shape( self.augt)[0]
        self.fnyq = 1.0/ 2.0/ self.dt
        self.fmin = 1.0/ float( self.len)/ self.dt
        self.__faxis__()
        self.faxis_min = np.min( self.faxis[self.posind])
        if( self.debug):
            print( 'shape of self.augdata: {}, len = {}, fmin = {}'.format(
                   np.shape( self.augdata), self.len, self.fmin))

        # FIX (Review): kein Hann-Fenster - die DPSS-Taper ersetzen es, und die
        # Phase stammt aus der ungefensterten FFT. Bisher: self.augleng (nicht
        # definiert) bzw. hanning( self.len) mit noch altem self.len.
        # Die Ruecktransformation darf daher NICHT durch ein Fenster teilen.
        taper = np.ones( ( self.len, ))
        self.TimeWindow = None
        self.taper = np.atleast_2d( taper).T      # bisherige Form (len, 1)

        if( self.DynNumOfSlep):
            if( self.debug): print( 'Testing for best amount of slepian windows...')   # Review 5: nur mit debug
            AllNOpt = []
            RefSpectra = fft.fftshift( fft.fft( self.augdata, axis = tax), axes = tax)
            rows = np.atleast_2d( RefSpectra) if( RefSpectra.ndim == 1) else \
                   ( RefSpectra.T if( tax == 0) else RefSpectra)
            for el in rows:
                nOpt, EstSpec = self.ThomsonMultitaperAdj( el)
                AllNOpt.append( nOpt)
            self.NumOfSlep = max( int( np.max( AllNOpt)), 1)
            if( self.debug): print( 'Dynamically derived number of slepian windows: {}'.format( self.NumOfSlep))   # Review 5: nur mit debug
        self.__SlepScale__( W = W, n = self.NumOfSlep)   # FIX (Review 4): nach Festlegung von NumOfSlep

        if( np.ndim( self.augdata) == 1):
            self.fdataSlep, self.SlepRatios = self.__SlepProd__( self.NumOfSlep, self.augdata, W = W)
        else:
            rows = self.augdata.T if( tax == 0) else self.augdata
            out = np.empty( rows.shape, dtype = complex)
            for k, el in enumerate( rows):
                out[k], self.SlepRatios = self.__SlepProd__( self.NumOfSlep, el, W = W)
            self.fdataSlep = out.T if( tax == 0) else out
        assert( np.shape( self.fdataSlep) == np.shape( self.augdata))

        if( self.debug):
            F = np.abs( self.fdataSlep)
            plt.loglog( self.faxis[self.posind], F[self.posind] if( F.ndim == 1 or tax == 0) else F[:, self.posind].T,
                        alpha = 0.3)
            plt.grid( which = 'both')
            plt.show()
        if( self.aug):
            self.taper = self.taper[self.orgStartInd: self.orgEndInd]
        return

    

    def __SlepGainToFFT__( self, filtfdataMag = None, eps = 1e-12):
        """
        Filterwirkung aus dem Slepian-Spektrum auf das FFT-Spektrum uebertragen,
        damit die Zeitreihe korrekt ruecktransformiert werden kann.

        Das Multitaper-Spektrum ist eine (geglaettete) Schaetzung der spektralen
        Dichte, KEINE umkehrbare Transformation: ifft( fdataMag) ergibt auch ohne
        Filter nicht die Originalreihe (Peaks werden ueber +- W* fmin verschmiert,
        die Phase der Nachbarbins passt nicht dazu). Deshalb:
            Gain G( f) = |filtfdataMag|/ |fdataMag|      (reell, >= 0)
            self.filtfdata = G* self.fdataFFT               (FFT-Spektrum, A/sqrt( Hz))
        Danach wie gewohnt __myInvFFTProc__ und __Ret2OldLen__.

        Voraussetzung: __MySlepianApproachMag__ und danach __myFFTproc__ mit
        derselben aug-Einstellung (gleiche Laenge und Orientierung); __myFFTproc__
        zuletzt, damit AmplitudeScale/TimeWindow zum FFT-Spektrum gehoeren.

        eps ... RELATIVE Schwelle ( FIX Review 4): Bins mit |fdataSlep| <=
                eps* max( |fdataSlep|) (je Komponente) erhalten den Gain 0.
                Vorher absolut: bei Daten in Tesla (~1e-13 T/sqrt( Hz)) war
                der Gain ueberall 0 und die gefilterte Reihe Null.
        """
        Fm = self.fdataSlep
        Ff = self.filtfdataMag if( filtfdataMag is None) else filtfdataMag
        if( np.shape( Fm) != np.shape( self.fdataFFT) or np.shape( Ff) != np.shape( Fm)):
            raise ValueError( '__SlepGainToFFT__: Formen passen nicht: fdataMag {}, filtfdataMag {}, fdata {}'.format(
                              np.shape( Fm), np.shape( Ff), np.shape( self.fdataFFT)))
        aFm = np.abs( Fm)
        tax = self.axis if( np.ndim( Fm) == 2) else 0
        thr = float( eps)* np.max( aFm, axis = tax, keepdims = True)   # je Komponente
        thr = np.where( thr > 0, thr, np.finfo( float).tiny)
        G = np.where( aFm > thr, np.abs( Ff)/ np.maximum( aFm, thr), 0.0)
        self.SlepGain = G
        self.filtfdata = G* self.fdataFFT
        return self.filtfdata
    
    
    
    ##########################################################################
    # Sims-Mittelung mit Slepian-Tapern (je Komponente, ueber Zeitintervalle)
    #
    # Je Komponente c und Zeitintervall s werden K Eigenspektren berechnet:
    #     Y_k^s( f) = FFT( v_k* x_s)* sqrt( dt/ Lseg)          ( A/sqrt( Hz))
    # Daraus die Kreuzspektren ZWISCHEN DEN TAPERN (nicht zwischen Komponenten):
    #     C^s_kl( f) = Y_k^s( f)* conj( Y_l^s( f))              ( K x K, A^2/Hz)
    # und deren Mittel ueber die Zeitintervalle (Sims: Mittelung von Kreuz-
    # spektren statt einzelner Phasen):
    #     C_kl( f) = mean_s C^s_kl( f)
    #
    # Warum das die Phase "mittelbar" macht: fuer einen Ton bei f0 gilt
    # Y_k^s( f) ~ mu_s* U_k( f - f0). Die absolute Phase von mu_s (je Intervall
    # anders) faellt in Y_k* conj( Y_l) heraus:
    #     C^s_kl = |mu_s|^2* U_k( f - f0)* conj( U_l( f - f0))
    # -> Phase und Betrag haengen nur noch von der Lage f - f0 ab und
    # summieren sich ueber die Intervalle konstruktiv, auch wenn der Ton von
    # Intervall zu Intervall eine andere Phase hat. Rauschen dagegen liefert
    # im Mittel S( f)* I (Taper orthogonal) -> Nebendiagonale -> 0.
    #
    # Ausgewertet je Bin:
    #   PSD  = gewichtete Spur ( Multitaper-Dichte, A^2/Hz, zweiseitig wie fdata)
    #   Coh  = lambda_max( C)/ Spur( C): Anteil der kohaerenten (rang-1) Energie,
    #          ~1 fuer einen stabilen Ton, klein fuer Rauschen
    #   Off  = |sum_{k != l} C_kl|/ ( ( K - 1)* Spur): mittlere normierte
    #          Taper-Kreuzkohaerenz (Betrag der gemittelten Nebendiagonale)
    # und danach in log-verteilten Baendern (Parzen-gewichtet) zusammengefasst.
    #
    #Kommentar claude opus 5.5: 
    # Bei magnetischen Zeitreihen gilt die Unterscheidung so: Ein „Ton“ ist ein Signal, 
    # das über die Intervalle eine feste Frequenz und ein gleichbleibendes Muster hat. 
    # Das sind meist technische Quellen oder streng periodische Naturvorgänge. 
    # „Rauschen“ ist alles Stochastische und Breitbandige. Dazu gehört auch das 
    # natürliche Feld, das man in der Magnetotellurik eigentlich messen will. 
    # Dort ist das „Rauschen“ also das Nutzsignal und die Töne sind die Störung.
    #Typische „Töne“ (hohes Coh):
    # Stromnetz: 50 Hz und Oberwellen (100, 150 Hz …), sofern die Abtastrate reicht.
    # Bahnstrom: In Österreich, Deutschland und der Schweiz 16,7 Hz samt Oberwellen. 
    # Das ist oft die stärkste Linie im Spektrum.
    #Technische Periodika: Kathodischer Korrosionsschutz, getaktete Gleichrichter, 
    # Pumpen, Motoren, Taktgeber der Elektronik (z. B. 1-PPS von GPS), Heizzyklen im Sensor. 
    # Pulsförmige Quellen erzeugen einen ganzen Oberwellenkamm, wie bei SSAFilterSpec.
    #Tagesgang (Sq): 24 h und seine Harmonischen 12, 8 und 6 h, bei mehrtägigen
    # Reihen auch Gezeitenanteile (z. B. 12,42 h). Damit sie als Töne erscheinen, müssen die Intervalle mehrere Tage lang sein.
    # Typisches „Rauschen“ (Coh um 1/K):
    #Natürliches Quellfeld: Variationen aus Magnetosphäre und Ionosphäre. 
    # Sie sind breitbandig und stochastisch, im Spektrum grob rot. Das ist das MT-Nutzsignal.
    # Sferics: Blitzentladungen oberhalb von etwa 1 Hz, als Summe vieler Ereignisse ebenfalls breitbandig.
    # Sensorrauschen: Das Eigenrauschen von Fluxgate oder Induktionsspule, oft mit 1/f-Charakter bei tiefen Frequenzen.
    # Breitbandige technische Störungen: Verkehr und Gleichstrombahnen erzeugen Sprünge und Transienten, aber keine feste Frequenz.
    #Grenzfälle, bei denen Coh mittlere Werte zeigt:
    # Geomagnetische Pulsationen (Pc1–Pc5): Sie sind schmalbandig, aber nur 
    # zeitweise aktiv, z. B. Pc3 mit 10–45 s und Pc5 mit 150–600 s. Ist ein 
    # Ereignis nur in wenigen Intervallen aktiv, steigt Coh mäßig an. Es ist 
    # kein dauerhafter Ton, aber auch kein reines Rauschen.
    # Schumann-Resonanzen (≈ 7,8, 14, 20 Hz): Das sind breite Resonanzen mit 
    # niedriger Güte. Sie erscheinen als Buckel in der Dichte, erreichen aber 
    # meist kein hohes Coh, weil ihre Energie stochastisch angeregt wird.
    # Starke Einzelereignisse: Magnetische Stürme, Spikes oder Schaltvorgänge 
    # dominieren einzelne Intervalle. Ein Ausreißer-Intervall kann Coh anheben, 
    # ohne dass ein Ton vorliegt. DeSpike vorab hilft, ebenso ein Blick darauf, 
    # ob der Wert über mehrere Teilzeiträume stabil bleibt.

    #Praktisch für deine Auswertung:

    #Hohes Coh bei einer festen Frequenz: Fast immer eine technische Störung, z. B. bei 16,7 oder 50 Hz, bei einem Vielfachen davon oder bei einer runden Frequenz der Elektronik. Das ist ein Kandidat zum Herausfiltern mit SSAFilterSpec oder einer Bandsperre.
    #Breite Bereiche mit Coh an der Schwelle: Das natürliche Signal, das du behalten willst.
    #Länge der Intervalle: Sie bestimmt, was überhaupt als Ton erkannt werden kann. Für Netz- und Bahnfrequenzen reichen Sekunden bis Minuten, für den Tagesgang braucht es Tage.
    ##########################################################################
 
    def SimsSlepian( self, seglen = None, overlap = 0.5, W = 4, K = None,
                     bands_per_decade = 8, min_ratio = 0.999, prewhiten = 'ar1'):
        """
        seglen   ... Laenge eines Zeitintervalls in Samples (Default: 2**n mit
                     ~ len/ 8, mindestens 64)
        overlap  ... Ueberlappung der Intervalle (0 ... < 1)
        W        ... Halbbandbreite der Taper in Bins des Intervalls (NW = W)
        K        ... Anzahl Taper (Default: alle mit Konzentration >= min_ratio)
        bands_per_decade ... log-Baender fuer die Bandmittelung
        prewhiten ... 'ar1' : je Komponente rho = Lag-1-Autokorrelation schaetzen
                              und x[n] - rho* x[n-1] analysieren (Standard)
                      Zahl  : festes rho fuer alle Komponenten
                      None  : kein Prewhitening
                      Ohne Prewhitening erzeugt ein steiles rotes Spektrum
                      Scheintoene bei tiefen Frequenzen (Test rho = 0.99:
                      70 % Fehlalarme unter 0.5 Hz statt 1 %). Die Dichte wird
                      danach mit 1/ |1 - rho e^(-i 2 pi f dt)|^2 zurueckskaliert,
                      SimsPSD/ SimsAmp beziehen sich also auf die Originalreihe.
 
        Ergebnis in der Orientierung von self.data, Frequenz entlang self.axis:
        axis = 1 -> ( ncomp, nf), axis = 0 -> ( nf, ncomp), 1D -> ( nf,).
        Formen unten fuer axis = 1 angegeben:
            self.SimsFaxis  ( nf,)            Frequenzen >= 0 des Intervall-FFT
            self.SimsC      ( ncomp, nf, K, K) gemittelte Taper-Kreuzspektren
            self.SimsPSD    ( ncomp, nf)      Dichte A^2/Hz (zweiseitig wie fdata)
            self.SimsAmp    ( ncomp, nf)      sqrt( PSD) in A/sqrt( Hz)
            self.SimsCoh    ( ncomp, nf)      lambda_max/ Spur
            self.SimsCohCrit                  99 %-Schwelle von SimsCoh fuer reines Rauschen
            self.SimsOff    ( ncomp, nf)      normierte Taper-Kreuzkohaerenz
            self.SimsBand   dict: 'fc', 'flo', 'fhi', 'psd', 'amp', 'coh', 'off', 'nbins'
            self.SimsValid  ( nf,)            False fuer Bins innerhalb ( W + 1) Bins um
                                              0 Hz bzw. Nyquist (dort grundsaetzlich
                                              unzuverlaessig); SimsCoh/ SimsOff dort NaN
            self.SimsRho    ( ncomp,)         verwendetes rho des Prewhitenings
            self.SimsInfo   dict: seglen, nseg, K, NW, ratios, dof
        """
        x = np.asarray( self.data, dtype = float)
        tax = self.axis if( x.ndim == 2) else 0
        rows = np.atleast_2d( x) if( x.ndim == 1) else ( x if tax == 1 else x.T)
        ncomp, N = rows.shape
        if( np.any( np.isnan( rows))):
            raise self.MyException( 'SimsSlepian: Daten enthalten NaN')
        rows = rows - np.mean( rows, axis = 1, keepdims = True)
        if( prewhiten is None):
            rho = np.zeros( ncomp)
        elif( isinstance( prewhiten, str) and prewhiten == 'ar1'):
            rho = np.array( [ np.sum( r[1:]* r[:-1])/ np.sum( r* r) if np.any( r) else 0.0 for r in rows])
            rho = np.clip( rho, -0.999, 0.999)
        else:
            rho = np.full( ncomp, float( prewhiten))
        if( np.any( rho != 0.0)):
            rows = np.hstack( ( rows[:, :1], rows[:, 1:] - rho[:, np.newaxis]* rows[:, :-1]))
 
        if( seglen is None):
            seglen = max( 64, 2**int( np.round( np.log2( N/ 8.0))))
        seglen = int( min( seglen, N))
        step = max( int( round( seglen* ( 1.0 - overlap))), 1)
        starts = np.arange( 0, N - seglen + 1, step)
        nseg = len( starts)
 
        NW = float( W)
        kmax = max( int( 2* NW) - 1, 1)
        v, ratios = dpss( seglen, NW, kmax, return_ratios = True)
        v, ratios = np.atleast_2d( v), np.atleast_1d( ratios)
        good = max( int( np.sum( ratios >= min_ratio)), 1)
        K = good if( K is None) else int( min( K, kmax))
        v, ratios = v[:K]* np.sqrt( seglen), ratios[:K]          # mean( v**2) = 1
        if( K < 2):
            warnings.warn( 'SimsSlepian: nur {} Taper -> keine Taper-Kreuzspektren'.format( K))
 
        scale = np.sqrt( self.dt/ float( seglen))                 # wie AmplitudeScale
        f = np.fft.rfftfreq( seglen, self.dt)
        nf = len( f)
        wk = ratios/ np.sum( ratios)
 
        C = np.zeros( ( ncomp, nf, K, K), dtype = complex)
        for c, r in enumerate( rows):
            for s0 in starts:
                seg = r[s0:s0 + seglen]
                seg = seg - np.mean( seg)                          # Mittelwert je Intervall
                Y = np.fft.rfft( v* seg[np.newaxis, :], axis = 1)* scale   # ( K, nf)
                C[c] += np.einsum( 'kf,lf->fkl', Y, np.conj( Y))
        C /= float( nseg)
 
        # Prewhitening rueckgaengig machen (Dichte der Originalreihe)
        H2 = np.abs( 1.0 - rho[:, np.newaxis]* np.exp( -2j* np.pi* f[np.newaxis, :]* self.dt))**2
        C = C/ H2[:, :, np.newaxis, np.newaxis]
        diag = np.real( np.einsum( 'cfkk->cfk', C))                # ( ncomp, nf, K)
        psd = np.sum( diag* wk, axis = 2)
        tr = np.sum( diag, axis = 2)
        ev = np.linalg.eigvalsh( C)                                # aufsteigend
        with np.errstate( divide = 'ignore', invalid = 'ignore'):
            coh = ev[..., -1]/ tr
            offsum = np.abs( np.sum( C, axis = ( 2, 3)) - tr)
            off = offsum/ ( ( K - 1)* tr) if( K > 1) else np.zeros_like( tr)
 
        df = 1.0/ ( seglen* self.dt)
        valid = ( f > ( NW + 1.0)* df) & ( f < f[-1] - ( NW + 1.0)* df)
        coh[:, ~valid] = np.nan
        off[:, ~valid] = np.nan
        self.SimsValid, self.SimsRho = valid, rho
        self.SimsFaxis, self.SimsC = f, C
        self.SimsPSD, self.SimsAmp = psd, np.sqrt( psd)
        self.SimsCoh, self.SimsOff = coh, off
        # Schwelle fuer Coh bei reinem Rauschen (99 %-Quantil, Monte Carlo einer
        # komplexen Wishart-Matrix K x K mit nseg Intervallen; haengt von K, nseg ab)
        rs = np.random.default_rng( 0)
        Z = ( rs.standard_normal( ( 2000, nseg, K)) + 1j* rs.standard_normal( ( 2000, nseg, K)))
        Wm = np.einsum( 'nsk,nsl->nkl', Z, np.conj( Z))
        evn = np.linalg.eigvalsh( Wm)
        self.SimsCohCrit = float( np.quantile( evn[:, -1]/ np.sum( evn, axis = 1), 0.99))
        self.SimsInfo = { 'seglen': seglen, 'nseg': nseg, 'K': K, 'NW': NW,
                          'ratios': ratios, 'dof': 2* K* nseg, 'coh_crit99': self.SimsCohCrit}
 
        ###
        # Bandmittelung (Sims): log-verteilte Baender, Parzen-gewichtet ueber die Bins
        ###
        fpos = f[1:]
        if( len( fpos)):
            lo, hi = np.log10( fpos[0]), np.log10( fpos[-1])
            nb = max( int( np.floor( ( hi - lo)* bands_per_decade)), 1)
            fc = 10.0**( lo + ( np.arange( nb) + 0.5)* ( hi - lo)/ nb)
            half = 10.0**( 0.5/ bands_per_decade)
            res = { k: np.full( ( ncomp, nb), np.nan) for k in ( 'psd', 'coh', 'off')}
            nbins = np.zeros( nb, dtype = int)
            for b, fcb in enumerate( fc):
                m = np.flatnonzero( valid & ( f >= fcb/ half) & ( f <= fcb* half))
                if( len( m) == 0):
                    continue
                nbins[b] = len( m)
                if( len( m) > 2):
                    xr = ( np.log10( f[m]) - np.log10( fcb))/ np.log10( half)   # -1 ... 1
                    w = sg.windows.parzen( 201)[ np.clip( np.round( ( xr + 1.0)* 100).astype( int), 0, 200)]
                    w = np.maximum( w, 1e-3)
                else:
                    w = np.ones( len( m))
                w = w/ np.sum( w)
                res['psd'][:, b] = np.sum( psd[:, m]* w, axis = 1)
                res['coh'][:, b] = np.sum( coh[:, m]* w, axis = 1)
                res['off'][:, b] = np.sum( off[:, m]* w, axis = 1)
            ok = nbins > 0
            self.SimsBand = { 'fc': fc[ok], 'flo': ( fc/ half)[ok], 'fhi': ( fc* half)[ok],
                              'psd': res['psd'][:, ok], 'amp': np.sqrt( res['psd'][:, ok]),
                              'coh': res['coh'][:, ok], 'off': res['off'][:, ok],
                              'nbins': nbins[ok]}
        if( self.debug):
            print( 'SimsSlepian: seglen {}, {} Intervalle, K = {}, dof = {}'.format(
                   seglen, nseg, K, 2* K* nseg))
        # Ausgabe in der Orientierung der Eingabe: Frequenz entlang self.axis
        # (axis = 1: ( ncomp, nf); axis = 0: ( nf, ncomp); 1D: ( nf,))
        def orient( a):
            if( x.ndim == 1):
                return a[0]
            return a if( tax == 1) else np.swapaxes( a, 0, 1)
        self.SimsC = orient( self.SimsC)
        self.SimsPSD, self.SimsAmp = orient( self.SimsPSD), orient( self.SimsAmp)
        self.SimsCoh, self.SimsOff = orient( self.SimsCoh), orient( self.SimsOff)
        if( x.ndim == 1):
            self.SimsRho = float( self.SimsRho[0])
        if( hasattr( self, 'SimsBand')):
            for k in ( 'psd', 'amp', 'coh', 'off'):
                self.SimsBand[k] = orient( self.SimsBand[k])
        return self.SimsFaxis, self.SimsAmp, self.SimsCoh
    
    
    
    ##########################################################################
    # Ergaenzung in __myFFTproc__ (eine Zeile, direkt nach der Berechnung von
    # taper / self.WindowScale):
    #
    #     self.TimeWindow = None if( self.aug) else taper
    #
    # Damit weiss __myInvFFTProc__, ob (und welches) Zeitfenster rueckgaengig
    # gemacht werden muss. self.taper eignet sich dafuer nicht: es wird bei
    # aug = True am Ende von __myFFTproc__ auf die Originallaenge gekuerzt und hat
    # dann eine andere Laenge als filtdata.
    ##########################################################################

    def __WinCorr__( self, td, tax, winfloor = 0.1):
        """
        Hann-Fenster aus einer ruecktransformierten Reihe herausrechnen
        (nur ohne aug, self.TimeWindow gesetzt). Division durch w, wo
        w >= winfloor, darunter w/ winfloor**2 (stetig, -> 0 am Rand).
        Rueckgabe: korrigierte Reihe, Maske gueltiger Samples (None ohne Fenster).
        FIX (Review 5): ausgelagert, damit auch SSAFilterSpec korrigiert.
        """
        win = getattr( self, 'TimeWindow', None)
        if( win is None):
            return td, None
        w = np.asarray( win, dtype = float).ravel()
        if( len( w) != td.shape[tax]):
            raise ValueError( '__WinCorr__: Fensterlaenge {} passt nicht zu Reihe {}'.format( len( w), td.shape))
        inv = np.where( w >= winfloor, 1.0/ np.maximum( w, winfloor), w/ winfloor**2)
        if( td.ndim == 2):
            inv = inv[:, np.newaxis] if( tax == 0) else inv[np.newaxis, :]
        return td* inv, w >= winfloor

    def __myInvFFTProc__( self, winfloor = 0.1):
        """
        Ruecktransformation von self.filtfdata (fftshift, Einheit A/sqrt( Hz),
        skaliert mit self.AmplitudeScale) in den Zeitbereich -> self.filtdata.

        - self.filtfdata bleibt unveraendert (A/sqrt( Hz)).
        - self.filtdata hat die (augmentierte) Laenge von self.augt und ist
          mittelwertfrei; __Ret2OldLen__ schneidet aus und addiert self.avg.
        - Reelle Eingangsdaten -> reelle Zeitreihe.

        winfloor ... nur ohne Augmentation mit Hann-Fenster: unterhalb dieses
                     Fensterwerts wird nicht mehr durch das Fenster geteilt,
                     sondern stetig auf 0 gefuehrt (siehe FRAGE unten).
        """
        F = np.asarray( self.filtfdata)
        tax = self.axis if( F.ndim == 2) else 0
        # FIX (Review): Betrag/Phase-Zerlegung war ueberfluessig (|X|/a* exp( i arg X)
        # == X/a) und hat self.filtfdata mit dem unskalierten Spektrum
        # ueberschrieben -> danach war filtfdata nicht mehr in A/sqrt( Hz).
        td = fft.ifft( fft.ifftshift( F, axes = tax), axis = tax)/ self.AmplitudeScale

        ######################################################################
        # FRAGE (Review) - geloest: Fensterkorrektur
        # - aug = True oder Slepian-Ansatz: kein Zeitfenster -> keine Korrektur.
        # - aug = False mit Hann: Division durch w, aber nur wo w >= winfloor.
        #   Darunter w/ winfloor**2: stetig bei w = winfloor (Wert 1/ winfloor) und
        #   -> 0 am Rand, statt Fehler um bis zu 1/ winfloor zu verstaerken.
        #   Diese Randbereiche sind grundsaetzlich nicht rekonstruierbar
        #   (Fenster ~ 0) und werden in self.filtvalid als False markiert.
        #   Empfehlung: fuer Filterung mit Ruecktransformation aug = True
        #   verwenden, dann gibt es dieses Problem nicht.
        ######################################################################
        td, self.filtvalid = self.__WinCorr__( td, tax, winfloor)

        ######################################################################
        # FRAGE (Review) - geloest: reelle Ausgabe
        # Reelle Eingangsdaten -> hermitesches Spektrum, solange der Filter
        # H( -f) = conj( H( f)) erfuellt. Der Imaginaerteil ist dann nur
        # numerisches Rauschen. Ist er gross, ist der Filter nicht symmetrisch
        # (Warnung statt stillem Verwerfen).
        ######################################################################
        if( np.isrealobj( self.data)):
            im = np.max( np.abs( td.imag)) if( td.size) else 0.0
            re = np.max( np.abs( td.real)) if( td.size) else 0.0
            if( re > 0 and im > 1e-6* re):
                warnings.warn( '__myInvFFTProc__: Imaginaerteil {:.2e} (Realteil {:.2e}) - '
                               'Filter nicht hermitesch? Es wird nur der Realteil verwendet.'.format( im, re))
            td = td.real
        self.filtdata = td
        return
    
    
    ##########################################################################
    # Filter im Spektralbereich (Review 3)
    #
    # Gemeinsame Grundlage: das Filterfenster wird ueber die ECHTEN Frequenzen
    # des fftshift-Spektrums aufgebaut (dieselbe Anordnung wie self.fdataFFT aus
    # __myFFTproc__), nicht ueber Indexstuecke von posind/negind. Dadurch ist
    # es automatisch symmetrisch, H( -f) = H( f) -> reelle Zeitreihe, und
    # unabhaengig davon, wie __faxis__ die Achse (verschoben, Perioden) anlegt.
    ##########################################################################

    def __fftfreq__( self, n = None):
        """Frequenzen (Hz) des fftshift-Spektrums der Laenge n (Default self.len)."""
        n = self.len if( n is None) else int( n)
        return fft.fftshift( fft.fftfreq( n, self.dt))

    

    def __to_hz__( self, x):
        """Grenze/Zentrum in Hz: bei Periodenachse x = Periode -> 1/ x."""
        x = float( x)
        if( getattr( self, 'PeriodAxis', False)):
            return np.inf if( x == 0.0) else 1.0/ abs( x)
        return abs( x)

    

    def __tau_bins__( self):
        """
        Abklingkonstante des Exponentialfensters in Bins, wie bisher:
            tau = ( N/ 2)* 8.69/ D,  D = exp( self.de),  N = Anzahl positiver Bins
        8.69 = 20/ ln( 10): ueber N/ 2 Bins faellt das Fenster um D dB.
        """
        D = np.exp( self.de)
        npos = self.len// 2
        return float( npos)/ 2.0* 8.69/ D

    

    def __apply_filter__( self, w):
        """self.filtfdata = self.fdataFFT* w entlang der Frequenzachse."""
        tax = self.axis if( np.ndim( self.fdataFFT) == 2) else 0
        if( np.ndim( self.fdataFFT) == 2):
            w = w[:, np.newaxis] if( tax == 0) else w[np.newaxis, :]
        self.filtfdata = self.fdataFFT* w

    

    def __kind__( self, w):
        w = w/ np.nanmax( w)
        if( self.kind == 'block'):
            return 1.0 - w
        if( self.kind == 'pass'):
            return w
        raise self.MyException( 'Wrong input for "kind"-option: {} (allowed: "pass", "block")'.format( self.kind))
    
    
    
    def __expfilt__( self):
        """
        Exponentialfenster um +- ce (Hz bzw. Periode bei PeriodAxis):
            w( f) = exp( -| f - ce|/ tau) + exp( -| f + ce|/ tau), normiert auf max 1
        kind = 'pass' | 'block'. Ergebnis: self.filter, self.filtfdata, self.filtdata
        (augmentierte Laenge; frqfilter -> __Ret2OldLen__ schneidet aus, addiert avg).
        """
        self.__myFFTproc__()
        # FIX (Review 3): self.len/ fmin/ faxis nicht neu berechnen - __myFFTproc__
        # hat das bereits getan; ein zweites __faxis__ ist ueberfluessig.
        f = self.__fftfreq__()
        df = 1.0/ ( self.len* self.dt)
        ce = self.__to_hz__( self.ce)
        tau = self.__tau_bins__()* df                        # in Hz
        # FIX (Review 3): Zentren ueber Frequenzen statt argmin auf faxis; bei
        # PeriodAxis wird ce jetzt korrekt als Periode in Hz umgerechnet.
        w = np.exp( -np.abs( f - ce)/ tau) + np.exp( -np.abs( f + ce)/ tau)
        self.ctrind = int( np.argmin( np.abs( f - ce)))
        self.filter = self.__kind__( w)
        self.__apply_filter__( self.filter)
        if( self.debug):
            plt.plot( f, self.filter)
            plt.grid( True)
            plt.show()
        self.__myInvFFTProc__()
        # FIX (Review 3): bisher Rueckgabe augt[org] (Originallaenge) zusammen mit
        # filtdata (augmentierte Laenge, ohne Mittelwert) -> passte nicht zusammen.
        # Ausschneiden und Mittelwert macht frqfilter() ueber __Ret2OldLen__.
        return
    
    
    
    def __lbubfilt__( self):
        """
        Band zwischen lb und ub (Hz bzw. Perioden bei PeriodAxis):
            w = 1 in [ flo, fhi], ausserhalb exponentiell abfallend
            (exp( -Abstand/ tau), tau wie bisher aus self.de)
        kind = 'pass' -> Bandpass, 'block' -> Bandsperre.
        """
        self.__myFFTproc__()
        # FIX (Review 3): self.fmin wurde mit min( faxis[posind]) ueberschrieben
        # (bei PeriodAxis eine Periode, siehe Review 1 FRAGE 2) -> entfernt.
        f = np.abs( self.__fftfreq__())
        df = 1.0/ ( self.len* self.dt)
        flo, fhi = sorted( ( self.__to_hz__( self.lb), self.__to_hz__( self.ub)))
        tau = self.__tau_bins__()* df
        ######################################################################
        # FIX (Review 3): das Fenster wurde aus Stuecken (lwslope, rect, upslope)
        # ueber den Index von posind zusammengesetzt und fuer die negativen
        # Frequenzen nur umgedreht. Im fftshift-Spektrum liegt aber f = 0 bei
        # n/2: bei gerader Laenge gibt es n/2 negative und n/2 - 1 positive
        # Frequenzen. Je nach __faxis__ fuehrte das entweder zur Exception
        # (Laenge n - 1 != n) oder zu einem um 1 Bin versetzten Spiegelbild,
        # H( -f) != H( f) -> nicht hermitesch, komplexe Zeitreihe.
        # Jetzt: Fenster direkt als Funktion von |f|.
        ######################################################################
        dist = np.where( f < flo, flo - f, np.where( f > fhi, f - fhi, 0.0))
        w = np.exp( -dist/ tau)
        self.lbind = int( np.argmin( np.abs( self.__fftfreq__() - flo)))
        self.ubind = int( np.argmin( np.abs( self.__fftfreq__() - fhi)))
        self.filter = self.__kind__( w)
        self.__apply_filter__( self.filter)
        if( self.debug):
            plt.semilogx( self.__fftfreq__()[self.len// 2 + 1:], self.filter[self.len// 2 + 1:])
            plt.grid( True)
            plt.show()
        self.__myInvFFTProc__()
        return
    
    
    
    def GetNoiseLevel( self, data = None, perc = 0.05, stat = 'mean', dof = None):
        """
        Rauschpegel als Amplitudendichte (A/sqrt( Hz), gleiche Einheit wie das
        Spektrum) aus dem obersten Anteil perc der POSITIVEN Frequenzen
        (perc = 0.05 -> die 5 % hoechsten Frequenzen bis Nyquist).

        data ... Spektrum (fftshift, entlang self.axis); Default self.fdataSlep
                 (wird bei Bedarf mit __MySlepianApproachMag__ berechnet)
        stat ... 'mean'  : sqrt( mittlere Leistung) - erwartungstreu
                 'median': sqrt( Median der Leistung/ c) - robust gegen
                           einzelne Peaks; c = Median/ Mittelwert einer
                           chi^2-Verteilung mit dof Freiheitsgraden
        dof  ... Freiheitsgrade je Bin: None -> 2* NumOfSlep fuer self.fdataSlep,
                 2 fuer ein uebergebenes Einzel-FFT-Spektrum (ln 2 = 0.69)
        """
        self.perc = perc
        if( dof is None):
            dof = 2.0 if( data is not None) else 2.0* max( int( getattr( self, 'NumOfSlep', 1)), 1)
        if( data is not None):
            d = np.asarray( data)           # uebergebenes Spektrum, self.fdataSlep bleibt unveraendert
        else:
            if( not isinstance( getattr( self, 'fdataSlep', None), np.ndarray)):
                self.__MySlepianApproachMag__()
            d = np.asarray( self.fdataSlep)
        tax = self.axis if( d.ndim == 2) else 0
        n = d.shape[tax]
        f = self.__fftfreq__( n)
        pos = np.flatnonzero( f > 0)
        ######################################################################
        # FRAGE (Review) - geloest: perc ist jetzt linear der Anteil der
        # positiven Frequenzen. Bisher (logspace bis 10, Abbildung ueber argmin)
        # wurden bei perc = 0.05 ~57 % ALLER Bins genommen, d.h. ueber f = 0
        # hinaus auch negative Frequenzen und der Bereich um DC.
        ######################################################################
        nsel = max( int( round( perc* len( pos))), 1)
        sel = pos[-nsel:]                                    # hoechste Frequenzen
        P = np.abs( np.take( d, sel, axis = tax))**2.0
        ######################################################################
        # FIX (Review 3): bisher sqrt( pi)* sqrt( median( max( Block)**2)) mit
        # Blockgroesse maxleng/ 100. Das Maximum eines Blocks waechst mit der
        # Blockgroesse (~ ln( inc)) -> der Pegel hing von der Reihenlaenge ab
        # und der Faktor sqrt( pi) hatte keine Begruendung.
        ######################################################################
        if( stat == 'median'):
            from scipy.stats import chi2
            c = chi2.median( dof)/ float( dof)
            self.noise = float( np.sqrt( np.median( P)/ c))
        else:
            self.noise = float( np.sqrt( np.mean( P)))
        if( self.debug):
            print( 'GetNoiseLevel: {} Bins ab {:.4g} Hz, noise = {:.4g}'.format( nsel, f[sel[0]], self.noise))
        return self.noise
    
    
    
    def __IpolSpec__( self, xold, spec, axis, kind):
        """
        FIX (Review): Hilfsfunktion fuer __Ret2OldLen__.
        Lineare Interpolation KOMPLEXER Spektralwerte zwischen benachbarten Bins
        mit unterschiedlicher Phase verkleinert den Betrag kuenstlich (Test:
        fdataMag mit aug = True, Peak 0.5 Hz: 2.31 auf dem augmentierten Raster
        -> 0.80 nach komplexer Interpolation, 2.23 bei Interpolation des
        Betrags). Daher: Betrag und Richtung (Phase) getrennt interpolieren.
        """
        xnew = self.fraxis    # FIX (Review 4): Frequenzen in Hz, nicht die (evtl. Perioden-)Achse faxis
        mag = ipol.interp1d( xold, np.abs( spec), axis = axis, bounds_error=False, kind=kind, fill_value = 'extrapolate')(xnew)
        if( np.iscomplexobj( spec)):
            cpx = ipol.interp1d( xold, spec, axis = axis, bounds_error=False, kind=kind, fill_value = 'extrapolate')(xnew)
            return mag* np.exp( 1j* np.angle( cpx))
        else:
            # reelle Werte (z.B. self.filter): Vorzeichen beibehalten
            return ipol.interp1d( xold, spec, axis = axis, bounds_error=False, kind=kind, fill_value = 'extrapolate')(xnew)
    
    
    
    def __time_axis_of__( self, arr, n):
        """
        Zeitachse (bzw. Frequenzachse) eines Arrays ueber ihre Laenge n bestimmen.
        Eindeutig ueber die Laenge; nur wenn beide Achsen n lang sind, gilt self.axis.
        """
        if( arr.ndim == 1):
            return 0
        cand = [ i for i, s in enumerate( arr.shape) if s == n]
        if( len( cand) == 0):
            raise ValueError( '__Ret2OldLen__: keine Achse der Laenge {} in Array mit Form {}'.format( n, arr.shape))
        return self.axis if( len( cand) == 2) else cand[0]
 
    def __Ret2OldLen__( self):
        # Schutz vor doppeltem Aufruf (Mittelwert wuerde sonst zweimal addiert,
        # bzw. bereits gekuerzte Reihen ein zweites Mal geschnitten).
        # self._Ret2OldDone wird in __myFFTproc__ auf False gesetzt.
        if( getattr( self, '_Ret2OldDone', False)):
            return
 
        # FIX (Review): interp1d akzeptiert nur Interpolationsarten ('linear',
        # 'cubic', ...). rplval ist eine DeSpike-Option.
        if( isinstance( self.rplval, str) and self.rplval in self.RplIpolKinds):
            ipolkind = self.rplval
        else:
            ipolkind = 'linear'
 
        ######################################################################
        # FRAGE (Review) - geloest:
        # - Spektren: Standard wie bisher -> Interpolation (Betrag/Phase getrennt,
        #   __IpolSpec__) auf die Originalachse. Die Skalierung bleibt korrekt,
        #   weil AmplitudeScale eine DICHTE (A/sqrt( Hz)) liefert, die nicht von
        #   der Frequenzaufloesung abhaengt (energiekorrigiert in __myFFTproc__).
        #   Mit self.KeepAugSpec = True bleiben Spektren, faxis, posind und negind
        #   unveraendert auf der feineren augmentierten Achse (keine Glaettung,
        #   kein Scalloping).
        # - Zeitreihen (filtd*): KEINE Interpolation mehr, sondern exakter
        #   Ausschnitt [orgStartInd:orgEndInd] (augt[orgStartInd:orgEndInd] == t).
        # - Mittelwert self.avg wird IMMER (mit und ohne aug) wieder addiert.
        ######################################################################
        keep_aug_spec = getattr( self, 'KeepAugSpec', False)
        # Arrays, die bereits auf Originallaenge gebracht wurden (ueber Aufrufe hinweg)
        done = self.__dict__.setdefault( '_Ret2OldArr', {})   # name -> bereits zurueckgefuehrtes Array
 
        self.len = np.shape( self.data)[ self.axis if( np.ndim( self.data) == 2) else 0]
        if( self.debug):
            print( 'self.len is: {}'.format( self.len))
        # FIX (Review): Originalzeitachse inkl. Startzeit beibehalten (vorher
        # arange( len)* dt -> Offset t[0] ging verloren, und die Interpolation von
        # augt auf diese 0-basierte Achse lag bei t[0] != 0 daneben)
        if( self.aug):
            self.t = self.augt[self.orgStartInd:self.orgEndInd]
        if( self.debug):
            print( 'self.t is: {}'.format( self.t))
        self.fnyq = 1.0/ 2.0/ self.dt
        self.fmin = 1.0/ float( self.len)/ self.dt
        if( self.debug):
            print( 'self.fnyq is: {}'.format( self.fnyq))
            print( 'self.dt is: {}'.format( self.dt))
            print( 'self.fmin is: {}'.format( self.fmin))
 
        ###
        # SPEKTREN (nur mit aug und ohne KeepAugSpec)
        ###
        if( self.aug and not keep_aug_spec):
            bakax = self.fraxis                  # FIX (Review 4): echte Frequenzen (auch bei PeriodAxis)
            self.len = self.baklen
            self.__faxis__()
            if( self.debug):
                print( 'shape of bakax', np.shape( bakax))
                print( 'shape of self.faxis', np.shape( self.faxis))
            for el in list( self.__dict__.keys()):
                if( el.startswith( 'fdata') or el.startswith( 'filtf') or el.startswith( 'filte')):
                    arr = self.__dict__[el]
                    if( not isinstance( arr, np.ndarray)):
                        continue
                    if( done.get( el) is arr or len( bakax) not in np.shape( arr)):
                        # FIX (Review 4): bereits auf Originallaenge (z.B. self.fdataFFT
                        # aus einem frueheren fdata()-Aufruf) -> nicht erneut interpolieren
                        continue
                    ax = self.__time_axis_of__( arr, len( bakax))
                    if( self.debug):
                        print( 'interpolating {} with shape {} along axis {}'.format( el, arr.shape, ax))
                    self.__dict__[el] = self.__IpolSpec__( bakax, arr, ax, ipolkind) # Betrag/Phase getrennt
                    done[el] = self.__dict__[el]
 
        ###
        # ZEITREIHEN: ausschneiden (aug) und Mittelwert wieder addieren (immer)
        ###
        n_aug = len( self.augt)
        for el in list( self.__dict__.keys()):
            if( el.startswith( 'filtd')):
                arr = self.__dict__[el]
                if( not isinstance( arr, np.ndarray)):
                    continue
                if( done.get( el) is arr):
                    # FIX (Review 4): schon in einem frueheren Aufruf gekuerzt und
                    # mit avg versehen (z.B. frqfilter() und danach fdata()) -> ueberspringen
                    continue
                ax = self.__time_axis_of__( arr, n_aug)
                # in die Orientierung von self.data bringen (fuer Broadcasting von self.avg)
                if( arr.ndim == 2 and ax != self.axis):
                    arr = arr.T
                    ax = self.axis
                if( self.aug):
                    arr = np.take( arr, np.arange( self.orgStartInd, self.orgEndInd), axis = ax)
                self.__dict__[el] = arr + self.avg
                done[el] = self.__dict__[el]
                if( self.debug):
                    print( '{}: shape {}, Mittelwert wieder addiert'.format( el, np.shape( self.__dict__[el])))
 
        if( self.debug):
            for el in self.__dict__.keys():
                if( el.startswith( 'fdata') or el.startswith( 'filtf') or el.startswith( 'filte')):
                    arr = self.__dict__[el]
                    ax = self.__time_axis_of__( arr, len( self.faxis))
                    plt.loglog( self.faxis, np.abs( arr) if ax == 0 else np.abs( arr).T)
            plt.grid(True)
            plt.show()
 
        self._Ret2OldDone = True
        return
    
    
    ##########################################################################
    # FIX (Review 4): Namenskollision Methode/Attribut aufgeloest.
    # Die Methoden heissen weiterhin fdata() und fdataMag(); die Spektren
    # liegen jetzt in self.fdataFFT ( __myFFTproc__) bzw. self.fdataSlep
    # ( __MySlepianApproachMag__). Beide beginnen mit 'fdata' und werden in
    # __Ret2OldLen__ daher weiterhin auf die Originallaenge zurueckgefuehrt.
    ##########################################################################
    def fdata( self):
        if( self.RemoveSubHarm):
            # FIX (Review 3): Oberwellen ueber SSAFilterSpec statt PCARotate
            self.data = self.__RemoveHarmonics__()
        self.__myFFTproc__()
        self.__Ret2OldLen__()
        return self.faxis, self.fdataFFT
    
    
    
    def fdataMag( self):
        if( self.RemoveSubHarm):
            self.data = self.__RemoveHarmonics__()
        self.__MySlepianApproachMag__()
        self.__Ret2OldLen__()
        return self.faxis, self.fdataSlep
    
    
    
    # ###### FRAGE (Review) - ENDE ######
    def frqfilter( self):
        if( self.type == 'exp'):
            self.__expfilt__()
        elif( self.type == 'lbub'):
            self.__lbubfilt__()
        else:
            # FIX (Review): klare Fehlermeldung statt AttributeError (self.type/self.filter)
            raise self.MyException( 'No filter defined: use lbub = ( lb, ub, de) or exp = ( ce, de) together with kind = "pass" | "block"')
        self.__Ret2OldLen__()
        return self.faxis, self.filtfdata, self.filter, self.filtdata
    
    
    
    def AnaSig( self):
        """
        Analytisches Signal (Hilbert) der mittelwertfreien Reihe, mit
        Augmentation gegen Randeffekte.
        Rueckgabe: Huellkurve |z| und Phase arg( z) (Originallaenge).
        self.Anadata = z + avg (Realteil = Originalreihe).
        """
        tax = self.axis if( np.ndim( self.data) == 2) else 0
        avgdata = np.nanmean( self.data, axis = tax, keepdims = True)
        # FRAGE (Review) - geloest: self.data bleibt unveraendert (lokale Kopie).
        # Bisher wurde self.data dauerhaft mittelwertbereinigt -> spaetere Aufrufe
        # (frqfilter, fdata) hatten avg = 0 und gaben die Reihe ohne Offset zurueck.
        x = self.data - avgdata
        if( self.aug):
            atseries, aaseries, orgstart, orgend = self.FIELDAUGMENT( self.t, x)
        else:
            self.augt, self.augdata, self.orgStartInd, self.orgEndInd = \
                self.t, x, 0, np.shape( x)[tax]
            aaseries, orgstart, orgend = x, 0, np.shape( x)[tax]
        if( self.debug): print( 'Deriving analytical signals...')   # Review 5: nur mit debug
        z = sg.hilbert( aaseries, axis = tax)
        z = np.take( z, np.arange( orgstart, orgend), axis = tax)
        if( self.debug): print( '...done')   # Review 5: nur mit debug
        # FIX (Review 3): bisher |z + avg| und arg( z + avg). Mit Offset ist das
        # NICHT die Huellkurve: bei 10 + 2 sin -> |10 + 2( sin - i cos)| schwankt
        # zwischen 8 und 12 statt konstant 2, die Phase ebenso verfaelscht.
        self.Anadata = z + avgdata
        return np.abs( z), np.angle( z)


    def DSpike( self):
        """
        DeSpike der mittelwertfreien Reihe; Ergebnis mit Mittelwert, self.data
        bleibt unveraendert.
        """
        tax = self.axis if( np.ndim( self.data) == 2) else 0
        # FIX (Review 6): Mittelwert nur aus endlichen Samples (inf ergab avg = inf -> alles NaN)
        avgdata = np.nanmean( np.where( np.isfinite( self.data), self.data, np.nan), axis = tax, keepdims = True)
        bak = self.data
        try:
            self.data = bak - avgdata
            despiked, self.newchgind = self.DeSpike()
        finally:
            self.data = bak                    # FIX (Review 3): kein dauerhafter Seiteneffekt
        self.DeSpikedData = despiked + avgdata
        return self.DeSpikedData, self.newchgind
    
    
    
    def __RemoveHarmonics__( self, **ssa_kwargs):
        """
        Zeitreihe (Originallaenge, mit Mittelwert) ohne Oberwellen:
        __myFFTproc__ -> SSAFilterSpec( mode = 'fundamental') -> Ausschnitt + avg.
        Ersetzt PCARotate in fdata()/ fdataMag(): PCARotate mit dem Default
        threshold_db = -80 dB rekonstruiert die Reihe praktisch unveraendert
        (Test: Abweichung 7e-15) -> RemoveSubHarm hatte keine Wirkung.
        """
        self.__myFFTproc__()
        y = self.SSAFilterSpec( mode = 'fundamental', **ssa_kwargs)
        tax = self.axis if( np.ndim( y) == 2) else 0
        y = np.take( y, np.arange( self.orgStartInd, self.orgEndInd), axis = tax) + self.avg
        del self.filtdataSSA, self.filtfdataSSA   # sonst schneidet __Ret2OldLen__ sie spaeter erneut
        return y

    """
    THE NKEND
    """



