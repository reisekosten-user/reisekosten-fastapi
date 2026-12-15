"""
mod_zeit.py – Gemeinsame Zeitzonen-Hilfsfunktionen für Flug-/Bahnsegmente.

Hintergrund: Auf Reisebelegen stehen Ab-/Ankunftszeiten IMMER in der
JEWEILIGEN ORTSZEIT (Abreisezeit in der Zeitzone des Abflugorts, Ankunftszeit
in der Zeitzone des Zielorts) – nicht einheitlich in einer Zeitzone. Ein Flug
Frankfurt->Bukarest "ab 10:00, an 13:30" bedeutet 10:00 MESZ und 13:30
EEST (Bukarest liegt eine Stunde vor Deutschland). Wird das ignoriert und
beide Uhrzeiten naiv wie Berlin-Zeit behandelt, entstehen bis zu mehrstündige
Fehler bei der Frage "ist der Flug schon gelandet?".
"""
from __future__ import annotations
import re
from datetime import date, datetime, timedelta, timezone


# ── Hotel-Standardzeiten (v3.60) ────────────────────────────────────────────────────────
# Steht im Beleg keine Check-in-/Check-out-Zeit, gilt: Check-in 16:00, Check-out 10:00 –
# jeweils in der Ortszeit des Hotels.
HOTEL_CHECKIN_STANDARD = "16:00"
HOTEL_CHECKOUT_STANDARD = "10:00"


def hotel_zeit(roh, standard: str) -> tuple:
    """(Uhrzeit 'HH:MM', angenommen?) – fehlt die Zeit im Beleg oder ist sie ungültig, gilt die Standardzeit."""
    import re
    m = re.match(r"^\s*(\d{1,2}):(\d{2})", str(roh or ""))
    if m and int(m.group(1)) <= 23 and int(m.group(2)) <= 59:
        return "%02d:%s" % (int(m.group(1)), m.group(2)), False
    return standard, True


# ── Hotel gegen Flug/Bahn abgleichen (v3.64) ────────────────────────────────────────────
# Standardzeiten dürfen nie vor einer Ankunft oder nach einer Abreise liegen, die am Hotelort
# stattfindet (Flug 7:00 -> Check-out davor; Flug landet 19:00 -> Check-in danach). Ein Flug
# an einem ANDEREN Ort ändert am Hotel nichts.
HOTEL_NAEHE_KM = 100.0   # Flughäfen liegen oft 30-60 km außerhalb der Stadt


def entfernung_km(a, b) -> float:
    """Luftlinie in km zwischen zwei (lat, lon)-Paaren."""
    import math
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371.0 * 2 * math.asin(min(1.0, math.sqrt(h)))


def ort_passt(a, b, radius_km: float = HOTEL_NAEHE_KM) -> bool:
    """True, wenn beide Orte bekannt und höchstens radius_km auseinander liegen.
    Ist ein Ort unbekannt (keine Koordinaten), wird NICHT geraten: True = bisheriges Verhalten."""
    if not a or not b:
        return True
    try:
        return entfernung_km(a, b) <= radius_km
    except Exception:
        return True


def _minuten(z):
    import re
    m = re.match(r"^\s*(\d{1,2}):(\d{2})", str(z or ""))
    if not m or int(m.group(1)) > 23 or int(m.group(2)) > 59:
        return None
    return int(m.group(1)) * 60 + int(m.group(2))


def _hhmm(minuten: int) -> str:
    minuten = max(0, min(int(minuten), 23 * 60 + 59))
    return "%02d:%02d" % (minuten // 60, minuten % 60)


def checkout_vor_abreise(co_zeit: str, angenommen: bool, abreisen) -> tuple:
    """(Sortierzeit, Anzeigetext) für den Check-out. Nur die ANGENOMMENE Standardzeit wird angepasst:
    Liegt eine Abreise (Flug/Bahn/Mietwagen) am Hotelort früher am selben Tag, erfolgt der Check-out davor."""
    if not angenommen:
        return co_zeit, None
    ref = _minuten(co_zeit)
    frueh = [m for m in (_minuten(z) for z in (abreisen or [])) if m is not None and ref is not None and m < ref]
    if not frueh:
        return co_zeit, None
    erste = min(frueh)
    return _hhmm(erste - 1), "vor " + _hhmm(erste)


def checkin_nach_ankunft(ci_zeit: str, angenommen: bool, ankuenfte) -> tuple:
    """(Sortierzeit, Anzeigetext) für den Check-in. Nur die ANGENOMMENE Standardzeit wird angepasst:
    Landet am selben Tag am Hotelort später ein Flug/Zug, erfolgt der Check-in danach."""
    if not angenommen:
        return ci_zeit, None
    ref = _minuten(ci_zeit)
    spaet = [m for m in (_minuten(z) for z in (ankuenfte or [])) if m is not None and ref is not None and m > ref]
    if not spaet:
        return ci_zeit, None
    letzte = max(spaet)
    return _hhmm(letzte + 1), "ab " + _hhmm(letzte)


def hotel_zeit_zu_utc(datum: date | None, zeit: str | None, land_code, lat=None, lon=None) -> datetime | None:
    """Uhrzeit eines Hotels oder Termins (Ortszeit des Ortes) als UTC, mit Sommer-/Winterzeit. Länder mit mehreren Zeitzonen
    (USA, Kanada, Australien …): Zone aus den Koordinaten (lat/lon). Sonst Zone des Landes; unbekanntes Land ohne Koordinaten:
    deutsche Zeit (Rückfall von segment_zeit_zu_utc)."""
    if not datum or not zeit:
        return None
    import mod_zeitzone as zz
    code = str(land_code or "").strip().upper()[:2]
    if code in zz.LAND_ZONE or (lat is not None and lon is not None):
        try:
            h, m = str(zeit).split(":")[:2]
            return zz.instant(datum, int(h) * 60 + int(m), zz.zone_fuer_ort(code, lat, lon))
        except Exception:
            pass
    return segment_zeit_zu_utc(datum, zeit, None)


def _datum_roh(wert) -> date | None:
    """'15.12.2026', '2026-12-15' oder date/datetime -> date."""
    if isinstance(wert, datetime):
        return wert.date()
    if isinstance(wert, date):
        return wert
    t = str(wert or "").strip()
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%d.%m.%y"):
        try:
            return datetime.strptime(t[:10], fmt).date()
        except ValueError:
            continue
    return None


def offset_text(delta: timedelta) -> str:
    """timedelta -> '+02:00' / '-05:00' / '+05:30'."""
    minuten = int(delta.total_seconds() // 60)
    vz = "-" if minuten < 0 else "+"
    minuten = abs(minuten)
    return "%s%02d:%02d" % (vz, minuten // 60, minuten % 60)


def offset_aus_koordinaten(datum, zeit, lat, lon, land_code=None) -> str | None:
    """UTC-Offset ('+02:00') der Ortszeit an diesem Ort, Datum und dieser Uhrzeit (mit Sommer-/Winterzeit) oder None."""
    d = _datum_roh(datum)
    m = re.match(r"^\s*(\d{1,2}):(\d{2})", str(zeit or ""))
    if not d or not m or int(m.group(1)) > 23 or int(m.group(2)) > 59:
        return None
    import mod_zeitzone as zz
    zone = zz.zone_aus_koordinaten(lat, lon) if (lat is not None and lon is not None) else None
    if zone is None:
        return None
    lokal = datetime(d.year, d.month, d.day, int(m.group(1)), int(m.group(2)), tzinfo=zone)
    return offset_text(lokal.utcoffset())


def segment_korrigiert(s):
    """Kopie eines Flug-/Bahn-Segments, bei der abreise_utc_offset und ankunft_utc_offset aus den Koordinaten von Abflug- und
    Zielort berechnet sind (echte Zeitzone samt Sommer-/Winterzeit, auch in Ländern mit mehreren Zonen). Die Belegerkennung
    schätzt den Offset aus eigenem Wissen und irrt sich dabei gelegentlich. Fehlen Koordinaten oder Zeit, oder ist die Zone nicht
    bestimmbar, bleibt der Offset der Belegerkennung."""
    if not isinstance(s, dict):
        return s
    neu = dict(s)
    for feld, lat, lon, datum, zeit, ersatz in (
            ("abreise_utc_offset", "von_lat", "von_lon", "abreise_datum", "abreise_zeit", None),
            ("ankunft_utc_offset", "nach_lat", "nach_lon", "ankunft_datum", "ankunft_zeit", "abreise_datum")):
        off = offset_aus_koordinaten(s.get(datum) or (s.get(ersatz) if ersatz else None), s.get(zeit), s.get(lat), s.get(lon))
        if off:
            neu[feld] = off
    return neu


def utc_offset_parsen(offset_str: str | None) -> timedelta | None:
    """Parst '+02:00', '-05:00', '+0200', 'UTC', 'GMT', 'Z' zu einem timedelta."""
    if not offset_str:
        return None
    s = str(offset_str).strip()
    if s.upper() in ("UTC", "GMT", "Z", ""):
        return timedelta(0)
    try:
        vorzeichen = -1 if s[0] == "-" else 1
        if s[0] in "+-":
            s = s[1:]
        s = s.replace(":", "")
        if len(s) == 4:
            stunden, minuten = int(s[:2]), int(s[2:])
        elif len(s) <= 2:
            stunden, minuten = int(s), 0
        else:
            return None
        return vorzeichen * timedelta(hours=stunden, minutes=minuten)
    except Exception:
        return None


def segment_zeit_zu_utc(datum: date | None, zeit: str | None,
                         utc_offset: str | None) -> datetime | None:
    """
    Wandelt ein Datum+Uhrzeit-Paar aus einem Segment (Ortszeit!) in ein
    UTC-aware datetime um. Fehlt der Offset (z.B. bei älteren, vor dieser
    Funktion analysierten Belegen), wird ersatzweise deutsche Zeit (Europe/Berlin,
    mit Sommer- und Winterzeit des jeweiligen Datums) angenommen – ungenau, aber
    deutlich besser als eine Zeitzone komplett zu ignorieren. (Bis v3.88 stand hier
    fest +02:00, das war im Winter eine Stunde zu früh.)
    """
    if not datum or not zeit:
        return None
    try:
        naiv = datetime.strptime(f"{datum.isoformat()} {zeit}", "%Y-%m-%d %H:%M")
    except Exception:
        return None
    offset = utc_offset_parsen(utc_offset)
    if offset is None:
        from zoneinfo import ZoneInfo
        return naiv.replace(tzinfo=ZoneInfo("Europe/Berlin")).astimezone(timezone.utc)   # Rückfall: deutsche Zeit
    return naiv.replace(tzinfo=timezone(offset))
