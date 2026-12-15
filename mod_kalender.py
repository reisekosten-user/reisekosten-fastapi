"""
mod_kalender.py – Outlook-/Exchange-Kalendereinladungen für Reisesegmente und Termine.

Prinzip: Jeder Reisende mit gesetztem Haken "Kalendereinladungen" (Profil,
mitarbeiter.kalender_mail) bekommt für jedes Flug-/Bahnsegment seiner Reise, für jedes
Hotel und für jeden manuell angelegten Termin eine Einladung per E-Mail (iCalendar,
METHOD:REQUEST). Outlook/Exchange legt sie automatisch in den Kalender.

Hotels: ein ganztägiger Eintrag vom Check-in- bis zum Check-out-Tag (zeigt sich als Balken, blockiert
keine Zeit). Im Feld „Ort“ stehen Hotelname und Adresse, damit sich daraus direkt Google Maps / Apple
Karten öffnen lassen; im Text steht zusätzlich ein Karten-Link. Schlüssel: Check-in-Datum (zwei Belege
zum selben Aufenthalt, z. B. Buchungsbestätigung und Rechnung, ergeben EINEN Eintrag).

Abgleich statt Einzel-Auslöser: kalender_abgleich() vergleicht den SOLL-Stand
(aktuelle Segmente/Termine der Reise) mit dem bereits gesendeten IST-Stand
(Tabelle kalender_versand) und verschickt nur das, was sich geändert hat:
  - neu            -> Einladung (SEQUENCE 0)
  - geändert       -> Aktualisierung (gleiche UID, SEQUENCE + 1)
  - entfallen      -> Absage (METHOD:CANCEL, SEQUENCE + 1)
Dadurch ist es egal, WIE sich etwas ändert (neuer Beleg, Umbuchung, KI-Korrektur,
Flugdaten-Abgleich, Termin gelöscht) – der Abgleich merkt es.

Entprellung: Änderungen werden erst gesendet, wenn sie RUHE_SEKUNDEN unverändert
geblieben sind (vermeidet Mail-Flut beim Korrigieren). "sofort=True" (Button)
überspringt das Warten.

Montage über mehrere Tage: alle Tage tragen dieselbe termine.serie_id und gehen als EINE
Terminserie (RRULE, eine Mail je Person) raus. Tage mit abweichenden Zeiten (Anreise-/Abreisetag)
stehen als Ausnahmen (RECURRENCE-ID) in derselben Einladung, fehlende Tage als EXDATE. Die Serie
läuft in der Zeitzone Europe/Berlin, damit die Uhrzeit über die Sommer-/Winterzeit-Umstellung
gleich bleibt. Termine ohne serie_id (auch ältere Montagen) bleiben Einzeltermine.

Zeiten: Belege enthalten Ortszeiten. Die Einladung enthält absolute UTC-Zeiten
(Outlook rechnet in die eigene Zeitzone um); die Ortszeiten stehen zusätzlich
im Beschreibungstext. Fehlt der UTC-Offset im Beleg, wird MEZ/MESZ angenommen
(mit Hinweis im Text).
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import date, datetime, timedelta, timezone
from urllib.parse import quote_plus

from mod_db import get_db, ph, is_postgres
from mod_zeit import utc_offset_parsen, segment_korrigiert, offset_aus_koordinaten, hotel_zeit, HOTEL_CHECKIN_STANDARD, HOTEL_CHECKOUT_STANDARD
from mod_beleg import _namens_tokens
import mod_mail
from mod_mail import sende_mail

RUHE_SEKUNDEN = int(os.getenv("KALENDER_RUHE_SEKUNDEN", "300") or "300")
ERINNERUNG_MIN = {"Flug": 180, "Bahn": 45, "Termin": 30, "Hotel": 0}
UID_DOMAIN = "reisekosten.herrhammer"
PRODID = "-//Herrhammer Reisekosten//Kalender 1.0//DE"
_LOCK_ID = 7310021
_WOCHENTAG = ["Mo", "Di", "Mi", "Do", "Fr", "Sa", "So"]
_TERMIN_ICON = {"termin": "🤝", "kundenbesuch": "🤝", "fahrt": "🚕",
                "mietwagen": "🚗", "hotel": "🏨", "montage": "🔧", "sonstiges": "📌"}
_TITEL_WOERTER = {"mr", "mrs", "ms", "miss", "mstr", "dr", "prof", "herr", "frau", "hr", "fr", "chd", "inf"}


# ── kleine Helfer ─────────────────────────────────────────────────────────────
def _g(row, k, i):
    return row[k] if hasattr(row, "keys") else row[i]


def _jetzt_utc() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def _iso_lesen(s):
    if not s:
        return None
    if isinstance(s, datetime):
        return s.replace(tzinfo=timezone.utc) if s.tzinfo is None else s
    try:
        return datetime.fromisoformat(str(s)[:19]).replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _datum(wert):
    if not wert:
        return None
    s = str(wert).strip()
    for fmt in ("%d.%m.%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s[:10], fmt).date()
        except ValueError:
            continue
    return None


def _lokal(d, zeit):
    """Datum + 'HH:MM' -> naives lokales datetime, sonst None."""
    m = re.match(r"^(\d{1,2}):(\d{2})", str(zeit or "").strip())
    if not d or not m:
        return None
    h, mi = int(m.group(1)), int(m.group(2))
    if h > 23 or mi > 59:
        return None
    return datetime(d.year, d.month, d.day, h, mi)


def _letzter_sonntag(jahr: int, monat: int) -> date:
    d = date(jahr, monat, 31)
    return d - timedelta(days=(d.weekday() + 1) % 7)


def berlin_offset(naiv_lokal: datetime) -> timedelta:
    """MEZ/MESZ nach EU-Regel (Sommerzeit: letzter So. März bis letzter So. Oktober, 01:00 UTC)."""
    y = naiv_lokal.year
    beginn = datetime.combine(_letzter_sonntag(y, 3), datetime.min.time()) + timedelta(hours=1)
    ende = datetime.combine(_letzter_sonntag(y, 10), datetime.min.time()) + timedelta(hours=1)
    utc_wenn_mez = naiv_lokal - timedelta(hours=1)
    return timedelta(hours=2) if beginn <= utc_wenn_mez < ende else timedelta(hours=1)


def naiv_zu_utc(naiv: datetime, offset_str):
    """Ortszeit + Offset-Text ('+02:00') -> (UTC-datetime, geschaetzt). Ohne Offset: MEZ/MESZ."""
    off = utc_offset_parsen(offset_str)
    geschaetzt = off is None
    if off is None:
        off = berlin_offset(naiv)
    return (naiv - off).replace(tzinfo=timezone.utc), geschaetzt


def _utc_zu_berlin(utc_dt: datetime) -> datetime:
    """UTC-datetime -> naive Berliner Ortszeit (MEZ/MESZ)."""
    naiv = utc_dt.astimezone(timezone.utc).replace(tzinfo=None)
    for off in (timedelta(hours=1), timedelta(hours=2)):
        lokal = naiv + off
        if berlin_offset(lokal) == off:
            return lokal
    return naiv + timedelta(hours=1)


def _lokal_text(naiv: datetime | None, mit_datum: bool = True) -> str:
    if naiv is None:
        return "Zeit unbekannt"
    zeit = naiv.strftime("%H:%M")
    if not mit_datum:
        return zeit
    return "%s %s, %s" % (_WOCHENTAG[naiv.weekday()], naiv.strftime("%d.%m.%Y"), zeit)


def _utc_zu_berlin_text(iso_s) -> str:
    dt = _iso_lesen(iso_s)
    if not dt:
        return ""
    naiv = dt.replace(tzinfo=None)
    return (naiv + berlin_offset(naiv + timedelta(hours=1))).strftime("%d.%m.%Y %H:%M")


# ── Namenszuordnung ───────────────────────────────────────────────────────────
def _tokens(name) -> set:
    return {t for t in _namens_tokens(name) if t not in _TITEL_WOERTER}


def name_passt(reisender, klarname) -> bool:
    """'DIESSLIN/RALF MR' passt zu 'Ralf Dießlin'. Bei einem einzelnen Namensteil
    muss alles gleich sein (kein Treffer nur wegen gleichem Nachnamen)."""
    ta, tb = _tokens(reisender), _tokens(klarname)
    if not ta or not tb:
        return False
    if ta == tb:
        return True
    klein, gross = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return len(klein) >= 2 and klein <= gross


# ── iCalendar ─────────────────────────────────────────────────────────────────
def _ics_text(wert) -> str:
    s = str(wert or "").replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,")
    return s.replace("\r\n", "\n").replace("\r", "\n").replace("\n", "\\n")


def _falten(zeile: str) -> str:
    """RFC 5545: Zeilen auf max. 75 Oktette kürzen, Fortsetzung mit Leerzeichen."""
    if len(zeile.encode("utf-8")) <= 75:
        return zeile
    teile, aktuell, laenge = [], "", 0
    for ch in zeile:
        l = len(ch.encode("utf-8"))
        if laenge + l > 75:
            teile.append(aktuell)
            aktuell, laenge = " ", 1
        aktuell += ch
        laenge += l
    teile.append(aktuell)
    return "\r\n".join(teile)


def _cn(name) -> str:
    return '"%s"' % str(name or "").replace('"', "").replace("\r", " ").replace("\n", " ")


def _dt_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def ics_erzeugen(*, uid, sequence, methode, summary, start, ende, ganztag, location,
                 description, erinnerung_min, organisator_mail, organisator_name,
                 teilnehmer_mail, teilnehmer_name, jetzt=None) -> str:
    """Baut ein iCalendar-Dokument (CRLF, gefaltet). methode: REQUEST oder CANCEL.
    ganztag=True: start/ende sind date-Objekte (ende = Folgetag), sonst UTC-datetime."""
    jetzt = jetzt or _jetzt_utc()
    abgesagt = (methode == "CANCEL")
    z = ["BEGIN:VCALENDAR", "PRODID:" + PRODID, "VERSION:2.0", "CALSCALE:GREGORIAN",
         "METHOD:" + methode, "BEGIN:VEVENT",
         "UID:" + uid,
         "DTSTAMP:" + _dt_utc(jetzt),
         "SEQUENCE:%d" % int(sequence)]
    if ganztag:
        z.append("DTSTART;VALUE=DATE:" + start.strftime("%Y%m%d"))
        z.append("DTEND;VALUE=DATE:" + ende.strftime("%Y%m%d"))
    else:
        z.append("DTSTART:" + _dt_utc(start))
        z.append("DTEND:" + _dt_utc(ende))
    z.append("SUMMARY:" + _ics_text(summary))
    if location:
        z.append("LOCATION:" + _ics_text(location))
    if description:
        z.append("DESCRIPTION:" + _ics_text(description))
    z.append("ORGANIZER;CN=%s:mailto:%s" % (_cn(organisator_name), organisator_mail))
    z.append("ATTENDEE;CN=%s;ROLE=REQ-PARTICIPANT;PARTSTAT=NEEDS-ACTION;RSVP=FALSE:mailto:%s"
             % (_cn(teilnehmer_name), teilnehmer_mail))
    z.append("STATUS:CANCELLED" if abgesagt else "STATUS:CONFIRMED")
    z.append("TRANSP:TRANSPARENT" if ganztag else "TRANSP:OPAQUE")
    z.append("X-MICROSOFT-CDO-BUSYSTATUS:" + ("FREE" if ganztag else "BUSY"))
    if ganztag:
        z.append("X-MICROSOFT-CDO-ALLDAYEVENT:TRUE")
    if not abgesagt and erinnerung_min and not ganztag:
        z += ["BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Erinnerung",
              "TRIGGER:-PT%dM" % int(erinnerung_min), "END:VALARM"]
    z += ["END:VEVENT", "END:VCALENDAR"]
    return "\r\n".join(_falten(x) for x in z) + "\r\n"


_VTIMEZONE_BERLIN = [
    "BEGIN:VTIMEZONE", "TZID:Europe/Berlin",
    "BEGIN:DAYLIGHT", "TZOFFSETFROM:+0100", "TZOFFSETTO:+0200", "TZNAME:CEST",
    "DTSTART:19700329T020000", "RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU", "END:DAYLIGHT",
    "BEGIN:STANDARD", "TZOFFSETFROM:+0200", "TZOFFSETTO:+0100", "TZNAME:CET",
    "DTSTART:19701025T030000", "RRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU", "END:STANDARD",
    "END:VTIMEZONE"]


def _ics_zeit(name: str, iso, ganztag: bool) -> str:
    """Zeile mit Datum bzw. Berliner Ortszeit. iso: 'YYYY-MM-DD' oder 'YYYY-MM-DDTHH:MM:SS' (naiv, Berlin)."""
    if ganztag:
        return "%s;VALUE=DATE:%s" % (name, str(iso)[:10].replace("-", ""))
    return "%s;TZID=Europe/Berlin:%s" % (name, str(iso)[:19].replace("-", "").replace(":", ""))


def ics_serie_erzeugen(*, uid, sequence, methode, inhalt, organisator_mail, organisator_name,
                       teilnehmer_mail, teilnehmer_name, jetzt=None) -> str:
    """iCalendar für eine Terminserie: Haupttermin mit RRULE (täglich), EXDATE für Lücken und je ein
    VEVENT mit RECURRENCE-ID für Tage mit abweichenden Zeiten/Angaben. methode: REQUEST oder CANCEL
    (CANCEL sagt die ganze Serie ab: nur der Haupttermin, STATUS:CANCELLED)."""
    jetzt = jetzt or _jetzt_utc()
    abgesagt = (methode == "CANCEL")
    master_gt = bool(inhalt["ganztag"])
    abweichungen = [] if abgesagt else list(inhalt.get("abweichungen") or [])
    org = "ORGANIZER;CN=%s:mailto:%s" % (_cn(organisator_name), organisator_mail)
    att = ("ATTENDEE;CN=%s;ROLE=REQ-PARTICIPANT;PARTSTAT=NEEDS-ACTION;RSVP=FALSE:mailto:%s"
           % (_cn(teilnehmer_name), teilnehmer_mail))

    def vevent(vor, nach, ganztag, start, ende, summary, location, description):
        z = ["BEGIN:VEVENT", "UID:" + uid, "DTSTAMP:" + _dt_utc(jetzt), "SEQUENCE:%d" % int(sequence)]
        z += vor
        z += [_ics_zeit("DTSTART", start, ganztag), _ics_zeit("DTEND", ende, ganztag)]
        z += nach
        z.append("SUMMARY:" + _ics_text(summary))
        if location:
            z.append("LOCATION:" + _ics_text(location))
        if description:
            z.append("DESCRIPTION:" + _ics_text(description))
        z += [org, att, "STATUS:CANCELLED" if abgesagt else "STATUS:CONFIRMED",
              "TRANSP:TRANSPARENT" if ganztag else "TRANSP:OPAQUE",
              "X-MICROSOFT-CDO-BUSYSTATUS:" + ("FREE" if ganztag else "BUSY")]
        if ganztag:
            z.append("X-MICROSOFT-CDO-ALLDAYEVENT:TRUE")
        if not abgesagt and inhalt.get("erinnerung") and not ganztag:
            z += ["BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Erinnerung",
                  "TRIGGER:-PT%dM" % int(inhalt["erinnerung"]), "END:VALARM"]
        z.append("END:VEVENT")
        return z

    wiederholung = []
    if int(inhalt.get("anzahl") or 1) > 1:
        wiederholung.append("RRULE:FREQ=DAILY;COUNT=%d" % int(inhalt["anzahl"]))
    if not abgesagt:
        wiederholung += [_ics_zeit("EXDATE", x, master_gt) for x in (inhalt.get("ausnahmen") or [])]
    ereignisse = vevent([], wiederholung, master_gt, inhalt["start"], inhalt["ende"],
                        inhalt["summary"], inhalt["location"], inhalt["description"])
    for ab in abweichungen:
        ereignisse += vevent([_ics_zeit("RECURRENCE-ID", ab["id"], master_gt)], [], bool(ab["ganztag"]),
                             ab["start"], ab["ende"], ab["summary"], ab["location"], ab["description"])
    mit_zone = (not master_gt) or any(not ab["ganztag"] for ab in abweichungen)
    z = ["BEGIN:VCALENDAR", "PRODID:" + PRODID, "VERSION:2.0", "CALSCALE:GREGORIAN", "METHOD:" + methode]
    if mit_zone:
        z += _VTIMEZONE_BERLIN
    z += ereignisse + ["END:VCALENDAR"]
    return "\r\n".join(_falten(x) for x in z) + "\r\n"


def _absender() -> tuple:
    mail = os.getenv("KALENDER_ABSENDER", "").strip() or mod_mail.SMTP_USER
    if "@" not in (mail or ""):
        mail = "reisekosten@herrhammer.invalid"
    return mail, "Herrhammer Reisekosten"


# ── SOLL-Stand aus Belegen/Terminen ───────────────────────────────────────────
_BAHN_WORT = re.compile(r"\b(bahn|train|zug|sncf|ice|tgv|railjet)\b", re.I)


# ── Zug-Erkennung je Segment (v3.75; gilt für Kalender UND Abschluss in main.py) ──────────────────────────────────────
# Rail&Fly / Lufthansa Express Rail: Die Bahnstrecke steht im Beleg als Flug mit LH-Nummer (Zug mit Flugnummer). Ein
# Segment gilt als Zug, sobald EINE dieser Bedingungen zutrifft:
#   1. Belegart ist „Bahn“
#   2. Gesellschaft nennt Bahn/Rail/Zug/ICE/TGV usw. (nur transport_name, nicht Freitext)
#   3. Zugnummer beginnt mit ICE/TGV/RJ(X)
#   4. Von-/Nach-Ort ist ein Bahnhof (Hbf, Bahnhof, Bf, Gare, Centraal, Station)
#   5. Von-/Nach-IATA ist ein Bahnhofs-Code (QKL Köln Hbf, ZWS Stuttgart Hbf, QWU Würzburg Hbf usw.)
#   6. Nur EINE Seite hat einen IATA-Code (Flughafen ↔ Bahnhof): Die KI lässt bei Bahnhöfen den Code leer (Regel im
#      KI-Auftrag), bei Flughäfen füllt sie ihn immer. Ausnahme: Der Ort heißt „Flughafen/Airport …“.
_ZUG_NAME = re.compile(r"\b(bahn|train|zug|rail|sncf|ice|tgv|railjet|intercity|eurostar|thalys|flixtrain)\b", re.I)
_ZUG_NUMMER = re.compile(r"^(ICE|TGV|RJX?)\s*\d", re.I)
_BAHNHOF_ORT = re.compile(r"(hbf|bahnhof|\bbf\b|\bgare\b|centraal|railway|\bstation\b)", re.I)
_BAHNHOF_IATA = {"QKL", "QDU", "ZVR", "ZMB", "XIT", "ZMU", "ZAQ", "ZWS", "XIR", "QPP", "ZQU", "ZBA", "QWU"}
_FLUGHAFEN_WORT = re.compile(r"flughafen|airport|aeroport|aéroport|aeropuerto|aeroporto|luchthaven", re.I)


def segment_ist_zug(s: dict, transportart: str = "Flug") -> bool:
    """True, wenn das Segment eine Zugfahrt ist (auch mit LH-Nummer). Regeln siehe oben."""
    if (transportart or "") == "Bahn":
        return True
    if _ZUG_NAME.search(str(s.get("transport_name") or "")):
        return True
    if _ZUG_NUMMER.search(str(s.get("transport_nummer") or "").strip()):
        return True
    if _BAHNHOF_ORT.search("%s %s" % (s.get("von_ort") or "", s.get("nach_ort") or "")):
        return True
    codes = {k: str(s.get(k + "_iata") or "").strip().upper() for k in ("von", "nach")}
    if any(c in _BAHNHOF_IATA for c in codes.values()):
        return True
    if bool(codes["von"]) != bool(codes["nach"]):
        ohne_code_ort = str(s.get(("nach" if codes["von"] else "von") + "_ort") or "").strip()
        if ohne_code_ort and not _FLUGHAFEN_WORT.search(ohne_code_ort):
            return True
    return False


def _zusatz(wert, art) -> str:
    w = str(wert or "").strip()
    if not w:
        return ""
    if re.match(r"(?i)^(terminal|gleis|gate|track|platform|bahnsteig)\b", w):
        return w
    return ("Terminal " if art == "Flug" else "Gleis ") + w


def _wert(x) -> str:
    """Ein Textfeld aus den KI-Daten: Listen werden zu „a, b“, Leerraum wird eingeebnet."""
    if isinstance(x, (list, tuple)):
        x = ", ".join(str(i).strip() for i in x if str(i or "").strip())
    return " ".join(str(x or "").split())


def echter_buchungscode(spalte, ki_json=None) -> str:
    """Buchungscode für den Kalender: der Wert im Beleg (so wie er gepflegt wurde), sonst der aus den KI-Daten.
    Eine interne Mail-Kennung („MAIL:…“) ist kein Buchungscode."""
    c = _wert(spalte)
    if c and not c.upper().startswith("MAIL:"):
        return c
    try:
        c2 = _wert((json.loads(ki_json or "{}") or {}).get("buchungscode"))
    except Exception:
        c2 = ""
    return "" if c2.upper().startswith("MAIL:") else c2


def _code_schluessel(code) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(code or "").upper())


def _name_schluessel(name) -> str:
    return " ".join(sorted(_namens_tokens(name)))


def _segment_ereignisse(beleg: dict, ankuenfte: list, probleme: list) -> list:
    try:
        ki = json.loads(beleg.get("ki_json") or "{}")
    except Exception:
        return []
    code = echter_buchungscode(beleg.get("buchungscode"), beleg.get("ki_json"))
    ticket = _wert(ki.get("ticketnummer"))
    reisender = beleg.get("reisender") or ki.get("reisender") or ""
    out = []
    for idx, s in enumerate(ki.get("segmente") or []):
        s = segment_korrigiert(s)            # Offsets aus den Koordinaten von Abflug- und Zielort
        art = beleg.get("transportart") or "Flug"
        if art == "Flug" and (_BAHN_WORT.search(str(s.get("transport_name") or "")) or segment_ist_zug(s, art)):
            art = "Bahn"                                     # Zug mit LH-Nummer in einem Flugbeleg (v3.75: je Segment)
        if art not in ("Flug", "Bahn"):
            continue
        nr = re.sub(r"\s+", "", str(s.get("transport_nummer") or "")).upper()
        marke = "Beleg #%s Segment %d" % (beleg.get("id"), idx + 1)
        d_ab = _datum(s.get("abreise_datum"))
        naiv_ab = _lokal(d_ab, s.get("abreise_zeit"))
        if not naiv_ab:
            probleme.append("%s (%s): Abreisedatum/-zeit fehlt – kein Termin." % (marke, nr or art))
            continue
        utc_ab, g1 = naiv_zu_utc(naiv_ab, s.get("abreise_utc_offset"))
        d_an = _datum(s.get("ankunft_datum"))
        naiv_an = _lokal(d_an or d_ab, s.get("ankunft_zeit"))
        utc_an, g2, an_bekannt = None, False, False
        if naiv_an:
            utc_an, g2 = naiv_zu_utc(naiv_an, s.get("ankunft_utc_offset"))
            if utc_an <= utc_ab:
                kandidat = utc_an + timedelta(days=1)       # Nachtflug/-zug ohne Folgetag
                if kandidat - utc_ab <= timedelta(hours=20):
                    utc_an, naiv_an = kandidat, naiv_an + timedelta(days=1)
                    an_bekannt = True
                else:
                    utc_an, naiv_an = None, None
            else:
                an_bekannt = True
            if an_bekannt and utc_offset_parsen(s.get("ankunft_utc_offset")) is not None:
                ankuenfte.append((naiv_an, s.get("ankunft_utc_offset")))
        if not an_bekannt:
            utc_an = utc_ab + timedelta(hours=2)
            naiv_an = None
        von, nach = s.get("von_ort") or s.get("von_iata") or "?", s.get("nach_ort") or s.get("nach_iata") or "?"
        schluessel = "%s|%s|%s" % (art.lower(), nr or ("%s-%s" % (von, nach)).upper(), d_ab.isoformat())
        out.append({
            "schluessel": schluessel, "art": art, "nummer": str(s.get("transport_nummer") or "").strip(),
            "gesellschaft": str(s.get("transport_name") or "").strip(),
            "klasse": str(s.get("klasse") or "").strip(), "sitz": str(s.get("sitzplatz") or "").strip(),
            "von_ort": s.get("von_ort") or "", "von_iata": s.get("von_iata") or "",
            "nach_ort": s.get("nach_ort") or "", "nach_iata": s.get("nach_iata") or "",
            "ab_term": str(s.get("abreise_terminal") or "").strip(),
            "an_term": str(s.get("ankunft_terminal") or "").strip(),
            "naiv_ab": naiv_ab, "naiv_an": naiv_an, "utc_ab": utc_ab, "utc_an": utc_an,
            "zeit_geschaetzt": bool(g1 or (an_bekannt and g2)),
            "reisender": reisender, "beleg_id": beleg.get("id"), "ganztag": False,
            "buchungscode": code, "ticketnummer": ticket,
        })
    return out


def _hotel_ort(name, adresse, ort) -> str:
    """Text für das Feld „Ort“: Hotelname und Adresse (so findet Google Maps das Hotel), sonst Name und Ort."""
    name, adresse, ort = (str(x or "").strip() for x in (name, adresse, ort))
    if adresse:
        text = adresse if (not name or name.lower() in adresse.lower()) else "%s, %s" % (name, adresse)
    else:
        text = name
    if ort and ort.lower() not in text.lower():
        text = ("%s, %s" % (text, ort)) if text else ort
    return text


def _karten_link(ort_text, lat, lon) -> str:
    """Link, der in Google Maps (und auf dem Handy in der Karten-App) das Hotel zeigt."""
    if ort_text:
        return "https://www.google.com/maps/search/?api=1&query=" + quote_plus(ort_text)
    try:
        return "https://www.google.com/maps/search/?api=1&query=%.6f,%.6f" % (float(lat), float(lon))
    except (TypeError, ValueError):
        return ""


def _uhrzeit(wert) -> str:
    m = re.match(r"^\s*(\d{1,2}):(\d{2})", str(wert or ""))
    return "%02d:%s" % (int(m.group(1)), m.group(2)) if m and int(m.group(1)) <= 23 and int(m.group(2)) <= 59 else ""


def _hotel_ereignisse(hotels: list, probleme: list) -> list:
    """Ein ganztägiger Eintrag je Hotelaufenthalt (Check-in-Tag bis Check-out-Tag)."""
    out = []
    for h in hotels:
        name = str(h.get("hotel_name") or h.get("anbieter") or "").strip()
        marke = "Beleg #%s (Hotel %s)" % (h.get("id"), name or "ohne Namen")
        d_in = _datum(h.get("hotel_checkin_datum")) or _datum(h.get("event_datum_von"))
        if not d_in:
            probleme.append("%s: Check-in-Datum fehlt – kein Termin." % marke)
            continue
        d_out = _datum(h.get("hotel_checkout_datum")) or _datum(h.get("event_datum_bis"))
        try:
            if not d_out and h.get("hotel_naechte"):
                d_out = d_in + timedelta(days=int(h["hotel_naechte"]))
        except (TypeError, ValueError):
            pass
        bis_bekannt = bool(d_out and d_out >= d_in)
        ort_text = _hotel_ort(name, h.get("hotel_adresse"), h.get("event_ort_von"))
        code = echter_buchungscode(h.get("buchungscode"), h.get("ki_json"))
        out.append({
            "schluessel": "hotel|%s" % d_in.isoformat(), "art": "Hotel", "nummer": name, "name": name,
            "adresse": str(h.get("hotel_adresse") or "").strip(), "ort_text": ort_text,
            "karte": _karten_link(ort_text, h.get("hotel_lat"), h.get("hotel_lon")),
            "checkin_zeit": _uhrzeit(h.get("hotel_checkin_zeit")), "checkout_zeit": _uhrzeit(h.get("hotel_checkout_zeit")),
            "naechte": (int(h["hotel_naechte"]) if str(h.get("hotel_naechte") or "").isdigit() else None),
            "buchungscode": code,
            "datum": d_in, "bis": d_out if bis_bekannt else d_in, "bis_bekannt": bis_bekannt,
            "ganztag": True, "utc_ab": None, "utc_an": None, "naiv_ab": None, "naiv_an": None,
            "zeit_geschaetzt": False, "reisender": h.get("reisender") or "", "beleg_id": h.get("id"),
        })
    return out


def _termin_ereignisse(termine: list, ankuenfte: list) -> list:
    out = []
    for t in termine:
        d = _datum(t.get("datum"))
        if not d:
            continue
        naiv = _lokal(d, t.get("uhrzeit_von"))
        ev = {"schluessel": "termin|%s" % t.get("id"), "art": "Termin", "titel": t.get("titel") or "Termin",
              "typ": t.get("typ") or "termin", "ort": t.get("ort") or "",
              "ansprechpartner": t.get("ansprechpartner") or "", "telefon": t.get("telefon") or "",
              "notiz": t.get("notiz") or "", "reisender": None, "beleg_id": None,
              "serie_id": str(t.get("serie_id") or "").strip(),
              "naiv_ab": naiv, "naiv_an": None, "zeit_geschaetzt": False}
        if naiv is None:
            ev.update({"ganztag": True, "datum": d, "utc_ab": None, "utc_an": None})
        else:
            naiv_bis = _lokal(d, t.get("uhrzeit_bis"))
            if naiv_bis is None or naiv_bis <= naiv:
                naiv_bis = naiv + timedelta(hours=1)
            offset = None
            if t.get("lat") is not None and t.get("lon") is not None:      # Zone des Termin-Ortes aus den Koordinaten
                offset = offset_aus_koordinaten(d, t.get("uhrzeit_von"), t.get("lat"), t.get("lon"))
            frueher = [a for a in ankuenfte if a[0] <= naiv]
            if offset is None and frueher:
                offset = max(frueher, key=lambda a: a[0])[1]
            utc_ab, geschaetzt = naiv_zu_utc(naiv, offset)
            utc_an, _ = naiv_zu_utc(naiv_bis, offset)
            land = str(t.get("land_code") or "").upper()
            ev.update({"ganztag": False, "utc_ab": utc_ab, "utc_an": utc_an, "naiv_an": naiv_bis,
                       "zeit_geschaetzt": bool(geschaetzt and land and land != "DE")})
        out.append(ev)
    einzel, serien = [], {}
    for ev in out:
        if ev["serie_id"]:
            serien.setdefault(ev["serie_id"], []).append(ev)
        else:
            einzel.append(ev)
    for sid, tage in serien.items():                         # mehrtägige Montage: eine Serie je serie_id
        einzel += _serie_zusammenfassen(sid, tage)
    return einzel


def _tag_datum(ev: dict) -> date:
    """Kalendertag eines Termins in Berliner Ortszeit (Grundlage der Serien-Wiederholung)."""
    return ev["datum"] if ev["ganztag"] else _utc_zu_berlin(ev["utc_ab"]).date()


def _utc_grenzen(ev: dict) -> tuple:
    if ev["ganztag"]:
        a = datetime(ev["datum"].year, ev["datum"].month, ev["datum"].day, tzinfo=timezone.utc)
        return a, a + timedelta(days=1)
    return ev["utc_ab"], ev["utc_an"]


def _serie_zusammenfassen(sid: str, tage: list) -> list:
    """Macht aus den Tagen einer Montage EIN Serien-Ereignis. Ein zweiter Termin am selben Kalendertag
    lässt sich in einer Tagesserie nicht abbilden und bleibt ein Einzeltermin."""
    tage = sorted(tage, key=lambda t: (_tag_datum(t), t["naiv_ab"] or datetime.min))
    belegt, serie, extra = set(), [], []
    for t in tage:
        d = _tag_datum(t)
        if d in belegt:
            extra.append(t)
        else:
            belegt.add(d)
            serie.append(t)
    grenzen = [_utc_grenzen(t) for t in serie]
    ev = {"schluessel": "serie|%s" % sid, "art": "Termin", "titel": serie[0]["titel"], "typ": serie[0]["typ"],
          "serie_id": sid, "serie_tage": serie, "reisender": None, "beleg_id": None, "ganztag": False,
          "datum": None, "naiv_ab": None, "naiv_an": None, "zeit_geschaetzt": False,
          "utc_ab": min(g[0] for g in grenzen), "utc_an": max(g[1] for g in grenzen)}
    return [ev] + extra


def _ort_zeile(art, ort, iata, zusatz) -> str:
    if art == "Flug":
        name = ort
        if iata and not re.search(r"\b%s\b" % re.escape(iata), str(ort), re.I):
            name = ("%s (%s)" % (ort, iata)) if ort else iata
        if name and not re.search(r"(?i)flughafen|airport", name):
            name = "Flughafen " + name
    else:
        name = ort or iata
    teile = [name] if name else []
    z = _zusatz(zusatz, art)
    if z:
        teile.append(z)
    return ", ".join(teile)


def _mit_kuerzel(reise: dict, text: str) -> str:
    """v3.68: Jeder Kalendertitel beginnt mit dem Reisekürzel (Reisecode, z. B. „26-004 · ✈ VB 1379 …“)."""
    code = str((reise or {}).get("code") or "").strip()
    return ("%s · %s" % (code, text)) if code else text


def _komponieren(ev: dict, reise: dict, klarname: str) -> dict:
    """Macht aus dem Ereignis die Texte für die Einladung."""
    reise_zeile = "Reise: %s – %s" % (reise.get("code"), reise.get("titel") or "")
    if ev["art"] in ("Flug", "Bahn"):
        flug = ev["art"] == "Flug"
        symbol = "✈" if flug else "🚆"
        bez = ev["nummer"] or ev["gesellschaft"] or ev["art"]
        von = ev["von_ort"] or ev["von_iata"] or "?"
        nach = ev["nach_ort"] or ev["nach_iata"] or "?"
        summary = _mit_kuerzel(reise, "%s %s %s → %s" % (symbol, bez, von, nach))
        ort_ab = _ort_zeile(ev["art"], ev["von_ort"], ev["von_iata"], ev["ab_term"])
        ort_an = _ort_zeile(ev["art"], ev["nach_ort"], ev["nach_iata"], ev["an_term"])
        kopf = [("Flug" if flug else "Zug") + " " + bez]
        if ev["gesellschaft"] and ev["gesellschaft"] not in bez:
            kopf.append(ev["gesellschaft"])
        if ev["klasse"]:
            kopf.append(ev["klasse"])
        z = [" · ".join(kopf),
             "%s: %s%s" % ("Abflug" if flug else "Abfahrt", _lokal_text(ev["naiv_ab"]),
                           (" – " + ort_ab) if ort_ab else ""),
             "Ankunft: %s%s" % (_lokal_text(ev["naiv_an"]), (" – " + ort_an) if ort_an else "")]
        if ev["sitz"]:
            z.append("Sitzplatz: " + ev["sitz"])
        if ev.get("buchungscode"):
            z.append("Buchungscode: " + ev["buchungscode"])
        if ev.get("ticketnummer"):
            z.append("Ticketnummer: " + ev["ticketnummer"])
        z.append("Reisender: " + (klarname or ev.get("reisender") or ""))
        z.append(reise_zeile)
        z.append("Alle Zeiten sind Ortszeit des jeweiligen Orts.")
        if ev["zeit_geschaetzt"]:
            z.append("Hinweis: Zeitzone im Beleg nicht erkannt – MEZ/MESZ angenommen.")
        z.append("Bei Änderungen der Buchung wird dieser Termin automatisch aktualisiert.")
        return {"summary": summary, "location": ort_ab, "description": "\n".join(z),
                "erinnerung": ERINNERUNG_MIN[ev["art"]]}
    if ev["art"] == "Hotel":
        z = ["Hotel: " + (ev["name"] or "–")]
        if ev["ort_text"]:
            z.append("Adresse: " + ev["ort_text"])
        # v3.60: Fehlt die Zeit im Beleg, gilt Check-in 16:00 / Check-out 10:00 (Ortszeit des Hotels).
        ci, ci_ang = hotel_zeit(ev["checkin_zeit"], HOTEL_CHECKIN_STANDARD)
        z.append("Check-in: %s ab %s%s" % (_datum_text(ev["datum"]), ci, " (Standardzeit, Ortszeit)" if ci_ang else ""))
        if ev["bis_bekannt"]:
            co, co_ang = hotel_zeit(ev["checkout_zeit"], HOTEL_CHECKOUT_STANDARD)
            z.append("Check-out: %s bis %s%s" % (_datum_text(ev["bis"]), co, " (Standardzeit, Ortszeit)" if co_ang else ""))
        if ev["naechte"]:
            z.append("Nächte: %d" % ev["naechte"])
        if ev["buchungscode"]:
            z.append("Buchungscode: " + ev["buchungscode"])
        if ev["karte"]:
            z.append("Karte: " + ev["karte"])
        z.append("Gast: " + (klarname or ev.get("reisender") or ""))
        z.append(reise_zeile)
        z.append("Bei Änderungen der Buchung wird dieser Termin automatisch aktualisiert.")
        return {"summary": _mit_kuerzel(reise, "🏨 " + (ev["name"] or "Hotel")), "location": ev["ort_text"], "description": "\n".join(z),
                "erinnerung": ERINNERUNG_MIN["Hotel"]}
    # manueller Termin
    summary = _mit_kuerzel(reise, "%s %s" % (_TERMIN_ICON.get(ev["typ"], "📌"), ev["titel"]))
    z = []
    if ev["naiv_ab"]:
        z.append("Zeit: %s – %s (Ortszeit)" % (_lokal_text(ev["naiv_ab"]), _lokal_text(ev["naiv_an"], False)))
    else:
        z.append("Ganztägig: %s" % ev["datum"].strftime("%d.%m.%Y"))
    if ev["ort"]:
        z.append("Ort: " + ev["ort"])
    if ev["ansprechpartner"]:
        z.append("Ansprechpartner: " + ev["ansprechpartner"])
    if ev["telefon"]:
        z.append("Telefon: " + ev["telefon"])
    if ev["notiz"]:
        z.append("Notiz: " + ev["notiz"])
    z.append(reise_zeile)
    if ev["zeit_geschaetzt"]:
        z.append("Hinweis: Zeitzone des Termins nicht bekannt – MEZ/MESZ angenommen.")
    return {"summary": summary, "location": ev["ort"], "description": "\n".join(z),
            "erinnerung": ERINNERUNG_MIN["Termin"]}


_ISO = "%Y-%m-%dT%H:%M:%S"


def _datum_text(d: date) -> str:
    return "%s %s" % (_WOCHENTAG[d.weekday()], d.strftime("%d.%m.%Y"))


def _zeit_zeile(t: dict) -> str:
    if t["ganztag"]:
        return "Ganztägig: %s" % t["datum"].strftime("%d.%m.%Y")
    return "Zeit: %s – %s (Ortszeit)" % (_lokal_text(t["naiv_ab"]), _lokal_text(t["naiv_an"], False))


def _serie_tag(t: dict, reise_zeile: str, reise: dict | None = None) -> dict:
    """Ein Tag der Serie: Berliner Zeiten für die Wiederholung, Texte ohne Zeitzeile."""
    rest = []
    for etikett, feld in (("Ort", "ort"), ("Ansprechpartner", "ansprechpartner"), ("Telefon", "telefon"),
                          ("Notiz", "notiz")):
        if t[feld]:
            rest.append("%s: %s" % (etikett, t[feld]))
    rest.append(reise_zeile)
    if t["zeit_geschaetzt"]:
        rest.append("Hinweis: Zeitzone des Termins nicht bekannt – MEZ/MESZ angenommen.")
    a = {"t": t, "datum": _tag_datum(t), "ganztag": bool(t["ganztag"]), "rest": rest,
         "summary": _mit_kuerzel(reise, "%s %s" % (_TERMIN_ICON.get(t["typ"], "📌"), t["titel"])), "location": t["ort"]}
    if a["ganztag"]:
        a.update(von=None, bis=None, dauer=0)
    else:
        a.update(von=_utc_zu_berlin(t["utc_ab"]), bis=_utc_zu_berlin(t["utc_an"]),
                 dauer=int((t["utc_an"] - t["utc_ab"]).total_seconds() // 60))
    a["muster"] = (a["ganztag"], a["von"].strftime("%H:%M") if a["von"] else "", a["dauer"],
                   a["summary"], a["location"], tuple(rest))
    return a


def _inhalt_serie(ev: dict, reise: dict, klarname: str) -> dict:
    """Einladungsinhalt einer Terminserie. Häufigster Tag = Haupttermin; abweichende Tage = Ausnahmen,
    Lücken = EXDATE. Alle Uhrzeiten in Berliner Ortszeit (bleibt über die Zeitumstellung gleich)."""
    reise_zeile = "Reise: %s – %s" % (reise.get("code"), reise.get("titel") or "")
    tage = sorted((_serie_tag(t, reise_zeile, reise) for t in ev["serie_tage"]), key=lambda a: a["datum"])
    zaehler = {}
    for a in tage:
        zaehler[a["muster"]] = zaehler.get(a["muster"], 0) + 1
    spitze = max(zaehler.values())                           # häufigster Tag = Haupttermin; bei Gleichstand der
    mitte = (len(tage) - 1) / 2                              # Tag, der am nächsten an der Mitte der Serie liegt
    muster = min((m for m in zaehler if zaehler[m] == spitze),
                 key=lambda m: min(abs(i - mitte) for i, a in enumerate(tage) if a["muster"] == m))
    mt = next(a for a in tage if a["muster"] == muster)
    erster, letzter = tage[0]["datum"], tage[-1]["datum"]
    spanne = (letzter - erster).days + 1
    vorhanden = {a["datum"] for a in tage}

    def instanz(d: date) -> str:                             # Beginn der Wiederholung am Tag d
        if mt["ganztag"]:
            return d.isoformat()
        return datetime.combine(d, mt["von"].time()).strftime(_ISO)

    if mt["ganztag"]:
        m_start, m_ende = erster.isoformat(), (erster + timedelta(days=1)).isoformat()
    else:
        s0 = datetime.combine(erster, mt["von"].time())
        m_start, m_ende = s0.strftime(_ISO), (s0 + timedelta(minutes=mt["dauer"])).strftime(_ISO)
    luecken = [erster + timedelta(days=i) for i in range(spanne) if (erster + timedelta(days=i)) not in vorhanden]

    if len(tage) > 1:
        zeitraum = "%s – %s (%d Tage)" % (_datum_text(erster), _datum_text(letzter), len(tage))
        start_text = "%s – %s, %d Tage" % (_datum_text(erster), _datum_text(letzter), len(tage))
    else:
        zeitraum = _datum_text(erster)
        start_text = _lokal_text(mt["t"]["naiv_ab"]) if mt["t"]["naiv_ab"] else erster.strftime("%d.%m.%Y")

    abweichungen, abw_zeilen = [], []
    for a in tage:
        if a["muster"] == muster:
            continue
        if a["ganztag"]:
            s1, e1 = a["datum"].isoformat(), (a["datum"] + timedelta(days=1)).isoformat()
            kurz = "ganztägig"
        else:
            s1, e1 = a["von"].strftime(_ISO), a["bis"].strftime(_ISO)
            kurz = "%s – %s" % (a["t"]["naiv_ab"].strftime("%H:%M"), a["t"]["naiv_an"].strftime("%H:%M"))
        if (a["summary"], a["location"], tuple(a["rest"])) != (mt["summary"], mt["location"], tuple(mt["rest"])):
            kurz += " (weitere Angaben abweichend)"
        abw_zeilen.append("%s: %s" % (_datum_text(a["datum"]), kurz))
        abweichungen.append({"id": instanz(a["datum"]), "ganztag": a["ganztag"], "start": s1, "ende": e1,
                             "summary": a["summary"], "location": a["location"],
                             "description": "\n".join([_zeit_zeile(a["t"])] + a["rest"] +
                                                      ["Teil der Terminserie %s" % zeitraum])})

    z = []
    if len(tage) > 1:
        z.append("Zeitraum: " + zeitraum)
        if mt["ganztag"]:
            z.append("Ganztägig")
        else:
            z.append("Zeit: täglich %s – %s (Ortszeit)" % (mt["t"]["naiv_ab"].strftime("%H:%M"),
                                                           mt["t"]["naiv_an"].strftime("%H:%M")))
    else:
        z.append(_zeit_zeile(mt["t"]))
    z += mt["rest"]
    if abw_zeilen:
        z.append("Abweichende Tage:")
        z += ["  " + x for x in abw_zeilen]
    if luecken:
        z.append("Kein Termin an: " + ", ".join(_datum_text(d) for d in luecken))
    return {"serie": True, "summary": mt["summary"], "location": mt["location"], "description": "\n".join(z),
            "erinnerung": ERINNERUNG_MIN["Termin"], "ganztag": bool(mt["ganztag"]), "start": m_start,
            "ende": m_ende, "anzahl": spanne, "ausnahmen": [instanz(d) for d in luecken],
            "abweichungen": abweichungen, "start_text": start_text, "tage": len(tage)}


def _inhalt(ev: dict, reise: dict, klarname: str) -> dict:
    """Vollständiger, speicherbarer Einladungsinhalt (auch für spätere Absage)."""
    if ev.get("serie_tage"):
        return _inhalt_serie(ev, reise, klarname)
    k = _komponieren(ev, reise, klarname)
    if ev["ganztag"]:
        letzter_tag = ev.get("bis") or ev["datum"]            # Hotel: Check-out-Tag gehört mit dazu
        start, ende = ev["datum"].isoformat(), (letzter_tag + timedelta(days=1)).isoformat()
    else:
        start, ende = _iso(ev["utc_ab"]), _iso(ev["utc_an"])
    if ev["naiv_ab"]:
        start_text = _lokal_text(ev["naiv_ab"])
    elif ev.get("bis") and ev["bis"] != ev["datum"]:
        start_text = "%s – %s" % (ev["datum"].strftime("%d.%m.%Y"), ev["bis"].strftime("%d.%m.%Y"))
    else:
        start_text = ev["datum"].strftime("%d.%m.%Y")
    k.update({"start": start, "ende": ende, "ganztag": bool(ev["ganztag"]), "start_text": start_text})
    return k


def _hash(inhalt: dict) -> str:
    return hashlib.sha256(json.dumps(inhalt, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:32]


# ── Datenbank ─────────────────────────────────────────────────────────────────
def _lade_teilnehmer(cur, code: str) -> list:
    P = ph()
    cur.execute("SELECT m.kuerzel, m.klarname, m.email, m.kalender_mail, m.aktiv "
                "FROM reise_mitarbeiter rm JOIN mitarbeiter m ON m.kuerzel = rm.kuerzel "
                "WHERE rm.reise_code=" + P + " ORDER BY m.kuerzel", (code,))
    out = []
    for r in cur.fetchall():
        aktiv = _g(r, "aktiv", 4)
        mail = (_g(r, "email", 2) or "").strip()
        out.append({"kuerzel": _g(r, "kuerzel", 0), "klarname": _g(r, "klarname", 1) or "",
                    "email": mail, "aktiv": True if aktiv is None else bool(aktiv),
                    "haken": bool(_g(r, "kalender_mail", 3)) and "@" in mail})
    return out


def _lade_soll(cur, code: str) -> dict | None:
    """Liefert {'reise','teilnehmer','soll': {(kuerzel,schluessel): ev},'probleme'} oder None."""
    P = ph()
    cur.execute("SELECT code, titel, abreise, rueckkehr, status FROM reisen WHERE code=" + P, (code,))
    r = cur.fetchone()
    if not r:
        return None
    reise = {"code": _g(r, "code", 0), "titel": _g(r, "titel", 1) or "",
             "abreise": _g(r, "abreise", 2), "rueckkehr": _g(r, "rueckkehr", 3)}
    teilnehmer = [t for t in _lade_teilnehmer(cur, code) if t["aktiv"]]
    if (_g(r, "status", 4) or "aktiv") != "aktiv":          # abgesagte/verschobene Reise: nichts mehr einladen,
        return {"reise": reise, "teilnehmer": teilnehmer, "soll": {}, "probleme": []}   # bestehende Einladungen werden abgesagt
    probleme, ankuenfte, ereignisse = [], [], []
    cur.execute("SELECT id, transportart, anbieter, reisender, ki_json, buchungscode FROM belege "
                "WHERE reise_code=" + P + " AND transportart IN ('Flug','Bahn') "
                "AND aenderung_status IS NULL ORDER BY id", (code,))
    flug_belege = [{"id": _g(b, "id", 0), "transportart": _g(b, "transportart", 1), "anbieter": _g(b, "anbieter", 2),
                    "reisender": _g(b, "reisender", 3), "ki_json": _g(b, "ki_json", 4),
                    "buchungscode": _g(b, "buchungscode", 5)} for b in cur.fetchall()]
    tickets = {}                                             # (Buchungscode, Reisender) -> Ticketnummer; auch aus Belegen ohne Segmente
    for beleg in flug_belege:                                # (z. B. Zahlungsbeleg mit Ticketnummer zur Buchungsbestätigung)
        try:
            ki = json.loads(beleg["ki_json"] or "{}") or {}
        except Exception:
            ki = {}
        t = _wert(ki.get("ticketnummer"))
        c = _code_schluessel(echter_buchungscode(beleg["buchungscode"], beleg["ki_json"]))
        n = _name_schluessel(beleg["reisender"] or ki.get("reisender"))
        if t and c and n:
            tickets.setdefault((c, n), t)
    for beleg in flug_belege:
        for ev in _segment_ereignisse(beleg, ankuenfte, probleme):
            if not ev.get("ticketnummer") and ev.get("buchungscode"):
                ev["ticketnummer"] = tickets.get((_code_schluessel(ev["buchungscode"]), _name_schluessel(ev["reisender"])), "")
            ereignisse.append(ev)
    hotel_spalten = ("id", "reisender", "anbieter", "buchungscode", "hotel_name", "hotel_adresse", "hotel_lat", "hotel_lon",
                     "hotel_checkin_datum", "hotel_checkin_zeit", "hotel_checkout_datum", "hotel_checkout_zeit",
                     "hotel_naechte", "event_ort_von", "event_datum_von", "event_datum_bis", "ki_json")
    cur.execute("SELECT " + ", ".join(hotel_spalten) + " FROM belege WHERE reise_code=" + P +
                " AND transportart='Hotel' AND aenderung_status IS NULL ORDER BY id", (code,))
    hotels = [{k: _g(h, k, i) for i, k in enumerate(hotel_spalten)} for h in cur.fetchall()]
    ereignisse += _hotel_ereignisse(hotels, probleme)
    cur.execute("SELECT id, datum, uhrzeit_von, uhrzeit_bis, titel, typ, ort, ansprechpartner, telefon, notiz, land_code, "
                "serie_id, lat, lon FROM termine WHERE reise_code=" + P + " ORDER BY datum, uhrzeit_von", (code,))
    termine = []
    for t in cur.fetchall():
        termine.append({k: _g(t, k, i) for i, k in enumerate(
            ("id", "datum", "uhrzeit_von", "uhrzeit_bis", "titel", "typ", "ort", "ansprechpartner",
             "telefon", "notiz", "land_code", "serie_id", "lat", "lon"))})
    ereignisse += _termin_ereignisse(termine, ankuenfte)

    haken = [t for t in teilnehmer if t["haken"]]
    soll = {}
    for ev in ereignisse:
        if ev["art"] == "Termin":
            empf = haken
        else:
            treffer = [t for t in teilnehmer if name_passt(ev["reisender"], t["klarname"])]
            if treffer:
                empf = [t for t in treffer if t["haken"]]
            elif not str(ev["reisender"] or "").strip() and len(teilnehmer) == 1:
                empf = haken
            else:
                empf = []
                if haken:
                    probleme.append("%s %s: Reisender „%s“ keinem Teilnehmer zuordenbar – nicht gesendet."
                                    % (ev["art"], ev["nummer"] or ev["schluessel"], ev["reisender"] or "unbekannt"))
        for t in empf:
            alt = soll.get((t["kuerzel"], ev["schluessel"]))
            if alt is None:
                soll[(t["kuerzel"], ev["schluessel"])] = dict(ev)
            else:                                           # Dublette aus 2. Beleg: Lücken füllen
                for f in ("sitz", "ab_term", "an_term", "klasse", "gesellschaft", "name", "adresse", "ort_text", "karte",
                          "checkin_zeit", "checkout_zeit", "naechte", "buchungscode", "ticketnummer"):
                    if not alt.get(f) and ev.get(f):
                        alt[f] = ev[f]
    return {"reise": reise, "teilnehmer": teilnehmer, "soll": soll, "probleme": probleme}


_ZEILEN_SPALTEN = ("kuerzel", "schluessel", "uid", "seq_nr", "status", "inhalt_hash", "titel", "start_text",
                   "daten", "offen_hash", "offen_seit", "gesendet_am", "empfaenger", "letzter_fehler")


def _lade_ist(cur, code: str) -> dict:
    cur.execute("SELECT " + ", ".join(_ZEILEN_SPALTEN) + " FROM kalender_versand WHERE reise_code=" + ph(), (code,))
    out = {}
    for r in cur.fetchall():
        z = {k: _g(r, k, i) for i, k in enumerate(_ZEILEN_SPALTEN)}
        z["seq_nr"] = -1 if z["seq_nr"] is None else int(z["seq_nr"])
        out[(z["kuerzel"], z["schluessel"])] = z
    return out


def _speichern(db, cur, code: str, z: dict) -> None:
    """UPDATE, falls vorhanden – sonst INSERT."""
    P = ph()
    felder = [c for c in _ZEILEN_SPALTEN if c not in ("kuerzel", "schluessel")]
    cur.execute("UPDATE kalender_versand SET " + ", ".join("%s=%s" % (c, P) for c in felder) +
                " WHERE reise_code=" + P + " AND kuerzel=" + P + " AND schluessel=" + P,
                tuple(z.get(c) for c in felder) + (code, z["kuerzel"], z["schluessel"]))
    if cur.rowcount == 0:
        cols = ["reise_code"] + list(_ZEILEN_SPALTEN)
        cur.execute("INSERT INTO kalender_versand (" + ", ".join(cols) + ") VALUES (" + ", ".join([P] * len(cols)) + ")",
                    (code,) + tuple(z.get(c) for c in _ZEILEN_SPALTEN))
    db.commit()


def _loeschen(db, cur, code: str, z: dict) -> None:
    P = ph()
    cur.execute("DELETE FROM kalender_versand WHERE reise_code=" + P + " AND kuerzel=" + P + " AND schluessel=" + P,
                (code, z["kuerzel"], z["schluessel"]))
    db.commit()


# ── Versand ───────────────────────────────────────────────────────────────────
def _uid(code: str, kuerzel: str, schluessel: str) -> str:
    h = hashlib.sha1(("%s|%s|%s" % (code, kuerzel, schluessel)).encode("utf-8")).hexdigest()[:16]
    return "rk-%s-%s-%s@%s" % (code, kuerzel, h, UID_DOMAIN)


# v3.73: Zeilen, die nur Textbausteine oder abgeleitete Angaben sind. Ändert sich nur so eine Zeile (z. B. nach einem
# App-Update), ist das für die Kollegen keine Änderung des Termins – es geht dann keine Aktualisierung raus.
_BAUSTEIN_ZEILEN = ("Reise:", "Alle Zeiten", "Bei Änderungen der Buchung", "Hinweis:", "Karte:",
                    "Teil der Terminserie")
# v3.83: Buchungscode und Ticketnummer stehen in neuen Einladungen und in jeder Aktualisierung. Kommen sie bei einem bereits
# gesendeten Eintrag nur dazu (z. B. nach einem App-Update oder weil die Nummer nachgetragen wurde), geht deswegen keine Mail raus.
# Ändert sich ein vorhandener Wert, ist das dagegen eine Änderung.
_NUR_NACHTRAG = ("Buchungscode", "Ticketnummer")
_ZEILE_LABEL = re.compile(r"^([A-Za-zÄÖÜäöüß][^:\n]{0,24}):\s+(.+)$")


def _kurz(wert, n: int = 110) -> str:
    t = "–" if wert in (None, "", [], {}) else (json.dumps(wert, ensure_ascii=False) if isinstance(wert, (list, dict)) else str(wert))
    t = " ".join(t.split())
    return t if len(t) <= n else t[:n - 1] + "…"


def _inhaltszeilen(text) -> list:
    """Zeilen der Beschreibung: Leerzeichen-Unterschiede eingeebnet, reine Textbausteine weggelassen."""
    out = []
    for z in str(text or "").split("\n"):
        s = " ".join(z.split())
        if s and not s.startswith(_BAUSTEIN_ZEILEN):
            out.append(s)
    return out


def _kern(a: str, b: str) -> tuple:
    """Kürzt zwei ähnliche Werte auf den geänderten Teil plus ein Wort Zusammenhang, damit man die Änderung sofort sieht:
    „Mi 18.11.2026, 06:20 – Cancún“ / „Mi 18.11.2026, 07:05 – Cancún“ wird zu „18.11.2026, 06:20“ / „18.11.2026, 07:05“."""
    ta, tb = a.split(), b.split()
    n = min(len(ta), len(tb))
    i = 0
    while i < n and ta[i] == tb[i]:
        i += 1
    j = 0
    while j < n - i and ta[len(ta) - 1 - j] == tb[len(tb) - 1 - j]:
        j += 1
    da, db = ta[i:len(ta) - j], tb[i:len(tb) - j]
    if not da or not db:                                     # nur eingefügt/entfallen: ganze Werte zeigen
        return a, b
    if i > 0:
        da, db = [ta[i - 1]] + da, [tb[i - 1]] + db
    return " ".join(da), " ".join(db)


def _zeitraum_text(inh: dict) -> str:
    """Lesbarer Zeitraum eines gespeicherten Einladungsinhalts (Berliner Zeit) – nur für den Notfall-Hinweis „Zeit“."""
    try:
        if inh.get("ganztag"):
            d0 = date.fromisoformat(str(inh["start"])[:10])
            d1 = date.fromisoformat(str(inh["ende"])[:10]) - timedelta(days=1)
            return d0.strftime("%d.%m.%Y") + ((" – " + d1.strftime("%d.%m.%Y")) if d1 > d0 else "")
        if inh.get("serie"):                                 # Serien-Zeiten stehen schon in Berliner Ortszeit
            s0, e0 = datetime.fromisoformat(str(inh["start"])[:19]), datetime.fromisoformat(str(inh["ende"])[:19])
            return "%s – %s" % (s0.strftime("%d.%m.%Y %H:%M"), e0.strftime("%H:%M"))
        return "%s – %s" % (_utc_zu_berlin_text(inh["start"]), _utc_zu_berlin_text(inh["ende"]))
    except Exception:
        return _kurz(inh.get("start"))


def _ohne_kuerzel(titel) -> str:
    """Titel ohne vorangestellte Reisenummer („26-030 · 🚆 541 …“ → „🚆 541 …“)."""
    return re.sub(r"^\s*\d{2}-\d{3,}\s*·\s*", "", str(titel or "")).strip()


def _art_aus_titel(titel) -> str | None:
    t = str(titel or "")
    if "🚆" in t:
        return "Zug"
    if "✈" in t:
        return "Flug"
    return None


def _art_neutral(wert) -> str:
    """Schreibt Flug und Zug gleich (Symbol, „Abflug/Abfahrt“, „Flug/Zug“, „Flughafen“, Flughafencode in Klammern), damit beim
    Wechsel Flug ↔ Zug nur echte Unterschiede (Zeit, Gleis, Sitz …) übrig bleiben und nicht fünf Folgezeilen für dieselbe Sache."""
    t = str(wert or "")
    t = t.replace("✈️", "").replace("✈", "").replace("🚆", "")
    t = re.sub(r"(?m)^Abflug:", "Abfahrt:", t)
    t = re.sub(r"(?m)^Flug ", "Zug ", t)
    t = re.sub(r"(?i)\bFlughafen\s+", "", t)
    t = re.sub(r"\s*\([A-Z]{3}\)", "", t)
    return "\n".join(" ".join(z.split()) for z in t.split("\n"))


def aenderungen_ermitteln(alt: dict | None, neu: dict) -> list:
    """Lesbare Liste dessen, was sich zwischen der zuletzt gesendeten und der neuen Einladung für die Kollegen geändert hat
    (z. B. „Abflug: 18.11.2026, 06:20 → 18.11.2026, 07:05“). LEER = nichts Inhaltliches (nur Textbausteine,
    Erinnerungszeit, Leerzeichen) – dann wird keine Aktualisierung gesendet."""
    if not alt:
        return []
    art_zeile = None
    a_art, n_art = _art_aus_titel(alt.get("summary")), _art_aus_titel(neu.get("summary"))
    if a_art and n_art and a_art != n_art:                   # v3.78: Flug ↔ Zug = EINE Zeile statt fünf Folgezeilen
        art_zeile = "Jetzt %s statt %s" % (n_art, a_art)
        alt = {**alt, **{k: _art_neutral(alt.get(k)) for k in ("summary", "description", "location")}}
        neu = {**neu, **{k: _art_neutral(neu.get(k)) for k in ("summary", "description", "location")}}
    out = []
    if _ohne_kuerzel(alt.get("summary")) != _ohne_kuerzel(neu.get("summary")):   # Reisenummer vorn (seit v3.68) zählt nicht
        out.append("Titel: %s → %s" % (_kurz(alt.get("summary")), _kurz(neu.get("summary"))))
    a_z, n_z = _inhaltszeilen(alt.get("description")), _inhaltszeilen(neu.get("description"))
    weg = [x for x in a_z if x not in n_z]
    neu_z = [x for x in n_z if x not in a_z]
    zeilen, offen, ohne_partner = [], list(neu_z), []
    for a in weg:                                            # gleiche Bezeichnung vorn („Abflug: …“) = dieselbe Angabe
        ma = _ZEILE_LABEL.match(a)
        partner = None
        if ma:
            for b in offen:
                mb = _ZEILE_LABEL.match(b)
                if mb and mb.group(1) == ma.group(1):
                    partner = b
                    break
        if partner is None:
            ohne_partner.append(a)
            continue
        offen.remove(partner)
        va, vb = _kern(ma.group(2), _ZEILE_LABEL.match(partner).group(2))
        zeilen.append("%s: %s → %s" % (ma.group(1), _kurz(va), _kurz(vb)))
    rest_weg = []
    for a in ohne_partner:
        ma = _ZEILE_LABEL.match(a)
        if ma:
            zeilen.append("%s: entfallen (%s)" % (ma.group(1), _kurz(ma.group(2))))
        else:
            rest_weg.append(a)
    rest_neu = []
    for b in offen:
        mb = _ZEILE_LABEL.match(b)
        if mb and mb.group(1) in _NUR_NACHTRAG:
            continue                                         # v3.83: nachgetragener Code ist allein keine Änderung (keine Mail)
        if mb:
            zeilen.append("%s: neu (%s)" % (mb.group(1), _kurz(mb.group(2))))
        else:
            rest_neu.append(b)
    for i in range(max(len(rest_weg), len(rest_neu))):
        a = rest_weg[i] if i < len(rest_weg) else None
        b = rest_neu[i] if i < len(rest_neu) else None
        if a is not None and b is not None:
            zeilen.append("Text: „%s“ → „%s“" % (_kurz(a), _kurz(b)))
        elif a is not None:
            zeilen.append("Text: entfallen „%s“" % _kurz(a))
        else:
            zeilen.append("Text: neu „%s“" % _kurz(b))
    out += zeilen
    if not zeilen:                                           # Notfall: Änderung steckt nicht im Text
        if alt.get("location") != neu.get("location"):
            out.append("Ort: %s → %s" % (_kurz(alt.get("location")), _kurz(neu.get("location"))))
        if (alt.get("start"), alt.get("ende"), bool(alt.get("ganztag"))) != (neu.get("start"), neu.get("ende"), bool(neu.get("ganztag"))):
            out.append("Zeit: %s → %s%s" % (_zeitraum_text(alt), _zeitraum_text(neu),
                                           "" if (neu.get("ganztag") or neu.get("serie")) else " (Berliner Zeit)"))
        elif any(alt.get(k) != neu.get(k) for k in ("serie", "anzahl", "tage", "ausnahmen", "abweichungen")):
            out.append("Serie: einzelne Tage geändert")
    if art_zeile:
        out.insert(0, art_zeile + (" – Zeiten unverändert" if not out else ""))
    return out


def _betreff_zusatz(aenderungen: list) -> str:
    """„ (Abflug, Sitzplatz)“ – nennt im Betreff, was sich geändert hat."""
    labels = []
    for x in aenderungen:
        m = re.match(r"^([^:]{1,25}):", x)
        label = m.group(1).strip() if m else "Änderung"
        mw = re.match(r"^Jetzt (Zug|Flug) statt", x)
        if mw:
            label = "jetzt " + mw.group(1)
        if label not in labels:
            labels.append(label)
    return (" (%s%s)" % (", ".join(labels[:3]), ", …" if len(labels) > 3 else "")) if labels else ""


def _ist_vorbei(ev: dict, jetzt: datetime) -> bool:
    """Termin/Flug/Aufenthalt ist zu Ende – daran ändert eine Einladung nichts mehr."""
    if ev.get("ganztag"):
        return (ev.get("bis") or ev["datum"]) < jetzt.date()
    ende = ev.get("utc_an") or ev.get("utc_ab")
    return bool(ende) and ende < jetzt


def _sende_einladung(person: dict, reise: dict, z: dict, inhalt: dict, sequence: int, methode: str,
                     aktualisierung: bool, aenderungen: list | None = None, jetzt: datetime | None = None) -> dict:
    org_mail, org_name = _absender()
    ziel = person["email"]
    serie = bool(inhalt.get("serie"))
    ics_inhalt = inhalt                                      # v3.73: Änderung steht oben im Kalendereintrag selbst
    if methode != "CANCEL" and aktualisierung and aenderungen:
        stempel = _utc_zu_berlin(jetzt or _jetzt_utc()).strftime("%d.%m. %H:%M")
        notiz = "ÄNDERUNG vom %s Uhr:\n%s\n----------" % (stempel, "\n".join("• " + x for x in aenderungen[:12]))
        ics_inhalt = {**inhalt, "description": notiz + "\n\n" + str(inhalt["description"] or "")}
    if serie:
        ics = ics_serie_erzeugen(uid=z["uid"], sequence=sequence, methode=methode, inhalt=ics_inhalt,
                                 organisator_mail=org_mail, organisator_name=org_name,
                                 teilnehmer_mail=ziel, teilnehmer_name=person["klarname"])
    else:
        if inhalt["ganztag"]:
            start, ende = date.fromisoformat(inhalt["start"]), date.fromisoformat(inhalt["ende"])
        else:
            start, ende = _iso_lesen(inhalt["start"]), _iso_lesen(inhalt["ende"])
        ics = ics_erzeugen(uid=z["uid"], sequence=sequence, methode=methode, summary=inhalt["summary"],
                           start=start, ende=ende, ganztag=inhalt["ganztag"], location=inhalt["location"],
                           description=ics_inhalt["description"], erinnerung_min=inhalt["erinnerung"],
                           organisator_mail=org_mail, organisator_name=org_name,
                           teilnehmer_mail=ziel, teilnehmer_name=person["klarname"])
    vorname = (person["klarname"].split() or [""])[0]
    betreff = "%s (%s)" % (inhalt["summary"], inhalt["start_text"])
    wort = "Terminserie" if (serie and inhalt.get("tage", 1) > 1) else "Termin"
    if methode == "CANCEL":
        betreff = "Abgesagt: " + betreff
        kopf = "%s zur Reise %s entfällt (Buchung geändert oder storniert):" % (
            "diese Terminserie" if wort == "Terminserie" else "dieser Termin", reise["code"])
        fuss = "Sie wird in Outlook automatisch entfernt." if wort == "Terminserie" else "Er wird in Outlook automatisch entfernt."
    elif aktualisierung:
        betreff = "Aktualisiert%s: %s" % (_betreff_zusatz(aenderungen or []), betreff)
        kopf = "%s zur Reise %s wurde aktualisiert:" % (
            "deine Terminserie" if wort == "Terminserie" else "dein Termin", reise["code"])
        if aenderungen:
            kopf += "\n\nWas sich geändert hat:\n" + "\n".join("• " + x for x in aenderungen[:12])
        fuss = "Bitte in Outlook die Aktualisierung annehmen."
    else:
        kopf = ("hier deine Terminserie zur Reise %s (ein Eintrag für alle Tage):" % reise["code"]) if wort == "Terminserie" \
            else "hier dein Kalendereintrag zur Reise %s:" % reise["code"]
        fuss = "Bitte in Outlook annehmen. Bei Änderungen der Buchung wird der Termin automatisch aktualisiert."
    beschreibung = str(inhalt["description"] or "")
    if aktualisierung and methode != "CANCEL":               # v3.78: in der Aktualisierungs-Mail ist der Satz überflüssig
        beschreibung = "\n".join(z for z in beschreibung.split("\n") if not z.startswith("Bei Änderungen der Buchung"))
    text = "Hallo %s,\n\n%s\n\n%s\n\n%s\n\n%s\n\nViele Grüße" % (
        vorname, kopf, inhalt["summary"], beschreibung, fuss)
    return sende_mail(ziel, betreff, text, ics=ics, ics_methode=methode)


def _ruhe_vorbei(db, cur, code, z, ziel_hash, jetzt, sofort) -> bool:
    """Merkt sich die Änderung; True, wenn sie lange genug unverändert besteht."""
    if sofort:
        return True
    if z.get("offen_hash") != ziel_hash:
        z["offen_hash"], z["offen_seit"] = ziel_hash, _iso(jetzt)
        _speichern(db, cur, code, z)
    seit = _iso_lesen(z.get("offen_seit"))
    return RUHE_SEKUNDEN <= 0 or (seit is not None and (jetzt - seit).total_seconds() >= RUHE_SEKUNDEN)


def _art_wechsel_umhaengen(db, cur, code: str, ist: dict, soll: dict) -> None:
    """v3.75: Wird aus einem Flug ein Zug (oder umgekehrt), ändert sich der Schlüssel („flug|LH3460|…“ → „bahn|LH3460|…“).
    Statt Absage + neuer Einladung wird der bestehende Eintrag (gleiche UID) auf den neuen Schlüssel umgehängt und danach
    ganz normal aktualisiert (bzw. still nachgezogen, wenn er schon vorbei ist)."""
    P = ph()
    tausch = {"flug": "bahn", "bahn": "flug"}
    for (kz, key) in sorted(soll, key=lambda k: (k[0], str(k[1]))):
        art, _, rest = str(key).partition("|")
        if art not in tausch or (kz, key) in ist:
            continue
        alt_key = "%s|%s" % (tausch[art], rest)
        z = ist.get((kz, alt_key))
        if not z or (kz, alt_key) in soll or z["status"] != "aktiv":
            continue
        cur.execute("UPDATE kalender_versand SET schluessel=" + P + " WHERE reise_code=" + P + " AND kuerzel=" + P +
                    " AND schluessel=" + P, (key, code, kz, alt_key))
        db.commit()
        del ist[(kz, alt_key)]
        z["schluessel"] = key
        ist[(kz, key)] = z


def _reise_abgleichen(db, cur, code: str, sofort: bool, jetzt: datetime, erg: dict) -> None:
    if erg.get("abbruch"):                                   # Mailserver war in diesem Lauf nicht erreichbar
        return
    if not any(t["haken"] and t["aktiv"] for t in _lade_teilnehmer(cur, code)):
        return                                               # niemand mit Haken: nichts zu tun
    daten = _lade_soll(cur, code)
    if not daten:
        return
    reise, teilnehmer, soll = daten["reise"], daten["teilnehmer"], daten["soll"]
    erg["probleme"] += ["%s: %s" % (code, p) for p in daten["probleme"]]
    personen = {t["kuerzel"]: t for t in teilnehmer if t["haken"]}
    if not personen:
        return
    ist = _lade_ist(cur, code)
    _art_wechsel_umhaengen(db, cur, code, ist, soll)

    for (kz, key), ev in sorted(soll.items(), key=lambda kv: (kv[0][0], str(kv[0][1]))):
        person = personen[kz]
        inhalt = _inhalt(ev, reise, person["klarname"])
        h = _hash(inhalt)
        z = ist.get((kz, key))
        if z and z["status"] == "aktiv" and z["inhalt_hash"] == h:
            if z.get("offen_hash"):                          # Änderung wurde zurückgenommen
                z["offen_hash"], z["offen_seit"] = None, None
                _speichern(db, cur, code, z)
            continue
        if z and z["status"] == "aktiv" and _ist_vorbei(ev, jetzt):
            # v3.68: Ein Eintrag, der schon zu Ende ist (gelandet, ausgecheckt), wird nicht mehr aktualisiert –
            # der Stand wird nur still nachgezogen, damit keine Mail für Vergangenes rausgeht.
            z.update({"inhalt_hash": h, "daten": json.dumps(inhalt, ensure_ascii=False), "offen_hash": None,
                      "offen_seit": None, "titel": inhalt["summary"], "start_text": inhalt["start_text"]})
            _speichern(db, cur, code, z)
            continue
        if (z is None or z["status"] == "wartend") and _ist_vorbei(ev, jetzt):
            continue                                         # Vergangenes nicht (neu) einladen
        if z and z["status"] == "aktiv" and z.get("daten"):
            # v3.73: Unterscheidet sich der Inhalt nur in Textbausteinen, Erinnerungszeit oder Leerzeichen (z. B. nach
            # einem App-Update), ist das für die Kollegen keine Änderung: Stand still nachziehen, keine Mail.
            try:
                alt_inhalt = json.loads(z["daten"])
            except Exception:
                alt_inhalt = None
            if alt_inhalt and not aenderungen_ermitteln(alt_inhalt, inhalt):
                z.update({"inhalt_hash": h, "daten": json.dumps(inhalt, ensure_ascii=False), "offen_hash": None,
                          "offen_seit": None, "titel": inhalt["summary"], "start_text": inhalt["start_text"]})
                _speichern(db, cur, code, z)
                erg["still"] = erg.get("still", 0) + 1
                continue
        if z is None:
            z = {"kuerzel": kz, "schluessel": key, "uid": _uid(code, kz, key), "seq_nr": -1,
                 "status": "wartend", "inhalt_hash": None, "daten": None, "offen_hash": None,
                 "offen_seit": None, "gesendet_am": None, "empfaenger": person["email"], "letzter_fehler": None}
        z["titel"], z["start_text"] = inhalt["summary"], inhalt["start_text"]
        if not _ruhe_vorbei(db, cur, code, z, h, jetzt, sofort):
            erg["wartend"] += 1
            continue
        seq = z["seq_nr"] + 1
        aktualisierung = (z["status"] == "aktiv")
        aenderungen = []
        if aktualisierung and z.get("daten"):
            try:
                aenderungen = aenderungen_ermitteln(json.loads(z["daten"]), inhalt)
            except Exception:
                aenderungen = []
        res = _sende_einladung(person, reise, z, inhalt, seq, "REQUEST", aktualisierung, aenderungen, jetzt)
        if res.get("ok"):
            if aktualisierung:
                erg.setdefault("aenderungen", []).append("%s/%s %s: %s" % (code, kz, inhalt["summary"], "; ".join(aenderungen) or "keine lesbare Änderung"))
            z.update({"seq_nr": seq, "status": "aktiv", "inhalt_hash": h, "daten": json.dumps(inhalt, ensure_ascii=False),
                      "offen_hash": None, "offen_seit": None, "gesendet_am": _iso(_jetzt_utc()),
                      "empfaenger": person["email"], "letzter_fehler": None})
            erg["aktualisiert" if aktualisierung else "gesendet"] += 1
        else:
            z["letzter_fehler"] = str(res.get("fehler") or "unbekannter Fehler")[:300]
            erg["fehler"].append("%s/%s %s: %s" % (code, kz, inhalt["summary"], z["letzter_fehler"]))
            if res.get("verbindung"):
                erg["abbruch"] = True
        _speichern(db, cur, code, z)
        if erg["abbruch"]:
            return

    for (kz, key), z in list(ist.items()):
        if kz not in personen or (kz, key) in soll:
            continue
        if z["status"] == "wartend":                          # nie gesendet und schon wieder weg
            _loeschen(db, cur, code, z)
            continue
        if z["status"] != "aktiv" or not z.get("daten"):
            continue
        if not _ruhe_vorbei(db, cur, code, z, "__abgesagt__", jetzt, sofort):
            erg["wartend"] += 1
            continue
        person = personen[kz]
        inhalt = json.loads(z["daten"])
        seq = z["seq_nr"] + 1
        res = _sende_einladung(person, reise, z, inhalt, seq, "CANCEL", False)
        if res.get("ok"):
            z.update({"seq_nr": seq, "status": "storniert", "inhalt_hash": None, "offen_hash": None,
                      "offen_seit": None, "gesendet_am": _iso(_jetzt_utc()), "letzter_fehler": None})
            erg["abgesagt"] += 1
        else:
            z["letzter_fehler"] = str(res.get("fehler") or "unbekannter Fehler")[:300]
            erg["fehler"].append("%s/%s Absage %s: %s" % (code, kz, z.get("titel"), z["letzter_fehler"]))
            if res.get("verbindung"):
                erg["abbruch"] = True
        _speichern(db, cur, code, z)
        if erg["abbruch"]:
            return


def kalender_abgleich(reise_code: str | None = None, sofort: bool = False, jetzt: datetime | None = None) -> dict:
    """Gleicht SOLL (Segmente/Termine) und IST (bereits gesendet) ab und verschickt nur Änderungen.
    reise_code=None: alle Reisen, die noch nicht beendet sind (für den Cron-Aufruf)."""
    jetzt = jetzt or _jetzt_utc()
    erg = {"reisen": 0, "gesendet": 0, "aktualisiert": 0, "abgesagt": 0, "wartend": 0, "still": 0,
           "fehler": [], "probleme": [], "abbruch": False}
    db = get_db()
    cur = db.cursor()
    gesperrt = False
    try:
        if is_postgres():
            cur.execute("SELECT pg_try_advisory_lock(%s)" % _LOCK_ID)
            if not cur.fetchone()[0]:
                return {**erg, "uebersprungen": "läuft bereits"}
            gesperrt = True
        P = ph()
        if reise_code:
            cur.execute("SELECT code FROM reisen WHERE code=" + P, (reise_code.upper(),))
        else:
            cur.execute("SELECT code FROM reisen WHERE rueckkehr >= " + P + " ORDER BY abreise",
                        (jetzt.date().isoformat(),))
        codes = [_g(r, "code", 0) for r in cur.fetchall()]
        with mod_mail.smtp_sitzung():                        # alle Einladungen über eine Mail-Verbindung
            for code in codes:
                try:
                    _reise_abgleichen(db, cur, code, sofort, jetzt, erg)
                    erg["reisen"] += 1
                except Exception as e:                       # eine Reise darf die anderen nicht blockieren
                    try:
                        db.rollback()
                    except Exception:
                        pass
                    erg["fehler"].append("%s: %s" % (code, e))
        return erg
    finally:
        try:
            if gesperrt:
                cur.execute("SELECT pg_advisory_unlock(%s)" % _LOCK_ID)
        except Exception:
            pass
        cur.close()
        db.close()


# ── Übersicht für die Oberfläche ──────────────────────────────────────────────
def kalender_uebersicht(reise_code: str) -> dict | None:
    """Lesender Überblick: Teilnehmer mit/ohne Haken und pro Person/Termin der Versandstatus."""
    code = reise_code.upper()
    db = get_db()
    cur = db.cursor()
    try:
        daten = _lade_soll(cur, code)
        if not daten:
            return None
        ist = _lade_ist(cur, code)
    finally:
        cur.close()
        db.close()
    reise, soll = daten["reise"], daten["soll"]
    namen = {t["kuerzel"]: t["klarname"] for t in daten["teilnehmer"]}
    zeilen = []
    for (kz, key), ev in soll.items():
        inhalt = _inhalt(ev, reise, namen.get(kz, ""))
        z = ist.get((kz, key))
        if z and z["status"] == "aktiv" and z["inhalt_hash"] == _hash(inhalt):
            status = "✔ gesendet (Version %d)" % (z["seq_nr"] + 1)
        elif z and z["status"] == "aktiv":
            status = "⏳ Änderung wartet auf Versand"
        else:
            status = "⏳ noch nicht gesendet"
        zeilen.append({"kuerzel": kz, "name": namen.get(kz, kz), "titel": inhalt["summary"],
                       "start": inhalt["start_text"], "sortierung": inhalt["start"], "status": status,
                       "gesendet_am": _utc_zu_berlin_text(z["gesendet_am"]) if z else "",
                       "fehler": (z or {}).get("letzter_fehler") or ""})
    for (kz, key), z in ist.items():
        if (kz, key) in soll or kz not in namen:
            continue
        if z["status"] == "aktiv":
            status = "⏳ Absage wartet auf Versand"
        elif z["status"] == "storniert":
            status = "✖ abgesagt"
        else:
            continue
        zeilen.append({"kuerzel": kz, "name": namen.get(kz, kz), "titel": z.get("titel") or key,
                       "start": z.get("start_text") or "", "sortierung": "", "status": status,
                       "gesendet_am": _utc_zu_berlin_text(z["gesendet_am"]), "fehler": z.get("letzter_fehler") or ""})
    zeilen.sort(key=lambda x: (x["name"], x["sortierung"] or "9", x["titel"]))
    return {"reise": reise, "teilnehmer": daten["teilnehmer"], "zeilen": zeilen, "probleme": daten["probleme"]}
