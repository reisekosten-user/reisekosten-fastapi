"""
mod_flugalert.py – Flug-/Bahn-Statusüberwachung (Verspätung, Ausfall, Gate-Änderung)

Datenquellen:
  - Flüge: AeroDataBox (via RapidAPI oder API.market) – Env: AERODATABOX_API_KEY, AERODATABOX_HOST
  - Bahn:  v6.db.transport.rest (kostenlose Community-Schnittstelle auf Basis der
           offiziellen HAFAS-Auskunft der Deutschen Bahn, kein API-Key nötig)
"""
from __future__ import annotations
import os, json, re, httpx
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from mod_db import get_db, ph, is_postgres
from mod_mail import sende_mail
from mod_zeit import segment_zeit_zu_utc, segment_korrigiert

AERODATABOX_API_KEY = os.getenv("AERODATABOX_API_KEY", "")
AERODATABOX_HOST = os.getenv("AERODATABOX_HOST", "aerodatabox.p.rapidapi.com")
# Offizielle DB-Timetables-API (IRIS) statt der inoffiziellen db.transport.rest-
# Community-Schnittstelle – die DB hat ihre alte HAFAS-Anbindung, auf der
# db.transport.rest beruhte, dauerhaft abgeschaltet (siehe github.com/
# derhuerst/db-rest: "DB HAFAS API is currently not available ... shut off
# permanently"), was dort zu häufigen 503-Fehlern führte.
DB_TIMETABLES_CLIENT_ID = os.getenv("DB_TIMETABLES_CLIENT_ID", "")
DB_TIMETABLES_API_KEY = os.getenv("DB_TIMETABLES_API_KEY", "")
DB_TIMETABLES_BASE = "https://apis.deutschebahn.com/db-api-marketplace/apis/timetables/v1"
DB_STADA_BASE = "https://apis.deutschebahn.com/db-api-marketplace/apis/station-data/v2"
# Nachfolger der Timetables-API (Abschaltung der alten voraussichtlich Mitte 2027). Gleiche Zugangsdaten, solange das
# OpenBoards-Abo zur selben Marketplace-Anwendung gehört.
DB_OPENBOARDS_BASE = "https://apis.deutschebahn.com/db-api-marketplace/apis/open-boards/v1"

CRON_SECRET = os.getenv("CRON_SECRET", "")

BERLIN_TZ = ZoneInfo("Europe/Berlin")


def jetzt_lokal() -> datetime:
    """
    Aktuelle Zeit in Europe/Berlin, als naives datetime (ohne tzinfo) – damit sie
    direkt mit den auf Belegen gedruckten lokalen Uhrzeiten vergleichbar ist.
    Render-Server laufen meist in UTC; ohne diese Umrechnung würde "Stunden bis
    Abreise" um 1-2 Stunden falsch berechnet.
    """
    return datetime.now(BERLIN_TZ).replace(tzinfo=None)


# ── Checkpoint-Schema ──────────────────────────────────────────────────────────
# Statt eines laufenden Intervalls werden feste Zeitpunkte relativ zur
# GEPLANTEN Abreise/Ankunft geprüft:
#   4h / 3h / 2h / 1h / 30min / 15min VOR der geplanten Abreise
#   + bei erkannter Verspätung zusätzlich 15min VOR der NEUEN erwarteten Abreise
#   + WÄHREND des Flugs (zwischen Abreise und Ankunft-30min): kein Check
#   + 30min VOR der erwarteten Landung (inkl. bekannter Verspätung)
#   + nach der Landung: kein Check mehr

CHECKPOINTS_VOR_ABREISE = [timedelta(hours=4), timedelta(hours=3), timedelta(hours=2),
                           timedelta(hours=1), timedelta(minutes=30), timedelta(minutes=15)]
CHECKPOINT_VOR_ANKUNFT = timedelta(minutes=30)
VERSPAETUNGS_ALARM_SCHWELLE_MIN = 15
MINDESTABSTAND_MINUTEN = 10  # harte Sperre, siehe segment_check_faellig
VERSPAETUNG_TAKT_MINUTEN = 30  # v3.67: bei Verspätung >= Alarmschwelle: Abstand zwischen geplanter und neuer Abreise
FEHLER_SPERRE_MINUTEN = 20     # v3.67: nach einem API-Fehler dieselbe Abfrage so lange nicht wiederholen


def _verspaetungs_stufe(alt_status: dict | None) -> int:
    """Bekannte Verspätung in Stufen zu 15 Minuten; unter der Alarmschwelle (15 Min) = 0.
    Die Stufen verhindern, dass sich Prüfzeitpunkte bei jeder kleinen Änderung der Schätzung verschieben."""
    try:
        v = int((alt_status or {}).get("verspaetung_minuten") or 0)
    except (TypeError, ValueError):
        v = 0
    if v < VERSPAETUNGS_ALARM_SCHWELLE_MIN:
        return 0
    return (v // 15) * 15


def _checkpoints_fuer_segment(seg: dict, alt_status: dict | None) -> list:
    """Prüf-Zeitpunkte für ein Segment – genau der dokumentierte Plan:
    4h/3h/2h/1h/30min/15min vor der geplanten Abreise; bei erkannter Verspätung (ab Alarmschwelle) zusätzlich
    15 Min vor der NEUEN erwarteten Abreise; 30 Min vor der erwarteten Landung."""
    dt_ab = seg["dt_ab"]; dt_an = seg["dt_an"]
    stufe = timedelta(minutes=_verspaetungs_stufe(alt_status))
    punkte = [dt_ab - td for td in CHECKPOINTS_VOR_ABREISE]
    if stufe:
        punkte.append(dt_ab + stufe - timedelta(minutes=15))
    punkte.append(dt_an + stufe - CHECKPOINT_VOR_ANKUNFT)
    return sorted(punkte)


def segment_check_faellig(seg: dict, jetzt: datetime, alt_status: dict | None) -> bool:
    """
    True, wenn ein Check fällig ist.

    v3.67: Entspricht jetzt dem dokumentierten Prüfplan. Früher löste JEDE gemeldete Verspätung (auch 1 Minute)
    einen 10-Minuten-Takt aus, der bis zu 3 Stunden nach der Ankunft lief – auch während des Flugs. Das kostete bis zu
    45 statt 7 Abfragen pro Flug und verbrauchte das Kontingent der Flug-API.

    - Feste Checkpoints (siehe _checkpoints_fuer_segment), jeder höchstens EINMAL; Mindestabstand zum letzten Check.
    - Einzige Ausnahme: Bei einer Verspätung ab der Alarmschwelle (15 Min) wird zwischen geplanter und neuer
      erwarteter Abreise alle VERSPAETUNG_TAKT_MINUTEN nachgesehen (dort liegt sonst kein Checkpoint).
    - Während des Flugs/der Fahrt gibt es keine Checks, nach der Landung auch nicht mehr.
    """
    letzter_check = alt_status.get("letzter_check_am") if alt_status else None
    if isinstance(letzter_check, str):
        try: letzter_check = datetime.fromisoformat(letzter_check[:19])
        except Exception: letzter_check = None

    minuten_seit_check = None
    if letzter_check is not None:
        minuten_seit_check = (jetzt - letzter_check).total_seconds() / 60
        if minuten_seit_check < MINDESTABSTAND_MINUTEN:
            return False

    stufe = _verspaetungs_stufe(alt_status)
    if stufe and seg["dt_ab"] <= jetzt <= seg["dt_ab"] + timedelta(minutes=stufe + 15):
        if minuten_seit_check is None or minuten_seit_check >= VERSPAETUNG_TAKT_MINUTEN:
            return True

    for p in _checkpoints_fuer_segment(seg, alt_status):
        if p <= jetzt and (letzter_check is None or letzter_check < p):
            return True
    return False


# ── Konfiguration (nur noch informativ – Zeitpunkte oben sind fest codiert) ────

def konfiguration_laden() -> dict:
    """Für die Anzeige auf der Einstellungsseite – das Schema selbst ist fest."""
    return {"checkpoints": ["4h", "3h", "2h", "1h", "30min", "15min"],
            "verspaetung_alarm_ab_min": VERSPAETUNGS_ALARM_SCHWELLE_MIN}


# ── Externe APIs ───────────────────────────────────────────────────────────────

def flugstatus_abrufen(transport_nummer: str, abreise_datum: date) -> dict:
    """Fragt AeroDataBox nach dem aktuellen Status eines Fluges ab."""
    if not AERODATABOX_API_KEY:
        return {"fehler": "AERODATABOX_API_KEY nicht konfiguriert"}
    try:
        nummer = transport_nummer.replace(" ", "")
        url = f"https://{AERODATABOX_HOST}/flights/number/{nummer}/{abreise_datum.isoformat()}"
        resp = httpx.get(url, headers={
            "X-RapidAPI-Key": AERODATABOX_API_KEY,
            "X-RapidAPI-Host": AERODATABOX_HOST,
        }, timeout=20)
        resp.raise_for_status()
        daten = resp.json()
        flug = daten[0] if isinstance(daten, list) and daten else daten
        if not flug:
            return {"fehler": "Kein Flug gefunden"}
        abflug = flug.get("departure", {})
        ankunft = flug.get("arrival", {})
        status = flug.get("status", "Unbekannt")
        # WICHTIG: Verspätung aus der ANKUNFTSZEIT berechnen, nicht der
        # Abflugzeit – für Reisende zählt, wann sie tatsächlich ankommen.
        # Ein Flug kann verspätet abheben und trotzdem pünktlich oder sogar
        # früher landen (Rückenwind, kürzere Route) und umgekehrt.
        verspaetung = None
        geplant = ankunft.get("scheduledTime", {}).get("local")
        revidiert = ankunft.get("revisedTime", {}).get("local")
        if not (geplant and revidiert):
            # Rückfall auf Abflugzeit, falls keine Ankunftsdaten verfügbar
            # sind (z.B. weit vor Abflug, AeroDataBox liefert dann oft nur
            # die Abflugseite)
            geplant = abflug.get("scheduledTime", {}).get("local")
            revidiert = abflug.get("revisedTime", {}).get("local")
        if geplant and revidiert:
            try:
                t1 = datetime.fromisoformat(geplant[:19])
                t2 = datetime.fromisoformat(revidiert[:19])
                verspaetung = int((t2 - t1).total_seconds() / 60)
            except Exception:
                pass
        return {
            "status": status,
            "verspaetung_minuten": verspaetung,
            "gate": abflug.get("gate"),
            "terminal": abflug.get("terminal"),
            "rohdaten": json.dumps(flug, ensure_ascii=False)[:4000],
        }
    except Exception as e:
        return {"fehler": str(e)}


def _db_headers() -> dict:
    return {"DB-Client-Id": DB_TIMETABLES_CLIENT_ID, "DB-Api-Key": DB_TIMETABLES_API_KEY,
            "Accept": "application/json"}


def openboards_test(bahnhof: str = "8000105", art: str = "arrivals") -> dict:
    """Diagnose (v3.69): ruft die OpenBoards-API EINMAL ab und gibt die ROHE Antwort zurück, damit das Antwortformat
    geprüft werden kann. Anfrage genau wie in der Dokumentation der DB (POST, Bahnhof per EVA-Nummer, Startzeit jetzt).
    Der API-Schlüssel erscheint nie im Ergebnis."""
    if not (DB_TIMETABLES_CLIENT_ID and DB_TIMETABLES_API_KEY):
        return {"fehler": "DB_TIMETABLES_CLIENT_ID/DB_TIMETABLES_API_KEY nicht konfiguriert (Render → Environment)"}
    art = "departures" if art == "departures" else "arrivals"
    eva = (bahnhof or "").strip() or "8000105"
    try:
        if not eva.isdigit():
            gefunden = eva_fuer_bahnhof(eva)
            if not gefunden:
                return {"fehler": f"Bahnhof '{eva}' nicht gefunden (bitte EVA-Nummer eingeben, z. B. 8000105)"}
            eva = gefunden
        start = datetime.now(ZoneInfo("Europe/Berlin")).replace(microsecond=0)
        anfrage = {"stopPlaceOrStation": {"evaNumbers": [eva]},
                   "timeWindow": {"timeStart": start.isoformat()},
                   "maxViaStops": 3, "maxEntriesPerTransportType": 10, "languages": ["deu"]}
        headers = dict(_db_headers(), **{"Content-Type": "application/json"})
        resp = httpx.post(f"{DB_OPENBOARDS_BASE}/{art}", json=anfrage, headers=headers, timeout=30)
        text = resp.text or ""
        return {"status": resp.status_code, "art": art, "eva": eva, "anfrage": anfrage,
                "antwort": text[:80000], "gekuerzt": len(text) > 80000}
    except Exception as e:
        return {"fehler": f"Abruf fehlgeschlagen: {e}"}


def eva_fuer_bahnhof(name: str) -> str | None:
    """Sucht die EVA-Bahnhofsnummer über die offizielle STADA-Stationsdaten-API."""
    if not name: return None
    resp = httpx.get(f"{DB_STADA_BASE}/stations", params={"searchstring": f"*{name}*"},
                      headers=_db_headers(), timeout=20)
    resp.raise_for_status()
    ergebnisse = (resp.json() or {}).get("result") or []
    if not ergebnisse:
        return None
    station = ergebnisse[0]
    for eva in station.get("evaNumbers") or []:
        if eva.get("isMain"):
            return str(eva.get("number"))
    if station.get("evaNumbers"):
        return str(station["evaNumbers"][0].get("number"))
    return None


def _bahnstatus_timetables(transport_nummer: str, von_ort: str, nach_ort: str,
                           abreise_datum: date, abreise_zeit: str) -> dict:
    """
    RESERVE (bis zur Abschaltung durch die DB, voraussichtlich Mitte 2027):
    Fragt die OFFIZIELLE DB-Timetables-API (IRIS) nach dem Zugstatus ab –
    ersetzt die inoffizielle db.transport.rest-Schnittstelle, die durch die
    dauerhafte Abschaltung der alten DB-HAFAS-API zu häufigen 503-Fehlern
    führte (siehe github.com/derhuerst/db-rest).

    Ermittelt die Verspätung AM ZIELBAHNHOF (nach_ort), nicht am Startbahnhof –
    für Reisende zählt die Ankunft. Ablauf: Bahnhofsnamen -> EVA-Nummern (STADA),
    geplante Zeit aus dem Stundenfahrplan (/plan) suchen, dann mit den aktuellen
    Änderungen (/fchg) über dieselbe Stop-ID abgleichen.
    """
    if not (DB_TIMETABLES_CLIENT_ID and DB_TIMETABLES_API_KEY):
        return {"fehler": "DB_TIMETABLES_CLIENT_ID/DB_TIMETABLES_API_KEY nicht konfiguriert"}
    try:
        import xml.etree.ElementTree as ET

        nummer_norm = re.sub(r"\s+", "", transport_nummer or "").upper()

        eva_von = eva_fuer_bahnhof(von_ort)
        if not eva_von:
            return {"fehler": f"Bahnhof '{von_ort}' nicht gefunden (EVA-Nummer)"}
        eva_ziel = eva_fuer_bahnhof(nach_ort) if nach_ort else None
        eva_ziel = eva_ziel or eva_von  # Rückfall: Startbahnhof, falls Ziel unbekannt

        # Geplanten Halt im Stundenfahrplan suchen (bis zu 6h nach der Abfahrt
        # absuchen, da uns die genaue Ankunftsuhrzeit am Ziel hier nicht vorliegt)
        datum_kurz = abreise_datum.strftime("%y%m%d")
        start_stunde = int((abreise_zeit or "00:00").split(":")[0])
        gefunden = None
        for delta_h in range(0, 6):
            stunde = (start_stunde + delta_h) % 24
            try:
                resp = httpx.get(f"{DB_TIMETABLES_BASE}/plan/{eva_ziel}/{datum_kurz}/{stunde:02d}",
                                  headers=_db_headers(), timeout=20)
                if resp.status_code != 200:
                    continue
                root = ET.fromstring(resp.text)
            except Exception:
                continue
            for s in root.findall("s"):
                tl = s.find("tl")
                if tl is None: continue
                zugname = f'{tl.get("c","")}{tl.get("n","")}'.upper()
                if zugname == nummer_norm:
                    gefunden = s
                    break
            if gefunden is not None:
                break

        if gefunden is None:
            return {"fehler": f"Zug '{transport_nummer}' im Fahrplan von EVA {eva_ziel} nicht gefunden"}

        stop_id = gefunden.get("id")
        ar = gefunden.find("ar")
        dp = gefunden.find("dp")
        ziel_el = ar if ar is not None else dp
        geplante_zeit = ziel_el.get("pt") if ziel_el is not None else None
        gleis = ziel_el.get("pp") if ziel_el is not None else None

        # Änderungen (Verspätung/Ausfall/Gleiswechsel) für denselben Halt abfragen
        status = "on-time"
        verspaetung_min = 0
        gleis_neu = gleis
        try:
            resp2 = httpx.get(f"{DB_TIMETABLES_BASE}/fchg/{eva_ziel}", headers=_db_headers(), timeout=20)
            if resp2.status_code == 200:
                root2 = ET.fromstring(resp2.text)
                for s2 in root2.findall("s"):
                    if s2.get("id") != stop_id: continue
                    ar2 = s2.find("ar"); dp2 = s2.find("dp")
                    ziel2 = ar2 if ar2 is not None else dp2
                    if ziel2 is None: continue
                    if ziel2.get("cs") == "c":
                        status = "cancelled"
                        break
                    if ziel2.get("cp"):
                        gleis_neu = ziel2.get("cp")
                    ct = ziel2.get("ct")
                    if ct and geplante_zeit:
                        t1 = datetime.strptime(geplante_zeit, "%y%m%d%H%M")
                        t2 = datetime.strptime(ct, "%y%m%d%H%M")
                        verspaetung_min = int((t2 - t1).total_seconds() / 60)
                        if verspaetung_min > 0: status = "delayed"
                    break
        except Exception:
            pass  # keine Änderungsdaten verfügbar -> gilt als pünktlich/plangemäß

        return {
            "status": status,
            "verspaetung_minuten": verspaetung_min,
            "gate": None,
            "terminal": gleis_neu,
            "rohdaten": json.dumps({"eva_ziel": eva_ziel, "stop_id": stop_id,
                                     "geplante_zeit": geplante_zeit}, ensure_ascii=False)[:4000],
        }
    except Exception as e:
        return {"fehler": str(e)}


# ── OpenBoards (Nachfolger der Timetables-API) ─────────────────────────────────
# Antwortformat laut echten Antworten der API (Tests vom 23.11.2026): Liste "arrivals" bzw. "departures"; je Eintrag "time"
# (erwartet), "timeSchedule" (geplant), "platform"/"platformSchedule" (Gleis), "cancelled" (Halt entfällt), "journeyInfo",
# "transport" (category, journeyNumber, journeyDescription, line.name). Fenster: 30 Minuten ab timeWindow.timeStart; ein Zug
# gehört dazu, wenn seine geplante ODER erwartete Zeit im Fenster liegt.
OPENBOARDS_MAX_EINTRAEGE = 25        # je Produktklasse (Standard der API); große Knoten haben viele ICE in 30 Minuten
OPENBOARDS_VORLAUF_MIN = 10          # Fenster beginnt so viele Minuten VOR der geplanten Abfahrt/Ankunft
OPENBOARDS_SUCHFENSTER = 12          # ohne bekannte Ankunftszeit: so viele 30-Minuten-Fenster absuchen (= 6 Stunden)
OPENBOARDS_ABFAHRT_NACHLAUF_MIN = 60  # so lange nach der geplanten Abfahrt wird die Abfahrtstafel noch abgefragt


class _OpenBoardsFehler(Exception):
    def __init__(self, text, fatal=False):
        super().__init__(text)
        self.fatal = fatal


def _zug_norm(text) -> str:
    return re.sub(r"[\s\-]+", "", str(text or "")).upper()


def _iso_zeit(text):
    try:
        return datetime.fromisoformat(str(text))
    except Exception:
        return None


def _hhmm(text):
    z = _iso_zeit(text)
    return z.strftime("%H:%M") if z else None


def _openboards_zugnamen(eintrag: dict) -> set:
    """Alle Schreibweisen, unter denen ein Zug in einem Eintrag geführt wird (z. B. ICE691, ICE 691, RE20, 691)."""
    namen = set()
    info = eintrag.get("journeyInfo") or {}
    for t in (eintrag.get("transport") or {}, info.get("transportAtStart") or {}):
        nummer = t.get("journeyNumber") if t.get("journeyNumber") is not None else t.get("operationalJourneyNumber")
        if t.get("category") and nummer is not None:
            namen.add(_zug_norm(f"{t['category']}{nummer}"))
        if t.get("journeyDescription"):
            namen.add(_zug_norm(t["journeyDescription"]))
        if (t.get("line") or {}).get("name"):
            namen.add(_zug_norm(t["line"]["name"]))
        if nummer is not None:
            namen.add("#" + str(nummer))          # reine Zugnummer, nur für Suche nach „691“ ohne Gattung
    return namen


def _openboards_halt(eintrag: dict) -> dict:
    """Werte eines Halts (Abfahrt oder Ankunft) aus einem Tafel-Eintrag. Ausfall = Halt entfällt (Feld „cancelled“ des Halts)."""
    geplant = _iso_zeit(eintrag.get("timeSchedule"))
    erwartet = _iso_zeit(eintrag.get("time"))
    verspaetung = int(round((erwartet - geplant).total_seconds() / 60)) if (geplant and erwartet) else 0
    ausgefallen = bool(eintrag.get("cancelled"))
    gleis = (eintrag.get("platform") or {}).get("name")
    gleis_plan = (eintrag.get("platformSchedule") or {}).get("name") or gleis
    return {"geplant": _hhmm(eintrag.get("timeSchedule")), "erwartet": _hhmm(eintrag.get("time")),
            "verspaetung_minuten": 0 if ausgefallen else verspaetung, "ausgefallen": ausgefallen,
            "gleis": gleis or gleis_plan, "gleis_geplant": gleis_plan, "journeyId": eintrag.get("journeyId")}


def _openboards_ergebnis(abfahrt: dict | None, ankunft: dict | None, eva_ab, eva_an) -> dict:
    """Fasst Abfahrt und Ankunft zusammen: Status und Verspätung = der ungünstigere Wert (für die Alarm-Schwelle),
    Gleis = Abfahrtsgleis, solange der Zug noch nicht abgefahren ist, sonst Ankunftsgleis."""
    halte = [h for h in (abfahrt, ankunft) if h]
    ausgefallen = any(h["ausgefallen"] for h in halte)
    verspaetung = 0 if ausgefallen else max(h["verspaetung_minuten"] for h in halte)
    status = "cancelled" if ausgefallen else ("delayed" if verspaetung > 0 else "on-time")
    return {
        "status": status,
        "verspaetung_minuten": verspaetung,
        "gate": None,
        "terminal": halte[0]["gleis"],
        "abfahrt": abfahrt,
        "ankunft": ankunft,
        "quelle": "OpenBoards",
        "rohdaten": json.dumps({"quelle": "OpenBoards", "eva_abfahrt": eva_ab, "eva_ankunft": eva_an,
                                 "abfahrt": abfahrt, "ankunft": ankunft}, ensure_ascii=False)[:4000],
    }


def _fensterstarts(zeiten: list, jetzt: datetime) -> list:
    """Fensterbeginne (Ortszeit, ohne Zeitzone), nie vor „jetzt“: die Tafel zeigt ohnehin nur, was noch bevorsteht."""
    out = []
    for z in zeiten:
        start = max(z, jetzt)
        if start not in out:
            out.append(start)
    return out


def _openboards_tafel(art: str, eva: str, nummer_norm: str, starts: list, soll: datetime | None):
    """Sucht den Zug in einer Tafel („arrivals“ oder „departures“), Fenster für Fenster. -> Tafel-Eintrag oder None."""
    headers = dict(_db_headers(), **{"Content-Type": "application/json"})
    for start in starts:
        anfrage = {"stopPlaceOrStation": {"evaNumbers": [eva]},
                   "timeWindow": {"timeStart": start.replace(tzinfo=BERLIN_TZ).isoformat()},
                   "maxViaStops": 3, "maxEntriesPerTransportType": OPENBOARDS_MAX_EINTRAEGE, "languages": ["deu"]}
        resp = httpx.post(f"{DB_OPENBOARDS_BASE}/{art}", json=anfrage, headers=headers, timeout=20)
        if resp.status_code in (401, 403):
            raise _OpenBoardsFehler(f"OpenBoards: Zugang abgelehnt (HTTP {resp.status_code}) – Abo der Marketplace-Anwendung prüfen", fatal=True)
        if resp.status_code != 200:
            raise _OpenBoardsFehler(f"OpenBoards {art}: HTTP {resp.status_code} {(resp.text or '')[:120]}")
        daten = resp.json()
        if not isinstance(daten, dict):
            raise _OpenBoardsFehler(f"OpenBoards {art}: unerwartete Antwort (kein Objekt)")
        treffer = []
        for e in daten.get(art) or []:               # fehlt die Liste, ist das Fenster leer
            if not isinstance(e, dict):
                continue
            namen = _openboards_zugnamen(e)
            if nummer_norm in namen or (nummer_norm.isdigit() and "#" + nummer_norm in namen):
                treffer.append(e)
        if treffer:
            if soll is not None and len(treffer) > 1:    # z. B. mehrere Züge „S4“: den zur geplanten Zeit passenden wählen
                def abstand(e):
                    g = _iso_zeit(e.get("timeSchedule"))
                    return abs((g.replace(tzinfo=None) - soll).total_seconds()) if g else 10 ** 9
                treffer.sort(key=abstand)
            return treffer[0]
    return None


def _bahnstatus_openboards(transport_nummer: str, von_ort: str, nach_ort: str,
                           abreise_datum: date, abreise_zeit: str, ankunft_zeit: datetime | None) -> dict:
    """
    Zugstatus über die OpenBoards-API.
    - ABFAHRT: Abfahrtstafel des Startbahnhofs (Verspätung, Gleis, Ausfall) – solange der Zug noch nicht lange weg ist.
    - ANKUNFT: Ankunftstafel des Zielbahnhofs (für Reisende zählt auch die Ankunft).
    Das 30-Minuten-Fenster der API enthält jeden Zug, dessen GEPLANTE oder erwartete Zeit darin liegt; es beginnt deshalb
    kurz vor der geplanten Zeit laut Ticket (nie vor „jetzt“). Ist die Ankunftszeit unbekannt und die Abfahrt gefunden,
    entfällt die Ankunft; sonst werden die 6 Stunden nach der Abreise abgesucht.
    Rückgabe wie bahnstatus_abrufen; bei Problemen {"fehler": …} (der Aufrufer fällt dann auf Timetables zurück).
    """
    try:
        nummer_norm = _zug_norm(transport_nummer)
        if not nummer_norm:
            return {"fehler": "keine Zugnummer"}
        jetzt = jetzt_lokal().replace(second=0, microsecond=0)
        ab = datetime.combine(abreise_datum, datetime.strptime((abreise_zeit or "00:00")[:5], "%H:%M").time())
        abfahrt = ankunft = None
        eva_ab = eva_an = None
        hinweise = []

        def tafel(art, ort, zeiten, soll):
            try:
                eva = eva_fuer_bahnhof(ort)
                if not eva:
                    hinweise.append(f"Bahnhof '{ort}' nicht gefunden (EVA-Nummer)")
                    return None, None
                return eva, _openboards_tafel(art, eva, nummer_norm, _fensterstarts(zeiten, jetzt), soll)
            except _OpenBoardsFehler as e:
                if e.fatal:
                    raise
                hinweise.append(str(e))
                return None, None
            except Exception as e:
                hinweise.append(f"OpenBoards {art}: {e}")
                return None, None

        von = (von_ort or "").strip()
        if von and jetzt <= ab + timedelta(minutes=OPENBOARDS_ABFAHRT_NACHLAUF_MIN):
            eva_ab, eintrag = tafel("departures", von, [ab - timedelta(minutes=OPENBOARDS_VORLAUF_MIN),
                                                         ab + timedelta(minutes=30 - OPENBOARDS_VORLAUF_MIN)], ab)
            abfahrt = _openboards_halt(eintrag) if eintrag else None

        ziel = (nach_ort or "").strip() or von
        if ziel and (ankunft_zeit is not None or abfahrt is None):
            if ankunft_zeit is not None:
                zeiten = [ankunft_zeit - timedelta(minutes=OPENBOARDS_VORLAUF_MIN),
                          ankunft_zeit + timedelta(minutes=30 - OPENBOARDS_VORLAUF_MIN)]   # 2. Fenster nur, falls nötig
            else:
                zeiten = [ab + timedelta(minutes=30 * k - 5) for k in range(1, OPENBOARDS_SUCHFENSTER + 1)]
            eva_an, eintrag = tafel("arrivals", ziel, zeiten, ankunft_zeit)
            ankunft = _openboards_halt(eintrag) if eintrag else None

        if abfahrt is None and ankunft is None:
            return {"fehler": "; ".join(hinweise) or
                    f"Zug '{transport_nummer}' weder in der OpenBoards-Abfahrts- noch in der Ankunftstafel gefunden"}
        erg = _openboards_ergebnis(abfahrt, ankunft, eva_ab, eva_an)
        if hinweise:
            erg["hinweis"] = "; ".join(hinweise)
        return erg
    except _OpenBoardsFehler as e:
        return {"fehler": str(e)}
    except Exception as e:
        return {"fehler": f"OpenBoards: {e}"}


def bahnstatus_abrufen(transport_nummer: str, von_ort: str, nach_ort: str,
                       abreise_datum: date, abreise_zeit: str, ankunft_zeit: datetime | None = None) -> dict:
    """
    Zugstatus der Deutschen Bahn. Zuerst die neue OpenBoards-API; kommt von dort kein brauchbares Ergebnis (Fehler,
    Zug nicht gefunden), fragt die alte Timetables-API als Reserve – bis die DB sie abschaltet (voraussichtlich Mitte 2027).
    ankunft_zeit: geplante Ankunft laut Ticket (Ortszeit, ohne Zeitzone); verkürzt die Suche auf ein Zeitfenster.
    Ergebnis: {status, verspaetung_minuten, gate, terminal, quelle, rohdaten} oder {fehler}.
    """
    if not (DB_TIMETABLES_CLIENT_ID and DB_TIMETABLES_API_KEY):
        return {"fehler": "DB_TIMETABLES_CLIENT_ID/DB_TIMETABLES_API_KEY nicht konfiguriert"}
    neu = _bahnstatus_openboards(transport_nummer, von_ort, nach_ort, abreise_datum, abreise_zeit, ankunft_zeit)
    if not neu.get("fehler"):
        return neu
    alt = _bahnstatus_timetables(transport_nummer, von_ort, nach_ort, abreise_datum, abreise_zeit)
    if alt.get("fehler"):
        alt["fehler"] = f"{neu['fehler']} · Reserve (Timetables): {alt['fehler']}"
    else:
        alt["quelle"] = "Timetables (Reserve)"
        alt["openboards_fehler"] = neu["fehler"]
    return alt


# ── Segmente aus Belegen extrahieren ────────────────────────────────────────────

def _to_d_ddmmyyyy(v):
    if not v: return None
    try: return datetime.strptime(str(v).strip(), "%d.%m.%Y").date()
    except Exception: return None


def ueberwachte_segmente_laden(debug: bool = False):
    """
    Liest alle Flug-/Bahn-Segmente aus Belegen mit Abreise in den nächsten 24h,
    die noch nicht (lange) stattgefunden haben. Filtert bewusst NICHT scharf über
    das Top-Level-Feld event_datum_von in der SQL-Abfrage – bei mehrteiligen
    Tickets (Hin-/Rückflug, mehrere Segmente) kann dieses Feld vom tatsächlichen
    Datum eines einzelnen Segments abweichen. Stattdessen wird ein großzügiges
    Fenster geladen und die genaue Filterung anhand der echten Segment-Daten
    (aus dem KI-JSON) vorgenommen.
    Mit debug=True wird zusätzlich ein Diagnose-Dict zurückgegeben (zweites
    Rückgabeelement), das zeigt, wie viele Belege/Segmente gefunden, aber
    aus welchem Grund verworfen wurden – hilfreich, wenn "0 gefunden" gemeldet
    wird, obwohl ein Beleg eigentlich vorhanden sein sollte.
    """
    db = get_db(); cur = db.cursor()
    P = ph()
    heute = date.today()
    fenster_von = heute - timedelta(days=2)
    fenster_bis = heute + timedelta(days=3)
    cur.execute(f"""SELECT id, reise_code, transportart, ki_json, event_datum_von
                    FROM belege
                    WHERE transportart IN ('Flug','Bahn')
                    AND (
                        (event_datum_von >= {P} AND event_datum_von <= {P})
                        OR event_datum_von IS NULL
                    )
                    AND (reise_code IS NULL OR reise_code NOT IN
                         (SELECT code FROM reisen WHERE COALESCE(status,'aktiv') <> 'aktiv'))""",
                (fenster_von.isoformat(), fenster_bis.isoformat()))
    rows = cur.fetchall()
    cur.close(); db.close()

    jetzt = jetzt_lokal()
    segmente = []
    diag = {
        "jetzt_lokal": jetzt.isoformat(),
        "belege_gefunden": len(rows),
        "belege_details": [],
    }
    for r in rows:
        g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
        bid = g("id", 0)
        rcode = g("reise_code", 1)
        typ = g("transportart", 2)
        ki_str = g("ki_json", 3) or ""
        beleg_diag = {"beleg_id": bid, "hat_ki_json": bool(ki_str), "segmente_roh": 0,
                      "segmente_uebernommen": 0, "verworfen": []}
        try:
            segs = json.loads(ki_str).get("segmente") or []
        except Exception:
            segs = []
        beleg_diag["segmente_roh"] = len(segs)
        for idx, s in enumerate(segs):
            s = segment_korrigiert(s)       # Offsets aus den Flughafen-Koordinaten (echte Zeitzone, Sommer-/Winterzeit)
            d_ab = _to_d_ddmmyyyy(s.get("abreise_datum"))
            zeit_ab = s.get("abreise_zeit") or "00:00"
            if not d_ab:
                beleg_diag["verworfen"].append(
                    f"Segment {idx}: kein/ungültiges abreise_datum ('{s.get('abreise_datum')}')")
                continue
            # WICHTIG: abreise_zeit steht in der ORTSZEIT des Abflugorts (z.B.
            # PDT in Los Angeles), NICHT in Berliner Zeit! Naives Parsen hätte
            # bei einem LAX-Abflug einen Fehler von 9 Stunden erzeugt (PDT =
            # UTC-7, Berlin = UTC+2) – deshalb über den echten UTC-Offset der
            # KI umrechnen, dann auf Berlin-äquivalente naive Zeit bringen
            # (damit der Rest der Datei unverändert in Berlin-Zeit weiterrechnen
            # kann).
            dt_ab_utc = segment_zeit_zu_utc(d_ab, zeit_ab, s.get("abreise_utc_offset"))
            if dt_ab_utc is None:
                beleg_diag["verworfen"].append(
                    f"Segment {idx}: Datum/Zeit nicht parsbar ({d_ab} {zeit_ab})")
                continue
            dt_ab = dt_ab_utc.astimezone(BERLIN_TZ).replace(tzinfo=None)
            stunden_bis = (dt_ab - jetzt).total_seconds() / 3600
            if stunden_bis < -24 or stunden_bis > 24:
                # -24h Kulanz: bei Verspätungen liegt die GEPLANTE Abreise schon
                # in der Vergangenheit, obwohl der Flug/Zug noch nicht losgefahren
                # ist. Erst nach 24h ohne bestätigten Abflug gilt das Segment als
                # abgeschlossen und wird nicht mehr überwacht.
                beleg_diag["verworfen"].append(
                    f"Segment {idx} ({s.get('transport_nummer')}, {dt_ab}): "
                    f"{stunden_bis:.1f}h bis Abreise – außerhalb -24h/+24h-Fenster")
                continue

            # Ankunftszeit parsen (für den Lande-Checkpoint 30min vor Landung
            # nötig) – ebenfalls über den echten UTC-Offset des Zielorts, aus
            # demselben Grund wie oben. Falls nicht vorhanden/parsbar, wird als
            # grobe Näherung 2h nach Abreise angenommen, damit der Checkpoint
            # trotzdem existiert.
            d_an = _to_d_ddmmyyyy(s.get("ankunft_datum"))
            zeit_an = s.get("ankunft_zeit") or "00:00"
            dt_an = None
            if d_an:
                dt_an_utc = segment_zeit_zu_utc(d_an, zeit_an, s.get("ankunft_utc_offset"))
                if dt_an_utc is not None:
                    dt_an = dt_an_utc.astimezone(BERLIN_TZ).replace(tzinfo=None)
            if not dt_an or dt_an <= dt_ab:
                dt_an = dt_ab + timedelta(hours=2)
            # Bahn: geplante Ankunft so, wie sie auf dem Ticket steht (Ortszeit = Berliner Zeit bei der DB). Ohne Umrechnung über
            # den UTC-Offset, der bei älteren Belegen fehlt und im Winter eine Stunde Abweichung brächte. None = nicht bekannt.
            ankunft_lokal = None
            try:
                if d_an and s.get("ankunft_zeit"):
                    kandidat = datetime.combine(d_an, datetime.strptime(str(s["ankunft_zeit"])[:5], "%H:%M").time())
                    if kandidat > datetime.combine(d_ab, datetime.strptime(str(zeit_ab)[:5], "%H:%M").time()):
                        ankunft_lokal = kandidat
            except Exception:
                ankunft_lokal = None

            beleg_diag["segmente_uebernommen"] += 1
            segmente.append({
                "beleg_id": bid, "reise_code": rcode, "segment_index": idx,
                "transport_typ": typ, "transport_nummer": s.get("transport_nummer") or "",
                "von_ort": s.get("von_ort") or s.get("von_iata") or "",
                "nach_ort": s.get("nach_ort") or s.get("nach_iata") or "",
                "abreise_datum": d_ab, "abreise_zeit": zeit_ab,
                "abreise_datum_utc": dt_ab_utc.astimezone(timezone.utc).date(),
                "stunden_bis_abreise": stunden_bis,
                "dt_ab": dt_ab, "dt_an": dt_an, "ankunft_lokal": ankunft_lokal,
            })
        diag["belege_details"].append(beleg_diag)

    if debug:
        return segmente, diag
    return segmente


def status_holen(beleg_id: int, segment_index: int) -> dict | None:
    db = get_db(); cur = db.cursor()
    P = ph()
    cur.execute(f"SELECT letzter_check_am, status, verspaetung_minuten, gate, terminal "
                f"FROM flug_status WHERE beleg_id={P} AND segment_index={P}", (beleg_id, segment_index))
    r = cur.fetchone()
    cur.close(); db.close()
    if not r:
        return None
    g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
    return {"letzter_check_am": g("letzter_check_am", 0), "status": g("status", 1),
            "verspaetung_minuten": g("verspaetung_minuten", 2), "gate": g("gate", 3),
            "terminal": g("terminal", 4)}


def _adb_local_zeit_parsen(local_str: str | None):
    """Parst AeroDataBox-'local'-Zeitstempel wie '2026-09-20 19:25+02:00' zu
    (Datum als TT.MM.JJJJ, Uhrzeit als HH:MM, UTC-Offset als +HH:MM)."""
    if not local_str: return None, None, None
    m = re.match(r"(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2})([+-]\d{2}:\d{2})", local_str)
    if not m: return None, None, None
    datum_iso, zeit, offset = m.groups()
    try:
        d = date.fromisoformat(datum_iso)
    except Exception:
        return None, None, None
    return d.strftime("%d.%m.%Y"), zeit, offset


def segment_zeiten_korrigieren(beleg_id: int, segment_index: int, rohdaten_json: str):
    """
    Schreibt die von AeroDataBox bestätigte PLANMÄSSIGE Ab-/Ankunftszeit
    (inkl. echtem UTC-Offset) ins gespeicherte Segment zurück – ersetzt eine
    von der KI nur geschätzte Zeit (z.B. bei fehlenden Angaben auf einem
    Rail&Fly-Beleg) durch die echte, von der Fluggesellschaft bestätigte.
    Nur für Flug-Segmente sinnvoll: bei Bahn-Segmenten liegt aus der
    db.transport.rest/DB-Timetables-Abfrage keine vergleichbar exakt
    gematchte, vollständige Zeitangabe vor.
    """
    try:
        flug = json.loads(rohdaten_json)
    except Exception:
        return
    ab_local = (flug.get("departure") or {}).get("scheduledTime", {}).get("local")
    an_local = (flug.get("arrival") or {}).get("scheduledTime", {}).get("local")
    ab_datum, ab_zeit, ab_offset = _adb_local_zeit_parsen(ab_local)
    an_datum, an_zeit, an_offset = _adb_local_zeit_parsen(an_local)
    if not (ab_datum and an_datum):
        return  # keine verwertbaren Zeiten in der Antwort -> nichts ändern
    db = get_db(); cur = db.cursor(); P = ph()
    try:
        cur.execute(f"SELECT ki_json FROM belege WHERE id={P}", (beleg_id,))
        row = cur.fetchone()
        if not row:
            return
        ki_str = row[0] if isinstance(row, tuple) else row["ki_json"]
        ki = json.loads(ki_str or "{}")
        segs = ki.get("segmente") or []
        if segment_index >= len(segs):
            return
        s = segs[segment_index]
        s["abreise_datum"] = ab_datum; s["abreise_zeit"] = ab_zeit
        s["ankunft_datum"] = an_datum; s["ankunft_zeit"] = an_zeit
        if ab_offset: s["abreise_utc_offset"] = ab_offset
        if an_offset: s["ankunft_utc_offset"] = an_offset
        ki["segmente"][segment_index] = s
        cur.execute(f"UPDATE belege SET ki_json={P} WHERE id={P}",
                    (json.dumps(ki, ensure_ascii=False), beleg_id))
        db.commit()
    finally:
        cur.close(); db.close()


def status_speichern(seg: dict, ergebnis: dict):
    """
    Speichert Zeitstempel EXPLIZIT als Python-Wert (jetzt_lokal(), Europe/Berlin) –
    NICHT über die DB-Funktion NOW()/datetime('now'). Die lief in UTC, während
    der spätere Vergleich in cron_flug_alerts() mit jetzt_lokal() (Berlin, im
    Sommer UTC+2) rechnet. Diese ~2h-Differenz führte dazu, dass jedes Segment
    bei JEDEM minütlichen Cron-Aufruf als "längst fällig" galt und die externe
    API faktisch bei jedem Tick erneut abgefragt wurde – Ursache der massiven
    Anfragenflut.
    """
    db = get_db(); cur = db.cursor()
    P = ph()
    jetzt = jetzt_lokal().isoformat()
    cur.execute(f"""SELECT id FROM flug_status WHERE beleg_id={P} AND segment_index={P}""",
                (seg["beleg_id"], seg["segment_index"]))
    vorhanden = cur.fetchone()
    if vorhanden:
        cur.execute(f"""UPDATE flug_status SET letzter_check_am={P}, status={P},
            verspaetung_minuten={P}, gate={P}, terminal={P}, rohdaten={P}
            WHERE beleg_id={P} AND segment_index={P}""",
            (jetzt, ergebnis.get("status"), ergebnis.get("verspaetung_minuten"),
             ergebnis.get("gate"), ergebnis.get("terminal"), ergebnis.get("rohdaten"),
             seg["beleg_id"], seg["segment_index"]))
    else:
        cur.execute(f"""INSERT INTO flug_status
            (beleg_id, segment_index, transport_typ, transport_nummer, von_ort, nach_ort,
             abreise_datum, abreise_zeit, letzter_check_am, status, verspaetung_minuten,
             gate, terminal, rohdaten)
            VALUES ({P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P})""",
            (seg["beleg_id"], seg["segment_index"], seg["transport_typ"], seg["transport_nummer"],
             seg["von_ort"], seg["nach_ort"], seg["abreise_datum"].isoformat(), seg["abreise_zeit"],
             jetzt, ergebnis.get("status"), ergebnis.get("verspaetung_minuten"),
             ergebnis.get("gate"), ergebnis.get("terminal"), ergebnis.get("rohdaten")))
    db.commit(); cur.close(); db.close()


def alert_markieren(beleg_id: int, segment_index: int):
    db = get_db(); cur = db.cursor()
    P = ph()
    jetzt = jetzt_lokal().isoformat()
    cur.execute(f"UPDATE flug_status SET alert_gesendet_am={P} "
                f"WHERE beleg_id={P} AND segment_index={P}", (jetzt, beleg_id, segment_index))
    db.commit(); cur.close(); db.close()


def _bahn_mailzeilen(ergebnis: dict, seg: dict) -> str:
    """Zeilen für die Alarm-Mail bei Zügen: Abfahrt und Ankunft getrennt (Zeit, Verspätung, Gleis, Gleiswechsel)."""
    zeilen = []
    for titel, ort, h in (("Abfahrt", seg.get("von_ort"), ergebnis.get("abfahrt")),
                          ("Ankunft", seg.get("nach_ort"), ergebnis.get("ankunft"))):
        if not h:
            continue
        if h.get("ausgefallen"):
            zeilen.append(f"{titel} {ort}: AUSGEFALLEN (geplant {h.get('geplant') or '?'})")
            continue
        t = (f"{titel} {ort}: geplant {h.get('geplant') or '?'}, erwartet {h.get('erwartet') or '?'} "
             f"({int(h.get('verspaetung_minuten') or 0):+d} Min)")
        if h.get("gleis"):
            t += f", Gleis {h['gleis']}"
            if h.get("gleis_geplant") and h["gleis_geplant"] != h["gleis"]:
                t += f" (Gleiswechsel, geplant: {h['gleis_geplant']})"
        zeilen.append(t)
    return "\n".join(zeilen) + "\n" if zeilen else ""


def relevante_aenderung(alt: dict | None, neu: dict) -> bool:
    """
    Alarmiert sofort bei:
    - Stornierung/Umleitung
    - Verspätung > 15 Minuten, sobald diese Schwelle erstmals erreicht/
      überschritten wird (nicht bei jedem weiteren Check erneut, außer die
      Verspätung wächst nochmal um mind. 15 Minuten weiter)
    """
    neu_status = (neu.get("status") or "").lower()
    if any(k in neu_status for k in ("cancel", "divert")):
        return True
    neu_v = neu.get("verspaetung_minuten") or 0
    alt_v = (alt.get("verspaetung_minuten") or 0) if alt else 0
    if neu_v >= VERSPAETUNGS_ALARM_SCHWELLE_MIN and (
            alt is None or alt_v < VERSPAETUNGS_ALARM_SCHWELLE_MIN or neu_v - alt_v >= 15):
        return True
    if alt and alt.get("gate") != neu.get("gate") and neu.get("gate"):
        return True
    return False


def reisende_und_organisatoren_mailadressen(reise_code: str) -> list:
    db = get_db(); cur = db.cursor()
    P = ph()
    cur.execute(f"""SELECT DISTINCT m.email FROM reise_mitarbeiter rm
                    JOIN mitarbeiter m ON m.kuerzel = rm.kuerzel
                    WHERE rm.reise_code={P} AND m.email IS NOT NULL""", (reise_code,))
    reisende_mails = [r[0] if isinstance(r, tuple) else r["email"] for r in cur.fetchall()]
    cur.execute(f"""SELECT DISTINCT email FROM mitarbeiter WHERE ist_organisator={P} AND email IS NOT NULL""",
                (True if is_postgres() else 1,))
    org_mails = [r[0] if isinstance(r, tuple) else r["email"] for r in cur.fetchall()]
    cur.close(); db.close()
    return list(set(reisende_mails + org_mails))


TERMINAL_STATUS_SCHLUESSELWOERTER = ("arriv", "cancel", "divert", "land")

# Nach einem API-Fehler (z. B. „Kein Flug gefunden“, Zeitüberschreitung, Kontingent erschöpft) wird dieselbe Abfrage
# nicht jede Minute wiederholt: (Typ, Nummer, Datum) -> gesperrt bis (Berliner Zeit). Gilt je Serverprozess.
_FEHLER_SPERRE: dict = {}


def _zaehler_tabelle_anlegen(cur, db) -> None:
    cur.execute("CREATE TABLE IF NOT EXISTS api_zaehler (tag TEXT, quelle TEXT, anzahl INTEGER DEFAULT 0, "
                "PRIMARY KEY (tag, quelle))")
    db.commit()


def api_aufruf_zaehlen(quelle: str) -> None:
    """Zählt einen Aufruf der externen API je Tag und Quelle (v3.67), damit sichtbar ist, wohin das Kontingent geht.
    Ein Fehler beim Zählen darf den Prüflauf nie stören."""
    try:
        db = get_db(); cur = db.cursor(); P = ph()
        tag = jetzt_lokal().date().isoformat()
        try:
            cur.execute(f"UPDATE api_zaehler SET anzahl = anzahl + 1 WHERE tag={P} AND quelle={P}", (tag, quelle))
            geaendert = cur.rowcount
        except Exception:
            db.rollback(); _zaehler_tabelle_anlegen(cur, db); geaendert = 0
        if not geaendert:
            cur.execute(f"INSERT INTO api_zaehler (tag, quelle, anzahl) VALUES ({P},{P},1)", (tag, quelle))
        db.commit(); cur.close(); db.close()
    except Exception as ex:
        print(f"[Flugalert] Aufruf-Zähler nicht gespeichert: {ex}")


def api_nutzung_laden() -> dict:
    """{Quelle: {"heute": n, "sieben_tage": n, "monat": n}} aus der Zähltabelle (Zählung ab v3.67)."""
    heute = jetzt_lokal().date()
    ab = (heute - timedelta(days=40)).isoformat()
    out = {}
    try:
        db = get_db(); cur = db.cursor(); P = ph()
        cur.execute(f"SELECT tag, quelle, anzahl FROM api_zaehler WHERE tag >= {P}", (ab,))
        for r in cur.fetchall():
            tag = str((r["tag"] if hasattr(r, "keys") else r[0]))[:10]
            quelle = r["quelle"] if hasattr(r, "keys") else r[1]
            n = int((r["anzahl"] if hasattr(r, "keys") else r[2]) or 0)
            try:
                d = date.fromisoformat(tag)
            except ValueError:
                continue
            z = out.setdefault(quelle, {"heute": 0, "sieben_tage": 0, "monat": 0})
            if d == heute: z["heute"] += n
            if (heute - d).days < 7: z["sieben_tage"] += n
            if d.year == heute.year and d.month == heute.month: z["monat"] += n
        cur.close(); db.close()
    except Exception:
        pass   # Tabelle noch nicht vorhanden = noch nichts gezählt
    return out


def cron_flug_alerts(debug: bool = False) -> dict:
    """
    Wird von einem externen Cron-Pinger regelmäßig (idealerweise minütlich)
    aufgerufen. Prüft für jedes Flug-/Bahn-Segment, ob laut konfiguriertem
    Prüft für jedes Flug-/Bahn-Segment anhand fester Checkpoints (siehe
    segment_check_faellig), ob JETZT ein Check fällig ist, ruft bei Bedarf die
    externe API auf und verschickt bei relevanten Änderungen (Verspätung
    >= 15 Min., Stornierung, Umleitung) sofort einen Alert.

    Sparmaßnahme: Ist der zuletzt bekannte Status bereits ein Endzustand
    (angekommen/gelandet/storniert/umgeleitet), wird das Segment NICHT mehr
    weiter abgefragt – ein bereits gelandeter Flug ändert seinen Status
    praktisch nie mehr.
    """
    if debug:
        segmente, diag = ueberwachte_segmente_laden(debug=True)
        diag["verarbeitung"] = []
    else:
        segmente = ueberwachte_segmente_laden()
        diag = None
    geprueft = 0
    alerts_gesendet = 0
    fehler = []
    # v3.67: Derselbe Flug/Zug taucht je Reisendem in einem eigenen Beleg auf. Er wird je Lauf nur EINMAL abgefragt
    # (Ergebnis wird wiederverwendet) und löst je Reise nur EINEN Alarm aus.
    abfrage_cache: dict = {}
    alarm_gesendet_fuer: set = set()
    api_aufrufe = 0

    for seg in segmente:
        schritt = {"beleg_id": seg["beleg_id"], "segment_index": seg["segment_index"],
                   "transport_nummer": seg["transport_nummer"],
                   "stunden_bis_abreise": round(seg["stunden_bis_abreise"], 2)}
        alt_status = status_holen(seg["beleg_id"], seg["segment_index"])

        alter_status_text = (alt_status.get("status") or "").lower() if alt_status else ""
        ist_terminal_status = alter_status_text and any(k in alter_status_text for k in TERMINAL_STATUS_SCHLUESSELWOERTER)
        # Sicherheitsprüfung: Einem gespeicherten Endstatus nur vertrauen, wenn
        # der geplante Abflug laut AKTUELLER Berechnung auch wirklich schon
        # vergangen ist. Ohne das würde ein einmal fälschlich gespeicherter
        # Status (z.B. durch einen zwischenzeitlich behobenen Zeitzonen-Bug,
        # der die falsche Kalendertag-Instanz desselben Flugnamens abgefragt
        # hatte) für immer eine Neuprüfung blockieren, selbst wenn der echte
        # Flug noch gar nicht stattgefunden hat.
        if ist_terminal_status and seg["stunden_bis_abreise"] > 0:
            schritt["ergebnis"] = (f"Gespeicherter Endstatus ('{alt_status.get('status')}') wirkt veraltet/"
                                    f"unplausibel (Abflug laut Plan erst in {seg['stunden_bis_abreise']:.1f}h) "
                                    f"– wird sicherheitshalber neu geprüft")
        elif ist_terminal_status:
            schritt["ergebnis"] = f"Status bereits final ('{alt_status.get('status')}') – keine weitere Abfrage nötig"
            if debug: diag["verarbeitung"].append(schritt)
            continue

        naechste_checkpoints = [p.strftime("%d.%m. %H:%M") for p in _checkpoints_fuer_segment(seg, alt_status)]
        schritt["checkpoints"] = naechste_checkpoints
        schritt["letzter_check_am"] = str(alt_status.get("letzter_check_am")) if alt_status else None

        if not segment_check_faellig(seg, jetzt_lokal(), alt_status):
            schritt["ergebnis"] = "kein Checkpoint erreicht – übersprungen"
            if debug: diag["verarbeitung"].append(schritt)
            continue

        if seg["transport_typ"] not in ("Flug", "Bahn") or not seg["transport_nummer"]:
            schritt["ergebnis"] = "keine Transportnummer – übersprungen"
            if debug: diag["verarbeitung"].append(schritt)
            continue

        abfrage_key = (seg["transport_typ"], re.sub(r"\s+", "", seg["transport_nummer"]).upper(),
                       seg["abreise_datum_utc"] if seg["transport_typ"] == "Flug" else seg["abreise_datum"],
                       seg["abreise_zeit"] if seg["transport_typ"] == "Bahn" else "")
        schritt["quelle"] = "AeroDataBox" if seg["transport_typ"] == "Flug" else "Deutsche Bahn"
        if seg["transport_typ"] == "Flug":
            schritt["api_key_gesetzt"] = bool(AERODATABOX_API_KEY)
        if abfrage_key in abfrage_cache:
            ergebnis = abfrage_cache[abfrage_key]
            schritt["quelle"] += " (Ergebnis desselben Fluges/Zuges wiederverwendet, kein weiterer Aufruf)"
        else:
            gesperrt_bis = _FEHLER_SPERRE.get(abfrage_key)
            if gesperrt_bis and gesperrt_bis > jetzt_lokal():
                schritt["ergebnis"] = f"nach API-Fehler pausiert bis {gesperrt_bis.strftime('%H:%M')} (schont das Kontingent)"
                if debug: diag["verarbeitung"].append(schritt)
                continue
            if seg["transport_typ"] == "Flug":
                ergebnis = flugstatus_abrufen(seg["transport_nummer"], seg["abreise_datum_utc"])
            else:
                ergebnis = bahnstatus_abrufen(seg["transport_nummer"], seg["von_ort"], seg["nach_ort"],
                                              seg["abreise_datum"], seg["abreise_zeit"],
                                              seg.get("ankunft_lokal"))
            api_aufrufe += 1
            api_aufruf_zaehlen(schritt["quelle"])
            if ergebnis.get("quelle"):      # Diagnose: welche Schnittstelle hat geantwortet (OpenBoards oder Reserve)
                schritt["quelle"] += f" – {ergebnis['quelle']}"
            abfrage_cache[abfrage_key] = ergebnis
            if ergebnis.get("fehler"):
                _FEHLER_SPERRE[abfrage_key] = jetzt_lokal() + timedelta(minutes=FEHLER_SPERRE_MINUTEN)
            else:
                _FEHLER_SPERRE.pop(abfrage_key, None)

        schritt["api_antwort"] = ergebnis

        if ergebnis.get("fehler"):
            fehler.append(f"Beleg {seg['beleg_id']} Segment {seg['segment_index']}: {ergebnis['fehler']}")
            schritt["ergebnis"] = f"API-Fehler: {ergebnis['fehler']}"
            if debug: diag["verarbeitung"].append(schritt)
            continue

        geprueft += 1
        status_speichern(seg, ergebnis)
        schritt["ergebnis"] = "erfolgreich geprüft"

        # Bei echten Flügen (nicht Rail&Fly-Zügen) die von AeroDataBox
        # bestätigte GEPLANTE Zeit ins Segment zurückschreiben – ersetzt eine
        # von der KI nur geschätzte Ankunftszeit durch die echte, bestätigte.
        if seg["transport_typ"] == "Flug" and ergebnis.get("rohdaten"):
            try:
                segment_zeiten_korrigieren(seg["beleg_id"], seg["segment_index"], ergebnis["rohdaten"])
            except Exception:
                pass

        alarm_key = (seg["reise_code"],) + abfrage_key
        if relevante_aenderung(alt_status, ergebnis) and alarm_key in alarm_gesendet_fuer:
            alert_markieren(seg["beleg_id"], seg["segment_index"])      # gleicher Flug, gleiche Reise: Mail ging schon raus
            schritt["alert_gesendet"] = "bereits für diesen Flug in diesem Lauf versendet"
        elif relevante_aenderung(alt_status, ergebnis):
            alarm_gesendet_fuer.add(alarm_key)
            empfaenger = reisende_und_organisatoren_mailadressen(seg["reise_code"])
            betreff = (f"⚠ {seg['transport_typ']} {seg['transport_nummer']} "
                       f"({seg['von_ort']}→{seg['nach_ort']}): {ergebnis.get('status')}")
            bahn_text = _bahn_mailzeilen(ergebnis, seg) if seg["transport_typ"] == "Bahn" else ""
            text = (f"Statusänderung bei {seg['transport_typ']} {seg['transport_nummer']}\n"
                    f"Reise: {seg['reise_code']}\n"
                    f"Strecke: {seg['von_ort']} → {seg['nach_ort']}\n"
                    f"Geplante Abreise: {seg['abreise_datum'].strftime('%d.%m.%Y')} {seg['abreise_zeit']}\n"
                    f"Status: {ergebnis.get('status')}\n"
                    + (bahn_text if bahn_text else
                       f"Verspätung: {ergebnis.get('verspaetung_minuten') or 0} Minuten\n"
                       + (f"Gate: {ergebnis.get('gate')}\n" if ergebnis.get('gate') else "")
                       + (f"Terminal/Gleis: {ergebnis.get('terminal')}\n" if ergebnis.get('terminal') else "")))
            for empf in empfaenger:
                sende_mail(empf, betreff, text)
            alert_markieren(seg["beleg_id"], seg["segment_index"])
            alerts_gesendet += 1
            schritt["alert_gesendet"] = True

        if debug: diag["verarbeitung"].append(schritt)

    ergebnis = {"geprueft": geprueft, "alerts_gesendet": alerts_gesendet, "fehler": fehler,
                "segmente_im_fenster": len(segmente), "api_aufrufe": api_aufrufe}
    if debug:
        ergebnis["diagnose"] = diag
    return ergebnis


def offene_alerts_fuer_dashboard() -> list:
    """Für die Dashboard-Anzeige: Segmente mit einem AKTUELL noch bestehenden
    Problem (Verspätung ≥ Schwelle, Stornierung, Umleitung) – NICHT einfach
    jedes Segment, bei dem irgendwann in den letzten 24h mal ein Alarm
    gesendet wurde. Ein Alarm bleibt bestehen (alert_gesendet_am), auch wenn
    sich der Status später wieder normalisiert (z.B. "Expected" nach
    zwischenzeitlicher Verspätungsmeldung) – ohne diesen Filter würde die
    Box dann fälschlich einen längst unauffälligen Flug als Problem zeigen."""
    db = get_db(); cur = db.cursor()
    grenze = (jetzt_lokal() - timedelta(hours=24)).isoformat()
    P = ph()
    cur.execute(f"""SELECT beleg_id, segment_index, transport_typ, transport_nummer, von_ort, nach_ort,
                   status, verspaetung_minuten, alert_gesendet_am
                   FROM flug_status
                   WHERE alert_gesendet_am IS NOT NULL AND alert_gesendet_am >= {P}
                   ORDER BY alert_gesendet_am DESC LIMIT 20""", (grenze,))
    rows = cur.fetchall()
    cur.close(); db.close()
    out = []
    for r in rows:
        g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
        status = (g("status",6) or "")
        verspaetung = g("verspaetung_minuten",7)
        status_l = status.lower()
        ist_aktuell_problem = (
            any(k in status_l for k in ("cancel", "divert"))
            or (verspaetung is not None and verspaetung >= VERSPAETUNGS_ALARM_SCHWELLE_MIN)
        )
        if not ist_aktuell_problem:
            continue
        out.append({"beleg_id": g("beleg_id",0), "segment_index": g("segment_index",1),
                     "typ": g("transport_typ",2), "nummer": g("transport_nummer",3),
                     "von": g("von_ort",4), "nach": g("nach_ort",5),
                     "status": status, "verspaetung": verspaetung})
        if len(out) >= 5:
            break
    return out
