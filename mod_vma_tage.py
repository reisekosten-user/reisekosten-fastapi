"""
mod_vma_tage.py – VMA-Tage Berechnung, Land-Ermittlung, Mahlzeiten-Abzug
"""
from __future__ import annotations
import json, re
from datetime import date, datetime, time as _zeit, timedelta

from mod_db import get_db, ph, is_postgres, fmt_date
from mod_vma import VMA_SAETZE, IATA_TO_LAND, STADT_ZU_LAND, vma_fuer_land_erweitert, staedte_fuer_land

def vma_berechnen(voll: float, halb: float, ist_halb: bool,
                  frueh: bool, mittag: bool, abend: bool) -> tuple:
    """
    Berechnet VMA brutto und netto nach deutschem Steuerrecht.
    Abzüge: Frühstück 20%, Mittagessen 40%, Abendessen 40% vom vollen Satz.
    Basis: halber oder voller Tagessatz.
    Ergebnis nie negativ.
    """
    basis = float(halb) if ist_halb else float(voll)
    abzug = 0.0
    if frueh:   abzug += float(voll) * 0.20
    if mittag:  abzug += float(voll) * 0.40
    if abend:   abzug += float(voll) * 0.40
    brutto = basis
    netto = max(0.0, basis - abzug)
    return round(brutto, 2), round(netto, 2)


# Schreibweisen derselben Stadt: Die amtliche Liste (BMF) führt deutsche Namen („Neu Delhi“, „Kalkutta“, „Mailand“),
# Hotelbelege und Flugtickets tragen meist die englische oder die Landesschreibweise („New Delhi“, „Kolkata“, „Milan“).
# Jede Gruppe = dieselbe Stadt; Vergleich ohne Groß-/Kleinschreibung, Umlaute (ü = ue) und Satzzeichen.
_ORTS_GRUPPEN = (
    ("neu delhi", "new delhi", "delhi", "nueva delhi", "nouvelle delhi"),
    ("kalkutta", "kolkata", "calcutta"),
    ("bangalore", "bengaluru", "bengalooru"),
    ("mumbai", "bombay"),
    ("chennai", "madras"),
    ("rom", "rome", "roma"),
    ("mailand", "milan", "milano"),
    ("turin", "torino"),
    ("neapel", "naples", "napoli"),
    ("florenz", "florence", "firenze"),
    ("venedig", "venice", "venezia"),
    ("athen", "athens", "athina"),
    ("bruessel", "brussels", "bruxelles", "brussel"),
    ("genf", "geneva", "geneve", "ginevra"),
    ("zuerich", "zurich"),
    ("wien", "vienna"),
    ("prag", "prague", "praha"),
    ("warschau", "warsaw", "warszawa"),
    ("krakau", "krakow", "cracow"),
    ("kairo", "cairo", "el qahira"),
    ("peking", "beijing"),
    ("tokio", "tokyo"),
    ("hongkong", "hong kong"),
    ("moskau", "moscow", "moskva"),
    ("sankt petersburg", "st petersburg", "saint petersburg", "saint-petersburg"),
    ("kiew", "kyiv", "kiev"),
    ("bukarest", "bucharest", "bucuresti"),
    ("belgrad", "belgrade", "beograd"),
    ("lissabon", "lisbon", "lisboa"),
    ("kopenhagen", "copenhagen", "kobenhavn"),
    ("kapstadt", "cape town"),
    ("mexiko stadt", "mexico city", "ciudad de mexico"),
    ("new york", "new york city", "nyc"),
    ("washington", "washington dc", "washington d c"),
    ("luxemburg", "luxembourg"),
    ("daressalam", "dar es salaam"),
    ("addis abeba", "addis ababa"),
    ("ho chi minh stadt", "ho chi minh city", "saigon"),
    ("jakarta", "djakarta"),
        ("sao paulo", "sao paolo"),
    ("rio de janeiro", "rio"),
)


def _ort_schluessel(text) -> str:
    """Vergleichsform eines Ortsnamens: klein, ä/ö/ü/ß aufgelöst, übrige Akzente weg, Satzzeichen = Leerzeichen."""
    import unicodedata
    t = str(text or "").casefold()
    for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
        t = t.replace(a, b)
    t = "".join(c for c in unicodedata.normalize("NFKD", t) if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", t).strip()


_ORT_GRUPPE = {}
for _g in _ORTS_GRUPPEN:
    _schl = frozenset(_ort_schluessel(x) for x in _g)
    for _x in _schl:
        _ORT_GRUPPE[_x] = _schl


def _ort_varianten(text) -> set:
    """Der Name selbst und alle bekannten anderen Schreibweisen derselben Stadt."""
    k = _ort_schluessel(text)
    return set(_ORT_GRUPPE.get(k, ())) | ({k} if k else set())


def _orte_aus_adresse(adresse, ort_roh=None) -> list:
    """Mögliche Städte aus einer Hotel-Adresse, die wahrscheinlichste zuerst: erst der vom Beleg gelesene Ort,
    dann die Adressteile von hinten nach vorn (ohne die Straße, ohne Postleitzahlen). So wird auch
    „Janpath, New Delhi 110001, India“ oder „Straße 1, 110001 New Delhi“ gefunden, nicht nur der letzte Teil."""
    erg = []
    if ort_roh and str(ort_roh).strip():
        erg.append(str(ort_roh).strip())
    teile = [t.strip() for t in str(adresse or "").split(",") if t.strip()]
    for t in reversed(teile[1:]):
        t = re.sub(r"\b[A-Z]{1,3}-\d+\b", " ", t)       # D-97199
        t = re.sub(r"\b\d[\d\- ]*\b", " ", t)             # Postleitzahlen
        t = re.sub(r"\s+", " ", t).strip(" -.")
        if t and t not in erg:
            erg.append(t)
    return erg


def _staedte_override(db, land: str, ort: str | None) -> dict | None:
    """
    Prüft, ob für "ort" ein eigener importierter Städte-Satz existiert (z.B.
    Los Angeles, New York, Turin, Neu Delhi – teurer/günstiger als der Landesdurchschnitt).
    Zentral an EINER Stelle, damit alle Automatik-Pfade (Flug-Segment-Ankunft,
    Hotel-Beleg, Rückreisetag-Regel) konsequent denselben Satz für denselben
    Ort finden – vorher hat nur der Ankunftstag den Städte-Satz gefunden, der
    Abreisetag nicht, wodurch derselbe Ort (z.B. Turin) je nach Tag einen
    anderen VMA-Satz bekam.
    Der Vergleich kennt andere Schreibweisen (New Delhi = Neu Delhi, Kolkata = Kalkutta, Milan = Mailand …).
    """
    if not land or not ort:
        return None
    try:
        cur = db.cursor()
        staedte = staedte_fuer_land(cur, land)
        cur.close()
    except Exception:
        return None
    varianten = _ort_varianten(ort)
    if not varianten:
        return None
    # 1. Treffer: gleicher Name (auch in anderer Schreibweise)
    treffer = next((s for s in staedte if varianten & _ort_varianten(s)), None)
    if not treffer:
        # 2. Treffer: Die Stadt steckt als ganzes Wort im Text („Neu Delhi 110001“, „Los Angeles International Airport“).
        #    Umgekehrt (Text steckt im Städtenamen) nur bei mindestens zwei Wörtern – sonst würde das Land
        #    „Mexiko“ die Stadt „Mexiko Stadt“ treffen.
        def _steckt_in(klein, gross):
            return f" {klein} " in f" {gross} "
        treffer = next((s for s in staedte
                        if any(len(a) >= 4 and len(b) >= 4 and
                               (_steckt_in(b, a) or (len(a.split()) >= 2 and _steckt_in(a, b)))
                               for a in varianten for b in _ort_varianten(s))), None)
    if not treffer:
        return None
    try:
        cur = db.cursor()
        info = vma_fuer_land_erweitert(cur, land, ort=treffer)
        cur.close()
        return {"voll": info["voll"], "halb": info["halb"], "ort": treffer}
    except Exception:
        return None


def _staedte_override_adresse(db, land: str, adresse, ort_roh=None) -> dict | None:
    """Städte-Satz für ein Hotel: der Reihe nach alle möglichen Orte aus Beleg-Ort und Adresse prüfen."""
    for kandidat in _orte_aus_adresse(adresse, ort_roh):
        o = _staedte_override(db, land, kandidat)
        if o:
            return o
    return None


def _manueller_ortssatz(db, reise_code: str, land: str, datum_s: str) -> dict | None:
    """Hat jemand für dieses Land und diesen Tag unter „🌍 + Land“ bewusst einen Ort gewählt (z. B. Indien – Neu Delhi),
    gilt dessen Satz, wenn die Automatik zwar das Land, aber keine Stadt gefunden hat."""
    if not land:
        return None
    P = ph()
    try:
        cur = db.cursor()
        cur.execute(f"""SELECT ort, vma_voll, vma_halb FROM reise_laender
            WHERE reise_code={P} AND land_code={P} AND ort IS NOT NULL AND ort<>''
            AND datum_von<={P} AND datum_bis>={P} ORDER BY id LIMIT 1""", (reise_code, land, datum_s, datum_s))
        row = cur.fetchone()
        cur.close()
    except Exception:
        try: db.rollback()
        except Exception: pass
        return None
    if not row:
        return None
    ort = row[0] if isinstance(row, tuple) else row["ort"]
    voll = row[1] if isinstance(row, tuple) else row["vma_voll"]
    halb = row[2] if isinstance(row, tuple) else row["vma_halb"]
    if voll is None or halb is None:
        return None
    return {"voll": float(voll), "halb": float(halb), "ort": ort}


def _seg_datum(text):
    """'2026-12-03' oder '03.12.2026' -> date, sonst None."""
    t = str(text or "").strip()
    try:
        if re.match(r"^\d{4}-\d{2}-\d{2}", t):
            return date.fromisoformat(t[:10])
        m = re.match(r"^(\d{1,2})\.(\d{1,2})\.(\d{4})", t)
        if m:
            return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
    except ValueError:
        pass
    return None


def _seg_zeitpunkt(datum, zeit):
    """Datum + 'HH:MM' als einfache (zonenlose) Zeit; fehlt die Uhrzeit, gilt 00:00. Ohne Datum: None."""
    if datum is None:
        return None
    m = re.match(r"^\s*(\d{1,2}):(\d{2})", str(zeit or ""))
    mi = int(m.group(1)) * 60 + int(m.group(2)) if m else 0
    return datetime.combine(datum, _zeit(0, 0)) + timedelta(minutes=mi)


def _gleicher_ort(iata_a, ort_a, iata_b, ort_b) -> bool:
    """Gleicher Flughafen (IATA) bzw. gleicher Ortsname."""
    if iata_a and iata_b:
        return str(iata_a).strip().upper() == str(iata_b).strip().upper()
    a, b = (ort_a or "").strip().lower(), (ort_b or "").strip().lower()
    return bool(a) and a == b


# Längster Aufenthalt am Umsteigeort, der noch als reiner Umstieg gilt (kein Tätigkeitsort)
UMSTIEG_MAX = timedelta(hours=12)


def land_fuer_letzten_tag(reise_code: str, datum: date, db, eintaegig: bool, debug: bool = False,
                          info: dict | None = None):
    """
    Ermittelt das Land für den ABREISETAG nach der korrekten gesetzlichen Regel
    (§ 9 Abs. 4a EStG, BMF-Schreiben v. 5.12.2025): Hier zählt NICHT der
    Ankunftsort der Heimreise (der ist ja meist Deutschland), sondern:

    - Bei mehrtägigen Reisen: der letzte tatsächliche Tätigkeitsort VOR der
      Heimreise = Abflugort der ERSTEN Etappe der Rückreise. Zwischenlandungen/
      Umstiege auf dem Rückweg zählen nicht als Tätigkeitsort.
      Seit v3.87 gilt das auch, wenn die Rückreise schon am Vortag begann und der
      Reisende erst am letzten Tag landet (Nachtflug, z. B. USA -> Deutschland,
      Landung morgens, danach nur noch Heimfahrt): Es zählt weiter das Ausland
      (hier USA), nicht Deutschland.
    - Bei eintägigen Reisen (Hin- und Rückreise am selben Tag): das zuletzt im
      Tagesverlauf besuchte AUSLÄNDISCHE Land (auch hier zählt ein reiner
      Umstieg nicht als Tätigkeitsort, wird hier vereinfachend über den
      letzten fremden Flughafen im chronologischen Verlauf angenähert).

    Gibt (Land, Städte-Satz) zurück, Land None wenn nicht ermittelbar (dann greift
    die normale Logik in land_fuer_tag als Rückfall). Mit debug=True wird
    stattdessen (land, override, diagnose_dict) zurückgegeben.
    info (optional): wird mit {"ueber_nacht": True/False} gefüllt.
    """
    cur = db.cursor()
    P = ph()
    datum_s = datum.isoformat()
    datum_de = datum.strftime("%d.%m.%Y")
    vortag_s = (datum - timedelta(days=1)).isoformat()
    diag = {"gesuchtes_datum": f"{datum_s} / {datum_de}", "belege_gefunden": 0,
            "segmente_gesamt": 0, "segmente_heute": [], "ergebnis": None, "hinweis": ""}

    cur.execute(f"""SELECT id, ki_json FROM belege
        WHERE reise_code={P} AND transportart='Flug'
        AND (event_datum_von={P} OR event_datum_bis={P} OR event_datum_von={P} OR event_datum_bis={P})""",
        (reise_code, datum_s, datum_s, vortag_s, vortag_s))

    belege_rows = cur.fetchall()
    diag["belege_gefunden"] = len(belege_rows)
    alle = []                                  # alle Segmente der gefundenen Belege
    for row in belege_rows:
        bid = row[0] if isinstance(row, tuple) else row["id"]
        ki_str = row[1] if isinstance(row, tuple) else row["ki_json"]
        if not ki_str: continue
        try:
            segs = json.loads(ki_str).get("segmente") or []
            diag["segmente_gesamt"] += len(segs)
            for s in segs:
                ab_d = _seg_datum(s.get("abreise_datum"))
                an_d = _seg_datum(s.get("ankunft_datum")) or ab_d
                alle.append({"s": s, "bid": bid, "ab_d": ab_d, "an_d": an_d,
                             "ab": _seg_zeitpunkt(ab_d, s.get("abreise_zeit")),
                             "an": _seg_zeitpunkt(an_d, s.get("ankunft_zeit")), "treffer": False})
        except Exception as e:
            if debug: diag["hinweis"] += f" JSON-Fehler bei Beleg {bid}: {e}."
    cur.close()

    # Abflug am gesuchten Tag (wie bisher) – bei mehrtägigen Reisen zusätzlich: am Vortag gestartet, heute gelandet
    heute = [x for x in alle if x["ab_d"] == datum]
    ueber_nacht = [x for x in alle if x["ab_d"] is not None and x["ab_d"] < datum and x["an_d"] == datum]
    for x in heute:
        x["treffer"] = True
    if not eintaegig:
        for x in ueber_nacht:
            x["treffer"] = True
    if debug:
        for x in alle:
            s = x["s"]
            diag["segmente_heute"].append({
                "beleg_id": x["bid"], "abreise_datum_im_segment": s.get("abreise_datum", "") or "",
                "von_iata": s.get("von_iata"), "von_ort": s.get("von_ort"),
                "abreise_zeit": s.get("abreise_zeit"), "treffer": x["treffer"],
            })

    kandidaten = [x for x in alle if x["treffer"]]
    if not kandidaten:
        diag["hinweis"] += " Keine Segmente mit passendem abreise_datum gefunden -> Rückfall auf normale Logik."
        return (None, None, diag) if debug else (None, None)

    kandidaten.sort(key=lambda x: (x["ab"] or datetime.min, x["s"].get("abreise_zeit") or ""))

    if eintaegig:
        # Letztes im Tagesverlauf besuchtes ausländisches Land
        land = None
        ort_gefunden = None
        for x in kandidaten:
            s = x["s"]
            for ort_key, iata_key in (("von_ort","von_iata"), ("nach_ort","nach_iata")):
                iata = s.get(iata_key)
                if iata and iata in IATA_TO_LAND and IATA_TO_LAND[iata] != "DE":
                    land = IATA_TO_LAND[iata]
                    ort_gefunden = s.get(ort_key)
                elif not iata:
                    ort = (s.get(ort_key) or "").strip().lower()
                    if ort in STADT_ZU_LAND and STADT_ZU_LAND[ort] != "DE":
                        land = STADT_ZU_LAND[ort]
                        ort_gefunden = s.get(ort_key)
        diag["ergebnis"] = land
        override = _staedte_override(db, land, ort_gefunden) if land else None
        if info is not None: info["ueber_nacht"] = False
        return (land, override, diag) if debug else (land, override)
    else:
        # Abflugort der ersten Etappe der Rückreise = letzter Tätigkeitsort.
        # Umstiege (höchstens UMSTIEG_MAX Aufenthalt am selben Flughafen) gehören noch zur Rückreise:
        # von der ersten Etappe des Tages rückwärts bis zum eigentlichen Start der Heimreise.
        start = kandidaten[0]
        for _ in range(6):
            vor = [p for p in alle if p is not start and p["an"] is not None and start["ab"] is not None
                   and _gleicher_ort(p["s"].get("nach_iata"), p["s"].get("nach_ort"),
                                     start["s"].get("von_iata"), start["s"].get("von_ort"))
                   and timedelta(0) <= start["ab"] - p["an"] <= UMSTIEG_MAX]
            if not vor:
                break
            start = max(vor, key=lambda p: p["an"])
        nacht = bool(start["ab_d"] and start["ab_d"] < datum)
        if info is not None: info["ueber_nacht"] = nacht
        if nacht:
            diag["hinweis"] += " Rückreise begann am Vortag (Nachtflug): maßgebend ist der Abflugort der ersten Etappe."
        erste_etappe = start["s"]
        iata = erste_etappe.get("von_iata")
        land = None
        von_ort_roh = erste_etappe.get("von_ort")
        if iata and iata in IATA_TO_LAND:
            land = IATA_TO_LAND[iata]
        else:
            von_ort = (von_ort_roh or "").strip().lower()
            if von_ort in STADT_ZU_LAND:
                land = STADT_ZU_LAND[von_ort]
            elif debug:
                diag["hinweis"] += f" von_iata='{iata}' nicht in IATA_TO_LAND UND von_ort='{von_ort}' nicht in STADT_ZU_LAND."
        diag["ergebnis"] = land
        # Städte-Sonderfall (z.B. Turin) auch hier prüfen – KONSISTENT mit dem
        # Flug-Segment-Ankunftsschritt oben, sonst bekommt derselbe Ort am
        # Ankunftstag einen anderen VMA-Satz als am Abreisetag.
        override = _staedte_override(db, land, von_ort_roh) if land else None
        return (land, override, diag) if debug else (land, override)


def land_fuer_tag(reise_code: str, datum: date, db,
                   ist_letzter_tag: bool = False, eintaegig: bool = False) -> tuple:
    """
    Ermittelt das Land für einen Tag. Reihenfolge:
    0. Sonderregel Abreisetag/eintägige Reise: letzter tatsächlicher
       Tätigkeitsort (siehe land_fuer_letzten_tag) – NICHT der Ankunftsort
       der Heimreise, der wäre bei einer Rückreise nach Deutschland meist
       falsch (würde fälschlich den Inlandssatz auslösen).
    1. Flug-Segmenten (Ankunftsland des letzten an diesem Tag ankommenden Segments)
    2. Hotel-Belegen (Land des Hotels an diesem Tag)
    3. Reise-Länder-Tabelle (manuell hinterlegt, inkl. Orts-/Städte-Sonderfälle)
    Gibt (land_code, land_name, quelle, override) zurück.
    override ist None oder {"voll": x, "halb": y} – wenn gesetzt, hat der beim
    manuellen Land-Eintrag hinterlegte Satz Vorrang vor dem Standard-Satz.
    """
    P = ph()
    datum_s = datum.isoformat()

    if ist_letzter_tag:
        _nachtinfo = {}
        sonderfall_land, sonderfall_override = land_fuer_letzten_tag(reise_code, datum, db, eintaegig, info=_nachtinfo)
        if sonderfall_land:
            # ALLGEMEINGÜLTIGE Ergänzung: Findet die Flugsegment-basierte Regel
            # zwar das richtige LAND, aber KEINEN Städte-Satz (z.B. weil der
            # Rückflug technisch woanders abgeht, keine Koordinaten/IATA hat,
            # oder die Stadt im Flugsegment nicht exakt zum importierten
            # Städtenamen passt), zusätzlich prüfen, ob ein HOTEL-Aufenthalt
            # (checkin bis checkout, inkl. Checkout-Tag selbst) diesen Tag
            # abdeckt – Hotels sind über die echte, geokodierte Adresse
            # zuverlässiger einer Stadt zuzuordnen als ein Flugsegment-Ortsname.
            # Das behebt diese Klasse von Inkonsistenz (unterschiedlicher Satz
            # für denselben Ort je nach Wochentag) grundsätzlich, nicht nur für
            # einen einzelnen zufällig aufgefallenen Fall.
            if not sonderfall_override:
                cur_h = db.cursor()
                cur_h.execute(f"""SELECT hotel_adresse, event_ort_von FROM belege
                    WHERE reise_code={P} AND transportart='Hotel'
                    AND hotel_checkin_datum<={P} AND hotel_checkout_datum>={P}
                    LIMIT 1""", (reise_code, datum_s, datum_s))
                hrow = cur_h.fetchone()
                cur_h.close()
                if hrow:
                    hadresse = hrow[0] if isinstance(hrow, tuple) else hrow["hotel_adresse"]
                    hort = hrow[1] if isinstance(hrow, tuple) else hrow["event_ort_von"]
                    sonderfall_override = _staedte_override_adresse(db, sonderfall_land, hadresse, hort)
            if not sonderfall_override:
                sonderfall_override = _manueller_ortssatz(db, reise_code, sonderfall_land, datum_s)

            if sonderfall_override:
                lname = f'{VMA_SAETZE.get(sonderfall_land, {}).get("name", sonderfall_land)} – {sonderfall_override["ort"]}'
            else:
                lname = VMA_SAETZE.get(sonderfall_land, {}).get("name", sonderfall_land)
            _q = "Letzter Tätigkeitsort (Rückreise über Nacht)" if _nachtinfo.get("ueber_nacht") else "Letzter Tätigkeitsort (Abreise)"
            return sonderfall_land, lname, _q, sonderfall_override

    cur = db.cursor()

    # 1. Flug-Segmente: letztes Segment das an diesem Tag ankommt
    cur.execute(f"""SELECT ki_json FROM belege
        WHERE reise_code={P} AND transportart='Flug'
        AND (event_datum_von={P} OR event_datum_bis={P})
        ORDER BY erstellt DESC""", (reise_code, datum_s, datum_s))

    letztes_land = None
    letztes_iata = None
    letzter_ort = None
    for row in cur.fetchall():
        ki_str = row[0] if isinstance(row, tuple) else row["ki_json"]
        if not ki_str: continue
        try:
            ki = json.loads(ki_str)
            segs = ki.get("segmente") or []
            # Segmente die an diesem Tag ankommen
            for s in segs:
                an_dat = s.get("ankunft_datum","")
                if an_dat == datum_s or an_dat == datum.strftime("%d.%m.%Y"):
                    nach_iata = s.get("nach_iata","")
                    if nach_iata and nach_iata in IATA_TO_LAND:
                        letztes_iata = nach_iata
                        letztes_land = IATA_TO_LAND[nach_iata]
                        letzter_ort = s.get("nach_ort") or None
                    elif not letztes_land:
                        nach_ort = (s.get("nach_ort") or "").strip().lower()
                        if nach_ort in STADT_ZU_LAND:
                            letztes_land = STADT_ZU_LAND[nach_ort]
                            letzter_ort = s.get("nach_ort") or None
        except: pass

    if letztes_land:
        # Städte-Sonderfall automatisch erkennen (z.B. Los Angeles, New York –
        # diese Sätze sind über "VMA-Sätze importieren" bereits in der DB,
        # wurden bisher aber nur bei manueller Länder-Eingabe genutzt, nicht
        # bei der automatischen Erkennung aus Flugsegmenten).
        override = _staedte_override(db, letztes_land, letzter_ort)
        if override:
            lname = f'{VMA_SAETZE.get(letztes_land, {}).get("name", letztes_land)} – {override["ort"]}'
            cur.close()
            return letztes_land, lname, "Flug-Segment (Städte-Satz)", override
        manuell = _manueller_ortssatz(db, reise_code, letztes_land, datum_s)
        if manuell:
            lname = f'{VMA_SAETZE.get(letztes_land, {}).get("name", letztes_land)} – {manuell["ort"]}'
            cur.close()
            return letztes_land, lname, "Flug-Segment (Ort manuell gewählt)", manuell
        lname = VMA_SAETZE.get(letztes_land, {}).get("name", letztes_land)
        cur.close()
        return letztes_land, lname, "Flug-Segment", None

    # 2. Hotel-Beleg: Hotel das an diesem Tag aktiv ist. WICHTIG: Checkout-Tag
    # bewusst MIT eingeschlossen (<=, nicht <) – der Reisende ist an diesem
    # Tag ja real noch am Ort, bevor er abreist. Vorher wurde der Checkout-Tag
    # ausgeschlossen, wodurch z.B. ein letzter Reisetag ohne eigenen Rückflug
    # (Checkout = letzter Tag) auf einen schlechteren Rückfall (Standard/alte
    # manuelle Reise-Land-Einträge) durchgefallen ist, obwohl das Hotel den
    # Tag eigentlich klar abdeckt.
    # Bei mehreren passenden Hotels (z.B. eine alte Dublette desselben
    # Buchungsvorgangs) wird bewusst eines mit einem KONKRETEN Land bevorzugt
    # – "DE" ist der allgemeine Rückfallwert, wenn nichts Genaueres erkannt
    # wurde, also die unsicherste Angabe, und soll bei einer Dublette nicht
    # "gewinnen".
    cur.execute(f"""SELECT land_beleg, hotel_adresse, event_ort_von FROM belege
        WHERE reise_code={P} AND transportart='Hotel'
        AND hotel_checkin_datum<={P} AND hotel_checkout_datum>={P}
        ORDER BY (land_beleg = 'DE') ASC, (hotel_checkin_datum = {P}) DESC, id DESC""",
        (reise_code, datum_s, datum_s, datum_s))
    row = cur.fetchone()
    if row:
        land = (row[0] if isinstance(row, tuple) else row["land_beleg"]) or ""
        adresse = (row[1] if isinstance(row, tuple) else row["hotel_adresse"]) or ""
        hotel_ort = (row[2] if isinstance(row, tuple) else row["event_ort_von"]) or ""
        if land and land in VMA_SAETZE:
            # Stadt aus Beleg-Ort und Adresse bestimmen (alle Adressteile ohne Straße und Postleitzahl,
            # auch andere Schreibweisen wie „New Delhi“) und gegen importierte Städte-Sätze prüfen
            override = _staedte_override_adresse(db, land, adresse, hotel_ort)
            if override:
                lname = f'{VMA_SAETZE.get(land, {}).get("name", land)} – {override["ort"]}'
                cur.close()
                return land, lname, "Hotel-Beleg (Städte-Satz)", override
            manuell = _manueller_ortssatz(db, reise_code, land, datum_s)
            if manuell:
                lname = f'{VMA_SAETZE.get(land, {}).get("name", land)} – {manuell["ort"]}'
                cur.close()
                return land, lname, "Hotel-Beleg (Ort manuell gewählt)", manuell
            lname = VMA_SAETZE.get(land, {}).get("name", land)
            cur.close()
            return land, lname, "Hotel-Beleg", None

    # 3. Reise-Länder (manuell, inkl. Orts-Sonderfall wie z.B. Los Angeles)
    cur.execute(f"""SELECT land_code, land_name, vma_voll, vma_halb FROM reise_laender
        WHERE reise_code={P} AND datum_von<={P} AND datum_bis>={P}
        ORDER BY id LIMIT 1""", (reise_code, datum_s, datum_s))
    row = cur.fetchone()
    if row:
        lcode = row[0] if isinstance(row, tuple) else row["land_code"]
        lname = row[1] if isinstance(row, tuple) else row["land_name"]
        voll = row[2] if isinstance(row, tuple) else row["vma_voll"]
        halb = row[3] if isinstance(row, tuple) else row["vma_halb"]
        override = {"voll": float(voll), "halb": float(halb)} if voll is not None and halb is not None else None
        cur.close()
        return lcode, lname, "Manuell", override

    cur.close()
    return "DE", "Deutschland", "Standard", None

def fruehstueck_aus_beleg(reise_code: str, datum: date, db) -> bool:
    """
    Prüft ob ein Hotel-Beleg für diesen Tag Frühstück enthält.
    GPT erkennt 'inkl. Frühstück' → fruehstueck=True.
    """
    cur = db.cursor()
    P = ph()
    datum_s = datum.isoformat()
    cur.execute(f"""SELECT ki_json FROM belege
        WHERE reise_code={P} AND transportart='Hotel'
        AND hotel_checkin_datum<={P} AND hotel_checkout_datum>={P}""",
        (reise_code, datum_s, datum_s))
    row = cur.fetchone()
    cur.close()
    if not row: return False
    ki_str = row[0] if isinstance(row, tuple) else row["ki_json"]
    if not ki_str: return False
    try:
        ki = json.loads(ki_str)
        rohtext = ki.get("rohtext","") or ""
        notiz = ki.get("notiz","") or ""
        combined = (rohtext + notiz).lower()
        keywords = ["frühstück","fruehstueck","breakfast","petit-déjeuner",
                    "inkl. frühstück","with breakfast","bb ","b&b"]
        return any(k in combined for k in keywords)
    except: return False

def vma_tage_generieren(reise_code: str, db) -> int:
    """
    Generiert oder aktualisiert VMA-Tage für eine Reise.
    - Iteriert über alle Tage zwischen Abreise und Rückkehr
    - Ermittelt Land aus Belegen/Ländern
    - Erster + letzter Tag = halber Satz
    - Frühstück aus Hotel-Beleg automatisch
    - Überschreibt NICHT manuell geänderte Einträge (quelle='manuell')
    Gibt Anzahl erstellter/aktualisierter Tage zurück.
    """
    cur = db.cursor()
    P = ph()

    cur.execute(f"SELECT abreise, rueckkehr, status FROM reisen WHERE code={P}", (reise_code,))
    r = cur.fetchone()
    if r and ((r["status"] if hasattr(r, "keys") else r[2]) or "aktiv") != "aktiv":
        cur.close()
        return 0                                  # abgesagte/verschobene Reise: keine VMA-Tage mehr berechnen
    if not r:
        cur.close(); return 0

    ab = r[0] if isinstance(r, tuple) else r["abreise"]
    zu = r[1] if isinstance(r, tuple) else r["rueckkehr"]

    if isinstance(ab, str): ab = date.fromisoformat(ab[:10])
    if isinstance(zu, str): zu = date.fromisoformat(zu[:10])

    tage = (zu - ab).days + 1
    eintaegig = (tage == 1)
    count = 0

    for i in range(tage):
        tag = ab + timedelta(days=i)
        ist_halb = (i == 0 or i == tage - 1)
        ist_erster_tag = (i == 0)
        ist_letzter_tag = (i == tage - 1)

        # Manuell geänderte Einträge nicht überschreiben
        cur.execute(f"""SELECT id, quelle, trennungspauschale_quelle, trennungspauschale,
                        tatsaechliche_uhrzeit, land_code, land_name, vma_satz_voll, vma_satz_halb, satz_hinweis,
                        ist_halber_satz, fruehstueck, mittagessen, abendessen
                        FROM vma_tage WHERE reise_code={P} AND datum={P}""",
                    (reise_code, tag.isoformat()))
        existing = cur.fetchone()
        trenn_quelle_alt = None
        trenn_alt = None
        tatsaechliche_zeit_alt = None
        hinweis_alt = None
        if existing:
            hinweis_alt = existing[9] if isinstance(existing, tuple) else existing["satz_hinweis"]
            q = (existing[1] if isinstance(existing, tuple) else existing["quelle"]) or ""
            trenn_quelle_alt = (existing[2] if isinstance(existing, tuple) else existing["trennungspauschale_quelle"]) or "auto"
            trenn_alt = existing[3] if isinstance(existing, tuple) else existing["trennungspauschale"]
            tatsaechliche_zeit_alt = existing[4] if isinstance(existing, tuple) else existing["tatsaechliche_uhrzeit"]
            if q == "manuell":
                # Manuell → Land, Sätze und Mahlzeiten nicht anfassen. Nur die Lage in der Reise zieht nach
                # (halber Satz am ersten/letzten Tag): Wurde die Reise verlängert oder verkürzt, wäre der Tag
                # sonst mit dem falschen Satz eingefroren.
                g_ex = (lambda k, i: existing[i] if isinstance(existing, tuple) else existing[k])
                if bool(g_ex("ist_halber_satz", 10)) != ist_halb:
                    try:
                        brutto_m, netto_m = vma_berechnen(g_ex("vma_satz_voll", 7), g_ex("vma_satz_halb", 8), ist_halb,
                                                          bool(g_ex("fruehstueck", 11)), bool(g_ex("mittagessen", 12)),
                                                          bool(g_ex("abendessen", 13)))
                        trenn_m = (trenn_alt or 0) if trenn_quelle_alt == "manuell" else trennungspauschale_berechnen(
                            tag, ist_halb, ist_erster_tag, ist_letzter_tag, tatsaechliche_zeit_alt)
                        cur.execute(f"""UPDATE vma_tage SET ist_halber_satz={P}, vma_brutto={P}, vma_netto={P},
                                        trennungspauschale={P} WHERE reise_code={P} AND datum={P}""",
                                    (ist_halb, brutto_m, netto_m, trenn_m, reise_code, tag.isoformat()))
                        count += 1
                    except (TypeError, ValueError):
                        pass
                continue

        lcode, lname, quelle, override = land_fuer_tag(reise_code, tag, db, ist_letzter_tag, eintaegig)
        if override:
            voll = override["voll"]; halb = override["halb"]
        else:
            # WICHTIG: Immer zuerst die importierte Liste (offizielle BMF-Quelle,
            # via "VMA-Sätze importieren") fragen – die statische VMA_SAETZE im
            # Code ist nur ein Rückfall für Länder, die noch nie importiert
            # wurden, und kann veraltet oder ungenau sein.
            info = vma_fuer_land_erweitert(cur, lcode, ort=None)
            voll = info["voll"]; halb = info["halb"]

        # Frühstück aus Beleg
        frueh = fruehstueck_aus_beleg(reise_code, tag, db)
        brutto, netto = vma_berechnen(voll, halb, ist_halb, frueh, False, False)

        # Trennungspauschale (Wochenend-Sonderregelung): manuell gesetzte Werte
        # bleiben unangetastet, sonst automatische Berechnung.
        if trenn_quelle_alt == "manuell":
            trennung = trenn_alt or 0
        else:
            trennung = trennungspauschale_berechnen(tag, ist_halb, ist_erster_tag, ist_letzter_tag,
                                                      tatsaechliche_zeit_alt)

        if existing:
            # Hat sich der Satz gegenüber der letzten Berechnung geändert, merkt sich der Tag einen Hinweis
            # (bleibt stehen, bis er am Tag mit „OK“ bestätigt wird).
            alt_land = existing[5] if isinstance(existing, tuple) else existing["land_code"]
            alt_name = existing[6] if isinstance(existing, tuple) else existing["land_name"]
            alt_voll = existing[7] if isinstance(existing, tuple) else existing["vma_satz_voll"]
            alt_halb = existing[8] if isinstance(existing, tuple) else existing["vma_satz_halb"]
            hinweis_neu = satz_aenderung_text(alt_land, alt_name, alt_voll, alt_halb, lcode, lname, voll, halb)
            hinweis = hinweis_neu or hinweis_alt
            cur.execute(f"""UPDATE vma_tage SET
                land_code={P}, land_name={P}, vma_satz_voll={P}, vma_satz_halb={P},
                ist_halber_satz={P}, fruehstueck={P}, vma_brutto={P}, vma_netto={P},
                quelle={P}, trennungspauschale={P}, satz_hinweis={P} WHERE reise_code={P} AND datum={P}""",
                (lcode, lname, voll, halb, ist_halb, frueh, brutto, netto,
                 quelle, trennung, hinweis, reise_code, tag.isoformat()))
        else:
            cur.execute(f"""INSERT INTO vma_tage
                (reise_code, datum, land_code, land_name, vma_satz_voll, vma_satz_halb,
                 ist_halber_satz, fruehstueck, mittagessen, abendessen,
                 vma_brutto, vma_netto, quelle, trennungspauschale)
                VALUES ({P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P})""",
                (reise_code, tag.isoformat(), lcode, lname, voll, halb,
                 ist_halb, frueh, False, False, brutto, netto, quelle, trennung))
        count += 1

    # Wurden Abreise/Rückkehr geändert: automatisch erzeugte Tage außerhalb des neuen Zeitraums entfernen
    # (manuell geänderte Tage bleiben erhalten).
    cur.execute(f"""DELETE FROM vma_tage WHERE reise_code={P} AND (datum<{P} OR datum>{P})
                    AND (quelle IS NULL OR quelle<>'manuell')""",
                (reise_code, ab.isoformat(), zu.isoformat()))

    db.commit()
    cur.close()
    try:                       # Portal-Tage der Reisenden mit der Reise-Seite abgleichen (Land, Sätze, ½ Satz, Frühstück)
        from mod_portal import von_reise_uebernehmen
        von_reise_uebernehmen(reise_code, mahlzeiten="neue")
    except Exception as ex:
        print(f"[VMA] Portal-Abgleich für {reise_code} fehlgeschlagen: {ex}")
    return count


def satz_aenderung_text(alt_land, alt_name, alt_voll, alt_halb, neu_land, neu_name, neu_voll, neu_halb) -> str | None:
    """Kurzer Hinweis, wenn sich Land oder Satz eines Tages gegenüber vorher geändert hat, sonst None."""
    try:
        av, ah, nv, nh = float(alt_voll), float(alt_halb), float(neu_voll), float(neu_halb)
    except (TypeError, ValueError):
        return None
    if (alt_land or "") == (neu_land or "") and abs(av - nv) < 0.005 and abs(ah - nh) < 0.005:
        return None
    return (f"Satz geändert: vorher {alt_name or alt_land} {av:.2f} € (halb {ah:.2f} €) "
            f"→ jetzt {neu_name or neu_land} {nv:.2f} € (halb {nh:.2f} €)")


def vma_auto_fuer_beleg(beleg_id) -> int:
    """Wie vma_auto_aktualisieren, für die Reise, der der Beleg zugeordnet ist (kein Beleg/keine Reise: nichts)."""
    try:
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT reise_code FROM belege WHERE id={ph()}", (beleg_id,))
        r = cur.fetchone(); cur.close(); db.close()
    except Exception as ex:
        print(f"[VMA] Reise zu Beleg {beleg_id} nicht gelesen: {ex}")
        return 0
    code = (r[0] if isinstance(r, tuple) else r["reise_code"]) if r else None
    return vma_auto_aktualisieren(code)


def vma_auto_aktualisieren(reise_code) -> int:
    """Berechnet die VMA-Tage einer Reise neu, mit eigener Datenbank-Verbindung.
    Wird nach jeder Änderung aufgerufen, die den Satz beeinflusst (Reise anlegen/ändern, Länder, Hotel-/Flugbelege).
    Ein Fehler hier bricht die aufrufende Aktion nie ab."""
    if not reise_code:
        return 0
    try:
        db = get_db()
        try:
            return vma_tage_generieren(str(reise_code).upper(), db)
        finally:
            db.close()
    except Exception as ex:
        print(f"[VMA] Automatische Berechnung für {reise_code} fehlgeschlagen: {ex}")
        return 0


def trennungspauschale_berechnen(tag: date, ist_halber_reisetag: bool,
                                  ist_erster_tag: bool = False, ist_letzter_tag: bool = False,
                                  tatsaechliche_zeit: str | None = None) -> float:
    """
    Trennungspauschale für Wochenend-Reisetage (betriebliche Sonderregelung):
    - Voller Reisetag an einem Samstag/Sonntag: 80 EUR
    - An- oder Abreisetag (halber VMA-Satz), der auf ein Wochenende fällt: 40 EUR,
      ABER nur wenn die 12-Uhr-Grenze tatsächlich erfüllt ist:
        · Antritt-Tag: 40 EUR nur, wenn VOR 12 Uhr losgefahren wurde
        · End-Tag: 40 EUR nur, wenn NACH 12 Uhr beendet wurde
      Ist die tatsächliche Uhrzeit noch nicht erfasst, gilt vorläufig die alte
      Pauschale (40 EUR) als Rückfall – sobald die echte Uhrzeit eingetragen
      wird, wird automatisch nachgerechnet (auch rückwirkend auf 0 EUR, falls
      die 12-Uhr-Grenze tatsächlich nicht erfüllt war).
    - An Werktagen: 0 EUR
    """
    ist_wochenende = tag.weekday() in (5, 6)  # 5=Samstag, 6=Sonntag
    if not ist_wochenende:
        return 0.0
    if not ist_halber_reisetag:
        return 80.0

    if tatsaechliche_zeit:
        try:
            stunde, minute = (int(x) for x in tatsaechliche_zeit.strip().split(":")[:2])
            vor_12 = (stunde, minute) < (12, 0)
            if ist_erster_tag:
                return 40.0 if vor_12 else 0.0
            if ist_letzter_tag:
                return 40.0 if not vor_12 else 0.0
        except Exception:
            pass  # unparsbare Uhrzeit -> Rückfall unten

    return 40.0  # tatsächliche Uhrzeit (noch) nicht bekannt -> alte Pauschale als Rückfall


