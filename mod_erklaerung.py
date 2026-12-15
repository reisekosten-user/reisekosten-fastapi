"""
mod_erklaerung.py – Erklärung des Reisenden (digitale Unterschrift) und Freigabe (Vier-Augen-Prinzip)
vor der Übergabe der Reisekostenabrechnung an Habel.

Ablauf (je Reise und Reisendem):
  1. Der Reisende hat alle Belege eingereicht und gibt im Portal seine Erklärung ab: vier Pflicht-Haken
     (vollständig, richtig, tatsächlich entstanden/keine Doppelerstattung, Folgen bekannt), Name,
     gezeichnete Unterschrift und ein 6-stelliger Code, der per Mail an seine Firmenadresse geht.
  2. Ein Organisator (nicht der Reisende selbst) prüft die Abrechnung und gibt sie frei – oder schickt sie
     mit Begründung zurück.
  3. Erst wenn Erklärung und Freigabe vorliegen, darf die Reise an Habel gehen.

Schutz vor nachträglichen Änderungen:
  * Beim Unterschreiben wird eine Prüfsumme (SHA-256) über das gebildet, was der Reisende eingereicht hat
    (Belege und ihre Dateien, Reisetage, Kilometer, Zusatzbelege). Ändert sich danach etwas davon, ist die
    Unterschrift ungültig und der Reisende muss neu unterschreiben.
  * Bei der Freigabe wird zusätzlich eine Prüfsumme über Beträge, Prüfstatus und VMA gebildet.
    Ändert sich danach etwas, ist die Freigabe ungültig.
  * Jeder Schritt steht mit Zeit, Person und IP im Protokoll (Tabelle reise_erklaerung_protokoll).

Rechtlicher Rahmen: einfache elektronische Signatur nach eIDAS (Art. 3 Nr. 10) mit Nachweisdaten; für eine interne
Reisekostenabrechnung genügt das (keine qualifizierte Signatur nötig). Aufbewahrung: wie die Reisekostenabrechnung.

Wirksam nur für die Reisen aus den Einstellungen (Standard: 26-030). Im Testbetrieb gehen alle Mails an die
Test-Adresse statt an die Reisenden.
"""
from __future__ import annotations
import base64
import hashlib
import io
import json
import re
import secrets
from datetime import date, datetime, timedelta, timezone

from mod_db import get_db, ph, is_postgres
import mod_zusatzbeleg as zb
import mod_bewirtung as bw

TABELLE = "reise_erklaerung"
PROTOKOLL = "reise_erklaerung_protokoll"
EINST_TABELLE = "app_einstellungen"

# Gleich wie PRUEF_BELEGARTEN in main.py (ein Test vergleicht beide)
BELEGARTEN = ("Rechnung", "Quittung", "Bewirtungsbeleg", "Vorschussquittung", "Rueckgabequittung", "Bargeldbeschaffung")

S_REISEN = "erklaerung_reisen"
S_ECHT = "erklaerung_echt"
S_TESTMAIL = "erklaerung_test_mail"
S_ZWEITE = "erklaerung_zweite_pruefung"
S_CODE = "erklaerung_mail_code"
S_AB = "erklaerung_ab_rueckkehr"
STANDARD = {S_REISEN: "26-030", S_ECHT: "0", S_TESTMAIL: "", S_ZWEITE: "1", S_CODE: "1", S_AB: ""}

ST_OFFEN, ST_UNTERSCHRIEBEN, ST_ZURUECK, ST_FREIGEGEBEN, ST_VERZICHTET = (
    "offen", "unterschrieben", "zurueck", "freigegeben", "verzichtet")

ERINNERUNG_NACH_TAGEN = 3
MAX_ERINNERUNGEN = 3
NEUER_VERSUCH_MINUTEN = 30
CODE_GUELTIG_MINUTEN = 15
CODE_MAX_VERSUCHE = 5
CODE_NEU_NACH_SEKUNDEN = 60
WORTLAUT_VERSION = "1"

# Die vier Pflicht-Haken (Schlüssel, Text). Der Text wird mit der Unterschrift gespeichert.
HAKEN = (
    ("vollstaendig", "Ich habe **alle** Belege zu dieser Reise eingereicht. Die Abrechnung ist vollständig."),
    ("richtig", "Meine Angaben (Belege, Reise- und Arbeitszeiten, Mahlzeiten, Kilometer, Zusatzbelege) sind **richtig** "
                "und nach bestem Wissen gemacht."),
    ("entstanden", "Die Kosten sind mir **tatsächlich entstanden** und dienstlich veranlasst. Private Anteile sind nicht "
                   "enthalten. Für diese Kosten habe ich keine Erstattung von Dritten erhalten, außer sie sind in der "
                   "Abrechnung ausdrücklich als „durch Kunde bezahlt“ gekennzeichnet."),
    ("folgen", "Mir ist bekannt, dass **falsche oder unvollständige Angaben** arbeitsrechtliche Folgen haben und "
               "steuerlich relevant sein können."),
)
FREIGABE_TEXT = ("Ich habe die Abrechnung sachlich geprüft: Belege, Beträge, Verpflegungsmehraufwand und Zusatzbelege "
                 "sind plausibel und vollständig. Ich bestätige die sachliche Richtigkeit.")
HINWEIS_SIGNATUR = ("Mit dem Absenden wird die Erklärung elektronisch unterschrieben. Zeitpunkt, Name, Unterschrift, "
                    "IP-Adresse, Gerät und eine Prüfsumme werden gespeichert. Ändert sich danach etwas an deinen "
                    "Angaben, muss die Erklärung erneuert werden.")


# ── kleine Helfer ────────────────────────────────────────────────────────────
def _g(r, k, i):
    return r[k] if hasattr(r, "keys") else r[i]


def _jetzt() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _lies_zeit(text) -> datetime | None:
    try:
        return datetime.strptime(str(text)[:19].replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
    except Exception:
        return None


def _datum(x) -> date | None:
    if isinstance(x, datetime):
        return x.date()
    if isinstance(x, date):
        return x
    try:
        return date.fromisoformat(str(x)[:10])
    except Exception:
        return None


def _datum_de(x) -> str:
    d = _datum(x)
    return d.strftime("%d.%m.%Y") if d else "–"


def _zahl(x, stellen=2):
    return None if x is None else round(float(x), stellen)


def _kurz(h: str | None) -> str:
    h = h or ""
    return f"{h[:8]}…{h[-6:]}" if len(h) > 16 else (h or "–")


def _hash(obj) -> str:
    text = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def maske_mail(adresse: str) -> str:
    """max.mustermann@firma.de -> m***n@firma.de"""
    if "@" not in (adresse or ""):
        return adresse or "–"
    lokal, dom = adresse.split("@", 1)
    return (lokal[:1] + "***" + lokal[-1:] if len(lokal) > 2 else lokal[:1] + "***") + "@" + dom


# ── Tabellen und Einstellungen ───────────────────────────────────────────────
def tabelle_sichern(db=None) -> None:
    """Legt die Tabellen an, falls sie fehlen (Postgres und SQLite; ein Neustart genügt)."""
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cur = db.cursor()
        key = "SERIAL PRIMARY KEY" if is_postgres() else "INTEGER PRIMARY KEY AUTOINCREMENT"
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {TABELLE} (
            id {key}, reise_code TEXT NOT NULL, kuerzel TEXT NOT NULL,
            status TEXT DEFAULT 'offen', version INTEGER DEFAULT 0,
            hash_reisender TEXT, snapshot_json TEXT, signatur_png TEXT,
            unterschrieben_name TEXT, unterschrieben_am TEXT, unterschrieben_ip TEXT, unterschrieben_agent TEXT,
            verfahren TEXT, wortlaut TEXT,
            entwurf_signatur TEXT, entwurf_name TEXT, entwurf_hash TEXT,
            code_hash TEXT, code_gueltig_bis TEXT, code_versuche INTEGER DEFAULT 0, code_gesendet_am TEXT, code_an TEXT,
            freigabe_von TEXT, freigabe_name TEXT, freigabe_am TEXT, freigabe_vermerk TEXT, hash_freigabe TEXT,
            zurueck_von TEXT, zurueck_am TEXT, zurueck_grund TEXT,
            ausnahme_grund TEXT, ausnahme_von TEXT, ausnahme_am TEXT,
            aufforderung_am TEXT, erinnert_am TEXT, anzahl INTEGER DEFAULT 0, versuch_am TEXT,
            ungueltig_am TEXT, erstellt TEXT,
            UNIQUE (reise_code, kuerzel))""")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {PROTOKOLL} (
            id {key}, reise_code TEXT NOT NULL, kuerzel TEXT, zeit TEXT NOT NULL,
            ereignis TEXT NOT NULL, akteur TEXT, details TEXT, ip TEXT)""")
        cur.execute(f"CREATE TABLE IF NOT EXISTS {EINST_TABELLE} (schluessel TEXT PRIMARY KEY, wert TEXT)")
        db.commit(); cur.close()
    except Exception as ex:
        print(f"[Erklärung] Tabelle nicht angelegt: {ex}")
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


def einstellungen_laden(db=None) -> dict:
    cfg = dict(STANDARD)
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cur = db.cursor()
        schluessel = tuple(STANDARD)
        cur.execute(f"SELECT schluessel, wert FROM {EINST_TABELLE} WHERE schluessel IN ({','.join([ph()] * len(schluessel))})",
                    schluessel)
        for r in cur.fetchall():
            w = _g(r, "wert", 1)
            cfg[_g(r, "schluessel", 0)] = w if w is not None else ""
        cur.close()
    except Exception:
        try: db.rollback()
        except Exception: pass
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass
    return cfg


def einstellungen_pruefen(form) -> tuple[dict, list]:
    fehler = []
    teile = [t for t in re.split(r"[,;\s]+", (form.get(S_REISEN) or "").upper()) if t]
    for t in teile:
        if t != "*" and not re.fullmatch(r"[0-9A-Z][0-9A-Z-]{1,19}", t):
            fehler.append(f"„{t}“ ist kein gültiger Reisecode (Beispiel: 26-030). Alle Reisen: *")
    mail = (form.get(S_TESTMAIL) or "").strip()
    if mail and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", mail):
        fehler.append("Die Test-E-Mail-Adresse ist ungültig.")
    ab = (form.get(S_AB) or "").strip()
    if ab and _datum(ab) is None:
        fehler.append("„Gilt für Reisen mit Rückkehr ab“ muss ein Datum sein (JJJJ-MM-TT) oder leer.")
        ab = ""
    if "*" in teile and not ab and not fehler:
        fehler.append("Bei „Alle Reisen (*)“ bitte einen Stichtag angeben („Gilt für Reisen mit Rückkehr ab“). "
                      "Sonst würden auch alle alten Reisen eine Erklärung verlangen.")
    return {S_REISEN: ", ".join(dict.fromkeys(teile)),
            S_ECHT: "1" if (form.get(S_ECHT) or "") == "1" else "0",
            S_TESTMAIL: mail,
            S_ZWEITE: "1" if (form.get(S_ZWEITE) or "") == "1" else "0",
            S_CODE: "1" if (form.get(S_CODE) or "") == "1" else "0",
            S_AB: ab[:10]}, fehler


def einstellungen_speichern(werte: dict, db=None) -> None:
    eigene = db is None
    if eigene:
        db = get_db()
    try:
        tabelle_sichern(db)
        cur = db.cursor()
        P = ph()
        for k, v in werte.items():
            if k not in STANDARD:
                continue
            cur.execute(f"INSERT INTO {EINST_TABELLE} (schluessel, wert) VALUES ({P},{P}) "
                        f"ON CONFLICT (schluessel) DO UPDATE SET wert=EXCLUDED.wert", (k, str(v)))
        db.commit(); cur.close()
    finally:
        if eigene:
            db.close()


def scharf_schalten(db=None) -> dict:
    """Echtbetrieb für alle Reisen, die ab heute zurückkehren (laufende und kommende Reisen)."""
    werte = {S_REISEN: "*", S_ECHT: "1", S_AB: _jetzt().date().isoformat()}
    einstellungen_speichern(werte, db)
    return werte


def reisen_aus_einstellung(cfg: dict) -> list:
    return [t for t in re.split(r"[,;\s]+", (cfg.get(S_REISEN) or "").upper()) if t]


def echtbetrieb(cfg: dict) -> bool:
    return (cfg.get(S_ECHT) or "0") == "1"


def zweite_pruefung(cfg: dict) -> bool:
    return (cfg.get(S_ZWEITE) or "1") == "1"


def mail_code_an(cfg: dict) -> bool:
    return (cfg.get(S_CODE) or "1") == "1"


def test_empfaenger(db, cfg: dict) -> str:
    """Test-Adresse: eigene Einstellung, sonst die Test-Adresse der Zusatzbelege, sonst Ralf Dießlin."""
    if (cfg.get(S_TESTMAIL) or "").strip():
        return cfg[S_TESTMAIL].strip()
    return zb.test_empfaenger(db, zb.einstellungen_laden(db))


# ── Reisen: wer muss eine Erklärung abgeben? ─────────────────────────────────
def _bereits_an_habel(db, rcode: str) -> bool:
    P = ph()
    arten = ",".join(f"'{a}'" for a in BELEGARTEN)
    cur = db.cursor()
    cur.execute(f"""SELECT COUNT(*), COUNT(dms_versendet_am) FROM belege
                    WHERE reise_code={P} AND belegart IN ({arten})""", (rcode,))
    r = cur.fetchone(); cur.close()
    gesamt, gesendet = int(r[0] or 0), int(r[1] or 0)
    return gesamt > 0 and gesamt == gesendet


def reise_aktiv(db, cfg: dict, rcode: str) -> bool:
    """Gilt die Erklärungs-Pflicht für diese Reise?"""
    rcode = (rcode or "").upper()
    codes = reisen_aus_einstellung(cfg)
    if not ("*" in codes or rcode in codes):
        return False
    cur = db.cursor()
    cur.execute(f"SELECT rueckkehr, status FROM reisen WHERE code={ph()}", (rcode,))
    r = cur.fetchone(); cur.close()
    if not r:
        return False
    if (_g(r, "status", 1) or "aktiv") in ("verschoben", "storniert"):
        return False
    stichtag = _datum(cfg.get(S_AB))
    if not stichtag and "*" in codes and rcode not in codes:
        stichtag = _jetzt().date()          # Sicherheitsnetz: Stern ohne Stichtag erfasst keine alten Reisen
    rueck = _datum(_g(r, "rueckkehr", 0))
    if stichtag and rueck and rueck < stichtag:
        return False
    if "*" in codes and rcode not in codes and _bereits_an_habel(db, rcode) and not _zeile(db, rcode, None, nur_vorhanden=True):
        return False        # schon an Habel gesendet, nie eine Erklärung verlangt: bleibt unberührt
    return True


def aktive_reisen_codes(db, cfg: dict) -> list:
    codes = reisen_aus_einstellung(cfg)
    if not codes:
        return []
    if "*" in codes:
        cur = db.cursor()
        cur.execute("SELECT code FROM reisen ORDER BY code")
        alle = [_g(r, "code", 0) for r in cur.fetchall()]
        cur.close()
    else:
        alle = codes
    return [c for c in alle if reise_aktiv(db, cfg, c)]


# ── Datenzeilen ──────────────────────────────────────────────────────────────
def _zeile(db, rcode: str, kuerzel: str | None, nur_vorhanden: bool = False):
    """Zeile der Erklärung als Dict (oder None). Mit kuerzel=None und nur_vorhanden: gibt es für die Reise
    überhaupt eine bereits begonnene Erklärung?"""
    P = ph()
    cur = db.cursor()
    try:
        if kuerzel is None:
            cur.execute(f"SELECT COUNT(*) FROM {TABELLE} WHERE reise_code={P} AND status <> 'offen'", (rcode,))
            n = int(cur.fetchone()[0] or 0)
            return n > 0
        cur.execute(f"SELECT * FROM {TABELLE} WHERE reise_code={P} AND kuerzel={P}", (rcode, kuerzel))
        r = cur.fetchone()
        if not r:
            return None
        if hasattr(r, "keys"):
            return {k: r[k] for k in r.keys()}
        return {c[0]: v for c, v in zip(cur.description, r)}
    except Exception:
        try: db.rollback()
        except Exception: pass
        return None if kuerzel is not None else False
    finally:
        cur.close()


_SPALTEN = {"status", "version", "hash_reisender", "snapshot_json", "signatur_png", "unterschrieben_name",
            "unterschrieben_am", "unterschrieben_ip", "unterschrieben_agent", "verfahren", "wortlaut",
            "entwurf_signatur", "entwurf_name", "entwurf_hash", "code_hash", "code_gueltig_bis", "code_versuche",
            "code_gesendet_am", "code_an", "freigabe_von", "freigabe_name", "freigabe_am", "freigabe_vermerk",
            "hash_freigabe", "zurueck_von", "zurueck_am", "zurueck_grund", "ausnahme_grund", "ausnahme_von",
            "ausnahme_am", "aufforderung_am", "erinnert_am", "anzahl", "versuch_am", "ungueltig_am"}


def _setzen(db, rcode: str, kuerzel: str, **felder) -> None:
    """Legt die Zeile bei Bedarf an und setzt Felder (nur bekannte Spaltennamen)."""
    P = ph()
    cur = db.cursor()
    cur.execute(f"""INSERT INTO {TABELLE} (reise_code, kuerzel, erstellt) VALUES ({P},{P},{P})
                    ON CONFLICT (reise_code, kuerzel) DO NOTHING""", (rcode, kuerzel, _iso(_jetzt())))
    if felder:
        for k in felder:
            if k not in _SPALTEN:
                raise ValueError(f"Unbekanntes Feld {k}")
        sets = ", ".join(f"{k}={P}" for k in felder)
        cur.execute(f"UPDATE {TABELLE} SET {sets} WHERE reise_code={P} AND kuerzel={P}",
                    tuple(felder.values()) + (rcode, kuerzel))
    cur.close()


def protokoll(db, rcode: str, kuerzel: str | None, ereignis: str, akteur: str = "", details: str = "", ip: str = "") -> None:
    cur = db.cursor()
    P = ph()
    cur.execute(f"INSERT INTO {PROTOKOLL} (reise_code, kuerzel, zeit, ereignis, akteur, details, ip) "
                f"VALUES ({P},{P},{P},{P},{P},{P},{P})",
                (rcode, kuerzel, _iso(_jetzt()), ereignis, akteur or "", (details or "")[:600], (ip or "")[:64]))
    cur.close()


def protokoll_laden(db, rcode: str, kuerzel: str | None = None) -> list:
    P = ph()
    cur = db.cursor()
    if kuerzel:
        cur.execute(f"SELECT zeit, kuerzel, ereignis, akteur, details, ip FROM {PROTOKOLL} "
                    f"WHERE reise_code={P} AND kuerzel={P} ORDER BY id", (rcode, kuerzel))
    else:
        cur.execute(f"SELECT zeit, kuerzel, ereignis, akteur, details, ip FROM {PROTOKOLL} "
                    f"WHERE reise_code={P} ORDER BY id", (rcode,))
    out = [{"zeit": _g(r, "zeit", 0), "kuerzel": _g(r, "kuerzel", 1), "ereignis": _g(r, "ereignis", 2),
            "akteur": _g(r, "akteur", 3) or "", "details": _g(r, "details", 4) or "", "ip": _g(r, "ip", 5) or ""}
           for r in cur.fetchall()]
    cur.close()
    return out


# ── Was der Reisende eingereicht hat (Rohdaten, Prüfsummen, Anzeige) ─────────
def rohdaten(db, rcode: str, kuerzel: str) -> dict:
    """Alles, was zur Abrechnung dieses Reisenden gehört – eine Leserichtung für Anzeige und Prüfsummen."""
    P = ph()
    cur = db.cursor()
    reisende = zb._reisende(db, rcode)
    arten = ",".join(f"'{a}'" for a in BELEGARTEN)
    cur.execute(f"""SELECT id, belegart, anbieter, belegdatum, betrag_brutto, waehrung, betrag_eur_final, geprueft,
                    s3_original, reisender FROM belege WHERE reise_code={P} AND belegart IN ({arten}) ORDER BY id""", (rcode,))
    belege = []
    for r in cur.fetchall():
        if not any(p["kuerzel"] == kuerzel for p in zb._zuordnen(_g(r, "reisender", 9) or "", reisende)):
            continue
        belege.append({"id": _g(r, "id", 0), "art": _g(r, "belegart", 1) or "", "anbieter": _g(r, "anbieter", 2) or "",
                       "datum": str(_g(r, "belegdatum", 3) or "")[:10], "betrag": _zahl(_g(r, "betrag_brutto", 4)),
                       "waehrung": _g(r, "waehrung", 5) or "EUR", "eur_final": _zahl(_g(r, "betrag_eur_final", 6)),
                       "geprueft": bool(_g(r, "geprueft", 7)), "datei": _g(r, "s3_original", 8) or ""})
    cur.execute(f"""SELECT datum, reise_beginn, reise_ende, arbeit_beginn, arbeit_ende, fruehstueck, mittagessen,
                    abendessen, ist_halber_satz FROM reisetage_person WHERE reise_code={P} AND kuerzel={P}
                    ORDER BY datum""", (rcode, kuerzel))
    tage = [{"datum": str(_g(r, "datum", 0))[:10], "rb": _g(r, "reise_beginn", 1) or "", "re": _g(r, "reise_ende", 2) or "",
             "ab": _g(r, "arbeit_beginn", 3) or "", "ae": _g(r, "arbeit_ende", 4) or "",
             "f": bool(_g(r, "fruehstueck", 5)), "m": bool(_g(r, "mittagessen", 6)), "a": bool(_g(r, "abendessen", 7)),
             "halb": bool(_g(r, "ist_halber_satz", 8))} for r in cur.fetchall()]
    cur.execute(f"""SELECT datum, kennzeichen, km FROM kilometer_fahrten WHERE reise_code={P} AND kuerzel={P}
                    ORDER BY datum, id""", (rcode, kuerzel))
    km = [{"datum": str(_g(r, "datum", 0))[:10], "kz": _g(r, "kennzeichen", 1) or "", "km": _zahl(_g(r, "km", 2), 1)}
          for r in cur.fetchall()]
    cur.execute(f"""SELECT nummer, version, pruefsumme FROM bewirtungen WHERE reise_code={P} AND kuerzel={P}
                    AND status='bestaetigt' ORDER BY nummer""", (rcode, kuerzel))
    zusatz = [{"nummer": _g(r, "nummer", 0), "version": _g(r, "version", 1), "pruefsumme": _g(r, "pruefsumme", 2) or ""}
              for r in cur.fetchall()]
    cur.execute(f"""SELECT datum, land_code, land_name, vma_satz_voll, vma_satz_halb, ist_halber_satz, fruehstueck,
                    mittagessen, abendessen, vma_netto, trennungspauschale FROM vma_tage WHERE reise_code={P}
                    ORDER BY datum""", (rcode,))
    vma = [{"datum": str(_g(r, "datum", 0))[:10], "land": _g(r, "land_code", 1) or "", "land_name": _g(r, "land_name", 2) or "",
            "voll": _zahl(_g(r, "vma_satz_voll", 3)), "halb": _zahl(_g(r, "vma_satz_halb", 4)),
            "ist_halb": bool(_g(r, "ist_halber_satz", 5)), "f": bool(_g(r, "fruehstueck", 6)),
            "m": bool(_g(r, "mittagessen", 7)), "a": bool(_g(r, "abendessen", 8)),
            "netto": _zahl(_g(r, "vma_netto", 9)), "trenn": _zahl(_g(r, "trennungspauschale", 10))} for r in cur.fetchall()]
    cur.close()
    return {"belege": belege, "tage": tage, "km": km, "zusatz": zusatz, "vma": vma}


def hash_reisender(roh: dict) -> str:
    """Prüfsumme über das, was der Reisende eingereicht hat (ohne Beträge: Korrekturen des Prüfers ändern sie nicht)."""
    return _hash({
        "v": 1,
        "belege": [[b["id"], b["art"], b["datei"]] for b in roh["belege"]],
        "tage": [[t["datum"], t["rb"], t["re"], t["ab"], t["ae"], t["f"], t["m"], t["a"], t["halb"]] for t in roh["tage"]],
        "km": [[k["datum"], k["kz"], k["km"]] for k in roh["km"]],
        "zusatz": [[z["nummer"], z["version"], z["pruefsumme"]] for z in roh["zusatz"]],
    })


def hash_freigabe(roh: dict) -> str:
    """Prüfsumme der Freigabe: Reisenden-Angaben plus Beträge, Prüfstatus und VMA."""
    return _hash({
        "v": 1, "reisender": hash_reisender(roh),
        "belege": [[b["id"], b["betrag"], b["waehrung"], b["eur_final"], b["geprueft"]] for b in roh["belege"]],
        "vma": [[v["datum"], v["land"], v["voll"], v["halb"], v["ist_halb"], v["f"], v["m"], v["a"], v["netto"], v["trenn"]]
                for v in roh["vma"]],
    })


def summen(roh: dict) -> dict:
    kosten: dict = {}
    for b in roh["belege"]:
        if b["betrag"] is not None and b["art"] not in ("Bewirtungsbeleg",):
            kosten[b["waehrung"]] = round(kosten.get(b["waehrung"], 0.0) + b["betrag"], 2)
    return {"vma": round(sum((v["netto"] or 0) + (v["trenn"] or 0) for v in roh["vma"]), 2),
            "km": round(sum(k["km"] or 0 for k in roh["km"]), 1), "kosten": kosten,
            "belege": len([b for b in roh["belege"] if b["art"] != "Bewirtungsbeleg"]), "zusatz": len(roh["zusatz"])}


def aenderungen(row: dict | None, roh: dict) -> list:
    """Was hat sich seit der Unterschrift geändert? (kurze Sätze für Reisende und Prüfer)"""
    if not row or not row.get("snapshot_json"):
        return []
    try:
        alt = json.loads(row["snapshot_json"])["roh"]
    except Exception:
        return []
    out = []
    alt_b = {b["id"]: b for b in alt.get("belege", [])}
    neu_b = {b["id"]: b for b in roh["belege"]}
    for i in sorted(set(neu_b) - set(alt_b)):
        out.append(f"Neuer Beleg #{i} ({neu_b[i]['anbieter'] or neu_b[i]['art']})")
    for i in sorted(set(alt_b) - set(neu_b)):
        out.append(f"Beleg #{i} wurde entfernt")
    for i in sorted(set(alt_b) & set(neu_b)):
        if alt_b[i].get("datei") != neu_b[i]["datei"]:
            out.append(f"Beleg #{i}: Datei wurde ersetzt")
    alt_t = {t["datum"]: t for t in alt.get("tage", [])}
    for t in roh["tage"]:
        a = alt_t.get(t["datum"])
        if a is not None and any(a.get(k) != t[k] for k in ("rb", "re", "ab", "ae", "f", "m", "a", "halb")):
            out.append(f"Reisetag {_datum_de(t['datum'])}: Zeiten oder Mahlzeiten geändert")
    if [(k["datum"], k["kz"], k["km"]) for k in alt.get("km", [])] != [(k["datum"], k["kz"], k["km"]) for k in roh["km"]]:
        out.append("Kilometer geändert")
    if [z["pruefsumme"] for z in alt.get("zusatz", [])] != [z["pruefsumme"] for z in roh["zusatz"]]:
        out.append("Zusatzbeleg neu oder geändert")
    return out[:8] or ["Angaben haben sich geändert"]


# ── Zustand ──────────────────────────────────────────────────────────────────
def hindernisse_unterschreiben(db, rcode: str, kuerzel: str, cfg: dict, tag_pruefen: bool = True) -> list:
    """Gründe, warum der Reisende jetzt noch nicht unterschreiben kann (leer = bereit)."""
    h = []
    offen = zb.offene_fuer_person(db, rcode, kuerzel)
    if offen:
        h.append(f"Es fehlen noch {len(offen)} Zusatzbeleg{'e' if len(offen) != 1 else ''} zur Verpflegung. "
                 f"Bitte zuerst ausfüllen.")
    if tag_pruefen and echtbetrieb(cfg):          # Testbetrieb: Datum egal, damit man den Ablauf jederzeit ausprobieren kann
        cur = db.cursor()
        cur.execute(f"SELECT rueckkehr FROM reisen WHERE code={ph()}", (rcode,))
        r = cur.fetchone(); cur.close()
        rueck = _datum(_g(r, "rueckkehr", 0)) if r else None
        if rueck and _jetzt().date() < rueck:
            h.append(f"Die Reise ist noch nicht beendet (Rückkehr am {_datum_de(rueck)}).")
    return h


def status_ermitteln(db, rcode: str, kuerzel: str, cfg: dict | None = None, vermerken: bool = False) -> dict:
    """Aktueller Zustand: gespeicherter Status, geprüft gegen die aktuellen Daten.
    zustand: offen | zurueck | unterschrieben | freigegeben | verzichtet | ungueltig | freigabe_ungueltig"""
    cfg = cfg or einstellungen_laden(db)
    row = _zeile(db, rcode, kuerzel)
    roh = rohdaten(db, rcode, kuerzel)
    h1, h2 = hash_reisender(roh), hash_freigabe(roh)
    st = (row or {}).get("status") or ST_OFFEN
    zustand = st
    if st in (ST_UNTERSCHRIEBEN, ST_FREIGEGEBEN) and row.get("hash_reisender") != h1:
        zustand = "ungueltig"
    elif st == ST_FREIGEGEBEN and row.get("hash_freigabe") != h2:
        zustand = "freigabe_ungueltig"
    if vermerken and zustand in ("ungueltig", "freigabe_ungueltig") and row is not None:
        marke = f"{zustand}:{h1 if zustand == 'ungueltig' else h2}"
        if row.get("ungueltig_am") != marke:
            protokoll(db, rcode, kuerzel, "ungueltig_geworden", "System",
                      ("Unterschrift" if zustand == "ungueltig" else "Freigabe") + " ungültig: " + "; ".join(aenderungen(row, roh)))
            _setzen(db, rcode, kuerzel, ungueltig_am=marke)
            db.commit()
    zweite = zweite_pruefung(cfg)
    erledigt = (zustand == ST_FREIGEGEBEN or zustand == ST_VERZICHTET or (zustand == ST_UNTERSCHRIEBEN and not zweite))
    return {"row": row, "zustand": zustand, "erledigt": erledigt, "roh": roh, "h1": h1, "h2": h2,
            "zweite": zweite, "aenderungen": aenderungen(row, roh) if zustand in ("ungueltig", "freigabe_ungueltig") else []}


def code_offen(s: dict) -> str | None:
    """Läuft gerade eine begonnene Unterschrift (Code gesendet, noch gültig, Angaben unverändert)? Gibt die maskierte Adresse zurück."""
    row = s.get("row") or {}
    ablauf = _lies_zeit(row.get("code_gueltig_bis"))
    if (row.get("code_hash") and row.get("entwurf_signatur") and ablauf and _jetzt() <= ablauf
            and row.get("entwurf_hash") == s["h1"] and int(row.get("code_versuche") or 0) < CODE_MAX_VERSUCHE):
        return row.get("code_an") or "–"
    return None


def zustand_text(zustand: str, zweite: bool = True) -> str:
    return {ST_OFFEN: "Erklärung fehlt", ST_ZURUECK: "zurückgeschickt – bitte erneut unterschreiben",
            ST_UNTERSCHRIEBEN: "unterschrieben – wartet auf Freigabe" if zweite else "unterschrieben",
            ST_FREIGEGEBEN: "freigegeben", ST_VERZICHTET: "entfällt (Ausnahme)",
            "ungueltig": "nach der Unterschrift geändert – bitte erneut unterschreiben",
            "freigabe_ungueltig": "nach der Freigabe geändert – Freigabe erneuern"}.get(zustand, zustand)


# ── Offene Punkte für Sperre, Abschluss, ToDo ────────────────────────────────
def offene_fuer_reise(rcode: str, db=None) -> list:
    """Reisende, bei denen Erklärung oder Freigabe noch fehlt (leer = nichts offen oder Reise nicht betroffen)."""
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cfg = einstellungen_laden(db)
        rcode = (rcode or "").upper()
        if not rcode or not reise_aktiv(db, cfg, rcode):
            return []
        out = []
        for p in zb._reisende(db, rcode):
            s = status_ermitteln(db, rcode, p["kuerzel"], cfg)
            if not s["erledigt"]:
                out.append({"kuerzel": p["kuerzel"], "klarname": p["klarname"], "zustand": s["zustand"]})
        return out
    except Exception:
        try: db.rollback()
        except Exception: pass
        return []
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


def sperrtext(offen: list) -> str:
    if not offen:
        return ""
    fehlt = [o["klarname"] for o in offen if o["zustand"] in (ST_OFFEN, ST_ZURUECK, "ungueltig")]
    frei = [o["klarname"] for o in offen if o["zustand"] in (ST_UNTERSCHRIEBEN, "freigabe_ungueltig")]
    teile = []
    if fehlt:
        teile.append("Erklärung des Reisenden fehlt: " + ", ".join(fehlt))
    if frei:
        teile.append("Freigabe fehlt: " + ", ".join(frei))
    return "; ".join(teile) + " – ohne beides ist die Übergabe an Habel gesperrt."


def alle_offenen() -> list:
    """Für die ToDo-Liste: je Reise Anzahl fehlender Erklärungen und wartender Freigaben."""
    out = []
    db = get_db()
    try:
        cfg = einstellungen_laden(db)
        for code in aktive_reisen_codes(db, cfg):
            o = offene_fuer_reise(code, db)
            if o:
                out.append({"reise_code": code,
                            "fehlt": len([x for x in o if x["zustand"] in (ST_OFFEN, ST_ZURUECK, "ungueltig")]),
                            "freigabe": len([x for x in o if x["zustand"] in (ST_UNTERSCHRIEBEN, "freigabe_ungueltig")])})
    except Exception:
        pass
    finally:
        db.close()
    return out


# ── Mails ────────────────────────────────────────────────────────────────────
def _organisatoren(db, ausser: str = "") -> list:
    """Organisatoren mit Mail-Adresse (ohne den Reisenden selbst)."""
    cur = db.cursor()
    cur.execute("SELECT kuerzel, klarname, email, ist_organisator FROM mitarbeiter")
    out = [{"kuerzel": _g(r, "kuerzel", 0), "klarname": _g(r, "klarname", 1) or "", "email": _g(r, "email", 2) or ""}
           for r in cur.fetchall() if bool(_g(r, "ist_organisator", 3)) and _g(r, "kuerzel", 0) != ausser]
    cur.close()
    return out


def _sende(db, cfg: dict, person: dict, betreff: str, text: str) -> dict:
    """Eine Mail an die Person – im Testbetrieb an die Test-Adresse (mit Kennzeichnung)."""
    import mod_mail
    echt = echtbetrieb(cfg)
    ziel = person.get("email") if echt else test_empfaenger(db, cfg)
    if not ziel:
        return {"fehler": ("keine E-Mail-Adresse hinterlegt" if echt else "Test-Empfänger fehlt (Einstellungen › Erklärung und Freigabe)")}
    if not echt:
        betreff = f"[TEST für {person.get('klarname', '')}] " + betreff
        text = (f"TESTMAIL – im Echtbetrieb ginge diese Mail an {person.get('klarname', '')} "
                f"({person.get('email') or 'ohne Adresse'}).\n\n") + text
    res = mod_mail.sende_mail(ziel, betreff, text)
    res["an"] = ziel
    return res


def _sende_link(db, cfg: dict, person: dict, betreff: str, text: str) -> dict:
    """Wie _sende, aber für Mails mit persönlichem Link: Im Echtbetrieb nur, wenn die Einwilligung vorliegt
    (falls der Schalter „Pflicht“ auf der Seite Einwilligung an ist). Im Testbetrieb geht nichts an die Person."""
    if echtbetrieb(cfg):
        import mod_einwilligung as einw
        grund = einw.sperre(person.get("kuerzel") or "", person.get("email") or "", db)
        if grund:
            return {"fehler": grund}
    return _sende(db, cfg, person, betreff, text)


def _portal_link(rcode: str, kuerzel: str) -> str:
    import mod_portal
    basis = mod_portal.basis_url()
    if not basis:
        return ""
    return f"{basis}/portal/{mod_portal.zugang_holen_oder_erstellen(rcode, kuerzel)}/erklaerung"


def _reise_titel(db, rcode: str) -> str:
    cur = db.cursor()
    cur.execute(f"SELECT titel FROM reisen WHERE code={ph()}", (rcode,))
    r = cur.fetchone(); cur.close()
    return (_g(r, "titel", 0) if r else "") or ""


def _person(db, rcode: str, kuerzel: str) -> dict | None:
    for p in zb._reisende(db, rcode):
        if p["kuerzel"] == kuerzel:
            return p
    return None


def mail_aufforderung(person: dict, rcode: str, titel: str, link: str, erinnerung: bool, zurueck_grund: str = "") -> tuple:
    betreff = f"Reise {rcode}: Abrechnung bitte abgeben und unterschreiben"
    if erinnerung:
        betreff = "Erinnerung: " + betreff
    if zurueck_grund:
        betreff = f"Reise {rcode}: Abrechnung zurückgeschickt – bitte prüfen und neu unterschreiben"
        einleitung = (f"deine Abrechnung zur Reise {rcode} ({titel}) wurde zurückgeschickt.\n\nGrund: {zurueck_grund}\n\n"
                      f"Bitte Angaben korrigieren bzw. fehlende Belege hochladen und danach neu unterschreiben:")
    else:
        einleitung = (f"deine Reise {rcode} ({titel}) ist beendet. Bitte gib jetzt deine Abrechnung ab: "
                      f"Angaben kontrollieren, bestätigen und am Bildschirm unterschreiben. Das dauert etwa drei Minuten, "
                      f"auch am Handy.")
    text = (f"Hallo {person['klarname']},\n\n{einleitung}\n\n{link}\n\n"
            f"Danach prüft ein Kollege die Abrechnung und gibt sie frei. Erst dann geht sie an die Buchhaltung.\n\n"
            f"Viele Grüße\nHerrhammer Reisekosten")
    return betreff, text


# ── Unterschreiben ───────────────────────────────────────────────────────────
def _code_hash(code: str, rcode: str, kuerzel: str, h1: str) -> str:
    return hashlib.sha256(f"{code}|{rcode}|{kuerzel}|{h1}".encode()).hexdigest()


def _pruefe_eingaben(haken: list, name_eingabe: str, klarname: str, signatur_data_url) -> str:
    """Gibt die gespeicherte Unterschrift (Base64) zurück oder wirft ValueError mit lesbarer Meldung."""
    fehlend = [k for k, _ in HAKEN if k not in (haken or [])]
    if fehlend:
        raise ValueError("Bitte alle vier Aussagen bestätigen (Haken setzen).")
    if not bw.namen_gleich(name_eingabe, klarname):
        raise ValueError(f"Bitte den vollständigen Namen eingeben, so wie er im System steht: {klarname}")
    sig = bw.signatur_pruefen(signatur_data_url)
    if not sig:
        raise ValueError("Bitte unterschreiben: Die gezeichnete Unterschrift ist Pflicht (mit Finger oder Maus im Feld).")
    return sig


def unterschrift_starten(db, rcode: str, kuerzel: str, haken: list, name_eingabe: str, signatur_data_url,
                         ip: str, agent: str) -> dict:
    """Prüft Haken, Name, Unterschrift. Mit Mail-Code: schickt den Code und merkt die Unterschrift vor ({"stufe":"code"}).
    Ohne Mail-Code: unterschreibt sofort ({"stufe":"fertig"}). Wirft ValueError mit lesbarer Meldung."""
    cfg = einstellungen_laden(db)
    if not reise_aktiv(db, cfg, rcode):
        raise ValueError("Für diese Reise ist keine Erklärung vorgesehen.")
    person = _person(db, rcode, kuerzel)
    if not person:
        raise ValueError("Du gehörst nicht zu dieser Reise.")
    s = status_ermitteln(db, rcode, kuerzel, cfg)
    if s["zustand"] in (ST_FREIGEGEBEN, ST_VERZICHTET) or (s["zustand"] == ST_UNTERSCHRIEBEN and s["erledigt"]):
        raise ValueError("Die Erklärung liegt bereits vor.")
    if s["zustand"] == ST_UNTERSCHRIEBEN:
        raise ValueError("Die Erklärung ist unterschrieben und wartet auf die Freigabe.")
    h = hindernisse_unterschreiben(db, rcode, kuerzel, cfg)
    if h:
        raise ValueError(" ".join(h))
    sig = _pruefe_eingaben(haken, name_eingabe, person["klarname"], signatur_data_url)
    if not mail_code_an(cfg):
        _finalisieren(db, rcode, kuerzel, person, cfg, s, sig, "gezeichnete Unterschrift", ip, agent)
        return {"stufe": "fertig"}
    row = s["row"] or {}
    letzte = _lies_zeit(row.get("code_gesendet_am"))
    if letzte and (_jetzt() - letzte).total_seconds() < CODE_NEU_NACH_SEKUNDEN and row.get("entwurf_hash") == s["h1"]:
        raise ValueError("Der Code wurde gerade erst gesendet. Bitte kurz warten und den Code aus der Mail eingeben.")
    code = f"{secrets.randbelow(1_000_000):06d}"
    betreff = f"Dein Bestätigungscode für Reise {rcode}: {code}"
    text = (f"Hallo {person['klarname']},\n\ndein Bestätigungscode für die Unterschrift unter die Abrechnung zur Reise {rcode} lautet:\n\n"
            f"    {code}\n\nDer Code gilt {CODE_GUELTIG_MINUTEN} Minuten. Wenn du das nicht angefordert hast, ignoriere diese Mail "
            f"und melde es bitte deinem Büro.\n\nHerrhammer Reisekosten")
    res = _sende(db, cfg, person, betreff, text)
    if not res.get("ok"):
        raise ValueError("Der Code konnte nicht gesendet werden: " + str(res.get("fehler") or "unbekannter Fehler"))
    jetzt = _jetzt()
    _setzen(db, rcode, kuerzel, entwurf_signatur=sig, entwurf_name=person["klarname"], entwurf_hash=s["h1"],
            code_hash=_code_hash(code, rcode, kuerzel, s["h1"]), code_gueltig_bis=_iso(jetzt + timedelta(minutes=CODE_GUELTIG_MINUTEN)),
            code_versuche=0, code_gesendet_am=_iso(jetzt), code_an=maske_mail(res.get("an") or ""))
    protokoll(db, rcode, kuerzel, "code_gesendet", person["klarname"], "Code an " + maske_mail(res.get("an") or ""), ip)
    db.commit()
    return {"stufe": "code", "an": maske_mail(res.get("an") or ""), "test": not echtbetrieb(cfg)}


def unterschrift_bestaetigen(db, rcode: str, kuerzel: str, code: str, ip: str, agent: str) -> dict:
    """Prüft den Mail-Code und unterschreibt endgültig. Wirft ValueError mit lesbarer Meldung."""
    cfg = einstellungen_laden(db)
    person = _person(db, rcode, kuerzel)
    row = _zeile(db, rcode, kuerzel)
    if not person or not row or not row.get("code_hash") or not row.get("entwurf_signatur"):
        raise ValueError("Es liegt keine offene Unterschrift vor. Bitte noch einmal von vorn beginnen.")
    ablauf = _lies_zeit(row.get("code_gueltig_bis"))
    if not ablauf or _jetzt() > ablauf:
        raise ValueError("Der Code ist abgelaufen. Bitte unterschreibe erneut, du bekommst einen neuen Code.")
    if int(row.get("code_versuche") or 0) >= CODE_MAX_VERSUCHE:
        raise ValueError("Zu viele falsche Eingaben. Bitte unterschreibe erneut, du bekommst einen neuen Code.")
    code = re.sub(r"\D", "", code or "")
    if _code_hash(code, rcode, kuerzel, row.get("entwurf_hash") or "") != row["code_hash"]:
        _setzen(db, rcode, kuerzel, code_versuche=int(row.get("code_versuche") or 0) + 1)
        protokoll(db, rcode, kuerzel, "code_falsch", person["klarname"], "", ip)
        db.commit()
        raise ValueError("Der Code stimmt nicht.")
    s = status_ermitteln(db, rcode, kuerzel, cfg)
    if s["h1"] != row.get("entwurf_hash"):
        raise ValueError("Die Abrechnung hat sich seit deiner Unterschrift geändert. Bitte prüfe sie und unterschreibe neu.")
    h = hindernisse_unterschreiben(db, rcode, kuerzel, cfg)
    if h:
        raise ValueError(" ".join(h))
    _finalisieren(db, rcode, kuerzel, person, cfg, s, row["entwurf_signatur"], f"gezeichnete Unterschrift und Mail-Code ({row.get('code_an') or '–'})", ip, agent)
    return {"stufe": "fertig"}


def _finalisieren(db, rcode, kuerzel, person, cfg, s, sig, verfahren, ip, agent) -> None:
    """Schreibt die Unterschrift endgültig (ändert Status, protokolliert, commit)."""
    row = s["row"] or {}
    jetzt = _iso(_jetzt())
    version = int(row.get("version") or 0) + 1
    wortlaut = {"version": WORTLAUT_VERSION, "haken": [t.replace("**", "") for _, t in HAKEN]}
    snapshot = {"roh": s["roh"], "summen": summen(s["roh"]), "wortlaut": wortlaut}
    _setzen(db, rcode, kuerzel, status=ST_UNTERSCHRIEBEN, version=version, hash_reisender=s["h1"],
            snapshot_json=json.dumps(snapshot, ensure_ascii=False), signatur_png=sig,
            unterschrieben_name=person["klarname"], unterschrieben_am=jetzt, unterschrieben_ip=(ip or "")[:64],
            unterschrieben_agent=(agent or "")[:300], verfahren=verfahren, wortlaut=json.dumps(wortlaut, ensure_ascii=False),
            entwurf_signatur=None, entwurf_name=None, entwurf_hash=None, code_hash=None, code_gueltig_bis=None,
            code_versuche=0, zurueck_von=None, zurueck_am=None, zurueck_grund=None,
            freigabe_von=None, freigabe_name=None, freigabe_am=None, freigabe_vermerk=None, hash_freigabe=None,
            ausnahme_grund=None, ausnahme_von=None, ausnahme_am=None, ungueltig_am=None)
    protokoll(db, rcode, kuerzel, "unterschrieben", person["klarname"],
              f"Version {version}; {verfahren}; Prüfsumme {_kurz(s['h1'])}", ip)
    db.commit()
    # Bestätigung an den Reisenden und Hinweis an die Prüfer – ein Mailfehler macht die Unterschrift nicht ungültig
    try:
        titel = _reise_titel(db, rcode)
        pdf = pdf_bauen(db, rcode, kuerzel)
        import mod_mail
        echt = echtbetrieb(cfg)
        ziel = person.get("email") if echt else test_empfaenger(db, cfg)
        if ziel:
            betreff = f"Reise {rcode}: deine Erklärung wurde gespeichert"
            text = (f"Hallo {person['klarname']},\n\ndeine Erklärung zur Abrechnung der Reise {rcode} ({titel}) wurde am "
                    f"{bw.lokal_text(jetzt)} unterschrieben und gespeichert. Eine Kopie als PDF hängt an.\n\n"
                    + ("Als Nächstes prüft ein Kollege die Abrechnung und gibt sie frei.\n\n" if zweite_pruefung(cfg) else "")
                    + "Herrhammer Reisekosten")
            if not echt:
                betreff = f"[TEST für {person['klarname']}] " + betreff
                text = f"TESTMAIL – im Echtbetrieb ginge diese Mail an {person['klarname']} ({person.get('email') or 'ohne Adresse'}).\n\n" + text
            mod_mail.sende_mail(ziel, betreff, text, anhang_bytes=pdf, anhang_name=f"Erklaerung_{rcode}_{kuerzel}.pdf")
        if zweite_pruefung(cfg):
            import mod_portal
            basis = mod_portal.basis_url()
            for o in _organisatoren(db, ausser=kuerzel):
                betreff = f"Reise {rcode}: Abrechnung von {person['klarname']} wartet auf Freigabe"
                text = (f"Hallo {o['klarname']},\n\n{person['klarname']} hat die Erklärung zur Reise {rcode} ({titel}) unterschrieben. "
                        f"Bitte Abrechnung prüfen und freigeben oder mit Begründung zurückschicken:\n\n"
                        f"{basis}/reise/{rcode}#erklaerung\n\nHerrhammer Reisekosten")
                _sende(db, cfg, o, betreff, text)
    except Exception as ex:
        print(f"[Erklärung] Mail nach Unterschrift {rcode}/{kuerzel} nicht gesendet: {ex}")


# ── Prüfer: Freigabe, Rückgabe, Ausnahme ─────────────────────────────────────
def freigeben(db, rcode: str, kuerzel: str, pruefer_kuerzel: str, pruefer_name: str, haken: bool, vermerk: str,
              belege_offen: list, ip: str) -> None:
    """Freigabe (Vier-Augen). Wirft ValueError mit lesbarer Meldung."""
    cfg = einstellungen_laden(db)
    s = status_ermitteln(db, rcode, kuerzel, cfg)
    if s["zustand"] not in (ST_UNTERSCHRIEBEN, "freigabe_ungueltig"):
        raise ValueError("Die Abrechnung ist nicht (mehr) unterschrieben – eine Freigabe ist jetzt nicht möglich. "
                         + zustand_text(s["zustand"]) + ".")
    if zweite_pruefung(cfg) and pruefer_kuerzel == kuerzel:
        raise ValueError("Du bist selbst der Reisende. Bitte lass die Abrechnung von einem anderen Organisator freigeben.")
    if belege_offen:
        raise ValueError("Es sind noch nicht alle Belege geprüft (" + ", ".join(f"#{b}" for b in belege_offen) + ").")
    if not haken:
        raise ValueError("Bitte die sachliche Richtigkeit bestätigen (Haken setzen).")
    _setzen(db, rcode, kuerzel, status=ST_FREIGEGEBEN, freigabe_von=pruefer_kuerzel, freigabe_name=pruefer_name,
            freigabe_am=_iso(_jetzt()), freigabe_vermerk=(vermerk or "").strip()[:500] or None, hash_freigabe=s["h2"])
    protokoll(db, rcode, kuerzel, "freigegeben", pruefer_name,
              f"Prüfsumme {_kurz(s['h2'])}" + (f"; Vermerk: {(vermerk or '').strip()[:200]}" if (vermerk or "").strip() else ""), ip)
    db.commit()
    try:
        person = _person(db, rcode, kuerzel)
        if person:
            _sende(db, cfg, person, f"Reise {rcode}: Abrechnung freigegeben",
                   f"Hallo {person['klarname']},\n\ndeine Abrechnung zur Reise {rcode} wurde von {pruefer_name} geprüft und freigegeben. "
                   f"Sie geht jetzt an die Buchhaltung.\n\nHerrhammer Reisekosten")
    except Exception as ex:
        print(f"[Erklärung] Mail nach Freigabe {rcode}/{kuerzel} nicht gesendet: {ex}")


def zurueckgeben(db, rcode: str, kuerzel: str, pruefer_kuerzel: str, pruefer_name: str, grund: str, ip: str) -> None:
    """Schickt die Abrechnung mit Begründung an den Reisenden zurück. Wirft ValueError."""
    cfg = einstellungen_laden(db)
    grund = (grund or "").strip()
    if len(grund) < 5:
        raise ValueError("Bitte einen Grund angeben (mindestens 5 Zeichen), damit der Reisende weiß, was er korrigieren soll.")
    s = status_ermitteln(db, rcode, kuerzel, cfg)
    if s["zustand"] not in (ST_UNTERSCHRIEBEN, ST_FREIGEGEBEN, "ungueltig", "freigabe_ungueltig"):
        raise ValueError("Es liegt keine unterschriebene Abrechnung zum Zurückschicken vor.")
    jetzt = _iso(_jetzt())
    _setzen(db, rcode, kuerzel, status=ST_ZURUECK, zurueck_von=pruefer_name, zurueck_am=jetzt, zurueck_grund=grund[:500],
            freigabe_von=None, freigabe_name=None, freigabe_am=None, freigabe_vermerk=None, hash_freigabe=None,
            aufforderung_am=jetzt, erinnert_am=None, anzahl=0, ungueltig_am=None)
    protokoll(db, rcode, kuerzel, "zurueckgeschickt", pruefer_name, grund[:300], ip)
    db.commit()
    try:
        person = _person(db, rcode, kuerzel)
        link = _portal_link(rcode, kuerzel)
        if person and link:
            betreff, text = mail_aufforderung(person, rcode, _reise_titel(db, rcode), link, False, zurueck_grund=grund)
            _sende_link(db, cfg, person, betreff, text)
    except Exception as ex:
        print(f"[Erklärung] Mail nach Rückgabe {rcode}/{kuerzel} nicht gesendet: {ex}")


def ausnahme_setzen(db, rcode: str, kuerzel: str, grund: str, von: str, aufheben: bool = False, ip: str = "") -> None:
    """Organisator nimmt die Erklärung für einen Reisenden aus der Pflicht (mit Begründung, protokolliert)."""
    if aufheben:
        _setzen(db, rcode, kuerzel, status=ST_OFFEN, ausnahme_grund=None, ausnahme_von=None, ausnahme_am=None)
        protokoll(db, rcode, kuerzel, "ausnahme_aufgehoben", von, "", ip)
        db.commit()
        return
    grund = (grund or "").strip()
    if len(grund) < 5:
        raise ValueError("Bitte einen Grund angeben (mindestens 5 Zeichen).")
    _setzen(db, rcode, kuerzel, status=ST_VERZICHTET, ausnahme_grund=grund[:300], ausnahme_von=von, ausnahme_am=_iso(_jetzt()))
    protokoll(db, rcode, kuerzel, "ausnahme", von, grund[:300], ip)
    db.commit()


# ── Aufforderung und Erinnerung (läuft im Minuten-Cron mit) ──────────────────
def lauf(reise_code: str | None = None, sofort: bool = False) -> dict:
    """Schickt die Aufforderung zur Abrechnung (nach Reiseende) und Erinnerungen (nach 3 Tagen, höchstens 3).
    sofort=True: jetzt senden, unabhängig vom Reiseende und von der Wartezeit (Knopf auf der Reise-Seite)."""
    erg = {"gesendet": 0, "mails": [], "fehler": []}
    db = get_db()
    try:
        cfg = einstellungen_laden(db)
        codes = [reise_code.upper()] if reise_code else aktive_reisen_codes(db, cfg)
        jetzt = _jetzt()
        for code in codes:
            if not reise_aktiv(db, cfg, code):
                continue
            cur = db.cursor()
            cur.execute(f"SELECT rueckkehr FROM reisen WHERE code={ph()}", (code,))
            rr = cur.fetchone(); cur.close()
            rueck = _datum(_g(rr, "rueckkehr", 0)) if rr else None
            if not sofort and not (rueck and jetzt.date() > rueck):
                continue                            # Reise noch nicht beendet: nichts zu tun (und nichts zu lesen)
            for p in zb._reisende(db, code):
                alt_row = _zeile(db, code, p["kuerzel"])
                if not sofort and alt_row and alt_row.get("status") in (ST_FREIGEGEBEN, ST_VERZICHTET):
                    continue                        # fertig: der Minuten-Takt soll hier nichts mehr rechnen
                s = status_ermitteln(db, code, p["kuerzel"], cfg, vermerken=True)
                if s["zustand"] not in (ST_OFFEN, ST_ZURUECK, "ungueltig"):
                    continue
                if not sofort and not (rueck and jetzt.date() > rueck):
                    continue
                if hindernisse_unterschreiben(db, code, p["kuerzel"], cfg, tag_pruefen=False):
                    continue                        # erst die Zusatzbelege (eigene Mails), dann die Erklärung
                row = s["row"] or {}
                erste = _lies_zeit(row.get("aufforderung_am"))
                if erste:
                    letzte = max(filter(None, (erste, _lies_zeit(row.get("erinnert_am")))))
                    if not sofort and (int(row.get("anzahl") or 0) >= MAX_ERINNERUNGEN
                                       or jetzt - letzte < timedelta(days=ERINNERUNG_NACH_TAGEN)):
                        continue
                    erinnerung = True
                else:
                    erinnerung = False
                versuch = _lies_zeit(row.get("versuch_am"))
                if not sofort and versuch and jetzt - versuch < timedelta(minutes=NEUER_VERSUCH_MINUTEN):
                    continue
                link = _portal_link(code, p["kuerzel"])
                if not link:
                    erg["fehler"].append(f"{code}/{p['kuerzel']}: PORTAL_BASE_URL fehlt – ohne Adresse kann kein Link gebaut werden")
                    continue
                _setzen(db, code, p["kuerzel"], versuch_am=_iso(jetzt)); db.commit()
                betreff, text = mail_aufforderung(p, code, _reise_titel(db, code), link, erinnerung,
                                                  zurueck_grund=(row.get("zurueck_grund") or "") if s["zustand"] == ST_ZURUECK else "")
                res = _sende_link(db, cfg, p, betreff, text)
                if res.get("ok"):
                    if erinnerung:
                        _setzen(db, code, p["kuerzel"], erinnert_am=_iso(jetzt), anzahl=int(row.get("anzahl") or 0) + 1)
                    else:
                        _setzen(db, code, p["kuerzel"], aufforderung_am=_iso(jetzt))
                    protokoll(db, code, p["kuerzel"], "erinnerung_gesendet" if erinnerung else "aufforderung_gesendet",
                              "System", f"an {maske_mail(res.get('an') or '')}")
                    db.commit()
                    erg["gesendet"] += 1
                    erg["mails"].append({"reise": code, "an": res.get("an"), "kuerzel": p["kuerzel"]})
                else:
                    erg["fehler"].append(f"{code}/{p['kuerzel']}: {res.get('fehler')}")
    except Exception as ex:
        try: db.rollback()
        except Exception: pass
        erg["fehler"].append(str(ex))
    finally:
        db.close()
    return erg


# ── PDF ──────────────────────────────────────────────────────────────────────
def _esc(s) -> str:
    return (str(s) if s is not None else "–").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _betrag(x, w="EUR") -> str:
    return bw.betrag_text(x, w) if x is not None else "–"


def pdf_name(rcode: str, kuerzel: str) -> str:
    return f"Erklaerung_Freigabe_{re.sub(r'[^A-Za-z0-9_-]', '', rcode)}_{re.sub(r'[^A-Za-z0-9_-]', '', kuerzel)}.pdf"


def pdf_bauen(db, rcode: str, kuerzel: str) -> bytes:
    """Seite „Erklärung des Reisenden und Freigabe“ als PDF. Wirft ValueError, wenn noch keine Erklärung vorliegt."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image, KeepTogether

    row = _zeile(db, rcode, kuerzel)
    if not row or not row.get("unterschrieben_am"):
        raise ValueError("Es liegt noch keine unterschriebene Erklärung vor.")
    person = _person(db, rcode, kuerzel) or {"klarname": row.get("unterschrieben_name") or kuerzel}
    cur = db.cursor()
    cur.execute(f"SELECT titel, abreise, rueckkehr FROM reisen WHERE code={ph()}", (rcode,))
    r = cur.fetchone(); cur.close()
    titel, ab, zu = ((_g(r, "titel", 0), _g(r, "abreise", 1), _g(r, "rueckkehr", 2)) if r else ("", None, None))
    try:
        snap = json.loads(row.get("snapshot_json") or "{}")
    except Exception:
        snap = {}
    roh = snap.get("roh") or {"belege": [], "tage": [], "km": [], "zusatz": [], "vma": []}
    sm = snap.get("summen") or {}
    try:
        wortlaut = (json.loads(row.get("wortlaut") or "{}") or {}).get("haken") or [t.replace("**", "") for _, t in HAKEN]
    except Exception:
        wortlaut = [t.replace("**", "") for _, t in HAKEN]

    styles = getSampleStyleSheet()
    klein = ParagraphStyle("klein", parent=styles["Normal"], fontSize=8, leading=10, textColor=colors.HexColor("#475569"))
    mono = ParagraphStyle("mono", parent=styles["Normal"], fontName="Courier", fontSize=7.5, leading=9)
    normal = ParagraphStyle("n", parent=styles["Normal"], fontSize=9.5, leading=12)
    h2 = ParagraphStyle("h2", parent=styles["Heading2"], fontSize=11, spaceBefore=10, spaceAfter=4)
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=16 * mm, bottomMargin=16 * mm,
                            title=f"Erklärung und Freigabe {rcode}", author="Herrhammer Reisekosten")
    story = [Paragraph("Erklärung des Reisenden und Freigabe", styles["Title"]),
             Paragraph(f"Reise {_esc(rcode)} – {_esc(titel)} · {_datum_de(ab)} bis {_datum_de(zu)} · Reisender: "
                       f"{_esc(person['klarname'])}", klein), Spacer(1, 6)]

    story.append(Paragraph("1. Erklärung des Reisenden", h2))
    story.append(Paragraph("Ich erkläre zur Abrechnung dieser Reise:", normal))
    for t in wortlaut:
        story.append(Paragraph("☑ " + _esc(t), normal))
    story.append(Spacer(1, 4))
    nachweis = [["Unterschrieben von", _esc(row.get("unterschrieben_name"))],
                ["Zeitpunkt", bw.lokal_text(row.get("unterschrieben_am")) + "  (UTC: " + _esc(row.get("unterschrieben_am")) + ")"],
                ["Verfahren", _esc(row.get("verfahren") or "–")],
                ["Version der Erklärung", _esc(row.get("version"))],
                ["IP-Adresse", _esc(row.get("unterschrieben_ip") or "–")],
                ["Gerät", _esc((row.get("unterschrieben_agent") or "–")[:140])]]
    nt = Table([[Paragraph(f"<b>{a}</b>", klein), Paragraph(b, klein)] for a, b in nachweis], colWidths=[40 * mm, 134 * mm])
    nt.setStyle(TableStyle([("BOTTOMPADDING", (0, 0), (-1, -1), 2), ("TOPPADDING", (0, 0), (-1, -1), 2)]))
    block = [nt]
    if row.get("signatur_png"):
        try:
            from PIL import Image as PILImage
            raw = base64.b64decode(row["signatur_png"])
            iw, ih = PILImage.open(io.BytesIO(raw)).size
            s = min(70 * mm / iw, 26 * mm / ih)
            block += [Spacer(1, 4), Paragraph("Unterschrift (am Bildschirm gezeichnet):", klein),
                      Image(io.BytesIO(raw), width=iw * s, height=ih * s, hAlign="LEFT")]
        except Exception:
            pass
    block += [Spacer(1, 4), Paragraph("Prüfsumme der Angaben des Reisenden (SHA-256):", klein),
              Paragraph(_esc(row.get("hash_reisender")), mono)]
    story.append(KeepTogether(block))

    story.append(Paragraph("2. Stand der Abrechnung bei der Unterschrift", h2))
    kosten_txt = ", ".join(_betrag(v, w) for w, v in (sm.get("kosten") or {}).items()) or "–"
    story.append(Paragraph(f"{sm.get('belege', 0)} Beleg(e) mit Rechnungen/Quittungen: {_esc(kosten_txt)} · "
                           f"{sm.get('zusatz', 0)} Zusatzbeleg(e) Bewirtung · Verpflegungsmehraufwand und Trennungspauschale: "
                           f"{_betrag(sm.get('vma'))} · Kilometer: {sm.get('km', 0)} km", normal))
    if roh.get("belege"):
        zeilen = [["Nr.", "Art", "Anbieter", "Datum", "Betrag"]] + [
            [f"#{b['id']}", _esc(b["art"]), Paragraph(_esc(b["anbieter"] or "–"), klein), _datum_de(b["datum"]),
             _betrag(b["betrag"], b["waehrung"]) if b["art"] != "Bewirtungsbeleg" else "Zusatzbeleg"] for b in roh["belege"]]
        bt = Table(zeilen, colWidths=[16 * mm, 32 * mm, 62 * mm, 24 * mm, 40 * mm], repeatRows=1)
        bt.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#f1f5f9")), ("FONTSIZE", (0, 0), (-1, -1), 8),
                                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                                ("ALIGN", (4, 0), (4, -1), "RIGHT"), ("LINEBELOW", (0, 0), (-1, -1), 0.25, colors.HexColor("#e2e8f0"))]))
        story += [Spacer(1, 4), bt]

    story.append(Paragraph("3. Freigabe (sachliche Richtigkeit)", h2))
    if row.get("freigabe_am"):
        fr = [["Freigegeben von", _esc(row.get("freigabe_name"))],
              ["Zeitpunkt", bw.lokal_text(row.get("freigabe_am")) + "  (UTC: " + _esc(row.get("freigabe_am")) + ")"],
              ["Vermerk", _esc(row.get("freigabe_vermerk") or "–")]]
        ft = Table([[Paragraph(f"<b>{a}</b>", klein), Paragraph(b, klein)] for a, b in fr], colWidths=[40 * mm, 134 * mm])
        ft.setStyle(TableStyle([("BOTTOMPADDING", (0, 0), (-1, -1), 2), ("TOPPADDING", (0, 0), (-1, -1), 2)]))
        story += [Paragraph(_esc(FREIGABE_TEXT), normal), Spacer(1, 3), ft, Spacer(1, 4),
                  Paragraph("Prüfsumme der Freigabe (SHA-256 über Belege, Beträge, Prüfstatus und VMA):", klein),
                  Paragraph(_esc(row.get("hash_freigabe")), mono)]
    elif row.get("status") == ST_VERZICHTET:
        story.append(Paragraph(f"Erklärung entfällt (Ausnahme durch {_esc(row.get('ausnahme_von'))}): {_esc(row.get('ausnahme_grund'))}", normal))
    else:
        story.append(Paragraph("Die Freigabe steht noch aus.", normal))

    prot = protokoll_laden(db, rcode, kuerzel)
    if prot:
        story.append(Paragraph("4. Protokoll", h2))
        pz = [["Zeit", "Ereignis", "Wer", "Einzelheiten"]] + [
            [bw.lokal_text(p["zeit"]), _esc(p["ereignis"]), Paragraph(_esc(p["akteur"]), klein), Paragraph(_esc(p["details"]), klein)]
            for p in prot]
        pt = Table(pz, colWidths=[38 * mm, 32 * mm, 32 * mm, 72 * mm], repeatRows=1)
        pt.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#f1f5f9")), ("FONTSIZE", (0, 0), (-1, -1), 7.5),
                                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                                ("LINEBELOW", (0, 0), (-1, -1), 0.25, colors.HexColor("#e2e8f0"))]))
        story.append(pt)
    story += [Spacer(1, 8), Paragraph("Diese Erklärung wurde elektronisch abgegeben (einfache elektronische Signatur im Sinne von "
                                      "Art. 3 Nr. 10 eIDAS-Verordnung) und mit Zeitpunkt, IP-Adresse und Prüfsumme gespeichert. "
                                      "Änderungen an den Angaben nach der Unterschrift machen sie ungültig; das Protokoll hält jeden Schritt fest.",
                                      klein)]
    doc.build(story)
    return buf.getvalue()


def abschluss_zeilen(db, rcode: str) -> list:
    """Kurze Sätze für den Abschluss (Seite und PDF): Stand der Erklärung und Freigabe je Reisendem. Leer = nicht betroffen."""
    cfg = einstellungen_laden(db)
    if not reise_aktiv(db, cfg, rcode):
        return []
    out = []
    for p in zb._reisende(db, rcode):
        s = status_ermitteln(db, rcode, p["kuerzel"], cfg)
        row = s["row"] or {}
        text = f"{p['klarname']}: {zustand_text(s['zustand'], s['zweite'])}"
        if row.get("unterschrieben_am") and s["zustand"] in (ST_UNTERSCHRIEBEN, ST_FREIGEGEBEN, "freigabe_ungueltig"):
            text += f" · unterschrieben {bw.lokal_text(row['unterschrieben_am'])}"
        if row.get("freigabe_am") and s["zustand"] == ST_FREIGEGEBEN:
            text += f" · freigegeben von {row.get('freigabe_name') or '–'} {bw.lokal_text(row['freigabe_am'])}"
        if s["zustand"] == ST_VERZICHTET:
            text += f" ({row.get('ausnahme_grund') or '–'}; {row.get('ausnahme_von') or '–'})"
        out.append({"kuerzel": p["kuerzel"], "zustand": s["zustand"], "text": text,
                    "pdf": bool(row.get("unterschrieben_am")) and s["zustand"] in (ST_UNTERSCHRIEBEN, ST_FREIGEGEBEN),
                    "pruefsumme": _kurz(row.get("hash_freigabe") or row.get("hash_reisender"))})
    return out


def gueltige_erklaerungen(db, rcode: str) -> list:
    """Reisende mit unterschriebener, noch gültiger Erklärung: [{"kuerzel","klarname","name"}] (für die Habel-Mail)."""
    out = []
    cfg = einstellungen_laden(db)
    if not reise_aktiv(db, cfg, rcode):
        return out
    for p in zb._reisende(db, rcode):
        s = status_ermitteln(db, rcode, p["kuerzel"], cfg)
        if s["row"] and s["row"].get("unterschrieben_am") and s["zustand"] in (ST_UNTERSCHRIEBEN, ST_FREIGEGEBEN):
            out.append({"kuerzel": p["kuerzel"], "klarname": p["klarname"], "name": pdf_name(rcode, p["kuerzel"])})
    return out
