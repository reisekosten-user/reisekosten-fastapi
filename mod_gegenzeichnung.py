"""
mod_gegenzeichnung.py – Quittung der Barauszahlung und Gegenzeichnung durch den Projektleiter.

1. Barauszahlung (je Reise und Reisendem)
   Der Organisator trägt den bar ausgezahlten Betrag ein. Der Reisende quittiert den Erhalt am Tablet mit gezeichneter
   Unterschrift. Wer auszahlt, darf nicht der Empfänger sein. Solange eine eingetragene Barauszahlung nicht quittiert ist,
   ist die Übergabe an Habel gesperrt. Die Quittung hängt als PDF an der Habel-Mail. Wird nichts eingetragen
   (z. B. Überweisung), ändert sich nichts.

2. Gegenzeichnung durch den Projektleiter (je Reise ein Projektleiter, je Reisendem eine Gegenzeichnung)
   Der Organisator trägt Name und E-Mail des Projektleiters bei der Reise ein und schickt ihm je Reisendem einen
   persönlichen Link (Mail). Über den Link sieht der Projektleiter die Abrechnung, bestätigt sie mit Haken, Name und
   gezeichneter Unterschrift – oder weist sie mit Begründung zurück. Der Link gilt 30 Tage und nur für diese eine
   Abrechnung. Ändert sich die Abrechnung danach (Prüfsumme der Erklärung des Reisenden), wird die Gegenzeichnung
   ungültig und muss neu eingeholt werden. Ist bei der Reise ein Projektleiter eingetragen, ist die Übergabe an Habel
   erst mit gültiger Gegenzeichnung möglich. Ohne Projektleiter ändert sich nichts.

Nachweise: Zeit, IP, Gerät, Wortlaut, Unterschrift und Prüfsumme; Ereignisse stehen im Protokoll der Erklärung
(Tabelle reise_erklaerung_protokoll). Einfache elektronische Signatur (eIDAS Art. 3 Nr. 10).
"""
from __future__ import annotations
import hashlib
import io
import json
import re
import secrets
from datetime import datetime, timedelta, timezone

from mod_db import get_db, ph, is_postgres
import mod_bewirtung as bw
import mod_erklaerung as erkl
import mod_einwilligung as einw

T_BAR = "reise_barauszahlung"
T_PL = "reise_projektleiter"
T_GZ = "reise_gegenzeichnung"
TOKEN_TAGE = 30
MAX_BETRAG = 50000.0

BAR_HAKEN = (
    ("erhalten", "Ich habe den oben genannten Betrag in bar und vollständig erhalten."),
    ("abrechnung", "Der Betrag ist die Auszahlung zu meiner Reisekostenabrechnung für diese Reise."),
)
GZ_HAKEN = (
    ("dienstlich", "Die Reise war dienstlich veranlasst und gehört zu meinem Verantwortungsbereich (Projekt bzw. Kostenstelle)."),
    ("sachlich", "Ich habe die Abrechnung des Reisenden (Belege, Beträge, Verpflegungsmehraufwand, Kilometer) zur Kenntnis "
                 "genommen und bestätige ihre sachliche Richtigkeit und Angemessenheit."),
)


# ── kleine Helfer ────────────────────────────────────────────────────────────
def _g(r, k, i):
    return r[k] if hasattr(r, "keys") else r[i]


def _jetzt() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _lies(text) -> datetime | None:
    try:
        return datetime.strptime(str(text)[:19].replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
    except Exception:
        return None


def _dictzeile(cur, r) -> dict:
    if hasattr(r, "keys"):
        return {k: r[k] for k in r.keys()}
    return {c[0]: v for c, v in zip(cur.description, r)}


def _esc(s) -> str:
    return (str(s) if s is not None else "–").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _token_hash(token: str) -> str:
    return hashlib.sha256((token or "").encode()).hexdigest()


def _mail_ok(a: str) -> bool:
    return bool(re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", (a or "").strip()))


def _datum_de(x) -> str:
    return erkl._datum_de(x)


def pdf_name_quittung(rcode: str, kuerzel: str) -> str:
    return f"Quittung_Barauszahlung_{re.sub(r'[^A-Za-z0-9_-]', '', rcode)}_{re.sub(r'[^A-Za-z0-9_-]', '', kuerzel)}.pdf"


def pdf_name_gegenzeichnung(rcode: str, kuerzel: str) -> str:
    return f"Gegenzeichnung_Projektleiter_{re.sub(r'[^A-Za-z0-9_-]', '', rcode)}_{re.sub(r'[^A-Za-z0-9_-]', '', kuerzel)}.pdf"


def tabellen_sichern(db=None) -> None:
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cur = db.cursor()
        key = "SERIAL PRIMARY KEY" if is_postgres() else "INTEGER PRIMARY KEY AUTOINCREMENT"
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {T_BAR} (
            id {key}, reise_code TEXT NOT NULL, kuerzel TEXT NOT NULL, betrag NUMERIC(12,2), waehrung TEXT DEFAULT 'EUR',
            status TEXT DEFAULT 'offen', vermerk TEXT, erfasst_von TEXT, erfasst_name TEXT, erfasst_am TEXT,
            quittiert_name TEXT, quittiert_am TEXT, signatur_png TEXT, ip TEXT, agent TEXT, wortlaut TEXT, pruefsumme TEXT,
            storno_grund TEXT, storno_von TEXT, storno_am TEXT)""")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {T_PL} (
            reise_code TEXT PRIMARY KEY, name TEXT, email TEXT, gesetzt_von TEXT, gesetzt_am TEXT)""")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {T_GZ} (
            id {key}, reise_code TEXT NOT NULL, kuerzel TEXT NOT NULL, token_hash TEXT, gueltig_bis TEXT,
            pl_name TEXT, pl_email TEXT, status TEXT DEFAULT 'gesendet', hash_stand TEXT,
            gesendet_am TEXT, gesendet_von TEXT, an TEXT, erledigt_am TEXT, name TEXT, signatur_png TEXT,
            ip TEXT, agent TEXT, wortlaut TEXT, snapshot_json TEXT, ablehn_grund TEXT, pruefsumme TEXT)""")
        db.commit(); cur.close()
    except Exception as ex:
        print(f"[Gegenzeichnung] Tabellen nicht angelegt: {ex}")
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


def _reise_info(db, rcode: str) -> dict:
    cur = db.cursor()
    cur.execute(f"SELECT titel, abreise, rueckkehr FROM reisen WHERE code={ph()}", (rcode,))
    r = cur.fetchone(); cur.close()
    if not r:
        return {"titel": "", "abreise": None, "rueckkehr": None}
    return {"titel": _g(r, "titel", 0) or "", "abreise": _g(r, "abreise", 1), "rueckkehr": _g(r, "rueckkehr", 2)}


def _sende_pdf(db, cfg: dict, person: dict, betreff: str, text: str, pdf: bytes, name: str) -> dict:
    """Mail mit PDF-Anhang; im Testbetrieb an die Test-Adresse."""
    import mod_mail
    echt = erkl.echtbetrieb(cfg)
    ziel = person.get("email") if echt else erkl.test_empfaenger(db, cfg)
    if not ziel:
        return {"fehler": "keine E-Mail-Adresse"}
    if not echt:
        betreff = f"[TEST für {person.get('klarname', '')}] " + betreff
        text = (f"TESTMAIL – im Echtbetrieb ginge diese Mail an {person.get('klarname', '')} "
                f"({person.get('email') or 'ohne Adresse'}).\n\n") + text
    res = mod_mail.sende_mail(ziel, betreff, text, anhang_bytes=pdf, anhang_name=name)
    res["an"] = ziel
    return res


# ══════════════════════════════════════════════════════════════════════════════
# 1. Barauszahlung
# ══════════════════════════════════════════════════════════════════════════════
def betrag_lesen(text) -> float:
    """„123,45“ oder „1.234,56“ oder „123.45“ -> 123.45. Wirft ValueError."""
    t = (str(text or "")).strip().replace("€", "").replace("EUR", "").replace(" ", "")
    if not t:
        raise ValueError("Bitte den ausgezahlten Betrag eingeben.")
    if "," in t:
        t = t.replace(".", "").replace(",", ".")
    try:
        v = round(float(t), 2)
    except ValueError:
        raise ValueError("Der Betrag ist keine Zahl (Beispiel: 123,45).")
    if v <= 0:
        raise ValueError("Der Betrag muss größer als 0 sein.")
    if v > MAX_BETRAG:
        raise ValueError(f"Der Betrag ist ungewöhnlich hoch (über {MAX_BETRAG:,.0f} EUR). Bitte prüfen.".replace(",", "."))
    return v


def bar_laden(db, rcode: str, kuerzel: str) -> dict | None:
    """Aktuelle (nicht stornierte) Barauszahlung oder None."""
    cur = db.cursor()
    try:
        cur.execute(f"SELECT * FROM {T_BAR} WHERE reise_code={ph()} AND kuerzel={ph()} AND status <> 'storniert' ORDER BY id DESC",
                    (rcode, kuerzel))
        r = cur.fetchone()
        if not r:
            return None
        d = _dictzeile(cur, r)
    except Exception:
        try: db.rollback()
        except Exception: pass
        return None
    finally:
        cur.close()
    d["betrag"] = float(d["betrag"]) if d.get("betrag") is not None else None
    return d


def bar_anlegen(db, rcode: str, kuerzel: str, betrag_text, vermerk: str, von_kuerzel: str, von_name: str, ip: str = "") -> None:
    """Organisator trägt die Barauszahlung ein (oder ändert den Betrag, solange nicht quittiert). Wirft ValueError."""
    tabellen_sichern(db)
    betrag = betrag_lesen(betrag_text)
    person = erkl._person(db, rcode, kuerzel)
    if not person:
        raise ValueError("Der Mitarbeiter gehört nicht zu dieser Reise.")
    if von_kuerzel == kuerzel:
        raise ValueError("Du bist selbst der Empfänger. Die Auszahlung muss ein anderer Organisator vornehmen und eintragen.")
    cfg = erkl.einstellungen_laden(db)
    if erkl.reise_aktiv(db, cfg, rcode):
        s = erkl.status_ermitteln(db, rcode, kuerzel, cfg)
        if not s["erledigt"]:
            raise ValueError("Die Abrechnung ist noch nicht unterschrieben und freigegeben (" + erkl.zustand_text(s["zustand"], s["zweite"])
                             + "). Bitte erst danach auszahlen.")
    alt = bar_laden(db, rcode, kuerzel)
    if alt and alt["status"] == "quittiert":
        raise ValueError("Die Auszahlung ist bereits quittiert. Zum Ändern bitte erst stornieren (mit Grund).")
    P = ph()
    cur = db.cursor()
    if alt:
        cur.execute(f"UPDATE {T_BAR} SET betrag={P}, vermerk={P}, erfasst_von={P}, erfasst_name={P}, erfasst_am={P} WHERE id={P}",
                    (betrag, (vermerk or "").strip()[:300] or None, von_kuerzel, von_name, _iso(_jetzt()), alt["id"]))
        ereignis = "barauszahlung_geaendert"
    else:
        cur.execute(f"""INSERT INTO {T_BAR} (reise_code, kuerzel, betrag, waehrung, status, vermerk, erfasst_von, erfasst_name, erfasst_am)
                        VALUES ({P},{P},{P},'EUR','offen',{P},{P},{P},{P})""",
                    (rcode, kuerzel, betrag, (vermerk or "").strip()[:300] or None, von_kuerzel, von_name, _iso(_jetzt())))
        ereignis = "barauszahlung_eingetragen"
    cur.close()
    erkl.protokoll(db, rcode, kuerzel, ereignis, von_name, f"{betrag:.2f} EUR bar", ip)
    db.commit()


def bar_quittieren(db, rcode: str, kuerzel: str, haken: list, name_eingabe: str, signatur_data_url, ip: str = "", agent: str = "") -> None:
    """Der Reisende quittiert den Erhalt (am Tablet). Wirft ValueError."""
    row = bar_laden(db, rcode, kuerzel)
    if not row:
        raise ValueError("Für diesen Reisenden ist keine Barauszahlung eingetragen.")
    if row["status"] == "quittiert":
        raise ValueError("Die Auszahlung ist bereits quittiert.")
    person = erkl._person(db, rcode, kuerzel)
    if not person:
        raise ValueError("Der Mitarbeiter gehört nicht zu dieser Reise.")
    if [k for k, _ in BAR_HAKEN if k not in (haken or [])]:
        raise ValueError("Bitte beide Aussagen bestätigen (Haken setzen).")
    if not bw.namen_gleich(name_eingabe, person["klarname"]):
        raise ValueError(f"Bitte den vollständigen Namen eingeben, so wie er im System steht: {person['klarname']}")
    sig = bw.signatur_pruefen(signatur_data_url)
    if not sig:
        raise ValueError("Bitte unterschreiben: Die gezeichnete Unterschrift ist Pflicht (mit Finger im Feld).")
    zeit = _iso(_jetzt())
    wortlaut = [t for _, t in BAR_HAKEN]
    pruefsumme = hashlib.sha256(json.dumps(
        {"r": rcode, "k": kuerzel, "b": row["betrag"], "n": person["klarname"], "z": zeit, "w": wortlaut,
         "s": hashlib.sha256(sig.encode()).hexdigest()}, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    P = ph()
    cur = db.cursor()
    cur.execute(f"""UPDATE {T_BAR} SET status='quittiert', quittiert_name={P}, quittiert_am={P}, signatur_png={P}, ip={P}, agent={P},
                    wortlaut={P}, pruefsumme={P} WHERE id={P}""",
                (person["klarname"], zeit, sig, (ip or "")[:64], (agent or "")[:300],
                 json.dumps(wortlaut, ensure_ascii=False), pruefsumme, row["id"]))
    cur.close()
    erkl.protokoll(db, rcode, kuerzel, "barauszahlung_quittiert", person["klarname"], f"{row['betrag']:.2f} EUR", ip)
    db.commit()
    try:      # Kopie an den Reisenden – ein Mailfehler macht die Quittung nicht ungültig
        cfg = erkl.einstellungen_laden(db)
        pdf = pdf_quittung(db, rcode, kuerzel)
        _sende_pdf(db, cfg, person, f"Reise {rcode}: Quittung über deine Barauszahlung",
                   f"Hallo {person['klarname']},\n\ndu hast am {bw.lokal_text(zeit)} den Erhalt von {row['betrag']:.2f} EUR in bar "
                   f"zur Reise {rcode} quittiert. Eine Kopie hängt an.\n\nHerrhammer Reisekosten", pdf,
                   pdf_name_quittung(rcode, kuerzel))
    except Exception as ex:
        print(f"[Barauszahlung] Mail nach Quittung {rcode}/{kuerzel} nicht gesendet: {ex}")


def bar_stornieren(db, rcode: str, kuerzel: str, grund: str, von_name: str, ip: str = "") -> None:
    grund = (grund or "").strip()
    if len(grund) < 5:
        raise ValueError("Bitte einen Grund angeben (mindestens 5 Zeichen).")
    row = bar_laden(db, rcode, kuerzel)
    if not row:
        raise ValueError("Es ist keine Barauszahlung eingetragen.")
    cur = db.cursor()
    cur.execute(f"UPDATE {T_BAR} SET status='storniert', storno_grund={ph()}, storno_von={ph()}, storno_am={ph()} WHERE id={ph()}",
                (grund[:300], von_name, _iso(_jetzt()), row["id"]))
    cur.close()
    erkl.protokoll(db, rcode, kuerzel, "barauszahlung_storniert", von_name,
                   f"{row['betrag']:.2f} EUR ({row['status']}): {grund[:200]}", ip)
    db.commit()


def pdf_quittung(db, rcode: str, kuerzel: str) -> bytes:
    """Quittung über die Barauszahlung als PDF. Wirft ValueError, wenn nicht quittiert."""
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, KeepTogether

    row = bar_laden(db, rcode, kuerzel)
    if not row or row["status"] != "quittiert":
        raise ValueError("Die Barauszahlung ist noch nicht quittiert.")
    info = _reise_info(db, rcode)
    st = einw.pdf_stile()
    klein, mono, normal, h2, styles = st["klein"], st["mono"], st["normal"], st["h2"], st["styles"]
    try:
        wortlaut = json.loads(row.get("wortlaut") or "[]") or [t for _, t in BAR_HAKEN]
    except Exception:
        wortlaut = [t for _, t in BAR_HAKEN]
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=16 * mm, bottomMargin=16 * mm,
                            title=f"Quittung Barauszahlung {rcode}", author="Herrhammer Reisekosten")
    story = [Paragraph("Quittung über Barauszahlung", styles["Title"]),
             Paragraph(f"Reise {_esc(rcode)} – {_esc(info['titel'])} · {_datum_de(info['abreise'])} bis {_datum_de(info['rueckkehr'])}", klein),
             Spacer(1, 8)]
    story.append(einw.pdf_kv([("Empfänger", row.get("quittiert_name")), ("Betrag", bw.betrag_text(row["betrag"], row.get("waehrung") or "EUR")),
                              ("Zahlungsart", "bar"), ("Ausgezahlt durch", row.get("erfasst_name") or row.get("erfasst_von") or "–"),
                              ("Eingetragen am", bw.lokal_text(row.get("erfasst_am"))), ("Vermerk", row.get("vermerk") or "–")], klein))
    story.append(Paragraph("Bestätigung des Empfängers", h2))
    for t in wortlaut:
        story.append(Paragraph("[x] " + _esc(t), normal))
    story.append(Spacer(1, 6))
    nachweis = [("Quittiert von", row.get("quittiert_name")),
                ("Zeitpunkt", bw.lokal_text(row.get("quittiert_am")) + "  (UTC: " + str(row.get("quittiert_am")) + ")"),
                ("Verfahren", "gezeichnete Unterschrift am Tablet"), ("IP-Adresse", row.get("ip") or "–"),
                ("Gerät", (row.get("agent") or "–")[:140])]
    block = [einw.pdf_kv(nachweis, klein)] + einw.pdf_unterschrift(row.get("signatur_png"), klein)
    block += [Spacer(1, 4), Paragraph("Prüfsumme (SHA-256):", klein), Paragraph(_esc(row.get("pruefsumme")), mono)]
    story.append(KeepTogether(block))
    doc.build(story)
    return buf.getvalue()


# ══════════════════════════════════════════════════════════════════════════════
# 2. Projektleiter: Eintrag und Gegenzeichnung
# ══════════════════════════════════════════════════════════════════════════════
def projektleiter_holen(db, rcode: str) -> dict | None:
    cur = db.cursor()
    try:
        cur.execute(f"SELECT reise_code, name, email, gesetzt_von, gesetzt_am FROM {T_PL} WHERE reise_code={ph()}", (rcode,))
        r = cur.fetchone()
    except Exception:
        try: db.rollback()
        except Exception: pass
        return None
    finally:
        cur.close()
    if not r:
        return None
    return {"reise_code": _g(r, "reise_code", 0), "name": _g(r, "name", 1) or "", "email": _g(r, "email", 2) or "",
            "gesetzt_von": _g(r, "gesetzt_von", 3) or "", "gesetzt_am": _g(r, "gesetzt_am", 4)}


def projektleiter_setzen(db, rcode: str, name: str, email: str, von: str, ip: str = "") -> None:
    """Trägt den Projektleiter ein. Beides leer = Eintrag entfernen. Wirft ValueError."""
    tabellen_sichern(db)
    name, email = (name or "").strip(), (email or "").strip()
    P = ph()
    cur = db.cursor()
    if not name and not email:
        cur.execute(f"DELETE FROM {T_PL} WHERE reise_code={P}", (rcode,))
        cur.close()
        erkl.protokoll(db, rcode, None, "projektleiter_entfernt", von, "", ip)
        db.commit()
        return
    if len(name) < 3 or " " not in name:
        raise ValueError("Bitte den vollständigen Namen des Projektleiters eingeben (Vor- und Nachname).")
    if not _mail_ok(email):
        raise ValueError("Die E-Mail-Adresse des Projektleiters ist ungültig.")
    cur.execute(f"""INSERT INTO {T_PL} (reise_code, name, email, gesetzt_von, gesetzt_am) VALUES ({P},{P},{P},{P},{P})
                    ON CONFLICT (reise_code) DO UPDATE SET name=EXCLUDED.name, email=EXCLUDED.email,
                    gesetzt_von=EXCLUDED.gesetzt_von, gesetzt_am=EXCLUDED.gesetzt_am""",
                (rcode, name[:120], email[:200], von, _iso(_jetzt())))
    cur.close()
    erkl.protokoll(db, rcode, None, "projektleiter_gesetzt", von, f"{name} <{email}>", ip)
    db.commit()


def gz_laden(db, rcode: str, kuerzel: str) -> dict | None:
    """Letzte Gegenzeichnung (ersetzte Links zählen nicht) oder None."""
    cur = db.cursor()
    try:
        cur.execute(f"SELECT * FROM {T_GZ} WHERE reise_code={ph()} AND kuerzel={ph()} AND status <> 'ersetzt' ORDER BY id DESC",
                    (rcode, kuerzel))
        r = cur.fetchone()
        return _dictzeile(cur, r) if r else None
    except Exception:
        try: db.rollback()
        except Exception: pass
        return None
    finally:
        cur.close()


def per_token(db, token: str) -> dict | None:
    if not re.fullmatch(r"[A-Za-z0-9_-]{20,100}", token or ""):
        return None
    cur = db.cursor()
    try:
        cur.execute(f"SELECT * FROM {T_GZ} WHERE token_hash={ph()}", (_token_hash(token),))
        r = cur.fetchone()
        return _dictzeile(cur, r) if r else None
    except Exception:
        try: db.rollback()
        except Exception: pass
        return None
    finally:
        cur.close()


def stand_hash(s: dict) -> str:
    """Wofür die Gegenzeichnung gilt: Angaben des Reisenden (h1) UND Beträge, Prüfstatus, VMA (h2). Der Projektleiter bestätigt
    auch die Beträge; korrigiert ein Prüfer später einen Betrag, ist die Gegenzeichnung ungültig."""
    return f"{s['h1']}|{s['h2']}"


def _abgelaufen(row: dict) -> bool:
    bis = _lies(row.get("gueltig_bis"))
    return not bis or _jetzt() > bis


def gz_stand(db, rcode: str, kuerzel: str, cfg: dict | None = None, s: dict | None = None, pl: dict | None = None) -> tuple:
    """(zustand, row). zustand: entfaellt (kein Projektleiter) | offen (noch nicht angefordert) | gesendet | gegengezeichnet |
    abgelehnt | ungueltig (Abrechnung oder Projektleiter hat sich geändert) | abgelaufen"""
    pl = pl if pl is not None else projektleiter_holen(db, rcode)
    if not pl:
        return "entfaellt", None
    row = gz_laden(db, rcode, kuerzel)
    if not row:
        return "offen", None
    cfg = cfg or erkl.einstellungen_laden(db)
    s = s or erkl.status_ermitteln(db, rcode, kuerzel, cfg)
    if row["status"] == "abgelehnt":
        return "abgelehnt", row
    if (row.get("pl_email") or "").lower() != (pl["email"] or "").lower() or row.get("hash_stand") != stand_hash(s):
        return "ungueltig", row
    if row["status"] == "gegengezeichnet":
        return "gegengezeichnet", row
    return ("abgelaufen" if _abgelaufen(row) else "gesendet"), row


GZ_TEXT = {"entfaellt": "kein Projektleiter eingetragen", "offen": "noch nicht angefordert", "gesendet": "Link gesendet, wartet auf Gegenzeichnung",
           "gegengezeichnet": "gegengezeichnet", "abgelehnt": "vom Projektleiter zurückgewiesen",
           "ungueltig": "Abrechnung oder Projektleiter geändert – neu anfordern", "abgelaufen": "Link abgelaufen – neu anfordern"}

_GZ_MOEGLICH = (erkl.ST_UNTERSCHRIEBEN, erkl.ST_FREIGEGEBEN, "freigabe_ungueltig")


def anfordern(db, rcode: str, kuerzel: str, von_kuerzel: str, von_name: str, ip: str = "") -> dict:
    """Schickt dem Projektleiter den Link zur Gegenzeichnung für diesen Reisenden. Wirft ValueError."""
    import mod_portal
    tabellen_sichern(db)
    cfg = erkl.einstellungen_laden(db)
    pl = projektleiter_holen(db, rcode)
    if not pl:
        raise ValueError("Für diese Reise ist kein Projektleiter eingetragen.")
    if not erkl.reise_aktiv(db, cfg, rcode):
        raise ValueError("Für diese Reise gilt die Erklärung des Reisenden nicht; eine Gegenzeichnung ist nicht vorgesehen.")
    person = erkl._person(db, rcode, kuerzel)
    if not person:
        raise ValueError("Der Mitarbeiter gehört nicht zu dieser Reise.")
    s = erkl.status_ermitteln(db, rcode, kuerzel, cfg)
    if s["zustand"] not in _GZ_MOEGLICH:
        raise ValueError("Der Reisende hat noch keine gültige Erklärung abgegeben (" + erkl.zustand_text(s["zustand"], s["zweite"]) + ").")
    basis = mod_portal.basis_url()
    if not basis:
        raise ValueError("PORTAL_BASE_URL fehlt – ohne Adresse kann kein Link gebaut werden.")
    token = secrets.token_urlsafe(32)
    jetzt = _jetzt()
    P = ph()
    cur = db.cursor()
    cur.execute(f"UPDATE {T_GZ} SET status='ersetzt' WHERE reise_code={P} AND kuerzel={P} AND status IN ('gesendet','abgelehnt')",
                (rcode, kuerzel))
    cur.execute(f"""INSERT INTO {T_GZ} (reise_code, kuerzel, token_hash, gueltig_bis, pl_name, pl_email, status, hash_stand,
                    gesendet_am, gesendet_von) VALUES ({P},{P},{P},{P},{P},{P},'gesendet',{P},{P},{P})""",
                (rcode, kuerzel, _token_hash(token), _iso(jetzt + timedelta(days=TOKEN_TAGE)), pl["name"], pl["email"], stand_hash(s),
                 _iso(jetzt), von_kuerzel))
    cur.close()
    info = _reise_info(db, rcode)
    sm = erkl.summen(s["roh"])
    kosten = ", ".join(bw.betrag_text(v, w) for w, v in sm["kosten"].items()) or "–"
    link = f"{basis}/gegenzeichnung/{token}"
    text = (f"Hallo {pl['name']},\n\n{person['klarname']} hat die Abrechnung zur Reise {rcode} ({info['titel']}, "
            f"{_datum_de(info['abreise'])} – {_datum_de(info['rueckkehr'])}) abgegeben. Bitte prüfe sie und zeichne sie gegen "
            f"(Kosten laut Belegen: {kosten}; Verpflegung: {bw.betrag_text(sm['vma'], 'EUR')}):\n\n{link}\n\n"
            f"Der Link ist persönlich, gilt {TOKEN_TAGE} Tage und nur für diese Abrechnung. Bitte nicht weitergeben. "
            f"Am Bildschirm bestätigst du mit zwei Haken und deiner Unterschrift – oder du weist die Abrechnung mit Begründung zurück.\n\n"
            f"Herrhammer Reisekosten")
    res = erkl._sende(db, cfg, {"klarname": pl["name"], "email": pl["email"], "kuerzel": ""},
                      f"Reise {rcode}: Abrechnung von {person['klarname']} bitte gegenzeichnen", text)
    if not res.get("ok"):
        db.rollback()
        raise ValueError("Die Mail an den Projektleiter konnte nicht gesendet werden: " + str(res.get("fehler") or "unbekannter Fehler"))
    erkl.protokoll(db, rcode, kuerzel, "gegenzeichnung_angefordert", von_name,
                   f"Link an {erkl.maske_mail(res.get('an') or '')} (Projektleiter {pl['name']})", ip)
    db.commit()
    return {"an": res.get("an"), "test": not erkl.echtbetrieb(cfg)}


def ansicht(db, row: dict) -> dict | None:
    """Alles, was der Projektleiter sehen darf: Reise, Reisender, Summen, Belege. None, wenn die Reise nicht mehr zu finden ist."""
    rcode, kuerzel = row["reise_code"], row["kuerzel"]
    person = erkl._person(db, rcode, kuerzel)
    if not person:
        return None
    cfg = erkl.einstellungen_laden(db)
    s = erkl.status_ermitteln(db, rcode, kuerzel, cfg)
    info = _reise_info(db, rcode)
    sm = erkl.summen(s["roh"])
    belege = [{"id": b["id"], "art": b["art"], "anbieter": b["anbieter"], "datum": b["datum"], "betrag": b["betrag"], "waehrung": b["waehrung"]}
              for b in s["roh"]["belege"]]
    gueltig = s["zustand"] in _GZ_MOEGLICH and stand_hash(s) == row.get("hash_stand")
    return {"person": person, "reise": info, "summen": sm, "belege": belege, "gueltig": gueltig, "zustand": s["zustand"]}


def _melde_organisatoren(db, cfg, row, betreff, text) -> None:
    try:
        for o in erkl._organisatoren(db, ausser=row["kuerzel"]):
            erkl._sende(db, cfg, o, betreff, text)
    except Exception as ex:
        print(f"[Gegenzeichnung] Meldung an Organisatoren nicht gesendet: {ex}")


def _pruefen_link(db, row: dict | None) -> dict:
    """Prüft, ob der Link noch benutzt werden darf. Gibt die Ansicht zurück oder wirft ValueError."""
    if not row:
        raise ValueError("Dieser Link ist ungültig oder abgelaufen.")
    if row["status"] == "gegengezeichnet":
        raise ValueError("Diese Abrechnung wurde bereits gegengezeichnet.")
    if row["status"] != "gesendet":
        raise ValueError("Dieser Link gilt nicht mehr. Bitte den neuen Link aus der aktuellsten Mail verwenden.")
    if _abgelaufen(row):
        raise ValueError("Dieser Link ist abgelaufen. Bitte beim Büro einen neuen Link anfordern.")
    pl = projektleiter_holen(db, row["reise_code"])
    if not pl or pl["email"].lower() != (row.get("pl_email") or "").lower():
        raise ValueError("Der Projektleiter für diese Reise wurde geändert. Dieser Link gilt nicht mehr.")
    a = ansicht(db, row)
    if not a:
        raise ValueError("Die Reise wurde nicht gefunden.")
    if not a["gueltig"]:
        raise ValueError("Die Abrechnung wurde seit dem Versand geändert. Bitte beim Büro einen neuen Link anfordern.")
    return a


def gegenzeichnen(db, token: str, haken: list, name_eingabe: str, signatur_data_url, ip: str = "", agent: str = "") -> None:
    """Der Projektleiter zeichnet gegen. Wirft ValueError mit lesbarer Meldung."""
    row = per_token(db, token)
    a = _pruefen_link(db, row)
    if [k for k, _ in GZ_HAKEN if k not in (haken or [])]:
        raise ValueError("Bitte beide Aussagen bestätigen (Haken setzen).")
    if not bw.namen_gleich(name_eingabe, row["pl_name"]):
        raise ValueError(f"Bitte den vollständigen Namen eingeben: {row['pl_name']}")
    sig = bw.signatur_pruefen(signatur_data_url)
    if not sig:
        raise ValueError("Bitte unterschreiben: Die gezeichnete Unterschrift ist Pflicht (mit Finger oder Maus im Feld).")
    zeit = _iso(_jetzt())
    wortlaut = [t for _, t in GZ_HAKEN]
    snapshot = {"summen": a["summen"], "belege": a["belege"]}
    pruefsumme = hashlib.sha256(json.dumps(
        {"r": row["reise_code"], "k": row["kuerzel"], "h": row["hash_stand"], "n": row["pl_name"], "z": zeit, "w": wortlaut,
         "s": hashlib.sha256(sig.encode()).hexdigest()}, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    P = ph()
    cur = db.cursor()
    cur.execute(f"""UPDATE {T_GZ} SET status='gegengezeichnet', erledigt_am={P}, name={P}, signatur_png={P}, ip={P}, agent={P},
                    wortlaut={P}, snapshot_json={P}, pruefsumme={P} WHERE id={P}""",
                (zeit, row["pl_name"], sig, (ip or "")[:64], (agent or "")[:300], json.dumps(wortlaut, ensure_ascii=False),
                 json.dumps(snapshot, ensure_ascii=False), pruefsumme, row["id"]))
    cur.close()
    erkl.protokoll(db, row["reise_code"], row["kuerzel"], "gegengezeichnet", row["pl_name"],
                   f"Projektleiter; Prüfsumme {erkl._kurz(pruefsumme)}", ip)
    db.commit()
    try:
        cfg = erkl.einstellungen_laden(db)
        rcode = row["reise_code"]
        pdf = pdf_gegenzeichnung(db, rcode, row["kuerzel"])
        _sende_pdf(db, cfg, {"klarname": row["pl_name"], "email": row["pl_email"]},
                   f"Reise {rcode}: deine Gegenzeichnung wurde gespeichert",
                   f"Hallo {row['pl_name']},\n\ndeine Gegenzeichnung zur Abrechnung von {a['person']['klarname']} (Reise {rcode}) wurde am "
                   f"{bw.lokal_text(zeit)} gespeichert. Eine Kopie hängt an.\n\nHerrhammer Reisekosten", pdf,
                   pdf_name_gegenzeichnung(rcode, row["kuerzel"]))
        _melde_organisatoren(db, cfg, row, f"Reise {rcode}: Gegenzeichnung von {row['pl_name']} liegt vor",
                             f"Hallo,\n\n{row['pl_name']} hat die Abrechnung von {a['person']['klarname']} zur Reise {rcode} gegengezeichnet.\n\n"
                             f"{mod_basis()}/reise/{rcode}#unterschriften\n\nHerrhammer Reisekosten")
    except Exception as ex:
        print(f"[Gegenzeichnung] Mail nach Gegenzeichnung nicht gesendet: {ex}")


def ablehnen(db, token: str, name_eingabe: str, grund: str, ip: str = "") -> None:
    """Der Projektleiter weist die Abrechnung zurück. Wirft ValueError."""
    row = per_token(db, token)
    a = _pruefen_link(db, row)
    grund = (grund or "").strip()
    if len(grund) < 5:
        raise ValueError("Bitte einen Grund angeben (mindestens 5 Zeichen), damit das Büro weiß, was zu klären ist.")
    if not bw.namen_gleich(name_eingabe, row["pl_name"]):
        raise ValueError(f"Bitte den vollständigen Namen eingeben: {row['pl_name']}")
    cur = db.cursor()
    cur.execute(f"UPDATE {T_GZ} SET status='abgelehnt', erledigt_am={ph()}, name={ph()}, ip={ph()}, ablehn_grund={ph()} WHERE id={ph()}",
                (_iso(_jetzt()), row["pl_name"], (ip or "")[:64], grund[:500], row["id"]))
    cur.close()
    erkl.protokoll(db, row["reise_code"], row["kuerzel"], "gegenzeichnung_abgelehnt", row["pl_name"], grund[:300], ip)
    db.commit()
    try:
        cfg = erkl.einstellungen_laden(db)
        rcode = row["reise_code"]
        _melde_organisatoren(db, cfg, row, f"Reise {rcode}: Projektleiter weist Abrechnung zurück",
                             f"Hallo,\n\n{row['pl_name']} hat die Abrechnung von {a['person']['klarname']} zur Reise {rcode} "
                             f"nicht gegengezeichnet.\n\nGrund: {grund}\n\n{mod_basis()}/reise/{rcode}#unterschriften\n\nHerrhammer Reisekosten")
    except Exception as ex:
        print(f"[Gegenzeichnung] Meldung nach Rückweisung nicht gesendet: {ex}")


def mod_basis() -> str:
    import mod_portal
    return mod_portal.basis_url() or ""


def pdf_gegenzeichnung(db, rcode: str, kuerzel: str) -> bytes:
    """Gegenzeichnung des Projektleiters als PDF. Wirft ValueError, wenn keine vorliegt."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, KeepTogether, Table, TableStyle

    row = gz_laden(db, rcode, kuerzel)
    if not row or row["status"] != "gegengezeichnet":
        raise ValueError("Es liegt keine Gegenzeichnung vor.")
    person = erkl._person(db, rcode, kuerzel) or {"klarname": kuerzel}
    info = _reise_info(db, rcode)
    try:
        snap = json.loads(row.get("snapshot_json") or "{}")
    except Exception:
        snap = {}
    sm, belege = snap.get("summen") or {}, snap.get("belege") or []
    try:
        wortlaut = json.loads(row.get("wortlaut") or "[]") or [t for _, t in GZ_HAKEN]
    except Exception:
        wortlaut = [t for _, t in GZ_HAKEN]
    st = einw.pdf_stile()
    klein, mono, normal, h2, styles = st["klein"], st["mono"], st["normal"], st["h2"], st["styles"]
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=16 * mm, bottomMargin=16 * mm,
                            title=f"Gegenzeichnung Projektleiter {rcode}", author="Herrhammer Reisekosten")
    story = [Paragraph("Gegenzeichnung durch den Projektleiter", styles["Title"]),
             Paragraph(f"Reise {_esc(rcode)} – {_esc(info['titel'])} · {_datum_de(info['abreise'])} bis {_datum_de(info['rueckkehr'])} · "
                       f"Reisender: {_esc(person['klarname'])}", klein), Spacer(1, 6)]
    story.append(Paragraph("1. Gegenstand: Abrechnung des Reisenden", h2))
    kosten = ", ".join(bw.betrag_text(v, w) for w, v in (sm.get("kosten") or {}).items()) or "–"
    story.append(Paragraph(f"{sm.get('belege', 0)} Beleg(e) mit Rechnungen/Quittungen: {_esc(kosten)} · {sm.get('zusatz', 0)} Zusatzbeleg(e) Bewirtung · "
                           f"Verpflegungsmehraufwand und Trennungspauschale: {bw.betrag_text(sm.get('vma'), 'EUR') if sm.get('vma') is not None else '–'} · "
                           f"Kilometer: {sm.get('km', 0)} km", normal))
    if belege:
        zeilen = [["Nr.", "Art", "Anbieter", "Datum", "Betrag"]] + [
            [f"#{b['id']}", _esc(b["art"]), Paragraph(_esc(b["anbieter"] or "–"), klein), _datum_de(b["datum"]),
             bw.betrag_text(b["betrag"], b["waehrung"]) if (b["betrag"] is not None and b["art"] != "Bewirtungsbeleg") else "Zusatzbeleg"]
            for b in belege]
        bt = Table(zeilen, colWidths=[16 * mm, 32 * mm, 62 * mm, 24 * mm, 40 * mm], repeatRows=1)
        bt.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#f1f5f9")), ("FONTSIZE", (0, 0), (-1, -1), 8),
                                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                                ("ALIGN", (4, 0), (4, -1), "RIGHT"), ("LINEBELOW", (0, 0), (-1, -1), 0.25, colors.HexColor("#e2e8f0"))]))
        story += [Spacer(1, 4), bt]
    story.append(Paragraph("2. Bestätigung des Projektleiters", h2))
    for t in wortlaut:
        story.append(Paragraph("[x] " + _esc(t), normal))
    story.append(Spacer(1, 6))
    nachweis = [("Gegengezeichnet von", row.get("name") or row.get("pl_name")), ("E-Mail", row.get("pl_email") or "–"),
                ("Zeitpunkt", bw.lokal_text(row.get("erledigt_am")) + "  (UTC: " + str(row.get("erledigt_am")) + ")"),
                ("Verfahren", "gezeichnete Unterschrift über persönlichen Link"), ("Link angefordert von", row.get("gesendet_von") or "–"),
                ("IP-Adresse", row.get("ip") or "–"), ("Gerät", (row.get("agent") or "–")[:140])]
    block = [einw.pdf_kv(nachweis, klein)] + einw.pdf_unterschrift(row.get("signatur_png"), klein)
    h1_, _, h2_ = (row.get("hash_stand") or "").partition("|")
    block += [Spacer(1, 4), Paragraph("Bezieht sich auf die Angaben des Reisenden (Prüfsumme SHA-256) und auf Beträge, Prüfstatus und VMA (Prüfsumme SHA-256):", klein),
              Paragraph(_esc(h1_) + "<br/>" + _esc(h2_), mono), Spacer(1, 3),
              Paragraph("Prüfsumme dieser Gegenzeichnung (SHA-256):", klein), Paragraph(_esc(row.get("pruefsumme")), mono)]
    story.append(KeepTogether(block))
    doc.build(story)
    return buf.getvalue()


# ══════════════════════════════════════════════════════════════════════════════
# Übergabe an Habel: was fehlt noch, welche PDFs gehen mit
# ══════════════════════════════════════════════════════════════════════════════
def offene_fuer_reise(rcode: str, db=None) -> list:
    """Fehlende Unterschriften dieser Reise: [{"kuerzel","klarname","was"}]. Leer = nichts fehlt (oder nichts vorgesehen)."""
    eigene = db is None
    out = []
    try:
        if eigene:
            db = get_db()
        tabellen_sichern(db)
        cfg = erkl.einstellungen_laden(db)
        pl = projektleiter_holen(db, rcode)
        reisende = erkl.zb._reisende(db, rcode)
        aktiv = erkl.reise_aktiv(db, cfg, rcode)
        for p in reisende:
            bar = bar_laden(db, rcode, p["kuerzel"])
            if bar and bar["status"] == "offen":
                out.append({"kuerzel": p["kuerzel"], "klarname": p["klarname"], "was": "Quittung der Barauszahlung"})
            if pl and aktiv:
                s = erkl.status_ermitteln(db, rcode, p["kuerzel"], cfg)
                if s["zustand"] in (erkl.ST_VERZICHTET,) or s["zustand"] not in _GZ_MOEGLICH:
                    continue            # fehlende/ungültige Erklärung meldet die Erklärung selbst
                z, _ = gz_stand(db, rcode, p["kuerzel"], cfg, s, pl)
                if z != "gegengezeichnet":
                    out.append({"kuerzel": p["kuerzel"], "klarname": p["klarname"],
                                "was": f"Gegenzeichnung durch {pl['name']} ({GZ_TEXT.get(z, z)})"})
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass
    return out


def sperrtext(offen: list) -> str:
    if not offen:
        return ""
    teile = [f"{o['klarname']}: {o['was']}" for o in offen]
    return "Es fehlen noch Unterschriften – " + "; ".join(teile) + "."


def anhang_liste(db, rcode: str) -> list:
    """PDFs, die mit der Abrechnung an Habel gehen: [{"art": "gegen"|"quitt", "kuerzel", "klarname", "name", "label"}]."""
    out = []
    tabellen_sichern(db)
    cfg = erkl.einstellungen_laden(db)
    pl = projektleiter_holen(db, rcode)
    for p in erkl.zb._reisende(db, rcode):
        k = p["kuerzel"]
        if pl:
            z, _ = gz_stand(db, rcode, k, cfg, None, pl)
            if z == "gegengezeichnet":
                out.append({"art": "gegen", "kuerzel": k, "klarname": p["klarname"], "name": pdf_name_gegenzeichnung(rcode, k),
                            "label": f"Gegenzeichnung Projektleiter ({pl['name']}) · {p['klarname']}"})
        bar = bar_laden(db, rcode, k)
        if bar and bar["status"] == "quittiert":
            out.append({"art": "quitt", "kuerzel": k, "klarname": p["klarname"], "name": pdf_name_quittung(rcode, k),
                        "label": f"Quittung Barauszahlung {bar['betrag']:.2f} EUR · {p['klarname']}"})
    return out


def pdf_fuer_anhang(db, rcode: str, art: str, kuerzel: str) -> bytes:
    return pdf_gegenzeichnung(db, rcode, kuerzel) if art == "gegen" else pdf_quittung(db, rcode, kuerzel)
