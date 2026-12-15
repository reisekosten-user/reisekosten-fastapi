"""
mod_einwilligung.py – Einwilligung der Mitarbeiter in die digitale Zusendung persönlicher Links (DSGVO).

Wofür: Die App schickt Mitarbeitern per E-Mail einen persönlichen Link (Reisekosten-Portal). Darüber bekommen sie ihre
Reiseunterlagen digital und erfassen Zeiten, Mahlzeiten und Belege selbst. Für die Firmen-Adresse reicht in der Regel die
Durchführung des Beschäftigungsverhältnisses (§ 26 BDSG) als Rechtsgrundlage; für private Adressen ist eine ausdrückliche,
freiwillige und widerrufbare Einwilligung (Art. 6 Abs. 1 a, Art. 7 DSGVO) die saubere Grundlage.

Ablauf: Der Organisator öffnet am Tablet die Seite des Mitarbeiters, der Mitarbeiter liest den Text, setzt die Haken und
unterschreibt mit dem Finger (oder: Papier-Original liegt im Büro). Gespeichert werden Wortlaut (so wie unterschrieben),
E-Mail-Adressen, Zeitpunkt, IP, Gerät, Unterschrift und eine Prüfsumme. Widerruf jederzeit mit Wirkung für die Zukunft.

Schalter „Pflicht“ (Einstellung einwilligung_pflicht): 0 = nur Hinweis (Standard, es wird nichts blockiert),
1 = Links gehen im Echtbetrieb nur an Adressen, die durch eine gültige Einwilligung gedeckt sind.

Der Wortlaut ist ein Entwurf nach bestem Wissen und sollte einmal vom Datenschutzbeauftragten gegengelesen werden.
"""
from __future__ import annotations
import base64
import hashlib
import io
import json
import re
from datetime import datetime, timezone

from mod_db import get_db, ph, is_postgres
import mod_bewirtung as bw

TABELLE = "einwilligung"
EINST_TABELLE = "app_einstellungen"
S_PFLICHT = "einwilligung_pflicht"
S_FIRMA = "firma_name"
STANDARD = {S_PFLICHT: "0"}
TEXT_VERSION = "1"
FIRMA_STANDARD = "Herrhammer"

TITEL = "Einwilligung in die digitale Zusendung persönlicher Links (Reisekosten-Portal)"

# (Überschrift, Text). {firma} wird beim Anzeigen ersetzt. Der Text wird mit der Unterschrift im Wortlaut gespeichert.
ABSAETZE = (
    ("Worum es geht",
     "{firma} schickt dir für Dienstreisen einen persönlichen Link per E-Mail. Über diesen Link erhältst du deine "
     "Reiseunterlagen digital (z. B. Reiseplan, Visum, A1-Bescheinigung) und erfasst selbst deine Reise- und Arbeitszeiten, "
     "Mahlzeiten und Belege. Am Ende bestätigst du deine Reisekostenabrechnung digital mit deiner Unterschrift."),
    ("Welche Daten",
     "Name, E-Mail-Adresse, Reisedaten, Reise- und Arbeitszeiten, Belege und Quittungen, Unterschriften sowie bei jeder "
     "Unterschrift Zeitpunkt, IP-Adresse und Gerätekennung als Nachweis."),
    ("An welche Adressen",
     "Der Link darf an die E-Mail-Adressen geschickt werden, die oben bei dir aufgeführt sind. Dazu können auch private "
     "Adressen gehören. Ändert sich eine Adresse, ist eine neue Einwilligung nötig."),
    ("Sicherheit – bitte beachten",
     "Der Link ist persönlich und nicht erratbar; die Seite wird über HTTPS verschlüsselt übertragen. Die E-Mail selbst wird, "
     "wie jede normale E-Mail, nicht Ende-zu-Ende verschlüsselt. Wer Zugriff auf dein Postfach hat, kann den Link benutzen. "
     "Gib den Link deshalb nicht weiter."),
    ("Wer bekommt die Daten",
     "Die Daten werden nur für die Reisekostenabrechnung verwendet. Sie gehen an die Buchhaltung bzw. Steuerberatung "
     "(Habel). Technische Dienstleister für Hosting, Dateispeicher, Belegerkennung und E-Mail-Versand arbeiten in unserem "
     "Auftrag."),
    ("Wie lange",
     "Reisekostenunterlagen werden so lange aufbewahrt, wie es das Steuer- und Handelsrecht verlangt (derzeit bis zu zehn "
     "Jahre). Diese Einwilligung gilt bis zum Widerruf."),
    ("Freiwillig, Widerruf, deine Rechte",
     "Die Einwilligung ist freiwillig. Wenn du sie nicht erteilst oder widerrufst, entstehen dir keine Nachteile: Du bekommst "
     "deine Unterlagen dann auf Papier oder persönlich und trägst Zeiten und Belege im Büro ein. Du kannst die Einwilligung "
     "jederzeit ohne Begründung mit Wirkung für die Zukunft widerrufen (formlos, z. B. per Mail an das Büro). Die "
     "Verarbeitung bis zum Widerruf bleibt rechtmäßig. Dir stehen die Rechte auf Auskunft, Berichtigung, Löschung, "
     "Einschränkung und Beschwerde bei der Datenschutz-Aufsichtsbehörde zu."),
)

HAKEN = (
    ("link", "Ich bin damit einverstanden, dass mir persönliche Links zum Reisekosten-Portal per E-Mail an die oben "
             "genannten Adressen geschickt werden."),
    ("daten", "Ich bin damit einverstanden, dass meine Reisedaten, Zeiten, Belege und Unterschriften wie beschrieben "
              "digital erfasst und gespeichert werden."),
    ("frei", "Ich habe den Text gelesen. Mir ist bekannt, dass die Einwilligung freiwillig ist und ich sie jederzeit mit "
             "Wirkung für die Zukunft widerrufen kann."),
)

MAX_WIDERRUF_GRUND = 300


# ── kleine Helfer ────────────────────────────────────────────────────────────
def _g(r, k, i):
    return r[k] if hasattr(r, "keys") else r[i]


def _jetzt_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _adr(a: str | None) -> str:
    return (a or "").strip().lower()


def _dictzeile(cur, r) -> dict:
    if hasattr(r, "keys"):
        return {k: r[k] for k in r.keys()}
    return {c[0]: v for c, v in zip(cur.description, r)}


def _esc(s) -> str:
    return (str(s) if s is not None else "–").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def pdf_name(kuerzel: str) -> str:
    return f"Einwilligung_{re.sub(r'[^A-Za-z0-9_-]', '', kuerzel or '')}.pdf"


# ── Tabelle, Einstellungen ───────────────────────────────────────────────────
def tabelle_sichern(db=None) -> None:
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cur = db.cursor()
        key = "SERIAL PRIMARY KEY" if is_postgres() else "INTEGER PRIMARY KEY AUTOINCREMENT"
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {TABELLE} (
            id {key}, kuerzel TEXT NOT NULL, version TEXT, wortlaut TEXT, adressen TEXT,
            name TEXT, signatur_png TEXT, zeit TEXT, ip TEXT, agent TEXT, verfahren TEXT, erfasst_von TEXT,
            widerruf_am TEXT, widerruf_von TEXT, widerruf_grund TEXT, pruefsumme TEXT)""")
        cur.execute(f"CREATE TABLE IF NOT EXISTS {EINST_TABELLE} (schluessel TEXT PRIMARY KEY, wert TEXT)")
        db.commit(); cur.close()
    except Exception as ex:
        print(f"[Einwilligung] Tabelle nicht angelegt: {ex}")
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


def _einst_lesen(db, schluessel: str, standard: str = "", streng: bool = False) -> str:
    """Liest eine Einstellung. streng=True: Fehler werden nicht verschluckt (für die Pflicht-Prüfung)."""
    try:
        cur = db.cursor()
        cur.execute(f"SELECT wert FROM {EINST_TABELLE} WHERE schluessel={ph()}", (schluessel,))
        r = cur.fetchone(); cur.close()
        w = _g(r, "wert", 0) if r else None
        return w if w is not None else standard
    except Exception:
        if streng:
            raise
        try: db.rollback()
        except Exception: pass
        return standard


def pflicht(db=None) -> bool:
    """Ist die Einwilligung Pflicht für den Link-Versand (Schalter auf der Seite Einwilligung)?"""
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        return _einst_lesen(db, S_PFLICHT, "0", streng=True) == "1"
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


def pflicht_setzen(db, an: bool) -> None:
    tabelle_sichern(db)
    cur = db.cursor()
    cur.execute(f"INSERT INTO {EINST_TABELLE} (schluessel, wert) VALUES ({ph()},{ph()}) "
                f"ON CONFLICT (schluessel) DO UPDATE SET wert=EXCLUDED.wert", (S_PFLICHT, "1" if an else "0"))
    db.commit(); cur.close()


def firma(db) -> str:
    return (_einst_lesen(db, S_FIRMA, "") or "").strip() or FIRMA_STANDARD


def text_fuer(db) -> dict:
    """Der Wortlaut, wie er jetzt angezeigt und bei der Unterschrift gespeichert wird."""
    f = firma(db)
    return {"version": TEXT_VERSION, "titel": TITEL,
            "absaetze": [(ue, t.replace("{firma}", f)) for ue, t in ABSAETZE],
            "haken": [t for _, t in HAKEN]}


# ── Mitarbeiter und Adressen ─────────────────────────────────────────────────
def mitarbeiter_laden(db, kuerzel: str) -> dict | None:
    cur = db.cursor()
    cur.execute(f"SELECT kuerzel, klarname, email, email2, email3, aktiv FROM mitarbeiter WHERE kuerzel={ph()}", (kuerzel,))
    r = cur.fetchone(); cur.close()
    if not r:
        return None
    adr = [a.strip() for a in (_g(r, "email", 2), _g(r, "email2", 3), _g(r, "email3", 4)) if a and a.strip()]
    adr = list(dict.fromkeys(adr))
    aktiv = _g(r, "aktiv", 5)
    return {"kuerzel": _g(r, "kuerzel", 0), "klarname": _g(r, "klarname", 1) or kuerzel,
            "adressen": adr, "haupt": (_g(r, "email", 2) or "").strip(),
            "aktiv": True if aktiv is None else bool(aktiv)}


def aktuell(db, kuerzel: str) -> dict | None:
    """Letzte Einwilligung des Mitarbeiters (auch eine widerrufene) oder None."""
    cur = db.cursor()
    try:
        cur.execute(f"SELECT * FROM {TABELLE} WHERE kuerzel={ph()} ORDER BY id DESC", (kuerzel,))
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
    try:
        d["adressen_liste"] = json.loads(d.get("adressen") or "[]")
    except Exception:
        d["adressen_liste"] = []
    return d


def zustand(row: dict | None, adressen_jetzt: list) -> str:
    """fehlt | gueltig | widerrufen | adresse_neu (eine aktuelle Adresse ist von der Einwilligung nicht gedeckt)"""
    if not row:
        return "fehlt"
    if row.get("widerruf_am"):
        return "widerrufen"
    gedeckt = {_adr(a) for a in row.get("adressen_liste", [])}
    if any(_adr(a) not in gedeckt for a in adressen_jetzt):
        return "adresse_neu"
    return "gueltig"


ZUSTAND_TEXT = {"fehlt": "keine Einwilligung", "gueltig": "liegt vor", "widerrufen": "widerrufen",
                "adresse_neu": "Adresse geändert – neu einholen"}


def uebersicht(db) -> list:
    """Alle aktiven Mitarbeiter mit Stand der Einwilligung."""
    cur = db.cursor()
    cur.execute("SELECT kuerzel FROM mitarbeiter ORDER BY klarname")
    kuerzel = [_g(r, "kuerzel", 0) for r in cur.fetchall()]
    cur.close()
    out = []
    for k in kuerzel:
        m = mitarbeiter_laden(db, k)
        if not m or not m["aktiv"]:
            continue
        row = aktuell(db, k)
        out.append({**m, "row": row, "zustand": zustand(row, m["adressen"])})
    return out


def sperre(kuerzel: str, ziel: str, db=None) -> str:
    """Darf ein Link an diese Adresse gehen? Leer = ja. Sonst der lesbare Grund. Nur wirksam, wenn der Schalter „Pflicht“ an ist."""
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        if not pflicht(db):
            return ""
        row = aktuell(db, kuerzel)
        if not row:
            return f"Keine Einwilligung in die digitale Zusendung von {kuerzel} (Seite Einwilligung)."
        if row.get("widerruf_am"):
            return f"Die Einwilligung von {kuerzel} wurde widerrufen."
        if _adr(ziel) not in {_adr(a) for a in row.get("adressen_liste", [])}:
            return f"Die Adresse {ziel} ist von der Einwilligung von {kuerzel} nicht gedeckt."
        return ""
    except Exception as ex:
        # Im Zweifel nicht senden: lieber eine Mail zu wenig als eine ohne Rechtsgrundlage
        try: db.rollback()
        except Exception: pass
        return f"Einwilligung konnte nicht geprüft werden ({ex})."
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


# ── Unterschreiben, Widerrufen ───────────────────────────────────────────────
def unterschreiben(db, kuerzel: str, haken: list, name_eingabe: str, signatur_data_url, von: str,
                   ip: str = "", agent: str = "", papier: bool = False) -> None:
    """Speichert die Einwilligung. Wirft ValueError mit lesbarer Meldung."""
    tabelle_sichern(db)
    m = mitarbeiter_laden(db, kuerzel)
    if not m:
        raise ValueError("Mitarbeiter nicht gefunden.")
    if not m["adressen"]:
        raise ValueError(f"Für {m['klarname']} ist keine E-Mail-Adresse hinterlegt. Bitte zuerst bei den Mitarbeitern eintragen.")
    row = aktuell(db, kuerzel)
    if zustand(row, m["adressen"]) == "gueltig":
        raise ValueError("Die Einwilligung liegt bereits vor und deckt alle Adressen. Zum Erneuern bitte erst widerrufen.")
    sig = None
    if papier:
        verfahren = "Papier, unterschriebenes Original liegt im Büro (erfasst durch Organisator)"
    else:
        fehlend = [k for k, _ in HAKEN if k not in (haken or [])]
        if fehlend:
            raise ValueError("Bitte alle Aussagen bestätigen (alle Haken setzen).")
        if not bw.namen_gleich(name_eingabe, m["klarname"]):
            raise ValueError(f"Bitte den vollständigen Namen eingeben, so wie er im System steht: {m['klarname']}")
        sig = bw.signatur_pruefen(signatur_data_url)
        if not sig:
            raise ValueError("Bitte unterschreiben: Die gezeichnete Unterschrift ist Pflicht (mit Finger im Feld).")
        verfahren = "gezeichnete Unterschrift am Tablet"
    wortlaut = text_fuer(db)
    zeit = _jetzt_iso()
    sig_hash = hashlib.sha256((sig or "").encode()).hexdigest()
    pruefsumme = hashlib.sha256(json.dumps(
        {"k": kuerzel, "w": wortlaut, "a": m["adressen"], "n": m["klarname"], "z": zeit, "s": sig_hash, "v": verfahren},
        sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    P = ph()
    cur = db.cursor()
    cur.execute(f"""INSERT INTO {TABELLE} (kuerzel, version, wortlaut, adressen, name, signatur_png, zeit, ip, agent, verfahren,
                    erfasst_von, pruefsumme) VALUES ({P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P})""",
                (kuerzel, TEXT_VERSION, json.dumps(wortlaut, ensure_ascii=False), json.dumps(m["adressen"], ensure_ascii=False),
                 m["klarname"], sig, zeit, (ip or "")[:64], (agent or "")[:300], verfahren, von or "", pruefsumme))
    db.commit(); cur.close()


def widerrufen(db, kuerzel: str, von: str, grund: str = "", ip: str = "") -> None:
    row = aktuell(db, kuerzel)
    if not row or row.get("widerruf_am"):
        raise ValueError("Es liegt keine gültige Einwilligung vor, die widerrufen werden könnte.")
    cur = db.cursor()
    cur.execute(f"UPDATE {TABELLE} SET widerruf_am={ph()}, widerruf_von={ph()}, widerruf_grund={ph()} WHERE id={ph()}",
                (_jetzt_iso(), von or "", (grund or "").strip()[:MAX_WIDERRUF_GRUND], row["id"]))
    db.commit(); cur.close()


# ── PDF ──────────────────────────────────────────────────────────────────────
def pdf_kv(zeilen: list, klein, breiten=(40, 134)):
    """Tabelle „Bezeichnung / Wert“ für die Nachweisdaten (reportlab)."""
    from reportlab.platypus import Paragraph, Table, TableStyle
    from reportlab.lib.units import mm
    t = Table([[Paragraph(f"<b>{_esc(a)}</b>", klein), Paragraph(_esc(b), klein)] for a, b in zeilen],
              colWidths=[breiten[0] * mm, breiten[1] * mm])
    t.setStyle(TableStyle([("BOTTOMPADDING", (0, 0), (-1, -1), 2), ("TOPPADDING", (0, 0), (-1, -1), 2),
                           ("VALIGN", (0, 0), (-1, -1), "TOP")]))
    return t


def pdf_unterschrift(sig_b64: str | None, klein) -> list:
    """Unterschrift als Bild (oder leer)."""
    if not sig_b64:
        return []
    try:
        from PIL import Image as PILImage
        from reportlab.platypus import Image, Paragraph, Spacer
        from reportlab.lib.units import mm
        raw = base64.b64decode(sig_b64)
        iw, ih = PILImage.open(io.BytesIO(raw)).size
        s = min(70 * mm / iw, 26 * mm / ih)
        return [Spacer(1, 4), Paragraph("Unterschrift (am Bildschirm gezeichnet):", klein),
                Image(io.BytesIO(raw), width=iw * s, height=ih * s, hAlign="LEFT")]
    except Exception:
        return []


def pdf_stile():
    from reportlab.lib import colors
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    styles = getSampleStyleSheet()
    return {
        "styles": styles,
        "klein": ParagraphStyle("klein", parent=styles["Normal"], fontSize=8, leading=10, textColor=colors.HexColor("#475569")),
        "mono": ParagraphStyle("mono", parent=styles["Normal"], fontName="Courier", fontSize=7.5, leading=9),
        "normal": ParagraphStyle("n", parent=styles["Normal"], fontSize=9.5, leading=12),
        "h2": ParagraphStyle("h2", parent=styles["Heading2"], fontSize=11, spaceBefore=10, spaceAfter=4),
    }


def pdf_bauen(db, kuerzel: str) -> bytes:
    """Einwilligung als PDF (Wortlaut so, wie unterschrieben). Wirft ValueError, wenn keine vorliegt."""
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, KeepTogether

    row = aktuell(db, kuerzel)
    if not row:
        raise ValueError("Es liegt keine Einwilligung vor.")
    try:
        w = json.loads(row.get("wortlaut") or "{}")
    except Exception:
        w = {}
    st = pdf_stile()
    klein, mono, normal, h2, styles = st["klein"], st["mono"], st["normal"], st["h2"], st["styles"]
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=16 * mm, bottomMargin=16 * mm,
                            title=f"Einwilligung {kuerzel}", author="Herrhammer Reisekosten")
    story = [Paragraph(_esc(w.get("titel") or TITEL), styles["Title"]),
             Paragraph(f"Mitarbeiter: {_esc(row.get('name'))} ({_esc(kuerzel)})", klein), Spacer(1, 4)]
    story.append(Paragraph("E-Mail-Adressen, an die der Link gehen darf", h2))
    story.append(Paragraph("<br/>".join(_esc(a) for a in row.get("adressen_liste", [])) or "–", normal))
    for ue, t in (w.get("absaetze") or []):
        story += [Paragraph(_esc(ue), h2), Paragraph(_esc(t), normal)]
    story.append(Paragraph("Meine Erklärung", h2))
    for t in (w.get("haken") or []):
        story.append(Paragraph("[x] " + _esc(t), normal))
    story.append(Spacer(1, 6))
    nachweis = [("Mitarbeiter", row.get("name")), ("Zeitpunkt", bw.lokal_text(row.get("zeit")) + "  (UTC: " + str(row.get("zeit")) + ")"),
                ("Verfahren", row.get("verfahren") or "–"), ("Aufgenommen durch", row.get("erfasst_von") or "–"),
                ("Version des Textes", row.get("version") or "–"), ("IP-Adresse", row.get("ip") or "–"),
                ("Gerät", (row.get("agent") or "–")[:140])]
    block = [pdf_kv(nachweis, klein)] + pdf_unterschrift(row.get("signatur_png"), klein)
    block += [Spacer(1, 4), Paragraph("Prüfsumme (SHA-256):", klein), Paragraph(_esc(row.get("pruefsumme")), mono)]
    story.append(KeepTogether(block))
    if row.get("widerruf_am"):
        story += [Paragraph("Widerruf", h2),
                  Paragraph(f"Widerrufen am {_esc(bw.lokal_text(row['widerruf_am']))} (aufgenommen durch {_esc(row.get('widerruf_von') or '–')})."
                            + (f" Grund: {_esc(row['widerruf_grund'])}" if row.get("widerruf_grund") else "")
                            + " Seitdem werden keine Links mehr an diese Adressen geschickt.", normal)]
    doc.build(story)
    return buf.getvalue()
