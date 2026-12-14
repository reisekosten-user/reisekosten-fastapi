"""
mod_reisen_schliessen.py – Reisen abschließen (v3.86)

„Abgeschlossen“ ist eine Markierung an der Reise (reisen.abgeschlossen_am). Sie blendet die Aufgaben und Warnungen
dieser Reise aus (Dashboard, Offene Aufgaben, Kreditkarten-Abgleich, Erinnerungen). Belege, Zeiten, VMA, Vorschuss und
Abrechnung bleiben unverändert, nichts wird gelöscht. Jede Reise lässt sich wieder öffnen.

Sammel-Abschluss (Einstellungen › Reisen abschließen): alle Reisen, die bis Ende 2026 zu Ende waren, außer den Reisen,
die offen bleiben sollen. Reisen, die in 2027 beginnen, enden oder dorthin hineinreichen, bleiben immer unberührt.
"""
from __future__ import annotations
import re
from datetime import date, datetime
from html import escape as e

from mod_db import get_db, ph, is_postgres

GRENZE = "2027-01-01"            # Reisen, die an oder nach diesem Tag enden, werden nie angeboten
STANDARD_BEHALTEN = "26-030, 26-041"
_PRUEF_ARTEN = ("Rechnung", "Quittung", "Bewirtungsbeleg", "Vorschussquittung", "Rueckgabequittung", "Bargeldbeschaffung")


def _g(r, k, i):
    return r[k] if hasattr(r, "keys") else r[i]


def _tag(x) -> str:
    return str(x)[:10] if x else ""


def _de(x) -> str:
    t = _tag(x)
    try:
        return date.fromisoformat(t).strftime("%d.%m.%Y")
    except ValueError:
        return t or "–"


# ── Filter für Aufgaben und Warnungen ────────────────────────────────────────
def abgeschlossene_codes() -> set:
    """Codes aller als abgeschlossen markierten Reisen (leer, wenn die Spalte noch fehlt)."""
    db = get_db(); cur = db.cursor()
    try:
        cur.execute("SELECT code FROM reisen WHERE abgeschlossen_am IS NOT NULL")
        return {_g(r, "code", 0) for r in cur.fetchall()}
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        return set()
    finally:
        cur.close(); db.close()


def sql_beleg_reise_offen(alias: str = "") -> str:
    """SQL-Bedingung: Der Beleg gehört zu keiner abgeschlossenen Reise (Belege ohne Reise zählen weiter)."""
    p = alias + "." if alias else ""
    return (f"({p}reise_code IS NULL OR {p}reise_code NOT IN "
            f"(SELECT code FROM reisen WHERE abgeschlossen_am IS NOT NULL))")


def ohne_abgeschlossene(liste: list, key: str = "reise_code") -> list:
    """Entfernt Einträge, die zu einer abgeschlossenen Reise gehören (Einträge sind dicts mit dem Reisecode unter key)."""
    zu = abgeschlossene_codes()
    if not zu:
        return liste
    return [x for x in liste if (x.get(key) if isinstance(x, dict) else None) not in zu]


def beleg_in_abgeschlossener_reise(bid) -> bool:
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT 1 FROM belege b WHERE b.id={ph()} AND NOT {sql_beleg_reise_offen('b')}", (bid,))
        return cur.fetchone() is not None
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        return False
    finally:
        cur.close(); db.close()


# ── Auswahl und Abschluss ────────────────────────────────────────────────────
def codes_aus_text(text: str) -> list:
    """Reisecodes (JJ-NNN) aus einem frei getippten Text, in Reihenfolge, ohne Doppelte."""
    out = []
    for c in re.findall(r"\b(\d{2}-\d{3})\b", text or ""):
        if c not in out:
            out.append(c)
    return out


def kandidaten(behalten: set, heute: date | None = None) -> dict:
    """{"kandidaten": [...], "behalten": [...], "ab_2027": n, "schon_zu": [...], "unbekannt": [codes]}
    Kandidat = nicht abgeschlossen, nicht in 'behalten', Rückkehr vor dem 01.01.2027."""
    heute = heute or date.today()
    P = ph()
    db = get_db(); cur = db.cursor()
    offen_sql = "FALSE" if is_postgres() else "0"
    arten = ",".join(f"'{a}'" for a in _PRUEF_ARTEN)
    try:
        cur.execute(f"""SELECT r.code, r.titel, r.abreise, r.rueckkehr, COALESCE(r.status,'aktiv'), r.abgeschlossen_am,
                        (SELECT COUNT(*) FROM belege b WHERE b.reise_code = r.code),
                        (SELECT COUNT(*) FROM belege b WHERE b.reise_code = r.code AND b.belegart IN ({arten})
                            AND b.geprueft = {offen_sql})
                        FROM reisen r ORDER BY r.abreise, r.code""")
        rows = cur.fetchall()
        cur.execute("SELECT rm.reise_code, rm.kuerzel FROM reise_mitarbeiter rm ORDER BY rm.kuerzel")
        ma: dict = {}
        for x in cur.fetchall():
            ma.setdefault(_g(x, "reise_code", 0), []).append(_g(x, "kuerzel", 1))
    finally:
        cur.close(); db.close()
    erg = {"kandidaten": [], "behalten": [], "ab_2027": 0, "schon_zu": [], "unbekannt": []}
    bekannt = set()
    for r in rows:
        code = r[0]                 # Spalten stehen in fester Reihenfolge (gilt für Tupel und sqlite3.Row)
        bekannt.add(code)
        z = {"code": code, "titel": r[1] or "", "abreise": _tag(r[2]), "rueckkehr": _tag(r[3]), "status": r[4],
             "zu_am": r[5], "ma": ", ".join(ma.get(code, [])), "n_belege": int(r[6] or 0), "n_ungeprueft": int(r[7] or 0)}
        z["laeuft"] = bool(z["rueckkehr"]) and z["rueckkehr"] >= heute.isoformat()
        if z["zu_am"]:
            erg["schon_zu"].append(z)
        elif code in behalten:
            erg["behalten"].append(z)
        elif not z["rueckkehr"] or z["rueckkehr"] >= GRENZE:
            erg["ab_2027"] += 1
        else:
            erg["kandidaten"].append(z)
    erg["unbekannt"] = sorted(c for c in behalten if c not in bekannt)
    return erg


def abschliessen(codes: list, behalten: set, heute: date | None = None) -> dict:
    """Schließt die angegebenen Reisen ab, aber nur, wenn sie wirklich Kandidaten sind (Sicherheitsnetz
    gegen manipulierte Formulare): nicht in 'behalten', Rückkehr vor 2027, noch offen."""
    erlaubt = {z["code"] for z in kandidaten(behalten, heute)["kandidaten"]}
    ziel = [c for c in dict.fromkeys(codes) if c in erlaubt]
    abgelehnt = [c for c in dict.fromkeys(codes) if c not in erlaubt]
    n = 0
    if ziel:
        P = ph()
        db = get_db(); cur = db.cursor()
        try:
            jetzt = datetime.now().strftime("%Y-%m-%d %H:%M")
            for c in ziel:
                cur.execute(f"UPDATE reisen SET abgeschlossen_am={P} WHERE code={P} AND abgeschlossen_am IS NULL", (jetzt, c))
                n += 1
            db.commit()
        finally:
            cur.close(); db.close()
    return {"n": n, "codes": ziel, "abgelehnt": abgelehnt}


def einzeln_abschliessen(code: str) -> bool:
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"UPDATE reisen SET abgeschlossen_am={P} WHERE code={P} AND abgeschlossen_am IS NULL",
                    (datetime.now().strftime("%Y-%m-%d %H:%M"), code))
        db.commit()
        return bool(cur.rowcount)
    finally:
        cur.close(); db.close()


def wieder_oeffnen(code: str) -> bool:
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"UPDATE reisen SET abgeschlossen_am=NULL WHERE code={P}", (code,))
        db.commit()
        return bool(cur.rowcount)
    finally:
        cur.close(); db.close()


def abgeschlossen_am(code: str):
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT abgeschlossen_am FROM reisen WHERE code={P}", (code,))
        r = cur.fetchone()
        return _g(r, "abgeschlossen_am", 0) if r else None
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        return None
    finally:
        cur.close(); db.close()


# ── Anzeige ──────────────────────────────────────────────────────────────────
def reise_banner_html(code: str, ist_organisator: bool) -> str:
    """Kasten auf der Reise-Seite: Stand und Knopf (nur für Organisatoren)."""
    zu = abgeschlossen_am(code)
    if zu:
        knopf = (f'<form method="post" action="/reise/{e(code)}/wieder-oeffnen" style="margin:0">'
                 f'<button type="submit" class="btn btn-secondary btn-sm">🔓 Wieder öffnen</button></form>') if ist_organisator else ""
        return ('<div class="alert alert-info" style="display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap">'
                f'<span>🔒 <b>Reise abgeschlossen</b> am {e(_de(zu))}. Aufgaben und Warnungen dieser Reise sind ausgeblendet. '
                'Belege und Abrechnung sind unverändert.</span>' + knopf + '</div>')
    return ""


def reise_knopf_html(code: str, ist_organisator: bool) -> str:
    """Knopf „Reise abschließen“ für die Knopfleiste der Reise-Seite (leer, wenn schon abgeschlossen oder kein Organisator)."""
    if not ist_organisator or abgeschlossen_am(code):
        return ""
    return (f'<form method="post" action="/reise/{e(code)}/abschliessen" style="display:inline;margin:0" '
            f'onsubmit="return confirm(\'Reise {e(code)} abschließen? Ihre Aufgaben und Warnungen werden ausgeblendet. '
            f'Es wird nichts gelöscht, und die Reise lässt sich wieder öffnen.\')">'
            f'<button type="submit" class="btn btn-secondary">🔒 Reise abschließen</button></form>')


def seite_html(behalten_text: str, meldung: str = "", heute: date | None = None) -> str:
    """Inhalt der Seite Einstellungen › Reisen abschließen."""
    heute = heute or date.today()
    behalten = set(codes_aus_text(behalten_text))
    d = kandidaten(behalten, heute)
    kopf = ('<h1 class="page-title">🔒 Reisen abschließen</h1>'
            '<p style="font-size:13px;color:var(--muted);max-width:760px">Abgeschlossene Reisen verschwinden aus den Aufgaben und Warnungen '
            '(Dashboard, Offene Aufgaben, Kreditkarten-Abgleich). <b>Es wird nichts gelöscht</b>: Belege, Zeiten, Vorschuss und Abrechnung '
            f'bleiben, jede Reise lässt sich wieder öffnen. Reisen, die in 2027 beginnen oder enden, bleiben immer unberührt '
            f'({d["ab_2027"]} Reise{"" if d["ab_2027"] == 1 else "n"}).</p>')
    ok = f'<div class="alert alert-ok" style="margin-bottom:16px">{meldung}</div>' if meldung else ""

    filter_form = (f'<form method="get" action="/einstellungen/reisen-abschliessen" class="card" style="margin-bottom:16px">'
                   '<div class="card-body" style="display:flex;gap:12px;align-items:flex-end;flex-wrap:wrap">'
                   '<div style="flex:1;min-width:240px"><label style="font-size:12px;color:var(--muted);display:block">'
                   'Diese Reisen bleiben offen (Codes mit Komma getrennt)</label>'
                   f'<input type="text" name="behalten" value="{e(behalten_text)}" style="width:100%;padding:6px 8px;'
                   'border:1px solid var(--border);border-radius:6px"></div>'
                   '<button type="submit" class="btn btn-secondary">Liste aktualisieren</button></div></form>')

    warn = ""
    if d["unbekannt"]:
        warn = ('<div class="alert alert-warn" style="margin-bottom:16px">Diese Codes gibt es nicht: <b>%s</b>. Bitte prüfen.</div>'
                % e(", ".join(d["unbekannt"])))

    beh = ""
    if d["behalten"]:
        zeilen = "".join(f'<tr><td><a href="/reise/{e(z["code"])}">{e(z["code"])}</a></td><td>{e(z["titel"])}</td>'
                         f'<td>{e(_de(z["abreise"]))} – {e(_de(z["rueckkehr"]))}</td><td>{e(z["ma"] or "–")}</td></tr>'
                         for z in d["behalten"])
        beh = ('<div class="card" style="margin-bottom:16px"><div class="card-header"><span class="card-title">'
               f'Bleiben offen ({len(d["behalten"])}) – mit allen Aufgaben und Warnungen</span></div>'
               '<div class="table-wrap"><table><thead><tr><th>Code</th><th>Titel</th><th>Zeitraum</th><th>Mitarbeiter</th></tr></thead>'
               f'<tbody>{zeilen}</tbody></table></div></div>')

    if d["kandidaten"]:
        zeilen = ""
        for z in d["kandidaten"]:
            vor = "" if z["laeuft"] else " checked"
            hinweis = []
            if z["laeuft"]:
                hinweis.append("läuft noch oder ist geplant (nicht vorgewählt)")
            if z["n_ungeprueft"]:
                hinweis.append(f'{z["n_ungeprueft"]} Beleg(e) ungeprüft')
            zeilen += (f'<tr><td><input type="checkbox" name="codes" value="{e(z["code"])}"{vor} style="width:auto"></td>'
                       f'<td><a href="/reise/{e(z["code"])}">{e(z["code"])}</a></td><td>{e(z["titel"])}</td>'
                       f'<td>{e(_de(z["abreise"]))} – {e(_de(z["rueckkehr"]))}</td><td>{e(z["ma"] or "–")}</td>'
                       f'<td style="text-align:right">{z["n_belege"]}</td>'
                       f'<td style="font-size:12px;color:var(--muted)">{e("; ".join(hinweis))}</td></tr>')
        kand = ('<form method="post" action="/einstellungen/reisen-abschliessen" class="card" style="margin-bottom:16px" '
                'onsubmit="return confirm(\'Die angehakten Reisen jetzt abschließen? Es wird nichts gelöscht, und jede Reise lässt sich wieder öffnen.\')">'
                f'<input type="hidden" name="behalten" value="{e(behalten_text)}"><input type="hidden" name="aktion" value="abschliessen">'
                '<div class="card-header"><span class="card-title">'
                f'Zum Abschließen ({len(d["kandidaten"])} Reisen bis Ende 2026)</span></div>'
                '<div class="table-wrap"><table><thead><tr><th></th><th>Code</th><th>Titel</th><th>Zeitraum</th>'
                '<th>Mitarbeiter</th><th style="text-align:right">Belege</th><th></th></tr></thead>'
                f'<tbody>{zeilen}</tbody></table></div>'
                '<div class="card-body"><button type="submit" class="btn btn-primary">🔒 Angehakte Reisen abschließen</button></div></form>')
    else:
        kand = '<div class="alert alert-ok" style="margin-bottom:16px">Keine weiteren Reisen aus 2026 zum Abschließen.</div>'

    zu = ""
    if d["schon_zu"]:
        zeilen = "".join(
            f'<tr><td><a href="/reise/{e(z["code"])}">{e(z["code"])}</a></td><td>{e(z["titel"])}</td>'
            f'<td>{e(_de(z["zu_am"]))}</td><td>'
            f'<form method="post" action="/reise/{e(z["code"])}/wieder-oeffnen" style="margin:0">'
            '<button type="submit" class="btn btn-secondary btn-sm">🔓 Wieder öffnen</button></form></td></tr>'
            for z in d["schon_zu"])
        zu = ('<div class="card"><div class="card-header"><span class="card-title">'
              f'Schon abgeschlossen ({len(d["schon_zu"])})</span></div>'
              '<div class="table-wrap"><table><thead><tr><th>Code</th><th>Titel</th><th>Abgeschlossen am</th><th></th></tr></thead>'
              f'<tbody>{zeilen}</tbody></table></div></div>')
    return kopf + ok + filter_form + warn + beh + kand + zu
