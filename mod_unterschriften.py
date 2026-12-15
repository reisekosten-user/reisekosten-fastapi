"""
mod_unterschriften.py – Seiten und Adressen für Einwilligung, Quittung der Barauszahlung, Projektleiter-Gegenzeichnung
und die Tablet-Startseite. Die Fachlogik steht in mod_einwilligung.py und mod_gegenzeichnung.py.

main.py ruft einmal `registrieren(app, h)` auf; `h` liefert die Helfer der App (Seitenrahmen, Escape, Stile, Anmeldeprüfung).

Adressen (alle nur für angemeldete Organisatoren, außer /gegenzeichnung/…):
  /tablet                                   Startseite für das Tablet: Beleg scannen, Unterschriften einholen
  /einwilligung                             Übersicht und Schalter „Pflicht“
  /einwilligung/{kuerzel}                   Text zum Unterschreiben am Tablet (oder Papier-Original erfassen)
  /einwilligung/{kuerzel}/pdf               PDF der Einwilligung
  /reise/{code}/auszahlung/{kuerzel}        Barauszahlung eintragen und vom Reisenden quittieren lassen
  /reise/{code}/projektleiter               Projektleiter der Reise eintragen (POST)
  /reise/{code}/gegenzeichnung/{kuerzel}/…  Link an den Projektleiter senden (POST), PDF
  /gegenzeichnung/{token}                   ohne Anmeldung: Gegenzeichnung durch den Projektleiter (persönlicher Link)
"""
from __future__ import annotations
from html import escape as _html_escape

from fastapi import Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from mod_db import get_db, ph
import mod_bewirtung as bw
import mod_erklaerung as erkl
import mod_einwilligung as einw
import mod_gegenzeichnung as gz

_H = None        # Helfer der App (wird in registrieren gesetzt)


def e(x) -> str:
    return _html_escape("" if x is None else str(x), quote=True)


def _ip(request: Request) -> str:
    return _H.client_ip(request)


def _agent(request: Request) -> str:
    return request.headers.get("user-agent", "")


def _nur_org():
    return HTMLResponse(_H.shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)


def _fehler(zurueck: str, text: str, status: int = 400, aktiv: str = "reisen"):
    return HTMLResponse(_H.shell("Nicht möglich", f'<div class="alert alert-err">{e(text)}</div>'
                                 f'<a href="{e(zurueck)}" class="btn btn-secondary">← Zurück</a>', aktiv), status_code=status)


def _ich(request: Request) -> tuple:
    k = request.session.get("kuerzel") or "?"
    db = get_db()
    try:
        m = einw.mitarbeiter_laden(db, k)
    finally:
        db.close()
    return k, (m["klarname"] if m else k)


def _gross(text: str) -> str:
    return f'<div style="font-size:15px;line-height:1.55;margin:0 0 10px 0">{e(text)}</div>'


def _unterschriftsfeld(name_vorschlag: str, knopf: str, knopf_klasse: str = "btn-success") -> str:
    """Name, Unterschriftsfeld (Finger/Stift), Knopf. Muss in einem <form id="bw_best_form"> stehen."""
    return f"""
        <div class="form-group" style="margin-top:10px"><label style="font-size:13px">Vollständiger Name als Bestätigung <span class="required">*</span></label>
          <input type="text" name="name_eingabe" value="" autocomplete="off" placeholder="{e(name_vorschlag)}" style="font-size:18px"></div>
        <div class="form-group"><label style="font-size:13px">Unterschrift (mit Finger oder Stift im Feld) <span class="required">*</span></label>
          <canvas id="bw_sig" class="bw-sig" width="600" height="200" data-pflicht="1" style="touch-action:none"></canvas>
          <div id="bw_sig_fehler" class="alert alert-err" style="display:none;margin:6px 0">Bitte im Feld unterschreiben.</div>
          <button type="button" id="bw_sig_clear" class="btn btn-secondary btn-sm" style="margin:6px 0 4px 0;width:auto">Unterschrift löschen</button>
          <input type="hidden" name="signatur" id="bw_sig_data"></div>
        <button type="submit" class="btn {knopf_klasse}" style="width:100%;padding:16px;font-size:18px">{e(knopf)}</button>"""


def _haken(liste, name="haken") -> str:
    return "".join(f'<label class="bw-opt" style="font-size:15px"><input type="checkbox" name="{name}" value="{e(k)}" required> {e(t)}</label>'
                   for k, t in liste)


def _badge(text: str, farbe: str) -> str:
    bg, fg = {"gruen": ("#dcfce7", "#166534"), "gelb": ("#fef3c7", "#92400e"), "rot": ("#fee2e2", "#991b1b"),
              "grau": ("#e2e8f0", "#475569")}[farbe]
    return f'<span style="font-size:11px;background:{bg};color:{fg};padding:2px 8px;border-radius:10px;white-space:nowrap">{e(text)}</span>'


# ══════════════════════════════════════════════════════════════════════════════
# Einwilligung
# ══════════════════════════════════════════════════════════════════════════════
_EINW_FARBE = {"gueltig": "gruen", "fehlt": "gelb", "widerrufen": "rot", "adresse_neu": "gelb"}


def _einw_uebersicht(request: Request, ok: str = "") -> str:
    db = get_db()
    try:
        einw.tabelle_sichern(db)
        liste = einw.uebersicht(db)
        pflicht = einw.pflicht(db)
    finally:
        db.close()
    zeilen = ""
    for x in liste:
        k = e(x["kuerzel"])
        row = x["row"] or {}
        aktionen = ""
        if x["zustand"] in ("fehlt", "widerrufen", "adresse_neu"):
            aktionen += f'<a href="/einwilligung/{k}" class="btn btn-primary btn-sm">✍ Unterschreiben lassen</a> '
        if row:
            aktionen += f'<a href="/einwilligung/{k}/pdf" target="_blank" class="btn btn-secondary btn-sm">PDF</a> '
        if x["zustand"] in ("gueltig", "adresse_neu"):
            aktionen += (f'<form method="post" action="/einwilligung/{k}/widerruf" style="display:inline-flex;gap:4px;margin-left:4px">'
                         f'<input type="text" name="grund" placeholder="Widerruf: Grund (optional)" maxlength="300" style="font-size:12px;width:170px">'
                         f'<button class="btn btn-secondary btn-sm" type="submit" onclick="return confirm(\'Einwilligung von {e(x["klarname"])} wirklich widerrufen?\')">Widerruf</button></form>')
        stand = _badge(einw.ZUSTAND_TEXT[x["zustand"]], _EINW_FARBE[x["zustand"]])
        wann = f'<div style="font-size:11px;color:var(--muted)">{e(bw.lokal_text(row.get("zeit")))} · {e((row.get("verfahren") or "")[:40])}</div>' if row and not row.get("widerruf_am") else ""
        zeilen += (f'<tr><td><b>{e(x["klarname"])}</b></td><td style="font-size:12px">{e(", ".join(x["adressen"]) or "– keine Adresse –")}</td>'
                   f'<td>{stand}{wann}</td><td>{aktionen}</td></tr>')
    ok_html = f'<div class="alert alert-ok" style="margin-bottom:12px">{e(ok)}</div>' if ok else ""
    inhalt = f"""<h1 class="page-title">✍ Einwilligung in die digitale Zusendung</h1>{ok_html}
    <div class="card"><div class="card-body">
      <p style="font-size:13px;margin:0 0 10px 0">Wer einen persönlichen Link per E-Mail bekommt (auch an eine private Adresse), unterschreibt vorher diese Einwilligung am Tablet.
        Sie ist freiwillig und jederzeit widerrufbar. Ändert sich eine E-Mail-Adresse, muss sie neu eingeholt werden.</p>
      <p style="font-size:12px;color:var(--muted);margin:0 0 12px 0">Für die <b>Firmen-Adresse</b> ist rechtlich in der Regel keine Einwilligung nötig (Durchführung des Beschäftigungsverhältnisses),
        für eine <b>private Adresse</b> ist sie die saubere Grundlage. Der Wortlaut ist ein Entwurf: bitte einmal vom Datenschutzbeauftragten gegenlesen lassen
        (Datei mod_einwilligung.py, Konstante ABSAETZE).</p>
      <div class="table-wrap"><table><thead><tr><th>Mitarbeiter</th><th>E-Mail-Adressen</th><th>Stand</th><th></th></tr></thead><tbody>{zeilen}</tbody></table></div>
    </div></div>
    <div class="card" style="margin-top:14px"><div class="card-body">
      <form method="post" action="/einwilligung/pflicht">
        <b>Pflicht für den Link-Versand</b>
        <label class="bw-opt"><input type="radio" name="pflicht" value="0"{"" if pflicht else " checked"}>
          Aus (Standard): Links gehen wie bisher, die Übersicht ist nur ein Hinweis</label>
        <label class="bw-opt"><input type="radio" name="pflicht" value="1"{" checked" if pflicht else ""}>
          An: Links (Portal, Zusatzbelege, Erklärung) gehen nur an Adressen mit gültiger Einwilligung. Ohne sie wird nichts gesendet und ein Fehler angezeigt.</label>
        <button class="btn btn-primary btn-sm" type="submit" style="margin-top:8px">Speichern</button>
      </form></div></div>"""
    return _H.shell("Einwilligung", f"{_H.css}{inhalt}", "einstellungen")


def _einw_seite(request: Request, kuerzel: str, fehler: str = "") -> HTMLResponse:
    db = get_db()
    try:
        einw.tabelle_sichern(db)
        m = einw.mitarbeiter_laden(db, kuerzel)
        if not m:
            return _fehler("/einwilligung", "Mitarbeiter nicht gefunden.", 404, "einstellungen")
        row = einw.aktuell(db, kuerzel)
        z = einw.zustand(row, m["adressen"])
        text = einw.text_fuer(db)
    finally:
        db.close()
    fehler_html = f'<div class="alert alert-err" style="margin-bottom:12px">{e(fehler)}</div>' if fehler else ""
    zurueck = '<a href="/einwilligung" class="btn btn-secondary" style="margin-top:10px">← Zurück zur Übersicht</a>'
    if z == "gueltig":
        return HTMLResponse(_H.shell("Einwilligung", f"""{_H.css}<div class="card"><div class="card-body">
            <h1 class="page-title" style="margin-top:0">✍ Einwilligung – {e(m["klarname"])}</h1>{fehler_html}
            <div class="alert alert-ok">Die Einwilligung liegt vor ({e(bw.lokal_text(row.get("zeit")))}, {e(row.get("verfahren"))}).</div>
            <a href="/einwilligung/{e(kuerzel)}/pdf" target="_blank" class="btn btn-primary">📄 PDF</a> {zurueck}</div></div>""", "einstellungen"))
    adressen = "".join(f"<li><b>{e(a)}</b></li>" for a in m["adressen"]) or "<li>– keine E-Mail-Adresse hinterlegt –</li>"
    absaetze = "".join(f'<h3 style="font-size:14px;margin:14px 0 4px 0">{e(ue)}</h3>{_gross(t)}' for ue, t in text["absaetze"])
    hinweis = ""
    if z == "widerrufen":
        hinweis = '<div class="alert alert-warn" style="margin-bottom:12px">Die letzte Einwilligung wurde widerrufen. Eine neue ist möglich.</div>'
    elif z == "adresse_neu":
        hinweis = '<div class="alert alert-warn" style="margin-bottom:12px">Eine E-Mail-Adresse hat sich geändert oder ist neu. Bitte neu unterschreiben lassen.</div>'
    kein_mail = "" if m["adressen"] else '<div class="alert alert-err">Ohne E-Mail-Adresse ist keine Einwilligung möglich. Bitte erst bei den Mitarbeitern eintragen.</div>'
    form = f"""
      <form method="post" action="/einwilligung/{e(kuerzel)}/unterschreiben" id="bw_best_form">
        <h3 style="font-size:14px;margin:18px 0 6px 0">Meine Erklärung</h3>
        {_haken(einw.HAKEN)}
        {_unterschriftsfeld(m["klarname"], "✓ Einwilligung verbindlich unterschreiben")}
      </form>{_H.sig_js}
      <details style="margin-top:18px"><summary style="cursor:pointer;font-size:13px">Unterschriebenes Papier-Original liegt vor?</summary>
        <form method="post" action="/einwilligung/{e(kuerzel)}/papier" style="margin-top:8px"
              onsubmit="return confirm('Bestätigen: Das von {e(m["klarname"])} unterschriebene Papier-Original liegt im Büro?')">
          <p style="font-size:12px;color:var(--muted);margin:0 0 6px 0">Dann hier nur festhalten, dass es vorliegt (mit Datum und Name im Protokoll). Das Original bitte aufbewahren.</p>
          <button class="btn btn-secondary btn-sm" type="submit">Papier-Original liegt im Büro</button></form></details>"""
    return HTMLResponse(_H.shell("Einwilligung", f"""{_H.css}<div class="card"><div class="card-body">
        <div class="alert alert-warn" style="font-size:12px;margin-bottom:12px">Bitte das Tablet jetzt an <b>{e(m["klarname"])}</b> übergeben.</div>
        <h1 class="page-title" style="margin-top:0">{e(text["titel"])}</h1>{fehler_html}{hinweis}{kein_mail}
        <h3 style="font-size:14px;margin:6px 0 4px 0">Der Link darf an diese Adressen gehen</h3><ul style="margin:0 0 6px 18px">{adressen}</ul>
        {absaetze}{form if m["adressen"] else ""}{zurueck}</div></div>""", "einstellungen"))


# ══════════════════════════════════════════════════════════════════════════════
# Barauszahlung
# ══════════════════════════════════════════════════════════════════════════════
def _bar_seite(request: Request, rcode: str, kuerzel: str, fehler: str = "", ok: bool = False) -> HTMLResponse:
    db = get_db()
    try:
        gz.tabellen_sichern(db)
        person = erkl._person(db, rcode, kuerzel)
        if not person:
            return _fehler(f"/reise/{rcode}", "Der Mitarbeiter gehört nicht zu dieser Reise.", 404)
        info = gz._reise_info(db, rcode)
        bar = gz.bar_laden(db, rcode, kuerzel)
    finally:
        db.close()
    basis = f"/reise/{e(rcode)}/auszahlung/{e(kuerzel)}"
    kopf = (f'<h1 class="page-title" style="margin-top:0">💶 Barauszahlung – {e(person["klarname"])}</h1>'
            f'<p style="font-size:13px;color:var(--muted);margin:0 0 12px 0">Reise <b>{e(rcode)}</b> – {e(info["titel"])}</p>')
    fehler_html = f'<div class="alert alert-err" style="margin-bottom:12px">{e(fehler)}</div>' if fehler else ""
    ok_html = '<div class="alert alert-ok" style="margin-bottom:12px">Gespeichert.</div>' if ok else ""
    zurueck = f'<a href="/reise/{e(rcode)}#unterschriften" class="btn btn-secondary" style="margin-top:10px">← Zurück zur Reise</a>'
    storno = (f'<form method="post" action="{basis}/storno" style="display:flex;gap:6px;margin-top:14px;flex-wrap:wrap">'
              f'<input type="text" name="grund" required minlength="5" maxlength="300" placeholder="Stornieren, weil … (Pflicht)" style="flex:1;min-width:200px;font-size:12px">'
              f'<button class="btn btn-secondary btn-sm" type="submit">Eintrag stornieren</button></form>')
    eingabe = lambda wert, vermerk, knopf: (   # noqa: E731
        f'<form method="post" action="{basis}/anlegen" style="margin-top:8px">'
        f'<div class="form-group"><label style="font-size:13px">Ausgezahlter Betrag in EUR</label>'
        f'<input type="text" name="betrag" value="{e(wert)}" inputmode="decimal" placeholder="123,45" required style="max-width:200px;font-size:18px"></div>'
        f'<div class="form-group"><label style="font-size:13px">Vermerk (optional)</label>'
        f'<input type="text" name="vermerk" value="{e(vermerk)}" maxlength="300" style="max-width:420px"></div>'
        f'<button class="btn btn-primary" type="submit">{e(knopf)}</button></form>')
    if not bar:
        inhalt = (f'{kopf}{fehler_html}<p style="font-size:13px;margin:0 0 6px 0">Trage den Betrag ein, den du <b>bar</b> auszahlst. '
                  f'Danach quittiert {e(person["klarname"])} den Erhalt am Tablet. Du kannst dir die Auszahlung nicht selbst eintragen.</p>'
                  f'{eingabe("", "", "Auszahlung eintragen")}{zurueck}')
    elif bar["status"] == "quittiert":
        inhalt = (f'{kopf}{fehler_html}{ok_html}<div class="alert alert-ok"><b>✓ Quittiert:</b> {e(bw.betrag_text(bar["betrag"], "EUR"))} '
                  f'von {e(bar.get("quittiert_name"))} am {e(bw.lokal_text(bar.get("quittiert_am")))}. Ausgezahlt durch {e(bar.get("erfasst_name") or bar.get("erfasst_von"))}.</div>'
                  f'<a href="{basis}/pdf" target="_blank" class="btn btn-primary">📄 Quittung als PDF</a>{storno}{zurueck}')
    else:
        betrag_alt = ("%.2f" % bar["betrag"]).replace(".", ",")
        inhalt = (f'{kopf}{fehler_html}{ok_html}<div class="alert alert-warn" style="font-size:12px;margin-bottom:12px">Bitte das Tablet jetzt an '
                  f'<b>{e(person["klarname"])}</b> übergeben.</div>'
                  f'<div style="font-size:26px;font-weight:700;margin:6px 0 4px 0">{e(bw.betrag_text(bar["betrag"], "EUR"))} bar</div>'
                  f'<p style="font-size:13px;color:var(--muted);margin:0 0 10px 0">Ausgezahlt durch {e(bar.get("erfasst_name") or bar.get("erfasst_von"))}'
                  f'{(" · " + e(bar["vermerk"])) if bar.get("vermerk") else ""}</p>'
                  f'<form method="post" action="{basis}/quittieren" id="bw_best_form">{_haken(gz.BAR_HAKEN)}'
                  f'{_unterschriftsfeld(person["klarname"], "✓ Erhalt bestätigen und unterschreiben")}</form>{_H.sig_js}'
                  f'<details style="margin-top:18px"><summary style="cursor:pointer;font-size:13px">Betrag ändern</summary>'
                  f'{eingabe(betrag_alt, bar.get("vermerk") or "", "Betrag ändern")}</details>{storno}{zurueck}')
    return HTMLResponse(_H.shell("Barauszahlung", f'{_H.css}<div class="card"><div class="card-body">{inhalt}</div></div>', "reisen"))


# ══════════════════════════════════════════════════════════════════════════════
# Karte auf der Reise-Seite
# ══════════════════════════════════════════════════════════════════════════════
_GZ_FARBE = {"gegengezeichnet": "gruen", "gesendet": "gelb", "offen": "grau", "abgelehnt": "rot", "ungueltig": "rot",
             "abgelaufen": "rot", "entfaellt": "grau"}


def karte_fuer_reise(rcode: str, request: Request, ok_text: str = "") -> str:
    """Karte „Unterschriften“ auf der Reise-Seite (nur für Organisatoren). Ein Fehler hier darf die Reise-Seite nie verhindern."""
    try:
        db = get_db()
        try:
            gz.tabellen_sichern(db)
            einw.tabelle_sichern(db)
            cfg = erkl.einstellungen_laden(db)
            aktiv = erkl.reise_aktiv(db, cfg, rcode)
            pl = gz.projektleiter_holen(db, rcode)
            zeilen_daten = []
            for p in erkl.zb._reisende(db, rcode):
                k = p["kuerzel"]
                s = erkl.status_ermitteln(db, rcode, k, cfg) if aktiv else None
                gz_z, gz_row = gz.gz_stand(db, rcode, k, cfg, s, pl) if (pl and aktiv) else ("entfaellt", None)
                bar = gz.bar_laden(db, rcode, k)
                m = einw.mitarbeiter_laden(db, k)
                ez = einw.zustand(einw.aktuell(db, k), m["adressen"] if m else [])
                zeilen_daten.append((p, s, gz_z, gz_row, bar, ez))
            pflicht = einw.pflicht(db)
        finally:
            db.close()
    except Exception as ex:
        print(f"[Unterschriften] Karte nicht gebaut: {ex}")
        return ""
    ich = request.session.get("kuerzel") or ""
    zeilen = ""
    for p, s, gz_z, gz_row, bar, ez in zeilen_daten:
        k = e(p["kuerzel"])
        gbasis = f"/reise/{e(rcode)}/gegenzeichnung/{k}"
        # Gegenzeichnung
        if not pl:
            gtext = '<span style="color:var(--muted);font-size:12px">kein Projektleiter eingetragen</span>'
        elif not aktiv:
            gtext = '<span style="color:var(--muted);font-size:12px">nicht vorgesehen (Erklärung gilt für diese Reise nicht)</span>'
        else:
            gtext = _badge(gz.GZ_TEXT[gz_z], _GZ_FARBE[gz_z])
            if gz_z == "abgelehnt" and gz_row:
                gtext += f'<div style="font-size:12px;color:#991b1b;margin-top:3px">Grund: {e(gz_row.get("ablehn_grund") or "–")}</div>'
            if gz_z == "gegengezeichnet" and gz_row:
                gtext += (f'<div style="font-size:12px;color:var(--muted);margin-top:3px">{e(bw.lokal_text(gz_row.get("erledigt_am")))} · '
                          f'<a href="{gbasis}/pdf" target="_blank">PDF</a></div>')
            kann = s and s["zustand"] in gz._GZ_MOEGLICH
            if gz_z != "gegengezeichnet":
                if kann:
                    gtext += (f'<form method="post" action="{gbasis}/senden" style="margin-top:4px"><button class="btn btn-secondary btn-sm" type="submit">'
                              f'✉ {"Link erneut senden" if gz_row else "Link an Projektleiter senden"}</button></form>')
                else:
                    gtext += '<div style="font-size:12px;color:var(--muted);margin-top:3px">erst möglich, wenn der Reisende unterschrieben hat</div>'
        # Barauszahlung
        bbasis = f"/reise/{e(rcode)}/auszahlung/{k}"
        if bar and bar["status"] == "quittiert":
            btext = _badge(f'quittiert {bar["betrag"]:.2f} EUR', "gruen") + f' <a href="{bbasis}" style="font-size:12px">ansehen</a>'
        elif bar:
            btext = _badge(f'offen: {bar["betrag"]:.2f} EUR bar', "gelb") + f' <a href="{bbasis}" class="btn btn-primary btn-sm">✍ Quittieren lassen</a>'
        elif ich == p["kuerzel"]:
            btext = '<span style="color:var(--muted);font-size:12px">Auszahlung bar: macht ein anderer Organisator</span>'
        else:
            btext = f'<a href="{bbasis}" class="btn btn-secondary btn-sm">💶 Barauszahlung eintragen</a>'
        etext = _badge(einw.ZUSTAND_TEXT[ez], _EINW_FARBE[ez])
        einholen = "" if ez == "gueltig" else ' <a href="/einwilligung/' + k + '" style="font-size:12px">einholen</a>'
        zeilen += (f'<tr><td><b>{e(p["klarname"])}</b></td><td>{gtext}</td><td>{btext}</td>'
                   f'<td>{etext}{einholen}</td></tr>')
    pl_form = (f'<form method="post" action="/reise/{e(rcode)}/projektleiter" style="display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin:0 0 12px 0">'
               f'<b style="font-size:13px">Projektleiter:</b>'
               f'<input type="text" name="name" value="{e(pl["name"] if pl else "")}" placeholder="Vor- und Nachname" maxlength="120" style="min-width:170px;font-size:13px">'
               f'<input type="email" name="email" value="{e(pl["email"] if pl else "")}" placeholder="E-Mail" maxlength="200" style="min-width:210px;font-size:13px">'
               f'<button class="btn btn-secondary btn-sm" type="submit">Speichern</button>'
               f'<span style="font-size:11px;color:var(--muted)">Beides leer = kein Projektleiter. Mit Projektleiter geht die Reise erst mit Gegenzeichnung an Habel.</span></form>')
    ok_html = f'<div class="alert alert-ok" style="margin:0 0 10px 0">{e(ok_text)}</div>' if ok_text else ""
    sperre = gz.sperrtext(gz.offene_fuer_reise(rcode))
    sperre_html = (f'<div class="alert alert-warn" style="margin:0 0 8px 0;font-size:13px">{e(sperre)}</div>' if sperre else "")
    pfl = ('' if not pflicht else '<div style="font-size:11px;color:var(--muted);margin-top:6px">Einwilligung ist Pflicht für den Link-Versand (Schalter auf der Seite Einwilligung).</div>')
    return f"""{_H.css}<div class="card" id="unterschriften" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">✍ Unterschriften: Projektleiter, Barauszahlung, Einwilligung</span></div>
      <div class="card-body">{ok_html}{sperre_html}{pl_form}
        <div class="table-wrap"><table style="font-size:13px"><thead><tr><th>Reisender</th><th>Gegenzeichnung Projektleiter</th><th>Barauszahlung</th><th>Einwilligung (digital)</th></tr></thead>
        <tbody>{zeilen}</tbody></table></div>{pfl}
        <div style="margin-top:8px;font-size:12px"><a href="/tablet">📱 Tablet-Seite</a> · <a href="/einwilligung">Einwilligungen</a></div>
      </div></div>"""


# ══════════════════════════════════════════════════════════════════════════════
# Tablet-Startseite
# ══════════════════════════════════════════════════════════════════════════════
def _tablet_seite(request: Request) -> str:
    fehlt_einw, bar_offen, abrechnungen = [], [], []
    db = get_db()
    try:
        gz.tabellen_sichern(db)
        einw.tabelle_sichern(db)
        fehlt_einw = [x for x in einw.uebersicht(db) if x["zustand"] != "gueltig"]
        cur = db.cursor()
        cur.execute(f"SELECT reise_code, kuerzel, betrag FROM {gz.T_BAR} WHERE status='offen' ORDER BY id")
        for r in cur.fetchall():
            rc, ku, bt = gz._g(r, "reise_code", 0), gz._g(r, "kuerzel", 1), gz._g(r, "betrag", 2)
            m = einw.mitarbeiter_laden(db, ku)
            bar_offen.append({"reise": rc, "kuerzel": ku, "name": m["klarname"] if m else ku, "betrag": float(bt or 0)})
        cur.close()
        cfg = erkl.einstellungen_laden(db)
        for code in erkl.aktive_reisen_codes(db, cfg):
            for p in erkl.zb._reisende(db, code):
                s = erkl.status_ermitteln(db, code, p["kuerzel"], cfg)
                if s["zustand"] in (erkl.ST_OFFEN, erkl.ST_ZURUECK, "ungueltig"):
                    abrechnungen.append({"reise": code, "kuerzel": p["kuerzel"], "name": p["klarname"],
                                         "frei": not erkl.hindernisse_unterschreiben(db, code, p["kuerzel"], cfg)})
    except Exception as ex:
        print(f"[Tablet] Daten nicht vollständig: {ex}")
    finally:
        db.close()
    import mod_portal

    def kachel(icon, titel, text, url, n=None):
        zahl = f'<span style="background:#dc2626;color:#fff;border-radius:12px;padding:2px 10px;font-size:14px;margin-left:8px">{n}</span>' if n else ""
        return (f'<a href="{url}" style="text-decoration:none;color:inherit"><div class="card" style="height:100%"><div class="card-body" style="padding:22px">'
                f'<div style="font-size:40px">{icon}</div><div style="font-weight:700;font-size:20px;margin:6px 0 4px 0">{titel}{zahl}</div>'
                f'<div style="font-size:14px;color:var(--muted)">{text}</div></div></div></a>')

    kacheln = (kachel("📷", "Beleg scannen", "Beleg fotografieren oder hochladen, wird sofort ausgelesen.", "/belege")
               + kachel("✍", "Einwilligungen", "Digitale Zusendung (DSGVO) am Tablet unterschreiben lassen.", "/einwilligung", len(fehlt_einw))
               + kachel("💶", "Quittungen", "Barauszahlung vom Reisenden quittieren lassen.", "#quittungen", len(bar_offen))
               + kachel("📑", "Abrechnungen", "Reisende unterschreiben ihre Abrechnung.", "#abrechnungen", len(abrechnungen)))
    q = "".join(f'<tr><td>{e(x["name"])}</td><td>{e(x["reise"])}</td><td style="text-align:right">{x["betrag"]:.2f} EUR</td>'
                f'<td style="text-align:right"><a class="btn btn-primary" href="/reise/{e(x["reise"])}/auszahlung/{e(x["kuerzel"])}">✍ Quittieren</a></td></tr>' for x in bar_offen)
    a = ""
    for x in abrechnungen:
        if x["frei"]:
            link = f'/portal/{mod_portal.zugang_holen_oder_erstellen(x["reise"], x["kuerzel"])}/erklaerung'
            akt = f'<a class="btn btn-primary" href="{e(link)}">✍ Abrechnung öffnen</a>'
        else:
            akt = '<span style="font-size:12px;color:var(--muted)">noch nicht möglich (Reise läuft oder Zusatzbelege offen)</span>'
        a += f'<tr><td>{e(x["name"])}</td><td>{e(x["reise"])}</td><td style="text-align:right">{akt}</td></tr>'
    inhalt = f"""<h1 class="page-title">📱 Tablet</h1>
      <p style="font-size:13px;color:var(--muted);margin:0 0 14px 0">Das Tablet dient nur zum Scannen von Belegen und für Unterschriften. Angemeldet bist du als Organisator.</p>
      <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:14px;margin-bottom:20px">{kacheln}</div>
      <div class="card" id="quittungen" style="margin-bottom:14px"><div class="card-header"><span class="card-title">💶 Offene Quittungen</span></div><div class="card-body">
        {('<div class="table-wrap"><table><tbody>' + q + '</tbody></table></div>') if q else '<p style="margin:0;font-size:14px">Keine offene Barauszahlung.</p>'}</div></div>
      <div class="card" id="abrechnungen"><div class="card-header"><span class="card-title">📑 Abrechnungen zum Unterschreiben</span></div><div class="card-body">
        {('<div class="table-wrap"><table><tbody>' + a + '</tbody></table></div>') if a else '<p style="margin:0;font-size:14px">Nichts offen.</p>'}
        <p style="font-size:12px;color:var(--muted);margin:8px 0 0 0">Der Reisende bestätigt dort mit Haken und Unterschrift; den Mail-Code bekommt er auf sein Handy.</p></div></div>"""
    return _H.shell("Tablet", f"{_H.css}{inhalt}", "start")


# ══════════════════════════════════════════════════════════════════════════════
# Öffentliche Seite: Gegenzeichnung durch den Projektleiter
# ══════════════════════════════════════════════════════════════════════════════
_KOPFZEILEN = {"Cache-Control": "no-store", "X-Robots-Tag": "noindex, nofollow", "Referrer-Policy": "no-referrer"}


def _oeffentlich(titel: str, inhalt: str, status: int = 200) -> HTMLResponse:
    return HTMLResponse(_H.portal_shell(titel, f"{_H.css}{inhalt}"), status_code=status, headers=_KOPFZEILEN)


def _gz_ungueltig() -> HTMLResponse:
    return _oeffentlich("Link ungültig", '<div class="card"><div class="card-body"><p>Dieser Link ist ungültig oder abgelaufen. '
                        'Bitte wende dich an das Büro.</p></div></div>', 404)


def _gz_seite(token: str, fehler: str = "", ok: bool = False, name_wert: str = "") -> HTMLResponse:
    db = get_db()
    try:
        gz.tabellen_sichern(db)
        row = gz.per_token(db, token)
        if not row:
            return _gz_ungueltig()
        a = gz.ansicht(db, row)
        if not a:
            return _gz_ungueltig()
        sperre = ""
        if row["status"] != "gegengezeichnet":
            try:
                gz._pruefen_link(db, row)
            except ValueError as ex:
                sperre = str(ex)
    finally:
        db.close()
    p, r, sm = a["person"], a["reise"], a["summen"]
    kosten = ", ".join(bw.betrag_text(v, w) for w, v in sm["kosten"].items()) or "–"
    kopf = (f'<h1 class="page-title" style="margin:0 0 4px 0">✍ Abrechnung gegenzeichnen</h1>'
            f'<p style="font-size:13px;color:var(--muted);margin:0 0 12px 0">Reise <b>{e(row["reise_code"])}</b> – {e(r["titel"])} · '
            f'{e(gz._datum_de(r["abreise"]))} bis {e(gz._datum_de(r["rueckkehr"]))}<br>Reisender: <b>{e(p["klarname"])}</b> · Projektleiter: {e(row["pl_name"])}</p>')
    fehler_html = f'<div class="alert alert-err" style="margin-bottom:12px">{e(fehler)}</div>' if fehler else ""
    zusammen = (f'<div style="font-size:14px;line-height:1.6;margin:0 0 8px 0"><b>{sm["belege"]}</b> Beleg(e) mit Rechnungen/Quittungen: <b>{e(kosten)}</b><br>'
                f'<b>{sm["zusatz"]}</b> Zusatzbeleg(e) Bewirtung · Verpflegungsmehraufwand und Trennungspauschale: <b>{e(bw.betrag_text(sm["vma"], "EUR"))}</b> · '
                f'Kilometer: <b>{sm["km"]}</b></div>')
    zeilen = "".join(
        f'<tr><td>#{b["id"]}</td><td>{e(b["art"])}</td><td>{e(b["anbieter"] or "–")}</td><td>{e(gz._datum_de(b["datum"]))}</td>'
        f'<td style="text-align:right">{e(bw.betrag_text(b["betrag"], b["waehrung"])) if (b["betrag"] is not None and b["art"] != "Bewirtungsbeleg") else "Zusatzbeleg"}</td></tr>'
        for b in a["belege"])
    tabelle = (f'<div class="table-wrap"><table style="font-size:12px"><thead><tr><th>Nr.</th><th>Art</th><th>Anbieter</th><th>Datum</th><th style="text-align:right">Betrag</th></tr></thead>'
               f'<tbody>{zeilen}</tbody></table></div>') if zeilen else ""
    if row["status"] == "gegengezeichnet":
        return _oeffentlich("Gegenzeichnung", f"""<div class="card"><div class="card-body">{kopf}{fehler_html}
            {'<div class="alert alert-ok" style="margin-bottom:12px"><b>Danke, deine Gegenzeichnung ist gespeichert.</b> Eine Kopie als PDF kommt per Mail.</div>' if ok else ''}
            <div class="alert alert-ok">✓ Gegengezeichnet von {e(row.get("name"))} am {e(bw.lokal_text(row.get("erledigt_am")))}.</div>
            <a href="/gegenzeichnung/{e(token)}/pdf" target="_blank" class="btn btn-primary" style="width:100%;display:block;text-align:center">📄 PDF</a></div></div>""")
    if sperre:
        return _oeffentlich("Gegenzeichnung", f'<div class="card"><div class="card-body">{kopf}{fehler_html}'
                            f'<div class="alert alert-warn">{e(sperre)}</div></div></div>')
    abgelehnt_form = f"""
      <details style="margin-top:22px"><summary style="cursor:pointer;font-size:13px">Abrechnung nicht gegenzeichnen (zurückweisen)</summary>
        <form method="post" action="/gegenzeichnung/{e(token)}/ablehnen" style="margin-top:8px">
          <div class="form-group"><label style="font-size:12px">Vollständiger Name</label>
            <input type="text" name="name_eingabe" placeholder="{e(row["pl_name"])}" autocomplete="off"></div>
          <div class="form-group"><label style="font-size:12px">Grund (Pflicht)</label>
            <input type="text" name="grund" required minlength="5" maxlength="500" placeholder="z. B. Beleg gehört zu einem anderen Projekt"></div>
          <button class="btn btn-secondary" type="submit">Zurückweisen</button></form></details>"""
    form = f"""
      <form method="post" action="/gegenzeichnung/{e(token)}/unterschreiben" id="bw_best_form">
        <h3 style="font-size:14px;margin:18px 0 6px 0">Meine Bestätigung</h3>
        {_haken(gz.GZ_HAKEN)}
        {_unterschriftsfeld(row["pl_name"], "✓ Verbindlich gegenzeichnen")}
        <p style="font-size:12px;color:var(--muted);margin:10px 0 0 0">Mit dem Absenden wird elektronisch unterschrieben. Zeitpunkt, Name, Unterschrift, IP-Adresse, Gerät und eine Prüfsumme werden gespeichert.</p>
      </form>{_H.sig_js}"""
    return _oeffentlich("Gegenzeichnung", f"""<div class="card"><div class="card-body">{kopf}{fehler_html}
        <p style="font-size:13px;margin:0 0 6px 0">Bitte prüfe, was du gegenzeichnest:</p>{zusammen}{tabelle}{form}{abgelehnt_form}</div></div>""")


# ══════════════════════════════════════════════════════════════════════════════
# Adressen
# ══════════════════════════════════════════════════════════════════════════════
def registrieren(app, h) -> None:
    global _H
    _H = h

    # ── Tablet ──
    @app.get("/tablet", response_class=HTMLResponse)
    def tablet(request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        return HTMLResponse(_tablet_seite(request))

    # ── Einwilligung ──
    @app.get("/einwilligung", response_class=HTMLResponse)
    def einwilligung_uebersicht(request: Request, ok: str = ""):
        if not _H.ist_organisator(request):
            return _nur_org()
        return HTMLResponse(_einw_uebersicht(request, {"pflicht": "Schalter gespeichert.", "wid": "Widerruf gespeichert.",
                                                       "papier": "Papier-Original vermerkt.", "ja": "Einwilligung gespeichert."}.get(ok, "")))

    @app.post("/einwilligung/pflicht")
    async def einwilligung_pflicht(request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        form = await request.form()
        db = get_db()
        try:
            einw.pflicht_setzen(db, (form.get("pflicht") or "") == "1")
        finally:
            db.close()
        return RedirectResponse("/einwilligung?ok=pflicht", status_code=303)

    @app.get("/einwilligung/{kuerzel}", response_class=HTMLResponse)
    def einwilligung_seite(kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        return _einw_seite(request, kuerzel)

    @app.post("/einwilligung/{kuerzel}/unterschreiben")
    async def einwilligung_unterschreiben(kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        form = await request.form()
        von, _ = _ich(request)
        db = get_db()
        try:
            try:
                einw.unterschreiben(db, kuerzel, form.getlist("haken"), form.get("name_eingabe") or "", form.get("signatur") or None,
                                    von, _ip(request), _agent(request))
            except ValueError as ex:
                db.rollback()
                r = _einw_seite(request, kuerzel, fehler=str(ex)); r.status_code = 400
                return r
        finally:
            db.close()
        return RedirectResponse("/einwilligung?ok=ja", status_code=303)

    @app.post("/einwilligung/{kuerzel}/papier")
    async def einwilligung_papier(kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        von, _ = _ich(request)
        db = get_db()
        try:
            try:
                einw.unterschreiben(db, kuerzel, [], "", None, von, _ip(request), _agent(request), papier=True)
            except ValueError as ex:
                db.rollback()
                r = _einw_seite(request, kuerzel, fehler=str(ex)); r.status_code = 400
                return r
        finally:
            db.close()
        return RedirectResponse("/einwilligung?ok=papier", status_code=303)

    @app.post("/einwilligung/{kuerzel}/widerruf")
    async def einwilligung_widerruf(kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        form = await request.form()
        von, _ = _ich(request)
        db = get_db()
        try:
            try:
                einw.widerrufen(db, kuerzel, von, form.get("grund") or "", _ip(request))
            except ValueError as ex:
                db.rollback()
                return _fehler("/einwilligung", str(ex), 400, "einstellungen")
        finally:
            db.close()
        return RedirectResponse("/einwilligung?ok=wid", status_code=303)

    @app.get("/einwilligung/{kuerzel}/pdf")
    def einwilligung_pdf(kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        db = get_db()
        try:
            try:
                daten = einw.pdf_bauen(db, kuerzel)
            except ValueError as ex:
                return _fehler("/einwilligung", str(ex), 404, "einstellungen")
        finally:
            db.close()
        return Response(daten, media_type="application/pdf", headers={"Content-Disposition": f'inline; filename="{einw.pdf_name(kuerzel)}"'})

    # ── Barauszahlung ──
    @app.get("/reise/{code}/auszahlung/{kuerzel}", response_class=HTMLResponse)
    def bar_seite(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        return _bar_seite(request, code.upper(), kuerzel)

    @app.post("/reise/{code}/auszahlung/{kuerzel}/anlegen")
    async def bar_anlegen(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        form = await request.form()
        vk, vn = _ich(request)
        db = get_db()
        try:
            try:
                gz.bar_anlegen(db, rcode, kuerzel, form.get("betrag"), form.get("vermerk") or "", vk, vn, _ip(request))
            except ValueError as ex:
                db.rollback()
                r = _bar_seite(request, rcode, kuerzel, fehler=str(ex)); r.status_code = 400
                return r
        finally:
            db.close()
        return RedirectResponse(f"/reise/{rcode}/auszahlung/{kuerzel}", status_code=303)

    @app.post("/reise/{code}/auszahlung/{kuerzel}/quittieren")
    async def bar_quittieren(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        form = await request.form()
        db = get_db()
        try:
            try:
                gz.bar_quittieren(db, rcode, kuerzel, form.getlist("haken"), form.get("name_eingabe") or "", form.get("signatur") or None,
                                  _ip(request), _agent(request))
            except ValueError as ex:
                db.rollback()
                r = _bar_seite(request, rcode, kuerzel, fehler=str(ex)); r.status_code = 400
                return r
        finally:
            db.close()
        return RedirectResponse(f"/reise/{rcode}/auszahlung/{kuerzel}", status_code=303)

    @app.post("/reise/{code}/auszahlung/{kuerzel}/storno")
    async def bar_storno(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        form = await request.form()
        _, vn = _ich(request)
        db = get_db()
        try:
            try:
                gz.bar_stornieren(db, rcode, kuerzel, form.get("grund") or "", vn, _ip(request))
            except ValueError as ex:
                db.rollback()
                r = _bar_seite(request, rcode, kuerzel, fehler=str(ex)); r.status_code = 400
                return r
        finally:
            db.close()
        return RedirectResponse(f"/reise/{rcode}#unterschriften", status_code=303)

    @app.get("/reise/{code}/auszahlung/{kuerzel}/pdf")
    def bar_pdf(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        db = get_db()
        try:
            try:
                daten = gz.pdf_quittung(db, rcode, kuerzel)
            except ValueError as ex:
                return _fehler(f"/reise/{rcode}", str(ex), 404)
        finally:
            db.close()
        return Response(daten, media_type="application/pdf",
                        headers={"Content-Disposition": f'inline; filename="{gz.pdf_name_quittung(rcode, kuerzel)}"'})

    # ── Projektleiter (Organisator) ──
    @app.post("/reise/{code}/projektleiter")
    async def projektleiter_speichern(code: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        form = await request.form()
        vk, vn = _ich(request)
        db = get_db()
        try:
            try:
                gz.projektleiter_setzen(db, rcode, form.get("name") or "", form.get("email") or "", vn, _ip(request))
            except ValueError as ex:
                db.rollback()
                return _fehler(f"/reise/{rcode}#unterschriften", str(ex))
        finally:
            db.close()
        return RedirectResponse(f"/reise/{rcode}#unterschriften", status_code=303)

    @app.post("/reise/{code}/gegenzeichnung/{kuerzel}/senden")
    async def gegenzeichnung_senden(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        vk, vn = _ich(request)
        db = get_db()
        try:
            try:
                erg = gz.anfordern(db, rcode, kuerzel, vk, vn, _ip(request))
            except ValueError as ex:
                db.rollback()
                return _fehler(f"/reise/{rcode}#unterschriften", str(ex))
        finally:
            db.close()
        inhalt = (f'<h1 class="page-title">✉ Link an den Projektleiter gesendet</h1>'
                  f'<div class="alert alert-ok">Mail an <b>{e(erg["an"])}</b> gesendet.'
                  f'{" (Testbetrieb: an die Test-Adresse statt an den Projektleiter.)" if erg["test"] else ""}</div>'
                  f'<a href="/reise/{e(rcode)}#unterschriften" class="btn btn-primary">← Zurück zur Reise</a>')
        return HTMLResponse(_H.shell("Gegenzeichnung angefordert", inhalt, "reisen"))

    @app.get("/reise/{code}/gegenzeichnung/{kuerzel}/pdf")
    def gegenzeichnung_pdf_org(code: str, kuerzel: str, request: Request):
        if not _H.ist_organisator(request):
            return _nur_org()
        rcode = code.upper()
        db = get_db()
        try:
            try:
                daten = gz.pdf_gegenzeichnung(db, rcode, kuerzel)
            except ValueError as ex:
                return _fehler(f"/reise/{rcode}", str(ex), 404)
        finally:
            db.close()
        return Response(daten, media_type="application/pdf",
                        headers={"Content-Disposition": f'inline; filename="{gz.pdf_name_gegenzeichnung(rcode, kuerzel)}"'})

    # ── Projektleiter (öffentlicher Link) ──
    @app.get("/gegenzeichnung/{token}", response_class=HTMLResponse)
    def gegenzeichnung_seite(token: str, ok: int = 0):
        return _gz_seite(token, ok=bool(ok))

    @app.post("/gegenzeichnung/{token}/unterschreiben")
    async def gegenzeichnung_unterschreiben(token: str, request: Request):
        form = await request.form()
        db = get_db()
        try:
            try:
                gz.gegenzeichnen(db, token, form.getlist("haken"), form.get("name_eingabe") or "", form.get("signatur") or None,
                                 _ip(request), _agent(request))
            except ValueError as ex:
                db.rollback()
                r = _gz_seite(token, fehler=str(ex)); r.status_code = 400
                return r
        except Exception as ex:
            try: db.rollback()
            except Exception: pass
            return _oeffentlich("Fehler", '<div class="card"><div class="card-body"><p>Die Gegenzeichnung konnte nicht gespeichert werden. '
                                'Es wurde nichts verändert. Bitte versuche es gleich noch einmal oder melde dich beim Büro.</p>'
                                f'<p style="font-size:11px;color:#94a3b8">{e(ex)}</p></div></div>', 500)
        finally:
            db.close()
        return RedirectResponse(f"/gegenzeichnung/{token}?ok=1", status_code=303)

    @app.post("/gegenzeichnung/{token}/ablehnen")
    async def gegenzeichnung_ablehnen(token: str, request: Request):
        form = await request.form()
        db = get_db()
        try:
            try:
                gz.ablehnen(db, token, form.get("name_eingabe") or "", form.get("grund") or "", _ip(request))
            except ValueError as ex:
                db.rollback()
                r = _gz_seite(token, fehler=str(ex)); r.status_code = 400
                return r
        finally:
            db.close()
        return _oeffentlich("Zurückgewiesen", '<div class="card"><div class="card-body"><div class="alert alert-ok">'
                            'Danke, die Abrechnung wurde zurückgewiesen. Das Büro wird informiert.</div></div></div>')

    @app.get("/gegenzeichnung/{token}/pdf")
    def gegenzeichnung_pdf(token: str):
        db = get_db()
        try:
            row = gz.per_token(db, token)
            if not row or row["status"] != "gegengezeichnet":
                return _gz_ungueltig()
            daten = gz.pdf_gegenzeichnung(db, row["reise_code"], row["kuerzel"])
            name = gz.pdf_name_gegenzeichnung(row["reise_code"], row["kuerzel"])
        finally:
            db.close()
        return Response(daten, media_type="application/pdf",
                        headers={**_KOPFZEILEN, "Content-Disposition": f'inline; filename="{name}"'})
