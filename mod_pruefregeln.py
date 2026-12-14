"""
mod_pruefregeln.py – Regeln für die Belegprüfung (v3.84)

1. Selbstprüfung gesperrt: Ein Organisator darf keinen Beleg prüfen, der auf ihn selbst lautet
   (auch nicht seinen Vorschuss oder seine Geld-Rückgabe). Das muss ein anderer Organisator tun.
2. Kreditkarte in Fremdwährung: Ein solcher Beleg ist erst prüfbar, wenn der Euro-Betrag laut
   Kartenabrechnung nachgetragen ist.
3. Prüfseite „Kreditkartenprüfung / Währungsumrechnung“: kommt hinter den Original-Beleg
   (Prüfer, nachgetragene Werte, Datum, errechneter Kurs). Die Werte werden beim Prüfen als
   Stand festgehalten (belege.pruef_umrechnung). Ändern sie sich danach, muss neu geprüft werden.
"""
from __future__ import annotations
import io, json

from mod_db import ph
from mod_bewirtung import _falten

# Belegarten, bei denen die Kreditkarten-Regel gilt (wie die Liste „Kreditkarten-Belege Ausland“)
KK_BELEGARTEN = ("Rechnung", "Quittung")


def _g(r, k, i):
    return r[k] if hasattr(r, "keys") else r[i]


def _zahl(x):
    try:
        return None if x is None or x == "" else float(x)
    except (TypeError, ValueError):
        return None


def _name_passt(a, b) -> bool:
    """Beleg-Reisender passt zum Mitarbeiter: gleiche Namensteile (auch mit Titel/zweitem Vornamen)."""
    ta, tb = set(_falten(a).split()), set(_falten(b).split())
    if not ta or not tb:
        return False
    if ta == tb:
        return True
    kleiner = ta if len(ta) <= len(tb) else tb
    groesser = tb if kleiner is ta else ta
    return len(kleiner) >= 2 and kleiner <= groesser


# ── 1. Selbstprüfung ─────────────────────────────────────────────────────────
def beleg_personen(db, bid: int) -> set:
    """Kürzel der Reisenden, auf die dieser Beleg lautet (leer = nicht erkennbar)."""
    P = ph()
    cur = db.cursor()
    out: set = set()
    try:
        cur.execute(f"SELECT reise_code, reisender, kreditkarte_karte FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        if not r:
            return out
        rcode, reisender, karte = _g(r, "reise_code", 0), _g(r, "reisender", 1), _g(r, "kreditkarte_karte", 2)
        # a) Eigenbelege: Kürzel steht direkt in der Buchung (Vorschuss, Rückgabe, Bargeld, Bewirtung)
        for tabelle in ("bargeld_buchungen", "bewirtungen"):
            try:
                cur.execute(f"SELECT kuerzel FROM {tabelle} WHERE beleg_id={P}", (bid,))
                for x in cur.fetchall():
                    k = _g(x, "kuerzel", 0)
                    if k:
                        out.add(k)
            except Exception:
                try:
                    db.rollback()
                except Exception:
                    pass
        # b) Name am Beleg gegen Mitarbeiter (alle, nicht nur die der Reise)
        cur.execute("SELECT kuerzel, klarname FROM mitarbeiter")
        alle = [(_g(x, "kuerzel", 0), _g(x, "klarname", 1)) for x in cur.fetchall()]
        for k, n in alle:
            if _name_passt(reisender, n):
                out.add(k)
        # c) Karte „Privatkreditkarte-XYZ“ / „Firmenkreditkarte-XYZ“
        if karte and "-" in karte:
            k = karte.rsplit("-", 1)[-1].strip()
            if any(k == a for a, _ in alle):
                out.add(k)
        # d) Name fehlt am Beleg: Es gibt auf der Reise genau einen Reisenden, dem er gehören muss
        if not out and not _falten(reisender) and rcode:
            cur.execute(f"SELECT kuerzel FROM reise_mitarbeiter WHERE reise_code={P}", (rcode,))
            teil = [_g(x, "kuerzel", 0) for x in cur.fetchall()]
            if len(teil) == 1:
                out.add(teil[0])
    finally:
        cur.close()
    return out


def selbstpruefung_text(db, bid: int, pruefer_kuerzel: str | None, pruefer_klarname: str | None = None) -> str | None:
    """None = Prüfung erlaubt. Sonst der Hinweistext, warum sie gesperrt ist."""
    if not pruefer_kuerzel:
        return None
    personen = beleg_personen(db, bid)
    eigener = pruefer_kuerzel in personen
    if not eigener and pruefer_klarname:
        cur = db.cursor()
        try:
            cur.execute(f"SELECT reisender FROM belege WHERE id={ph()}", (bid,))
            r = cur.fetchone()
            eigener = bool(r) and _name_passt(_g(r, "reisender", 0), pruefer_klarname)
        finally:
            cur.close()
    if eigener:
        return ("Dieser Beleg lautet auf dich. Ein Organisator darf eigene Belege nicht selbst prüfen, "
                "bitte einen anderen Organisator darum bitten (Vier-Augen-Prinzip).")
    return None


def vorschuss_selbst_text(pruefer_kuerzel: str | None, reisender_kuerzel: str | None) -> str | None:
    """Vorschuss und Geld-Rückgabe: Der Organisator darf sie nicht für sich selbst erfassen oder bewerten."""
    if pruefer_kuerzel and reisender_kuerzel and pruefer_kuerzel == reisender_kuerzel:
        return ("Vorschuss und Rückgabe für dich selbst darf ein anderer Organisator erfassen und prüfen, "
                "nicht du selbst (Vier-Augen-Prinzip).")
    return None


# ── 2. Kreditkarte in Fremdwährung ───────────────────────────────────────────
def kk_relevant(b: dict) -> bool:
    """Kreditkartenbeleg in Fremdwährung mit Betrag (für ihn gilt die Wartepflicht und die Prüfseite)."""
    return bool((b.get("zahlungsart") or "") == "Kreditkarte"
                and (b.get("belegart") or "") in KK_BELEGARTEN
                and (b.get("waehrung") or "EUR").upper() != "EUR"
                and _zahl(b.get("betrag_brutto")))


def kk_wartet(b: dict) -> bool:
    """Wartet noch auf den Nachtrag des Euro-Betrags laut Kartenabrechnung."""
    return kk_relevant(b) and _zahl(b.get("betrag_eur_final")) is None


def kk_wartet_text() -> str:
    return ("Dieser Beleg ist in Fremdwährung mit Kreditkarte bezahlt. Er kann erst geprüft werden, wenn der "
            "Euro-Betrag laut Kartenabrechnung nachgetragen ist (Beleg-Seite › „Gesamtbetrag“ oder "
            "Einstellungen › Kreditkarten › Ausland).")


# ── 3. Stand der Umrechnung und Prüfseite ────────────────────────────────────
def stand(b: dict, gesamt: float | None = None) -> dict:
    """Die Werte, die der Prüfer sieht (wird beim Prüfen gespeichert)."""
    brutto = _zahl(b.get("betrag_brutto"))
    eur = _zahl(b.get("betrag_eur_final"))
    kurs = round(brutto / eur, 6) if brutto and eur else None
    return {
        "betrag": brutto, "waehrung": (b.get("waehrung") or "EUR").upper(),
        "eur_final": eur, "kurs_je_eur": kurs,
        "entgelt": _zahl(b.get("kreditkarte_auslandsentgelt_eur")),
        "nebenkosten": _zahl(b.get("nebenkosten_eur")),
        "nebenkosten_text": (b.get("nebenkosten_beschreibung") or "").strip() or None,
        "karte": (b.get("kreditkarte_karte") or "").strip() or None,
        "abrechnung": str(b.get("kk_abrechnung_datum") or "")[:10] or None,
        "gesamt": None if gesamt is None else round(float(gesamt), 2),
    }


def stand_gleich(a: dict | None, b: dict | None) -> bool:
    """Gleiche Werte (Beträge auf Cent genau)."""
    if not a or not b:
        return False
    for k in ("betrag", "eur_final", "entgelt", "nebenkosten", "gesamt"):
        x, y = a.get(k), b.get(k)
        if (x is None) != (y is None) or (x is not None and abs(float(x) - float(y)) > 0.005):
            return False
    return all((a.get(k) or None) == (b.get(k) or None) for k in ("waehrung", "karte", "abrechnung"))


def stand_laden(text) -> dict | None:
    try:
        d = json.loads(text) if text else None
        return d if isinstance(d, dict) else None
    except (TypeError, ValueError):
        return None


def stand_text(d: dict) -> str:
    return json.dumps(d, ensure_ascii=False, sort_keys=True)


def _de(x, stellen=2) -> str:
    if x is None:
        return "–"
    s = f"{float(x):,.{stellen}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def pruefseite_pdf(d: dict, pruefer: str, geprueft_am, reise_code: str, anbieter: str, belegdatum,
                   rechnungsnummer: str | None, reisender: str | None) -> bytes:
    """Eine Seite A4: Kreditkartenprüfung und Währungsumrechnung (kommt hinter den Original-Beleg)."""
    from reportlab.lib.pagesizes import A4
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.lib import colors
    from mod_beleg import fmt_date

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=25 * mm, rightMargin=25 * mm,
                            topMargin=25 * mm, bottomMargin=25 * mm)
    styles = getSampleStyleSheet()

    def esc(s):
        return str(s if s not in (None, "") else "–").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    w = d.get("waehrung") or "?"
    kurs = d.get("kurs_je_eur")
    if kurs:
        kurs_text = f"1 EUR = {_de(kurs, 4)} {w}  (1 {w} = {_de(1 / kurs, 4)} EUR)"
    else:
        kurs_text = "–"
    quelle = (f"Kartenabrechnung vom {fmt_date(d['abrechnung'])}" if d.get("abrechnung")
              else "von Hand nachgetragen")
    zeilen = [
        ["Reise-ID:", esc(reise_code)],
        ["Reisender:", esc(reisender)],
        ["Anbieter:", esc(anbieter)],
        ["Belegdatum / Nr.:", f"{fmt_date(belegdatum)} · {esc(rechnungsnummer)}"],
        ["Bezahlt mit:", esc(d.get("karte") or "Kreditkarte")],
        ["Betrag laut Beleg:", f"{_de(d.get('betrag'))} {esc(w)}"],
        ["Abgerechnet in Euro:", f"{_de(d.get('eur_final'))} EUR  ({esc(quelle)})"],
        ["Umrechnungskurs (errechnet):", kurs_text],
        ["Auslandseinsatzentgelt:", f"{_de(d.get('entgelt'))} EUR" if d.get("entgelt") is not None else "–"],
        ["Nebenkosten:", (f"{_de(d.get('nebenkosten'))} EUR"
                          + (f" ({esc(d.get('nebenkosten_text'))})" if d.get("nebenkosten_text") else ""))
         if d.get("nebenkosten") is not None else "–"],
        ["Gesamtbetrag in Euro:", f"{_de(d.get('gesamt'))} EUR"],
        ["Geprüft am / durch:", f"{fmt_date(geprueft_am)} · {esc(pruefer)}"],
    ]
    daten = [[Paragraph(f"<b>{a}</b>", styles["Normal"]), Paragraph(b, styles["Normal"])] for a, b in zeilen]
    tbl = Table(daten, colWidths=[55 * mm, 100 * mm])
    tbl.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 6), ("TOPPADDING", (0, 0), (-1, -1), 6),
        ("LINEBELOW", (0, 0), (-1, -1), 0.5, colors.HexColor("#e2e8f0")),
        ("BACKGROUND", (0, 10), (-1, 10), colors.HexColor("#f1f5f9")),
    ]))
    story = [
        Paragraph("Kreditkartenprüfung – Währungsumrechnung", styles["Heading1"]),
        Spacer(1, 6 * mm), tbl, Spacer(1, 8 * mm),
        Paragraph("Der Euro-Betrag stammt aus der Kartenabrechnung und wurde vor der Prüfung nachgetragen. "
                  "Der Kurs ist daraus errechnet (Betrag in Fremdwährung geteilt durch Euro-Betrag).",
                  styles["Italic"]),
    ]
    doc.build(story)
    return buf.getvalue()


def pdf_anhaengen(basis_pdf: bytes, seite_pdf: bytes) -> bytes:
    """Hängt die Prüfseite hinter das (Deckblatt +) Original."""
    import pypdf
    w = pypdf.PdfWriter()
    for quelle in (basis_pdf, seite_pdf):
        for s in pypdf.PdfReader(io.BytesIO(quelle)).pages:
            w.add_page(s)
    out = io.BytesIO()
    w.write(out)
    return out.getvalue()
