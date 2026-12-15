"""
mod_zusatzbeleg.py – Unterschriebener Zusatzbeleg (Anwesende und Anlass) zu jedem Verpflegungs-/Restaurantbeleg.

Ablauf:
  1. Ein Beleg der Reise ist als Verpflegung/Bewirtung erkannt (und vom Organisator geprüft).
  2. Der Reisende bekommt eine Mail mit Link (Portal). Dort wählt er: mit Gästen / nur Kollegen / nur ich.
  3. Er füllt den Zusatzbeleg aus und unterschreibt am Bildschirm (Ablage wie jeder Bewirtungsbeleg, siehe mod_bewirtung).
  4. Solange ein Zusatzbeleg fehlt, ist der Abschluss (Übergabe an Habel) gesperrt.
  5. Erinnerung nach 3 Tagen, höchstens 3 Mal.

Wirksam nur für die Reisen, die in den Einstellungen eingetragen sind (Standard: 26-030). Im Testbetrieb gehen alle
Mails an die Test-Adresse (Standard: Ralf Dießlin) statt an die Reisenden.

Offen/erledigt wird immer aus den Daten berechnet (Belege + bestätigte Bewirtungen); die Tabelle
bewirtung_anforderungen merkt sich nur Mailversand, Erinnerungen und „entfällt“.
"""
from __future__ import annotations
import re
from datetime import datetime, timedelta, timezone

from mod_db import get_db, ph, is_postgres

TABELLE = "bewirtung_anforderungen"
EINST_TABELLE = "app_einstellungen"

S_REISEN = "zusatzbeleg_reisen"
S_ECHT = "zusatzbeleg_echt"
S_TESTMAIL = "zusatzbeleg_test_mail"
S_FIRMA = "firma_name"
S_AB = "zusatzbeleg_ab_beleg"          # Stichtag: Pflicht nur für Belege mit dieser Nummer oder höher (0 = alle)
STANDARD = {S_REISEN: "26-030", S_ECHT: "0", S_TESTMAIL: "", S_FIRMA: "", S_AB: "0"}

ERINNERUNG_NACH_TAGEN = 3
MAX_ERINNERUNGEN = 3
NEUER_VERSUCH_MINUTEN = 30            # nach einem Fehler beim Mailversand nicht jede Minute neu versuchen
VERPFLEGUNG_ARTEN = ("Verpflegung", "Bewirtung")


# ── Hilfen ────────────────────────────────────────────────────────────────────
def _g(r, k, i):
    return r[k] if hasattr(r, "keys") else r[i]


def _falten(s) -> str:
    s = (s or "").lower()
    for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
        s = s.replace(a, b)
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def _jetzt() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def _lies_zeit(text) -> datetime | None:
    try:
        return datetime.strptime(str(text)[:19].replace(" ", "T"), "%Y-%m-%dT%H:%M:%S")
    except Exception:
        return None


def _datum_de(iso) -> str:
    try:
        return datetime.strptime(str(iso)[:10], "%Y-%m-%d").strftime("%d.%m.%Y")
    except Exception:
        return "–"


def _betrag_de(x, w="EUR") -> str:
    if x is None:
        return "–"
    return f"{float(x):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".") + f" {w or 'EUR'}"


# ── Tabelle und Einstellungen ─────────────────────────────────────────────────
def tabelle_sichern(db=None) -> None:
    """Legt die Tabellen an, falls sie fehlen (läuft in Postgres und SQLite; ein Neustart genügt)."""
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cur = db.cursor()
        key = "SERIAL PRIMARY KEY" if is_postgres() else "INTEGER PRIMARY KEY AUTOINCREMENT"
        cur.execute(f"CREATE TABLE IF NOT EXISTS {TABELLE} ("
                    f"id {key}, beleg_id INTEGER NOT NULL UNIQUE, reise_code TEXT NOT NULL, kuerzel TEXT, "
                    f"gesendet_am TEXT, erinnert_am TEXT, anzahl INTEGER DEFAULT 0, versuch_am TEXT, "
                    f"entfaellt INTEGER DEFAULT 0, entfaellt_grund TEXT, entfaellt_von TEXT, erstellt TEXT)")
        cur.execute(f"CREATE TABLE IF NOT EXISTS {EINST_TABELLE} (schluessel TEXT PRIMARY KEY, wert TEXT)")
        db.commit(); cur.close()
    except Exception as ex:
        print(f"[Zusatzbeleg] Tabelle nicht angelegt: {ex}")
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
        cur.execute(f"SELECT schluessel, wert FROM {EINST_TABELLE} WHERE schluessel IN ({ph()},{ph()},{ph()},{ph()},{ph()})",
                    (S_REISEN, S_ECHT, S_TESTMAIL, S_FIRMA, S_AB))
        for r in cur.fetchall():
            cfg[_g(r, "schluessel", 0)] = _g(r, "wert", 1) if _g(r, "wert", 1) is not None else ""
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
    """Formularwerte prüfen. Gibt (Werte, Fehlerliste) zurück."""
    fehler = []
    roh = (form.get(S_REISEN) or "")
    teile = [t for t in re.split(r"[,;\s]+", roh.upper()) if t]
    for t in teile:
        if t != "*" and not re.fullmatch(r"[0-9A-Z][0-9A-Z-]{1,19}", t):
            fehler.append(f"„{t}“ ist kein gültiger Reisecode (Beispiel: 26-030). Alle Reisen: *")
    mail = (form.get(S_TESTMAIL) or "").strip()
    if mail and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", mail):
        fehler.append("Die Test-E-Mail-Adresse ist ungültig.")
    firma = (form.get(S_FIRMA) or "").strip()
    if len(firma) > 120:
        fehler.append("Der Firmenname ist zu lang (höchstens 120 Zeichen).")
    echt = "1" if (form.get(S_ECHT) or "") == "1" else "0"
    ab = (form.get(S_AB) or "0").strip() or "0"
    if not ab.isdigit() or len(ab) > 9:
        fehler.append("„Gilt für Belege ab Nr.“ muss eine ganze Zahl sein (0 = alle Belege).")
        ab = "0"
    return {S_REISEN: ", ".join(dict.fromkeys(teile)), S_ECHT: echt, S_TESTMAIL: mail, S_FIRMA: firma, S_AB: str(int(ab))}, fehler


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


def reisen_aus_einstellung(cfg: dict) -> list:
    return [t for t in re.split(r"[,;\s]+", (cfg.get(S_REISEN) or "").upper()) if t]


def ist_aktiv(cfg: dict, reise_code: str) -> bool:
    codes = reisen_aus_einstellung(cfg)
    return "*" in codes or (reise_code or "").upper() in codes


def echtbetrieb(cfg: dict) -> bool:
    return (cfg.get(S_ECHT) or "0") == "1"


def scharf_schalten(db=None) -> dict:
    """Echtbetrieb für alle Reisen, aber nur für Belege, die ab jetzt neu angelegt werden (Stichtag = nächste Belegnummer)."""
    eigene = db is None
    if eigene:
        db = get_db()
    try:
        cur = db.cursor()
        cur.execute("SELECT COALESCE(MAX(id),0) FROM belege")
        ab = int(cur.fetchone()[0] or 0) + 1
        cur.close()
        werte = {S_REISEN: "*", S_ECHT: "1", S_AB: str(ab)}
        einstellungen_speichern(werte, db)
        return werte
    finally:
        if eigene:
            db.close()


def naechste_beleg_nr(db) -> int:
    cur = db.cursor()
    cur.execute("SELECT COALESCE(MAX(id),0) FROM belege")
    n = int(cur.fetchone()[0] or 0) + 1
    cur.close()
    return n


def aktive_reisen_codes(db, cfg: dict) -> list:
    codes = reisen_aus_einstellung(cfg)
    if not codes:
        return []
    cur = db.cursor()
    try:
        if "*" in codes:
            cur.execute("SELECT code FROM reisen WHERE COALESCE(status,'aktiv')='aktiv' ORDER BY code")
        else:
            cur.execute(f"SELECT code FROM reisen WHERE code IN ({','.join(ph() for _ in codes)}) "
                        f"AND COALESCE(status,'aktiv')='aktiv' ORDER BY code", tuple(codes))
        return [_g(r, "code", 0) for r in cur.fetchall()]
    finally:
        cur.close()


# ── Was ist offen? ────────────────────────────────────────────────────────────
def _reisende(db, reise_code: str) -> list:
    cur = db.cursor()
    cur.execute(f"""SELECT m.kuerzel, m.klarname, m.email FROM reise_mitarbeiter rm
                    JOIN mitarbeiter m ON m.kuerzel = rm.kuerzel
                    WHERE rm.reise_code={ph()} ORDER BY m.klarname""", (reise_code,))
    out = [{"kuerzel": _g(r, "kuerzel", 0), "klarname": _g(r, "klarname", 1) or "", "email": _g(r, "email", 2) or ""}
           for r in cur.fetchall()]
    cur.close()
    return out


def _zuordnen(reisender_text: str, reisende: list) -> list:
    """Welche Reisenden kommen für den Beleg infrage? Name im Beleg gewinnt; sonst der einzige Reisende; sonst alle."""
    toks = set(_falten(reisender_text).split())
    if toks:
        punkte = [(len(toks & set(_falten(r["klarname"]).split())), r) for r in reisende]
        beste = max((p for p, _ in punkte), default=0)
        if beste:
            return [r for p, r in punkte if p == beste]
    return list(reisende)


def uebersicht(db, reise_code: str, cfg: dict | None = None) -> dict:
    """Alle Verpflegungs-/Restaurantbelege der Reise mit Status:
    erledigt (bestätigter Zusatzbeleg), entwurf (begonnen, noch nicht bestätigt), offen, entfaellt."""
    cfg = cfg or einstellungen_laden(db)
    reise_code = (reise_code or "").upper()
    P = ph()
    cur = db.cursor()
    cur.execute(f"""SELECT id, anbieter, belegdatum, betrag_brutto, waehrung, reisender, geprueft
                    FROM belege WHERE reise_code={P} AND betrag_brutto IS NOT NULL
                    AND COALESCE(belegart,'') <> 'Bewirtungsbeleg'
                    AND (transportart IN ({P},{P}) OR belegart = 'Bewirtung')
                    AND (aenderung_status IS NULL OR aenderung_status <> 'offen')
                    ORDER BY belegdatum, id""", (reise_code,) + VERPFLEGUNG_ARTEN)
    belege = cur.fetchall()
    cur.execute(f"""SELECT hauptbeleg_id, status, id FROM bewirtungen WHERE reise_code={P}
                    AND hauptbeleg_id IS NOT NULL AND status IN ('bestaetigt','entwurf')""", (reise_code,))
    zu = {}
    for r in cur.fetchall():
        h, st, wid = _g(r, "hauptbeleg_id", 0), _g(r, "status", 1), _g(r, "id", 2)
        if zu.get(h, ("", 0))[0] != "bestaetigt":
            zu[h] = (st, wid)
    try:
        cur.execute(f"""SELECT beleg_id, gesendet_am, erinnert_am, anzahl, versuch_am, entfaellt, entfaellt_grund
                        FROM {TABELLE} WHERE reise_code={P}""", (reise_code,))
        anf = {_g(r, "beleg_id", 0): r for r in cur.fetchall()}
    except Exception:
        try: db.rollback()
        except Exception: pass
        anf = {}
    cur.close()
    reisende = _reisende(db, reise_code)
    out = []
    try:
        ab_id = int(cfg.get(S_AB) or 0)
    except ValueError:
        ab_id = 0
    for b in belege:
        bid = _g(b, "id", 0)
        a = anf.get(bid)
        st_zu = zu.get(bid)
        if bid < ab_id and not (st_zu and st_zu[0] == "bestaetigt"):
            continue                              # älter als der Stichtag: keine Pflicht
        if st_zu and st_zu[0] == "bestaetigt":
            status = "erledigt"
        elif a is not None and _g(a, "entfaellt", 5):
            status = "entfaellt"
        elif st_zu:
            status = "entwurf"
        else:
            status = "offen"
        out.append({
            "id": bid, "anbieter": _g(b, "anbieter", 1) or "", "datum": str(_g(b, "belegdatum", 2) or "")[:10],
            "betrag": float(_g(b, "betrag_brutto", 3)) if _g(b, "betrag_brutto", 3) is not None else None,
            "waehrung": _g(b, "waehrung", 4) or "EUR", "reisender": _g(b, "reisender", 5) or "",
            "geprueft": bool(_g(b, "geprueft", 6)), "status": status, "bewirtung_id": (st_zu or (None, None))[1],
            "reisende": _zuordnen(_g(b, "reisender", 5) or "", reisende),
            "gesendet_am": _g(a, "gesendet_am", 1) if a is not None else None,
            "erinnert_am": _g(a, "erinnert_am", 2) if a is not None else None,
            "anzahl": int(_g(a, "anzahl", 3) or 0) if a is not None else 0,
            "versuch_am": _g(a, "versuch_am", 4) if a is not None else None,
            "grund": (_g(a, "entfaellt_grund", 6) or "") if a is not None else "",
        })
    return {"aktiv": ist_aktiv(cfg, reise_code), "belege": out, "reisende": reisende,
            "offen": [b for b in out if b["status"] in ("offen", "entwurf")]}


def offene_fuer_reise(reise_code: str, db=None) -> list:
    """Belege, für die ein Zusatzbeleg fehlt (leer, wenn die Funktion für die Reise nicht aktiv ist).
    Wird für die Abschluss-Sperre und die ToDo-Liste benutzt; Fehler führen nie zu einer Sperre."""
    eigene = db is None
    try:
        if eigene:
            db = get_db()
        cfg = einstellungen_laden(db)
        if not ist_aktiv(cfg, reise_code):
            return []
        return uebersicht(db, reise_code, cfg)["offen"]
    except Exception as ex:
        print(f"[Zusatzbeleg] Prüfung für {reise_code} nicht möglich: {ex}")
        return []
    finally:
        if eigene and db is not None:
            try: db.close()
            except Exception: pass


def offene_fuer_person(db, reise_code: str, kuerzel: str) -> list:
    cfg = einstellungen_laden(db)
    if not ist_aktiv(cfg, reise_code):
        return []
    return [b for b in uebersicht(db, reise_code, cfg)["offen"]
            if any(r["kuerzel"] == kuerzel for r in b["reisende"])]


def alle_offenen() -> list:
    """Für die ToDo-Liste: [{reise_code, titel, anzahl}] aller aktiven Reisen mit fehlenden Zusatzbelegen."""
    out = []
    try:
        db = get_db()
        try:
            cfg = einstellungen_laden(db)
            for code in aktive_reisen_codes(db, cfg):
                offen = uebersicht(db, code, cfg)["offen"]
                if offen:
                    out.append({"reise_code": code, "anzahl": len(offen)})
        finally:
            db.close()
    except Exception as ex:
        print(f"[Zusatzbeleg] ToDo nicht ermittelt: {ex}")
    return out


def sperrtext(offen: list) -> str:
    return ("Es fehlt noch der unterschriebene Zusatzbeleg (Anwesende und Anlass) zu %d Verpflegungsbeleg%s: %s."
            % (len(offen), "" if len(offen) == 1 else "en", ", ".join("#%s" % b["id"] for b in offen)))


# ── Entfällt ──────────────────────────────────────────────────────────────────
def entfaellt_setzen(db, beleg_id: int, reise_code: str, grund: str, von: str, entfaellt: bool = True) -> None:
    """Organisator markiert: für diesen Beleg wird kein Zusatzbeleg gebraucht (z. B. kein Restaurant). Commit macht der Aufrufer."""
    P = ph()
    cur = db.cursor()
    cur.execute(f"""INSERT INTO {TABELLE} (beleg_id, reise_code, erstellt) VALUES ({P},{P},{P})
                    ON CONFLICT (beleg_id) DO NOTHING""", (beleg_id, reise_code.upper(), _iso(_jetzt())))
    cur.execute(f"UPDATE {TABELLE} SET entfaellt={P}, entfaellt_grund={P}, entfaellt_von={P} WHERE beleg_id={P}",
                (1 if entfaellt else 0, (grund or "").strip()[:300] if entfaellt else None, von if entfaellt else None, beleg_id))
    cur.close()


# ── Mail ──────────────────────────────────────────────────────────────────────
def test_empfaenger(db, cfg: dict) -> str:
    """Test-Adresse: Einstellung, sonst die E-Mail von Ralf Dießlin aus den Mitarbeitern."""
    if (cfg.get(S_TESTMAIL) or "").strip():
        return cfg[S_TESTMAIL].strip()
    cur = db.cursor()
    cur.execute("SELECT klarname, email FROM mitarbeiter")
    for r in cur.fetchall():
        f = _falten(_g(r, "klarname", 0))
        if "ralf" in f.split() and ("diesslin" in f.split() or "dieslin" in f.split()) and _g(r, "email", 1):
            cur.close()
            return _g(r, "email", 1)
    cur.close()
    return ""


def mail_inhalt(klarname: str, reise: dict, items: list, links: dict, liste_link: str, erinnerung: bool,
                test_hinweis: str = "") -> tuple[str, str]:
    """Betreff und Text. items: Belege; links: {beleg_id: URL}."""
    betreff = f"Reise {reise['code']}: Zusatzbeleg zur Verpflegung bitte ausfüllen"
    if erinnerung:
        betreff = "Erinnerung: " + betreff
    zeilen = "\n".join(
        f"• {_datum_de(b['datum'])} · {b['anbieter'] or 'Beleg'} · {_betrag_de(b['betrag'], b['waehrung'])}\n  {links[b['id']]}"
        for b in items)
    n = len(items)
    text = (f"{test_hinweis}Hallo {klarname},\n\n"
            f"zur Reise {reise['code']} ({reise['titel']}) brauchen wir zu jedem Restaurant- und Verpflegungsbeleg einen kurzen, "
            f"unterschriebenen Zusatzbeleg: wer dabei war und aus welchem Grund. Das ist steuerlich vorgeschrieben "
            f"(§ 4 Abs. 5 EStG) und dauert etwa zwei Minuten am Handy.\n\n"
            f"Offen ({n}):\n{zeilen}\n\n"
            f"Alle offenen auf einen Blick: {liste_link}\n\n"
            f"Bitte möglichst noch am selben Tag ausfüllen, solange du dich genau erinnerst. "
            f"Ohne Zusatzbeleg kann die Reise nicht abgeschlossen werden.\n\n"
            f"Viele Grüße\nHerrhammer Reisekosten")
    return betreff, text


def lauf(reise_code: str | None = None, sofort: bool = False) -> dict:
    """Prüft die aktiven Reisen und schickt fällige Mails (neu / Erinnerung). Läuft im Minuten-Cron mit.
    sofort=True (Knopf): alle offenen Belege dieser Reise jetzt senden, unabhängig von Prüfung und Wartezeit."""
    import mod_portal
    import mod_mail
    erg = {"gesendet": 0, "mails": [], "fehler": []}
    db = get_db()
    try:
        cfg = einstellungen_laden(db)
        codes = ([reise_code.upper()] if reise_code and ist_aktiv(cfg, reise_code) else
                 ([] if reise_code else aktive_reisen_codes(db, cfg)))
        if not codes:
            return erg
        echt = echtbetrieb(cfg)
        test_adr = "" if echt else test_empfaenger(db, cfg)
        jetzt = _jetzt()
        for code in codes:
            ue = uebersicht(db, code, cfg)
            offen = ue["offen"]
            if not offen:
                continue
            cur = db.cursor()
            cur.execute(f"SELECT titel FROM reisen WHERE code={ph()}", (code,))
            r = cur.fetchone(); cur.close()
            reise = {"code": code, "titel": (_g(r, "titel", 0) if r else "") or ""}

            # Wer bekommt was? Fällig: noch nie gesendet (und Beleg geprüft) oder Erinnerung nach 3 Tagen.
            je_person: dict = {}
            faellig_personen: dict = {}
            erinnerung_person: dict = {}
            for b in offen:
                for p in b["reisende"]:
                    je_person.setdefault(p["kuerzel"], (p, []))[1].append(b)
                if b["gesendet_am"]:
                    letzte = max(filter(None, (_lies_zeit(b["gesendet_am"]), _lies_zeit(b["erinnert_am"]))), default=None)
                    due = (sofort or (b["anzahl"] < MAX_ERINNERUNGEN and letzte
                                      and jetzt - letzte >= timedelta(days=ERINNERUNG_NACH_TAGEN)))
                    erinnerung = True
                else:
                    versuch = _lies_zeit(b["versuch_am"])
                    wartet = (not sofort and versuch and jetzt - versuch < timedelta(minutes=NEUER_VERSUCH_MINUTEN))
                    due = (sofort or b["geprueft"]) and not wartet
                    erinnerung = False
                if due:
                    for p in b["reisende"]:
                        faellig_personen[p["kuerzel"]] = True
                        erinnerung_person[p["kuerzel"]] = erinnerung_person.get(p["kuerzel"], True) and erinnerung

            for kuerzel in faellig_personen:
                person, items = je_person[kuerzel]
                ziel = test_adr if not echt else person["email"]
                if not ziel:
                    erg["fehler"].append(f"{code}/{kuerzel}: " + ("Test-Empfänger fehlt (Einstellungen › Zusatzbelege)"
                                                                  if not echt else "keine E-Mail-Adresse hinterlegt"))
                    continue
                if echt:
                    import mod_einwilligung as einw
                    grund = einw.sperre(kuerzel, person["email"], db)
                    if grund:
                        erg["fehler"].append(f"{code}/{kuerzel}: {grund}")
                        continue
                basis = mod_portal.basis_url()
                if not basis:
                    erg["fehler"].append(f"{code}/{kuerzel}: PORTAL_BASE_URL fehlt – ohne Adresse kann kein Link gebaut werden")
                    continue
                token = mod_portal.zugang_holen_oder_erstellen(code, kuerzel)
                links = {b["id"]: f"{basis}/portal/{token}/zusatz/{b['id']}" for b in items}
                hinweis = ("" if echt else
                           f"TESTMAIL – im Echtbetrieb ginge diese Mail an {person['klarname']} ({person['email'] or 'ohne Adresse'}).\n\n")
                betreff, text = mail_inhalt(person["klarname"], reise, items, links, f"{basis}/portal/{token}/zusatz",
                                            erinnerung_person.get(kuerzel, False), hinweis)
                if not echt:
                    betreff = f"[TEST für {person['klarname']}] " + betreff
                # Versuch merken, damit ein Fehler nicht jede Minute neu probiert wird
                _anforderung_vermerken(db, items, code, kuerzel, versuch=jetzt)
                db.commit()
                res = mod_mail.sende_mail(ziel, betreff, text)
                if res.get("ok"):
                    _anforderung_vermerken(db, items, code, kuerzel, gesendet=jetzt)
                    db.commit()
                    erg["gesendet"] += 1
                    erg["mails"].append({"reise": code, "an": ziel, "belege": [b["id"] for b in items]})
                else:
                    erg["fehler"].append(f"{code}/{kuerzel}: {res.get('fehler')}")
    except Exception as ex:
        try: db.rollback()
        except Exception: pass
        erg["fehler"].append(str(ex))
    finally:
        db.close()
    return erg


def _anforderung_vermerken(db, items: list, reise_code: str, kuerzel: str, versuch=None, gesendet=None) -> None:
    P = ph()
    cur = db.cursor()
    for b in items:
        cur.execute(f"""INSERT INTO {TABELLE} (beleg_id, reise_code, kuerzel, erstellt) VALUES ({P},{P},{P},{P})
                        ON CONFLICT (beleg_id) DO NOTHING""", (b["id"], reise_code, kuerzel, _iso(_jetzt())))
        if versuch is not None:
            cur.execute(f"UPDATE {TABELLE} SET versuch_am={P} WHERE beleg_id={P}", (_iso(versuch), b["id"]))
        if gesendet is not None:
            if b["gesendet_am"]:
                cur.execute(f"UPDATE {TABELLE} SET erinnert_am={P}, anzahl=COALESCE(anzahl,0)+1 WHERE beleg_id={P}",
                            (_iso(gesendet), b["id"]))
            else:
                cur.execute(f"UPDATE {TABELLE} SET gesendet_am={P}, kuerzel={P} WHERE beleg_id={P}",
                            (_iso(gesendet), kuerzel, b["id"]))
    cur.close()
