"""
mod_mail.py – IMAP Mail-Import + SMTP-Versand (DMS-Archivierung)
"""
from __future__ import annotations
import imaplib, smtplib, socket, ssl, threading, time, email as _email_mod, re, json, os
from email.header import decode_header as _decode_header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication

IMAP_HOST = os.getenv("IMAP_HOST", "")
IMAP_USER = os.getenv("IMAP_USER", "")
IMAP_PASS = os.getenv("IMAP_PASS", "")

SMTP_HOST = os.getenv("SMTP_HOST", "")
SMTP_PORT = int(os.getenv("SMTP_PORT", "465") or "465")
SMTP_USER = os.getenv("SMTP_USER", "") or IMAP_USER
SMTP_PASS = os.getenv("SMTP_PASS", "") or IMAP_PASS
DMS_EMAIL_TO = os.getenv("DMS_EMAIL_TO", "")
SMTP_TIMEOUT = int(os.getenv("SMTP_TIMEOUT", "30") or "30")      # Wartezeit beim Senden (große Anhänge)
SMTP_VERBINDUNG_TIMEOUT = 15                                      # Wartezeit für Verbindungsaufbau und Anmeldung
IMAP_TIMEOUT = 30                                                 # Wartezeit je Schritt beim Mailserver (IMAP); danach Abbruch statt Hängen

from mod_db import get_db, ph, is_postgres


# ── Mail-ID eines Belegs (v3.68) ──────────────────────────────────────────────
# Früher wurde die Message-ID einer Mail OHNE Anhang als „MAIL:<id>“ in das Feld buchungscode des Belegs geschrieben
# und überschrieb dabei den echten Buchungs-/Reservierungscode (z. B. Viva). Jetzt hat sie eine eigene Spalte (mail_id);
# der Buchungscode bleibt unberührt. Alte Belege werden beim Start einmalig repariert (mail_codes_reparieren).
MAIL_PRAEFIX = "MAIL:"


def ist_mail_kennung(code) -> bool:
    """True, wenn der Wert keine echte Buchungsnummer, sondern die alte interne Mail-Kennung ist."""
    return str(code or "").strip().upper().startswith(MAIL_PRAEFIX)


def mail_id_spalte_sichern() -> None:
    """Legt belege.mail_id an, falls sie fehlt (ein Neustart genügt, /init ist nicht nötig)."""
    try:
        db = get_db(); cur = db.cursor()
        if is_postgres():
            cur.execute("ALTER TABLE belege ADD COLUMN IF NOT EXISTS mail_id TEXT")
        else:
            cur.execute("PRAGMA table_info(belege)")
            if "mail_id" not in {(r["name"] if hasattr(r, "keys") else r[1]) for r in cur.fetchall()}:
                cur.execute("ALTER TABLE belege ADD COLUMN mail_id TEXT")
        db.commit(); cur.close(); db.close()
    except Exception as ex:
        print(f"[Startup] Spalte belege.mail_id nicht angelegt (bitte /init aufrufen): {ex}")


def mail_bereits_verarbeitet(msg_id: str) -> bool:
    """Duplikat-Check einer Mail: neue Spalte mail_id, zusätzlich die alte Schreibweise im Feld buchungscode."""
    msg_id = (msg_id or "").strip()[:80]
    if not msg_id:
        return False
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        try:
            cur.execute(f"SELECT id FROM belege WHERE mail_id={P} OR buchungscode={P}", (msg_id, MAIL_PRAEFIX + msg_id))
        except Exception:                       # Spalte mail_id fehlt noch (Start/Init nicht gelaufen): alter Weg
            db.rollback()
            cur.execute(f"SELECT id FROM belege WHERE buchungscode={P}", (MAIL_PRAEFIX + msg_id,))
        return cur.fetchone() is not None
    finally:
        cur.close(); db.close()


def mail_id_speichern(beleg_id, msg_id: str) -> None:
    """Merkt die Message-ID am Beleg (für den Duplikat-Check künftiger Weiterleitungen). Der Buchungscode bleibt unberührt."""
    msg_id = (msg_id or "").strip()[:80]
    if not msg_id or not beleg_id:
        return
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"UPDATE belege SET mail_id={P} WHERE id={P}", (msg_id, beleg_id))
        db.commit()
    except Exception:
        db.rollback()
        print("[Mail] mail_id konnte nicht gespeichert werden (Spalte fehlt – Neustart/Init nötig)")
    finally:
        cur.close(); db.close()


def mail_codes_reparieren() -> int:
    """Einmalig beim Start: Belege mit „MAIL:…“ im Buchungscode bekommen ihren echten Code zurück (aus den gespeicherten
    KI-Daten) und die Mail-Kennung wandert in die Spalte mail_id. Ist kein echter Code gespeichert, bleibt das Feld leer.
    Läuft gefahrlos mehrfach (ändert nur Zeilen, die noch „MAIL:…“ enthalten). Rückgabe: Anzahl reparierter Belege."""
    P = ph()
    db = get_db(); cur = db.cursor()
    n = 0
    try:
        cur.execute("SELECT id, buchungscode, ki_json FROM belege WHERE buchungscode LIKE 'MAIL:%'")
        zeilen = cur.fetchall()
        for z in zeilen:
            bid = z["id"] if hasattr(z, "keys") else z[0]
            alt = (z["buchungscode"] if hasattr(z, "keys") else z[1]) or ""
            ki_str = (z["ki_json"] if hasattr(z, "keys") else z[2]) or ""
            try:
                echt = str((json.loads(ki_str) or {}).get("buchungscode") or "").strip()
            except Exception:
                echt = ""
            if ist_mail_kennung(echt):
                echt = ""
            cur.execute(f"UPDATE belege SET mail_id={P}, buchungscode={P} WHERE id={P}",
                        (alt.strip()[len(MAIL_PRAEFIX):][:80], echt or None, bid))
            n += 1
        db.commit()
    except Exception as ex:
        try: db.rollback()
        except Exception: pass
        print(f"[Startup] Mail-Kennungen nicht repariert: {ex}")
        return 0
    finally:
        cur.close(); db.close()
    return n


# ── Verschlüsselte Verbindung zum Mailserver (IMAP und SMTP) ───────────────────
# imaplib und smtplib prüfen von sich aus NICHTS (kein Zertifikat, kein Servername). Wer sich zwischen App und Mailserver
# schaltet, könnte das Postfach-Passwort mitlesen. Deshalb bekommen beide einen prüfenden Kontext (wie ein Browser).
# Notausgang: Einstellung MAIL_TLS_PRUEFEN=0, falls der Mailserver ein ungültiges Zertifikat hat.
def tls_pruefen_aktiv() -> bool:
    return os.getenv("MAIL_TLS_PRUEFEN", "1").strip().lower() not in ("0", "nein", "false", "aus", "off")


def _tls_kontext(pruefen: bool | None = None) -> ssl.SSLContext:
    """TLS-Kontext für IMAP/SMTP. pruefen=None: nach Einstellung MAIL_TLS_PRUEFEN (Standard: prüfen)."""
    if pruefen is None:
        pruefen = tls_pruefen_aktiv()
    if not pruefen:
        return ssl._create_unverified_context()
    try:
        import certifi                                        # dieselbe, gepflegte Zertifikatsliste wie bei httpx/boto3
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


def _tls_hinweis(e: Exception) -> str:
    """Zusatz für die Fehlermeldung, wenn das Zertifikat des Mailservers abgelehnt wurde, sonst leer."""
    if isinstance(e, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(e):
        return (" – Das Zertifikat des Mailservers ist nicht gültig oder passt nicht zum eingestellten Servernamen. "
                "Servernamen (IMAP_HOST / SMTP_HOST) prüfen. Nur zur Überbrückung in Render MAIL_TLS_PRUEFEN=0 eintragen.")
    return ""


def _tls_test(host: str, port: int, timeout: float = 6.0) -> tuple:
    """(ok, Text) – prüft das Zertifikat des Servers (streng, unabhängig von MAIL_TLS_PRUEFEN), ohne Anmeldung.
    Nur für Ports mit sofortiger Verschlüsselung (IMAP 993, SMTP 465)."""
    try:
        with socket.create_connection((host, port), timeout=timeout) as roh:
            with _tls_kontext(True).wrap_socket(roh, server_hostname=host) as t:
                return True, "gültig (%s)" % t.version()
    except ssl.SSLCertVerificationError as e:
        return False, "Zertifikat wird nicht akzeptiert: %s" % (getattr(e, "verify_message", None) or e)
    except Exception as e:
        return False, "%s: %s" % (type(e).__name__, e)
from mod_beleg import beleg_verarbeiten, get_s3, s3_download, lade_ma_daten
from mod_anon import anonymisieren


def _kalender_nachricht(text: str, ics: str, methode: str) -> MIMEMultipart:
    """Outlook-/Exchange-taugliche Einladung (wie Google Kalender sie sendet):
    mixed[ alternative[ text/plain, text/calendar;method=… ], invite.ics ]."""
    msg = MIMEMultipart("mixed")
    alt = MIMEMultipart("alternative")
    alt.attach(MIMEText(text, "plain", "utf-8"))
    kal = MIMEText(ics, "calendar", "utf-8")
    kal.replace_header("Content-Type", 'text/calendar; charset="UTF-8"; method=%s' % methode)
    alt.attach(kal)
    msg.attach(alt)
    anhang = MIMEApplication(ics.encode("utf-8"), "ics", Name="invite.ics")
    anhang["Content-Disposition"] = 'attachment; filename="invite.ics"'
    msg.attach(anhang)
    return msg


def _absender_domain() -> str:
    """Domain der Absenderadresse (für die Message-ID); Ersatz, falls SMTP_USER keine Adresse ist."""
    return SMTP_USER.split("@", 1)[1] if "@" in (SMTP_USER or "") else "reisekosten.herrhammer"


def smtp_fehlende() -> list:
    """Namen der Einstellungen (Render → Environment), die für den Mailversand noch fehlen."""
    fehlt = []
    if not SMTP_HOST:
        fehlt.append("SMTP_HOST")
    if not SMTP_USER:
        fehlt.append("SMTP_USER (oder ersatzweise IMAP_USER)")
    if not SMTP_PASS:
        fehlt.append("SMTP_PASS (oder ersatzweise IMAP_PASS)")
    return fehlt


def _ist_verbindungsfehler(e: Exception) -> bool:
    """True, wenn der Mailserver gar nicht erreicht wurde (Zeitüberschreitung, Abbruch, DNS) –
    dann ist es sinnlos, weitere Mails im selben Lauf zu versuchen."""
    return isinstance(e, (socket.timeout, TimeoutError, ConnectionError, socket.gaierror, ssl.SSLError,
                          smtplib.SMTPServerDisconnected, smtplib.SMTPConnectError))


def _tcp_test(host: str, port: int, timeout: float = 6.0) -> tuple:
    """(ok, Text) – reiner Verbindungstest ohne Anmeldung."""
    t0 = time.time()
    try:
        ips = sorted({x[4][0] for x in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)})
    except Exception as e:
        return False, "Servername nicht auflösbar (%s)" % e
    try:
        with socket.create_connection((host, port), timeout=timeout):
            pass
        return True, "erreichbar (%d ms, %s)" % (int((time.time() - t0) * 1000), ips[0])
    except Exception as e:
        return False, "keine Verbindung nach %d s: %s (%s)" % (int(time.time() - t0), e or type(e).__name__, ips[0])


def _login_test() -> tuple:
    """(ok, Text) – Verbindung, Verschlüsselung und Anmeldung am eingestellten Postausgang, ohne Mail zu senden."""
    server = None
    try:
        server = _verbinden()
        return True, "Anmeldung erfolgreich"
    except Exception as e:
        return False, "%s: %s" % (type(e).__name__, e)
    finally:
        if server is not None:
            try:
                server.quit()
            except Exception:
                try:
                    server.close()
                except Exception:
                    pass


def smtp_diagnose() -> dict:
    """Prüft schrittweise, wo der Mailversand scheitert. Sendet nichts.
    Liefert {'zeilen': [(status, text)], 'fazit': [text]} – status: ok, fehler, warn, info."""
    from concurrent.futures import ThreadPoolExecutor
    zeilen, fazit = [], []
    z = lambda status, text: zeilen.append((status, text))
    z("info", "Einstellung: SMTP_HOST = %s · SMTP_PORT = %s" % (SMTP_HOST or "(leer)", SMTP_PORT))
    if not SMTP_USER:
        z("fehler", "Anmeldename (SMTP_USER / IMAP_USER) fehlt")
    elif "@" in SMTP_USER:
        z("ok", "Anmeldename ist eine volle E-Mail-Adresse: %s" % SMTP_USER)
    else:
        z("warn", "Anmeldename „%s“ ist keine E-Mail-Adresse. Er dient auch als Absender – UDAG verlangt dafür "
                  "eine volle Adresse." % SMTP_USER)
    z("ok" if SMTP_PASS else "fehler", "Passwort ist gesetzt" if SMTP_PASS else "Passwort (SMTP_PASS / IMAP_PASS) fehlt")

    hosts = []
    for h in (SMTP_HOST, "smtp.udag.de", "smtps.udag.de"):
        if h and h not in hosts:
            hosts.append(h)
    ziele = [(h, p) for h in hosts for p in (465, 587)]
    if IMAP_HOST:
        ziele.append((IMAP_HOST, 993))                        # Vergleich: dieser Weg funktioniert (Mail-Import)
    with ThreadPoolExecutor(max_workers=max(1, len(ziele))) as ex:
        ergebnisse = list(ex.map(lambda t: _tcp_test(t[0], t[1]), ziele))
    smtp_ok, imap_ok = [], None
    for (h, p), (ok, txt) in zip(ziele, ergebnisse):
        name = "Mail-Eingang (Vergleich) %s:%d" % (h, p) if p == 993 else "Postausgang %s:%d" % (h, p)
        z("ok" if ok else "fehler", "%s – %s" % (name, txt))
        if p == 993:
            imap_ok = ok
        elif ok:
            smtp_ok.append((h, p))

    if imap_ok:
        ok, txt = _tls_test(IMAP_HOST, 993)
        z("ok" if ok else "fehler", "Zertifikat Mail-Eingang %s:993 – %s" % (IMAP_HOST, txt))
        if not ok:
            fazit.append("Das Zertifikat des Mail-Eingangs wird nicht akzeptiert. Seit Version 3.54 prüft die App es. "
                         "Servernamen (IMAP_HOST) prüfen; nur zur Überbrückung MAIL_TLS_PRUEFEN=0 setzen.")
    if SMTP_HOST and SMTP_USER and SMTP_PASS and (SMTP_HOST, SMTP_PORT) in smtp_ok:
        ok, txt = _login_test()
        z("ok" if ok else "fehler", "Anmeldung an %s:%d – %s" % (SMTP_HOST, SMTP_PORT, txt))
        if ok:
            fazit.append("Verbindung und Anmeldung funktionieren. Fehlt noch etwas, liegt es an der Absenderadresse "
                         "(siehe oben) oder an einzelnen Mails.")
        else:
            fazit.append("Der Server ist erreichbar, aber die Anmeldung scheitert. Prüfen Sie SMTP_USER (volle E-Mail-Adresse) "
                         "und SMTP_PASS.")
    elif smtp_ok:
        h, p = smtp_ok[0]
        fazit.append("Erreichbar ist %s:%d. Stellen Sie SMTP_HOST auf %s und SMTP_PORT auf %d." % (h, p, h, p))
    elif ziele:
        if imap_ok:
            fazit.append("Alle Postausgänge sind von hier aus nicht erreichbar, der Mail-Eingang (993) aber schon. "
                         "Das spricht dafür, dass der Hoster (z. B. Render beim kostenlosen Web Service) die "
                         "Versandports 465 und 587 sperrt. Lösung: bezahlte Instanz oder Versand über einen "
                         "Mail-Dienst mit Web-Schnittstelle.")
        else:
            fazit.append("Kein Server ist erreichbar, auch der Mail-Eingang nicht. Bitte Servernamen und Netzwerk prüfen.")
    return {"zeilen": zeilen, "fazit": fazit}


# ── Versand über EINE Verbindung für mehrere Mails (Sitzung) ───────────────────
_SITZUNG = threading.local()


def _verbinden():
    """Neue, angemeldete SMTP-Verbindung."""
    ctx = _tls_kontext()
    server = None
    try:
        if SMTP_PORT == 465:
            server = smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=SMTP_VERBINDUNG_TIMEOUT, context=ctx)
        else:
            server = smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=SMTP_VERBINDUNG_TIMEOUT)
            server.starttls(context=ctx)
        server.login(SMTP_USER, SMTP_PASS)
        try:
            server.sock.settimeout(SMTP_TIMEOUT)             # ab jetzt längere Wartezeit fürs Senden
        except Exception:
            pass
    except Exception as e:
        _schliessen(server)
        if isinstance(e, ssl.SSLCertVerificationError):
            raise ssl.SSLError("%s%s" % (e, _tls_hinweis(e))) from e
        raise
    return server


def _schliessen(server) -> None:
    if server is None:
        return
    try:
        server.quit()
    except Exception:
        try:
            server.close()
        except Exception:
            pass


class smtp_sitzung:
    """with smtp_sitzung(): ...  – alle Mails im Block laufen über eine einzige Verbindung (eine Anmeldung statt
    einer je Mail; manche Anbieter bremsen viele Anmeldungen kurz hintereinander)."""
    def __enter__(self):
        _SITZUNG.aktiv, _SITZUNG.verbindung = True, None
        return self

    def __exit__(self, *exc):
        _schliessen(getattr(_SITZUNG, "verbindung", None))
        _SITZUNG.aktiv, _SITZUNG.verbindung = False, None
        return False


def _versenden(empfaenger: str, nachricht: str) -> None:
    """Sendet eine Nachricht. Bricht die Verbindung ab, wird einmal mit einer neuen Verbindung wiederholt."""
    in_sitzung = bool(getattr(_SITZUNG, "aktiv", False))
    for versuch in (0, 1):
        server = getattr(_SITZUNG, "verbindung", None) if in_sitzung else None
        try:
            if server is None:
                server = _verbinden()
                if in_sitzung:
                    _SITZUNG.verbindung = server
            server.sendmail(SMTP_USER, [empfaenger], nachricht)
            if not in_sitzung:
                _schliessen(server)
            return
        except Exception as e:
            _schliessen(server)                              # Verbindung ist unbrauchbar oder soll nicht bleiben
            if in_sitzung:
                _SITZUNG.verbindung = None
            if versuch == 0 and _ist_verbindungsfehler(e):
                time.sleep(1.0)
                continue
            raise


def sende_mail(empfaenger: str, betreff: str, text: str,
                anhang_bytes: bytes | None = None, anhang_name: str | None = None,
                anhaenge: list | None = None,
                ics: str | None = None, ics_methode: str = "REQUEST") -> dict:
    """
    Generischer SMTP-Versand (Text-Mail, optional mit Anhängen).
    anhaenge: Liste von (bytes, dateiname)-Tupeln für mehrere Anhänge.
    anhang_bytes/anhang_name: Abkürzung für genau einen Anhang (Rückwärtskompatibilität).
    ics: iCalendar-Text -> Mail wird als Kalendereinladung gesendet (ics_methode: REQUEST oder CANCEL).
    Benötigt SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASS als Umgebungsvariablen.
    """
    fehlt = smtp_fehlende()
    if fehlt:
        return {"fehler": "SMTP nicht konfiguriert – es fehlt: " + ", ".join(fehlt)}
    try:
        alle_anhaenge = list(anhaenge or [])
        if anhang_bytes is not None:
            alle_anhaenge.append((anhang_bytes, anhang_name or "anhang.pdf"))

        if ics:
            from email.utils import formatdate, make_msgid
            msg = _kalender_nachricht(text, ics, ics_methode)
            msg["Date"] = formatdate(localtime=False)
            msg["Message-ID"] = make_msgid(domain="reisekosten.herrhammer")
        else:
            from email.utils import formatdate, make_msgid
            msg = MIMEMultipart()
            msg.attach(MIMEText(text, "plain", "utf-8"))
            # Datum und eindeutige Message-ID gehören in jede Mail. Ohne sie können Empfänger-Server gleiche Mails
            # (z. B. ein erneut gesendeter Portal-Link) als Doppelte verwerfen oder in den Spam sortieren.
            msg["Date"] = formatdate(usegmt=True)
            msg["Message-ID"] = make_msgid(domain=_absender_domain())
        msg["From"] = SMTP_USER
        msg["To"] = empfaenger
        msg["Subject"] = betreff
        # Automatisch erzeugte Mail: Abwesenheits-Systeme sollen nicht darauf antworten (RFC 3834; Exchange/Outlook).
        msg["Auto-Submitted"] = "auto-generated"
        msg["X-Auto-Response-Suppress"] = "OOF, AutoReply"

        for daten, name in alle_anhaenge:
            part = MIMEApplication(daten, Name=name or "anhang.pdf")
            part["Content-Disposition"] = f'attachment; filename="{name or "anhang.pdf"}"'
            msg.attach(part)

        _versenden(empfaenger, msg.as_string())
        return {"ok": True}
    except Exception as e:
        return {"fehler": str(e), "verbindung": _ist_verbindungsfehler(e)}


def dms_konfiguriert() -> bool:
    return bool(SMTP_HOST and SMTP_USER and SMTP_PASS and DMS_EMAIL_TO)


def sende_dms_mail(betreff: str, text: str, anhang_bytes: bytes, anhang_name: str,
                    weitere_anhaenge: list | None = None) -> dict:
    """Verschickt einen (oder mehrere verknüpfte) Beleg(e) per E-Mail an Habel (DMS_EMAIL_TO)."""
    if not dms_konfiguriert():
        fehlt = smtp_fehlende() + ([] if DMS_EMAIL_TO else ["DMS_EMAIL_TO"])
        return {"fehler": "DMS-Mailversand nicht konfiguriert – es fehlt: " + ", ".join(fehlt)}
    anhaenge = [(anhang_bytes, anhang_name)] + list(weitere_anhaenge or [])
    return sende_mail(DMS_EMAIL_TO, betreff, text, anhaenge=anhaenge)


def decode_mime_header(val: str) -> str:
    """Dekodiert MIME-kodierten Mail-Header."""
    if not val: return ""
    parts = _decode_header(val)
    result = []
    for part, enc in parts:
        if isinstance(part, bytes):
            result.append(part.decode(enc or "utf-8", errors="ignore"))
        else:
            result.append(str(part))
    return "".join(result)

_ENDUNG_ZU_TYP = {".pdf": "application/pdf", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png",
                  ".heic": "image/heic", ".heif": "image/heic", ".webp": "image/webp", ".xml": "application/xml",
                  ".tif": "image/tiff", ".tiff": "image/tiff"}
_TYP_ZU_ENDUNG = {"application/pdf": ".pdf", "image/jpeg": ".jpg", "image/png": ".png",
                  "image/heic": ".heic", "image/webp": ".webp", "application/xml": ".xml", "image/tiff": ".tif"}


def _anhang_typ(payload: bytes, fn: str, ct: str):
    """Erkennt, ob ein MIME-Teil ein Beleg-Anhang ist, und gibt den MIME-Typ zurück (sonst None).
    Maßgeblich ist der INHALT (PDF/JPG/PNG/WEBP/HEIC/TIF erkennt man an den ersten Bytes), erst danach die
    Dateiendung. Der von der Mail angegebene Typ zählt nicht: Handy-Apps und Weiterleitungen schreiben
    dort oft nur "application/octet-stream"."""
    if payload[:1024].find(b"%PDF") >= 0:
        return "application/pdf"
    if payload[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if payload[:4] == b"\x89PNG":
        return "image/png"
    if payload[:4] == b"RIFF" and payload[8:12] == b"WEBP":
        return "image/webp"
    if payload[:4] in (b"II*\x00", b"MM\x00*"):
        return "image/tiff"
    if payload[4:8] == b"ftyp" and payload[8:12] in (b"heic", b"heix", b"hevc", b"mif1", b"msf1", b"heif"):
        return "image/heic"
    endung = os.path.splitext((fn or "").lower().strip())[1]
    return _ENDUNG_ZU_TYP.get(endung)


def mail_teile_uebersicht(msg) -> list:
    """Alle MIME-Teile einer Mail als (Typ, Dateiname, Anzeige, Größe in Bytes) – zur Fehlersuche."""
    out = []
    for part in msg.walk():
        if part.is_multipart():
            continue
        fn = part.get_filename()
        cd = str(part.get("Content-Disposition") or "").split(";")[0].strip().lower() or "-"
        if part.get("Content-ID") and cd == "-":
            cd = "cid"
        out.append((part.get_content_type(), decode_mime_header(fn).strip() if fn else "", cd,
                    len(part.get_payload(decode=True) or b"")))
    return out


def mail_body_text(msg) -> tuple:
    """
    Extrahiert Text-Body und Anhänge aus einer Mail.
    Gibt (body_text, [(filename, bytes, content_type)]) zurück.
    """
    body = ""
    html_body = ""
    attachments = []

    if msg.is_multipart():
        for part in msg.walk():
            if part.is_multipart():
                continue          # Container (auch eine als Anhang weitergeleitete Mail): walk() besucht die Teile darin selbst
            ct = part.get_content_type()
            cd = str(part.get("Content-Disposition") or "")
            content_id = part.get("Content-ID")
            fn = part.get_filename()
            payload = part.get_payload(decode=True)
            if not payload: continue
            fn = decode_mime_header(fn).strip() if fn else ""

            if fn or not ct.startswith("text/"):
                typ = _anhang_typ(payload, fn, ct)
                if typ is None:
                    continue      # kein Beleg (z.B. .ics, .vcf, .gif, Signatur-Grafiken anderer Art)
                # WICHTIG: In HTML-Mails eingebettete BILDER (Logos, Icons,
                # Deko-Grafiken, Tracking-Pixel) kommen technisch auch als
                # MIME-Teil MIT Dateinamen daher (oft generisch wie
                # "image001.png") – erkennbar an Content-Disposition: inline
                # und/oder einer Content-ID (für <img src="cid:..."> im HTML).
                # ABER: Handy-Mail-Apps markieren beim direkten "Foto teilen
                # -> Mail" ein einzelnes angehängtes FOTO oft GENAUSO als
                # inline mit Content-ID (damit es direkt in der Mail
                # angezeigt wird) – dieselben technischen Merkmale wie ein
                # kleines Deko-Logo! Nur an Content-Disposition/Content-ID
                # festzumachen würde also auch echte Fotos verwerfen.
                # Deshalb zusätzlich die Dateigröße heranziehen: echte Logos/
                # Icons/Tracking-Pixel sind fast immer winzig (wenige KB),
                # eine echte Handyfoto-Aufnahme praktisch nie unter ~40 KB.
                # NUR FÜR BILDER: Ein PDF (oder eine XML-Rechnung) ist nie ein Logo.
                # Weitergeleitete Rechnungen (v.a. vom Handy) sind oft "inline"
                # markiert und klein – die wurden früher fälschlich verworfen.
                ist_bild = typ.startswith("image/")
                ist_inline = cd.lower().startswith("inline") or bool(content_id)
                if ist_bild and ist_inline and len(payload) < 40_000:
                    continue
                if ist_bild and not fn and ist_inline:
                    continue      # unbenanntes eingebettetes Bild = Deko
                name = fn or "anhang"
                if os.path.splitext(name.lower())[1] not in _ENDUNG_ZU_TYP:
                    name += _TYP_ZU_ENDUNG[typ]
                attachments.append((name, payload, typ))
            elif ct == "text/plain" and not body:
                body = payload.decode(errors="ignore")
            elif ct == "text/html" and not html_body:
                html_body = payload.decode(errors="ignore")
    else:
        payload = msg.get_payload(decode=True)
        if payload:
            ct = msg.get_content_type()
            if ct == "text/html":
                html_body = payload.decode(errors="ignore")
            else:
                body = payload.decode(errors="ignore")

    # HTML zu Text wenn kein Plain-Text vorhanden
    if not body and html_body:
        import html as _html
        t = _html.unescape(html_body)
        t = re.sub(r"<style[^>]*>.*?</style>", " ", t, flags=re.DOTALL|re.IGNORECASE)
        t = re.sub(r"<br\s*/?>", "\n", t, flags=re.IGNORECASE)
        t = re.sub(r"<[^>]+>", " ", t)
        t = re.sub(r"[ \t]+", " ", t)
        t = re.sub(r"\n{3,}", "\n\n", t)
        body = t.strip()

    return body[:50000], attachments

# ── Mails, die nie ein Beleg sind ─────────────────────────────────────────────
# Die App verschickt Kalendereinladungen (Organisator = Reisekosten-Postfach). Nimmt ein Reisender sie an, schickt sein
# Kalender („Accepted: …“) eine Antwort an genau dieses Postfach. Ohne Filter würde daraus ein „Beleg“ samt KI-Analyse.
_KAL_METHODEN = ("REPLY", "COUNTER", "DECLINECOUNTER")
_KAL_PARTSTAT = {"ACCEPTED": "angenommen", "DECLINED": "abgelehnt", "TENTATIVE": "vorläufig", "DELEGATED": "weitergeleitet"}
_KAL_BETREFF = re.compile(
    r"^\s*(?:Accepted|Declined|Tentatively\s+Accepted|Tentative|Akzeptiert|Angenommen|Zugesagt|Abgelehnt|Abgesagt|"
    r"Vorläufig\s+\w+|Accepté\w*|Refusé\w*|Aceptad\w+|Rechazad\w+)\s*:", re.I)
_KAL_TEXT = re.compile(
    r"has\s+(?:accepted|declined|tentatively\s+accepted)\s+this\s+invitation|hat\s+die\s+Einladung\s+(?:angenommen|abgelehnt)"
    r"|hat\s+(?:zugesagt|abgesagt)|Sent\s+by\s+Google\s+Calendar|Gesendet\s+von\s+Google\s+Kalender", re.I)

# Abwesenheitsnotizen (Betreff beginnt so; davor ggf. „AW:“/„RE:“). Eine Notiz bei Exchange/Outlook trägt oft NICHT den
# Kopfzeilen-Vermerk „Auto-Submitted“, ist aber am Betreff sicher zu erkennen.
_AUTO_BETREFF = re.compile(
    r"^\s*(?:(?:AW|RE|WG|FW|FWD)\s*:\s*)*(?:Automatische\s+(?:Antwort|Rückmeldung)|Automatic\s+reply|Auto[\s\-]?reply|"
    r"Autoresponder|Out\s+of\s+(?:the\s+)?office(?:\s+auto[\s\-]?reply)?|Abwesenheit(?:s(?:notiz|nachricht|meldung))?|"
    r"Abwesend|Réponse\s+automatique|Respuesta\s+automática|Automatisch\s+antwoord|Risposta\s+automatica)"
    r"\s*(?::|[-–—]|$)", re.I)
# Zustellberichte: Rückläufer („Unzustellbar“) und Lesebestätigungen. Auch sie sind nie ein Beleg.
_ZUSTELL_BETREFF = re.compile(
    r"^\s*(?:(?:AW|RE|WG|FW|FWD)\s*:\s*)*(?:Undeliverable|Unzustellbar|Nicht\s+zustellbar|Delivery\s+Status\s+Notification|"
    r"Mail\s+delivery\s+(?:failed|failure)|Returned\s+mail|Zustellung\s+fehlgeschlagen|Zustellbericht|Delivery\s+has\s+failed|"
    r"Failure\s+notice)\b", re.I)


def automatische_antwort(msg, betreff: str = "", body: str = "") -> str:
    """
    Erkennt Mails, die nie ein Beleg sind: Antworten auf Kalendereinladungen (Zusage, Absage, Gegenvorschlag) und
    Abwesenheits-Antworten (Auto-Submitted: auto-replied). Gibt einen Kurztext zurück, sonst "".
    Maßgeblich ist der Kalender-Teil der Mail (text/calendar mit METHOD:REPLY). Fehlt er, müssen Betreff UND Text
    nach einer Kalender-Antwort aussehen – ein Betreff wie „Accepted: Ihre Zahlung“ allein reicht nicht.
    """
    try:
        for part in msg.walk():
            if part.is_multipart():
                continue
            if part.get_content_type() not in ("text/calendar", "application/ics"):
                continue
            methode = str(part.get_param("method") or "").strip().upper()
            try:
                ics = (part.get_payload(decode=True) or b"").decode("utf-8", "ignore")
            except Exception:
                ics = ""
            if not methode:
                m = re.search(r"^METHOD:\s*([A-Za-z]+)", ics, re.M | re.I)
                methode = m.group(1).upper() if m else ""
            if methode in _KAL_METHODEN:
                m = re.search(r"PARTSTAT=([A-Za-z\-]+)", ics, re.I)
                status = _KAL_PARTSTAT.get(m.group(1).upper(), "") if m else ""
                return "Kalender-Antwort" + (f" ({status})" if status else "")
    except Exception:
        pass
    # Abwesenheitsnotiz: Kopfzeilen (RFC 3834 und gängige Zusätze). Bewusst NICHT geprüft werden „Auto-Submitted: auto-generated“,
    # „Precedence: bulk“ und „X-Auto-Response-Suppress“: Die tragen auch ganz normale Rechnungs- und Buchungsmails.
    if str(msg.get("Auto-Submitted") or "").strip().lower().startswith("auto-replied"):
        return "Abwesenheitsnotiz (automatische Antwort)"
    if str(msg.get("Precedence") or "").strip().lower() in ("auto_reply", "auto-reply", "autoreply"):
        return "Abwesenheitsnotiz (automatische Antwort)"
    for kopf in ("X-Autoreply", "X-Autorespond", "X-Auto-Reply"):
        if str(msg.get(kopf) or "").strip():
            return "Abwesenheitsnotiz (automatische Antwort)"
    if _AUTO_BETREFF.match(betreff or ""):
        return "Abwesenheitsnotiz (automatische Antwort)"
    # Zustellbericht: Rückläufer oder Lesebestätigung
    if msg.get_content_type() == "multipart/report":
        return "Zustellbericht (Rückläufer oder Lesebestätigung)"
    try:
        from email.utils import parseaddr
        lokal = parseaddr(str(msg.get("From") or ""))[1].split("@")[0].strip().lower()
    except Exception:
        lokal = ""
    if lokal in ("mailer-daemon", "postmaster") or _ZUSTELL_BETREFF.match(betreff or ""):
        return "Zustellbericht (Rückläufer oder Lesebestätigung)"
    if _KAL_BETREFF.match(betreff or "") and _KAL_TEXT.search(body or ""):
        return "Kalender-Antwort"
    return ""


# ── Eingang: Beleg ist schon im Habel-DMS (v3.85) ─────────────────────────────────────────────────────────
BUCHHALTUNG_ADRESSE = "buchhaltung@herrhammer.de"      # Postfach, das Habel das DMS füttert


def buchhaltung_adressen() -> set:
    """Adressen, die bedeuten: Der Beleg liegt schon im Habel-DMS (festes Postfach und die eingestellte DMS-Adresse)."""
    return {a.strip().lower() for a in (BUCHHALTUNG_ADRESSE, DMS_EMAIL_TO) if a and a.strip()}


def mail_an_buchhaltung(msg) -> bool:
    """Steht die Buchhaltung bei dieser eingehenden Mail in An oder CC?"""
    from email.utils import getaddresses
    felder = []
    for kopf in ("To", "Cc"):
        felder += [decode_mime_header(x) for x in (msg.get_all(kopf) or [])]
    adressen = {a.strip().lower() for _, a in getaddresses(felder) if a}
    return bool(adressen & buchhaltung_adressen())


def habel_kennung_im_betreff(betreff: str) -> bool:
    """Betreff wie „26-030 Habel“: Der Beleg kommt aus bzw. liegt schon bei Habel."""
    return bool(re.search(r"\b\d{2}-\d{3}\s*[-–:]?\s*Habel\b", betreff or "", re.I))


def beleg_bei_habel_markieren(beleg_id: int) -> None:
    """Setzt den Beleg auf „an Habel gesendet“ (falls noch nicht), ohne den früheren Zeitpunkt zu überschreiben."""
    jetzt = "NOW()" if is_postgres() else "datetime('now')"
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"UPDATE belege SET dms_versendet_am={jetzt} WHERE id={ph()} AND dms_versendet_am IS NULL", (beleg_id,))
        db.commit()
    finally:
        cur.close(); db.close()


def eigene_beleg_nr_im_dateinamen(dateiname: str, reise_code: str | None) -> int | None:
    """Unsere Habel-Dateien heißen …_Nr123.pdf. Kommt so eine Datei zurück, ist es ein Beleg, den wir selbst
    gesendet haben: Nr. des vorhandenen Belegs derselben Reise (sonst None)."""
    m = re.search(r"_Nr(\d+)\.pdf$", dateiname or "", re.I)
    if not m or not reise_code:
        return None
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT id FROM belege WHERE id={ph()} AND reise_code={ph()}", (int(m.group(1)), reise_code))
        r = cur.fetchone()
        return (r[0] if isinstance(r, tuple) else r["id"]) if r else None
    finally:
        cur.close(); db.close()


async def fetch_mails() -> dict:
    """
    Holt alle Mails aus dem IMAP-Postfach und verarbeitet sie als Belege.
    Mails werden nach Verarbeitung als gelesen markiert (nicht gelöscht).
    """
    if not all([IMAP_HOST, IMAP_USER, IMAP_PASS]):
        return {"fehler": "IMAP nicht konfiguriert (IMAP_HOST/USER/PASS fehlen)"}

    importiert = 0
    belege_erstellt = 0
    fehler_liste = []
    hinweise = []
    duplikate = 0
    bei_habel = 0             # Belege, die laut Mail (Buchhaltung in An/CC oder „26-030 Habel“) schon im DMS liegen
    uebersprungen = []        # Kalender-Antworten u. ä.: kein Beleg, Mail bleibt (als gelesen) im Postfach

    try:
        mail = imaplib.IMAP4_SSL(IMAP_HOST, timeout=IMAP_TIMEOUT, ssl_context=_tls_kontext())
        mail.login(IMAP_USER, IMAP_PASS)
        mail.select("INBOX")
        # Nur ungelesene Mails
        _, data = mail.search(None, "UNSEEN")
        ids = data[0].split() if data and data[0] else []
    except Exception as e:
        return {"fehler": f"IMAP-Verbindung fehlgeschlagen: {e}{_tls_hinweis(e)}"}

    for mid in ids:
        try:
            _, msg_data = mail.fetch(mid, "(RFC822)")
            if not msg_data or not msg_data[0]: continue
            msg = _email_mod.message_from_bytes(msg_data[0][1])

            betreff = decode_mime_header(msg.get("Subject", ""))
            absender = decode_mime_header(msg.get("From", ""))
            msg_id = (msg.get("Message-ID") or "").strip()

            # Duplikat-Check via Message-ID
            if msg_id and mail_bereits_verarbeitet(msg_id):
                duplikate += 1
                mail.store(mid, "+FLAGS", "\\Seen")
                continue

            body, attachments = mail_body_text(msg)

            # Zusage/Absage zu einer Kalendereinladung, Abwesenheitsnotiz: kein Beleg. Nur als gelesen markieren, nicht löschen.
            auto = automatische_antwort(msg, betreff, body)
            if auto:
                uebersprungen.append(f"„{betreff[:70]}“ – {auto}")
                mail.store(mid, "+FLAGS", "\\Seen")
                continue

            full_text = f"Von: {absender}\nBetreff: {betreff}\n\n{body}"

            # Reisecode aus Betreff (z.B. 26-001)
            rc_match = re.search(r"\b(\d{2}-\d{3})\b", betreff + " " + body)
            reise_code = rc_match.group(1) if rc_match else None

            # Reise-Code prüfen ob sie existiert
            if reise_code:
                db = get_db(); cur = db.cursor()
                P = ph()
                cur.execute(f"SELECT code FROM reisen WHERE code={P}", (reise_code,))
                if not cur.fetchone():
                    reise_code = None
                cur.close(); db.close()

            # Regel: PDF/Bild-Anhänge vorhanden → nur Anhänge verarbeiten
            # Kein Anhang → Mail-Body als Beleg
            echte_anhaenge = [(fn, payload, ct) for fn, payload, ct in attachments
                              if fn.lower().endswith((".pdf",".jpg",".jpeg",".png",".heic",".webp",".tif",".tiff",".xml"))]

            # v3.85: Buchhaltung in An/CC oder „26-030 Habel“ im Betreff → der Beleg liegt schon im Habel-DMS
            in_habel = mail_an_buchhaltung(msg) or habel_kennung_im_betreff(betreff)

            if echte_anhaenge:
                # Nur Anhänge verarbeiten – Body ist nur Benachrichtigung
                for fn, payload, ct in echte_anhaenge:
                    if in_habel:
                        eigene_nr = eigene_beleg_nr_im_dateinamen(fn, reise_code)
                        if eigene_nr:                        # unser eigenes Habel-PDF kommt zurück: kein neuer Beleg
                            beleg_bei_habel_markieren(eigene_nr)
                            duplikate += 1
                            continue
                    result = await beleg_verarbeiten(payload, fn, reise_code, ct)
                    if result.get("duplikat"):
                        duplikate += 1
                    else:
                        belege_erstellt += 1
                    if in_habel and result.get("beleg_id"):
                        beleg_bei_habel_markieren(result["beleg_id"])
                        bei_habel += 1
            else:
                # Kein Anhang – Mail-Body selbst ist der Beleg
                # Fehlersuche: Steht im Text etwas von einem Anhang oder hat die Mail weitere Teile,
                # zeigen wir die Teile an, damit sichtbar ist, warum nichts erkannt wurde.
                if msg.is_multipart():
                    teile = mail_teile_uebersicht(msg)
                    weitere = [t for t in teile if t[1] or not t[0].startswith("text/")]
                    nennt_anhang = re.search(r"anbei|angeh[aä]ngt|anhang|attach|beigef", body, re.I)
                    if weitere or nennt_anhang:
                        hinweise.append(
                            f"„{betreff[:70]}“: kein Beleg-Anhang erkannt, der Mailtext wurde als Beleg angelegt. "
                            "Teile der Mail: " + ("; ".join(f"{t[0]}" + (f" „{t[1]}“" if t[1] else "") + f" [{t[2]}, {max(1, t[3] // 1024)} KB]"
                                                   for t in teile) or "nur Text"))
                if body and len(body.strip()) > 50:
                    # Betreff anonymisieren für Dateinamen
                    ma_namen_tmp, ma_mails_tmp = lade_ma_daten()
                    betreff_anon = anonymisieren(betreff, ma_namen_tmp, ma_mails_tmp)
                    result = await beleg_verarbeiten(
                        full_text.encode("utf-8"),
                        f"Mail: {betreff_anon[:60]}",
                        reise_code,
                        "text/plain")
                    if result.get("duplikat"):
                        duplikate += 1
                    else:
                        belege_erstellt += 1
                        # Nur beim tatsächlich NEU angelegten Beleg die Message-ID
                        # eintragen (eigene Spalte mail_id, seit v3.68). Der echte
                        # Buchungscode des Belegs bleibt unangetastet – früher wurde er
                        # hier mit „MAIL:…“ überschrieben und fehlte dann im Reiseplan.
                        if msg_id and result.get("beleg_id"):
                            mail_id_speichern(result["beleg_id"], msg_id)
                    if in_habel and result.get("beleg_id"):
                        beleg_bei_habel_markieren(result["beleg_id"])
                        bei_habel += 1

            # Mail löschen (nach erfolgreicher Verarbeitung)
            mail.store(mid, "+FLAGS", "\\Deleted")
            importiert += 1

        except Exception as e:
            import traceback
            tb = traceback.format_exc()
            # Letzte 2 relevante Zeilen (Datei+Zeile) zusätzlich zur Fehlermeldung,
            # damit die genaue Fehlerstelle sichtbar ist statt nur "str(e)"
            tb_zeilen = [l for l in tb.strip().split("\n") if l.strip().startswith("File ")]
            ort = tb_zeilen[-1].strip() if tb_zeilen else ""
            fehler_liste.append(f"{e}  [{ort}]" if ort else f"{e}")
            print(f"[Mail-Import Fehler] {e}\n{tb[:2000]}")

    try:
        mail.expunge()  # Endgültig löschen
        mail.logout()
    except: pass

    return {
        "importiert": importiert,
        "belege_erstellt": belege_erstellt,
        "duplikate": duplikate,
        "bei_habel": bei_habel,
        "fehler": len(fehler_liste),
        "fehler_details": fehler_liste,
        "hinweise": hinweise,
        "uebersprungen": len(uebersprungen),
        "uebersprungen_details": uebersprungen,
    }


