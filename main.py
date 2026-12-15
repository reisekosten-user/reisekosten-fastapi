"""
# v2.2-f – Dashboard Alarm, Organisatoren fix, Anonymisierung E-Mails
Modulare Struktur – Einstiegspunkt
"""
# v2.2-a – Modularisierung komplett
from __future__ import annotations
import os, re, json, io, base64, uuid
import urllib.parse
import httpx
from datetime import date, datetime, timedelta, timezone
from typing import Optional

from fastapi import FastAPI, Request, Form, UploadFile, File
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.sessions import SessionMiddleware

# ── Module importieren ────────────────────────────────────────────────────────
from mod_db import get_db, is_postgres, ph, fmt_date, next_reise_code, get_schema, get_migrations, repair_legacy_columns, migriere_verknuepfungen_zu_gruppen
from mod_vma import (VMA_SAETZE, IATA_TO_LAND, LAENDER_LISTE, vma_fuer_land,
                      importiere_aktuelle_saetze, vma_fuer_land_erweitert, STADT_ZU_LAND, saetze_alle,
                     vma_auto_import, vma_import_status, vma_import_tabelle_sichern, vma_duplikate_bereinigen)
from mod_anon import anonymisieren
from mod_kk import (abrechnung_parsen, abrechnung_zuordnen, mitarbeiter_finden, auswahl_wert,
                    zuordnungen_laden as kk_zuordnungen_laden,
                    belege_laden as kk_belege_laden, treffer_speichern as kk_treffer_speichern)
import mod_bewirtung as bw
import mod_vorschuss as vs
import mod_kalender as kal
import mod_zuschlag as zs
import mod_zeitzone as zeitzone
from mod_zeit import (segment_korrigiert, hotel_zeit, hotel_zeit_zu_utc, HOTEL_CHECKIN_STANDARD, HOTEL_CHECKOUT_STANDARD,
                      ort_passt, checkout_vor_abreise, checkin_nach_ankunft)
import mod_laender
import mod_a1
import mod_reisepdf
import mod_visa
import mod_abwicklung as abw
import mod_vorbereitung as vorb
import mod_zusatzbeleg as zb
import mod_erklaerung as erkl
import mod_einwilligung as einw
import mod_gegenzeichnung as gegen
import mod_unterschriften as unterschr
import mod_pruefregeln as pr
import mod_reisen_schliessen as rab
import mod_aufraeumen
import mod_visum
import mod_doku
import mod_beleg
from mod_beleg import (beleg_verarbeiten, gpt_analyse, gpt_analyse_bild,
                        lade_ma_daten, get_s3, s3_upload, s3_download,
                        bild_zu_pdf, text_zu_pdf, pdf_text_lesen,
                        beleg_neu_anonymisieren, beleg_neu_analysieren,
                        pruefkopf_pdf_erzeugen, beleg_mit_pruefkopf,
                        OPENAI_KEY, OPENAI_MODEL, OPENAI_URL,
                        S3_ENDPOINT, S3_BUCKET,
                        _gleicher_reisender, _namens_tokens, _SEG_FELDER, _wert_gleich)
import mod_belegdeckung as deckung_mod
from mod_mail import (fetch_mails, sende_dms_mail, dms_konfiguriert, DMS_EMAIL_TO, smtp_diagnose,
                      mail_id_spalte_sichern, mail_codes_reparieren, ist_mail_kennung, smtp_sitzung)
from mod_vma_tage import (vma_berechnen, land_fuer_tag, trennungspauschale_berechnen,
                           fruehstueck_aus_beleg, vma_tage_generieren, land_fuer_letzten_tag,
                           vma_auto_aktualisieren, vma_auto_fuer_beleg)
from mod_auth import (passwort_hashen, passwort_pruefen, login_pruefen,
                       hat_bereits_passwoerter, passwoerter_bekannt, pfad_ist_offen, ist_organisator)
from mod_portal import (zugang_holen_oder_erstellen, portal_link, zugang_aus_token, basis_url,
                         tage_sicherstellen, tage_laden, tag_speichern,
                         reisende_der_reise, zugaenge_der_reise, portal_mail_senden,
                         cron_portal_mails, PORTAL_TAGE_VORHER, portal_aenderungen_speichern,
                         von_reise_uebernehmen, tatsaechliche_zeit_uebernehmen, bearbeitet_nachtragen,
                         pause_normalisieren)
from mod_flugalert import (konfiguration_laden, api_nutzung_laden,
                            cron_flug_alerts, offene_alerts_fuer_dashboard, openboards_test)
from mod_geo import koordinaten_fuer_land, adresse_geokodieren
CRON_SECRET = os.getenv("CRON_SECRET", "")
# Größte erlaubte Habel-Mail (Summe aller PDF-Anhänge in MB; Base64 macht die Mail ca. ein Drittel größer)
HABEL_MAX_MB = float(os.getenv("HABEL_MAX_MB", "15") or 15)
GOOGLE_PLACES_API_KEY = os.getenv("GOOGLE_PLACES_API_KEY", "")

# ── Konfiguration ─────────────────────────────────────────────────────────────
DATABASE_URL = os.getenv("DATABASE_URL", "")
IMAP_HOST    = os.getenv("IMAP_HOST", "")
IMAP_USER    = os.getenv("IMAP_USER", "")
IMAP_PASS    = os.getenv("IMAP_PASS", "")
def _session_secret_aus_datenbank():
    """Zufälliger Schlüssel, einmalig erzeugt und in der Datenbank gespeichert (Tabelle app_geheimnisse).
    Er bleibt bei jedem Neustart gleich und hängt von keiner anderen Einstellung ab.
    Gibt None zurück, wenn die Datenbank nicht erreichbar ist."""
    import secrets
    try:
        db = get_db(); cur = db.cursor()
        try:
            cur.execute("CREATE TABLE IF NOT EXISTS app_geheimnisse (name TEXT PRIMARY KEY, wert TEXT NOT NULL)")
            db.commit()
            P = ph()
            cur.execute(f"SELECT wert FROM app_geheimnisse WHERE name={P}", ("session_secret",))
            r = cur.fetchone()
            if not r:      # mehrere Prozesse können gleichzeitig starten: der erste Eintrag gewinnt, alle lesen ihn danach
                cur.execute(f"INSERT INTO app_geheimnisse (name, wert) VALUES ({P},{P}) ON CONFLICT (name) DO NOTHING",
                            ("session_secret", secrets.token_hex(32)))
                db.commit()
                cur.execute(f"SELECT wert FROM app_geheimnisse WHERE name={P}", ("session_secret",))
                r = cur.fetchone()
            wert = (r["wert"] if hasattr(r, "keys") else r[0]) if r else None
        finally:
            cur.close(); db.close()
        return wert if wert and len(wert) >= 32 else None
    except Exception as ex:
        print(f"[Sicherheit] Schlüssel aus der Datenbank nicht verfügbar: {ex}")
        return None


def _session_secret_bestimmen() -> tuple:
    """Schlüssel zum Signieren des Login-Cookies. Gibt (Schlüssel, Herkunft) zurück.
    1. Eingetragenes SESSION_SECRET in Render (hat immer Vorrang).
    2. Fehlt es: zufälliger Schlüssel, einmalig erzeugt und in der Datenbank gespeichert. Er bleibt bei jedem Neustart gleich.
    3. Datenbank nicht erreichbar: Ersatz, abgeleitet aus anderen geheimen Einstellungen (Datenbank-Zugang usw.).
    4. Auch das nicht vorhanden (nur lokaler Test): zufälliger Schlüssel je Start.
    Einen festen, im Quelltext stehenden Standardwert gibt es bewusst nicht."""
    import hashlib, secrets
    wert = (os.getenv("SESSION_SECRET", "") or "").strip()
    if wert:
        return wert, "eingetragen"
    aus_db = _session_secret_aus_datenbank()
    if aus_db:
        return aus_db, "datenbank"
    basis = "|".join((os.getenv(n, "") or "").strip()
                     for n in ("DATABASE_URL", "CRON_SECRET", "S3_SECRET_KEY", "IMAP_PASS", "OPENAI_API_KEY"))
    if basis.strip("|"):
        return hashlib.sha256(("reisekosten-session|" + basis).encode("utf-8")).hexdigest(), "abgeleitet"
    return secrets.token_hex(32), "zufällig"

SESSION_SECRET, SESSION_SECRET_HERKUNFT = _session_secret_bestimmen()
mod_doku.SESSION_QUELLE = SESSION_SECRET_HERKUNFT      # für die Prüfung der Einstellungen in der Dokumentation

# Versionsverlauf (neueste zuerst). Bei jedem Release OBEN einen Eintrag ergänzen:
# "zeit" = Datum und Uhrzeit der Auslieferung (Ortszeit), "aenderungen" = 2-3 kurze Zeilen
# zur Vorgängerversion. APP_VERSION wird automatisch aus dem obersten Eintrag gelesen.
VERSIONEN = [
    {"version": "3.90", "zeit": "2026-12-15 08:00", "aenderungen": [
        "Zeitzonen in Ländern mit mehreren Zonen (USA, Kanada, Australien, Brasilien, Mexiko, Russland …): Die Ortszeit richtet sich jetzt nach dem Ort (Koordinaten), nicht nach der Hauptzone des Landes. Beispiel: Termin 07:00 in Los Angeles = 16:00 deutsche Zeit, in New York 13:00. Das gilt für Termine, Hotels (Check-in/-out) sowie Flüge und Züge (Abflug- und Zielort), jeweils mit Sommer- und Winterzeit. Wirkt auf die Karte (DE-Zeit im Popup, aktueller Standort), den Kalender, den Flugalarm und die Reisevorbereitung. Die von der Belegerkennung geschätzte UTC-Angabe im Flugbeleg wird dabei durch die berechnete ersetzt.",
        "Neu in requirements.txt: tzfpy (Zeitzone aus Koordinaten). Fehlt die Bibliothek oder ein Ort ohne Koordinaten, gilt wie bisher die Hauptzone des Landes."]},
    {"version": "3.89", "zeit": "2026-12-15 07:10", "aenderungen": [
        "Fehler behoben: Auf der Karte zeigte das Popup bei Terminen im Ausland eine falsche „DE-Zeit“ (Beispiel: Termin 07:00 Ortszeit in Pennsylvania stand als 06:00 DE-Zeit statt 13:00). Termin-Uhrzeiten gelten jetzt als Ortszeit des Termin-Landes, mit Sommer- und Winterzeit. Fehlt eine Zeitzone, wird deutsche Zeit mit Sommer-/Winterzeit angenommen (bisher fest +2 Std., im Winter eine Stunde zu früh)."]},
    {"version": "3.88", "zeit": "2026-12-14 23:50", "aenderungen": [
        "Neu: Einwilligung in die digitale Zusendung (DSGVO), am Tablet unterschreiben (Einstellungen › Einwilligung). Gilt für die dort gespeicherten E-Mail-Adressen, auch private; Widerruf jederzeit. Schalter „Pflicht“ (Standard aus): Ist er an, gehen Portal-Link, Zusatzbeleg-Mail und Abrechnungs-Aufforderung im Echtbetrieb nur an Adressen mit gültiger Einwilligung.",
        "Neu: Quittung bei Barauszahlung. Ein anderer Organisator trägt den Betrag ein, der Reisende quittiert am Tablet. Eine nicht quittierte Barauszahlung sperrt die Übergabe an Habel; die Quittung geht als PDF mit.",
        "Neu: Gegenzeichnung durch den Projektleiter. Projektleiter je Reise eintragen, Link per Mail senden (30 Tage gültig, ohne Anmeldung); er zeichnet gegen oder weist mit Grund zurück. Ohne gültige Gegenzeichnung keine Übergabe an Habel (nur wenn ein Projektleiter eingetragen ist); ändert sich die Abrechnung, wird sie ungültig.",
        "Neu: Tablet-Startseite (Einstellungen › Tablet) mit großen Knöpfen: Beleg scannen, Einwilligungen, Quittungen, Abrechnungen. Neue Karte „Unterschriften“ auf der Reise-Seite."]},
    {"version": "3.87", "zeit": "2026-12-14 23:00", "aenderungen": [
        "Neu: Pausen bei Reise- und Arbeitszeit. Die gesetzliche Mindestpause (über 6 Stunden 30 Minuten, über 9 Stunden 45 Minuten, Reise- und Arbeitszeit des Tages zusammen) wird immer abgezogen. Im Portal kann der Reisende längere Pausen je Tag eintragen (Pause Reisezeit, Pause Arbeitszeit). Abschluss und Abschluss-PDF zeigen die Pause; Stunden und Zuschläge sind nach Abzug der Pausen gerechnet.",
        "VMA Rückreisetag: Landet ein Reisender nach einem Nachtflug aus dem Ausland erst am letzten Reisetag (z. B. USA nach Deutschland, morgens Landung, danach nur Heimfahrt), gilt der Satz des letzten Tätigkeitsorts im Ausland (hier USA) und nicht Deutschland. Umstiege bis 12 Stunden zählen zur Rückreise. Wie bisher lässt sich der Tag auf der Reise-Seite von Hand ändern."]},
    {"version": "3.86", "zeit": "2026-12-14 21:30", "aenderungen": [
        "Neu: Reisen lassen sich abschließen (Reise-Seite: „🔒 Reise abschließen“, oder gesammelt unter Einstellungen › Reisen abschließen). Aufgaben und Warnungen einer abgeschlossenen Reise verschwinden aus Dashboard, Offene Aufgaben und Kreditkarten-Abgleich. Es wird nichts gelöscht, und jede Reise lässt sich wieder öffnen.",
        "Der Sammel-Abschluss zeigt vorab alle Reisen bis Ende 2026 (außer den Reisen, die offen bleiben sollen, z. B. 26-030 und 26-041). Reisen mit Beginn oder Ende in 2027 bleiben immer unberührt."]},
    {"version": "3.85", "zeit": "2026-12-14 20:00", "aenderungen": [
        "Habel-Übergabe: Jeder Beleg geht jetzt in einer eigenen E-Mail an Habel (mit Prüf-Deckblatt), zuletzt eine Mail mit Reisekostenabrechnung und Erklärungen. Der Betreff beginnt mit dem Reisecode und „Habel“ (z. B. „26-030 Habel – Rechnung …“). Bereits gesendete Belege werden nicht noch einmal gesendet; bei einem Abbruch geht der Rest beim nächsten Klick raus.",
        "Mail-Eingang: Steht buchhaltung@herrhammer.de bei einer eingehenden Mail in An oder CC, oder beginnt der Betreff mit „26-030 Habel“, liegt der Beleg schon im Habel-DMS und gilt sofort als gesendet. Ein von uns gesendetes Habel-PDF, das zurückkommt, legt keinen neuen Beleg an.",
        "Die Vorschau zeigt jede Mail einzeln mit Betreff, Text und Dateien."]},
    {"version": "3.84", "zeit": "2026-12-14 17:30", "aenderungen": [
        "Neu: Reisen suchen nach Mitarbeiter und/oder Reisezeitraum (Menü Reisen und Dashboard).",
        "Vier-Augen-Prinzip: Ein Organisator prüft keinen Beleg, der auf ihn selbst lautet, und erfasst oder bewertet keinen eigenen Vorschuss und keine eigene Rückgabe. Das übernimmt ein anderer Organisator.",
        "Kreditkartenbelege in Fremdwährung sind erst prüfbar, wenn der Euro-Betrag laut Kartenabrechnung nachgetragen ist. Beim Prüfen entsteht hinter dem Original eine Prüfseite „Kreditkartenprüfung – Währungsumrechnung“ (Prüfer, Datum, Werte, errechneter Kurs). Ändern sich die Werte danach, verlangt die Habel-Übergabe eine erneute Prüfung."]},
    {"version": "3.83", "zeit": "2026-12-11 08:30", "aenderungen": [
        "Neu: Im Kalendereintrag eines Flugs (und einer Bahnfahrt) stehen jetzt Buchungscode und, wenn auf dem Beleg vorhanden, die Ticketnummer (E-Ticket). Beim Hotel stand der Buchungscode schon drin; er wird jetzt auch dann gefunden, wenn er nur in den ausgelesenen Daten steht.",
        "Gilt für neue Buchungen und für Einträge, die ohnehin aktualisiert werden. Bereits versendete Einträge bekommen die Nummern nicht per Sammel-Aktualisierung: Kommen sie nur dazu, geht keine Mail raus. Ändert sich eine vorhandene Nummer, geht eine Aktualisierung raus.",
        "Die KI liest die Ticketnummer jetzt aus Flugbelegen mit (nie erfunden). Steht sie auf einem anderen Beleg derselben Buchung (z. B. Zahlungsbeleg zur Buchungsbestätigung), wird sie von dort übernommen.",
        "Beleg-Daten nachtragen: neues Feld „Ticketnummer (Flug)“; die Beleg-Seite zeigt die Ticketnummer an.",
    ]},
    {"version": "3.82", "zeit": "2026-12-03 23:55", "aenderungen": [
        "Neu: Erklärung des Reisenden und Freigabe (Vier-Augen-Prinzip). Nach dem Reiseende bestätigt jeder Reisende im Portal seine Abrechnung: vier Aussagen, Name, gezeichnete Unterschrift und ein 6-stelliger Code per Mail. Danach gibt ein anderer Organisator auf der Reise-Seite frei oder schickt mit Begründung zurück.",
        "Ändert sich nach der Unterschrift etwas an Belegen, Reisetagen, Kilometern oder Zusatzbelegen, wird sie ungültig (Prüfsumme); Beträge, Prüfstatus und VMA gelten zusätzlich für die Freigabe. Jeder Schritt steht im Protokoll mit Zeit, Person und IP.",
        "Ohne Erklärung und Freigabe ist die Übergabe an Habel gesperrt (Abschluss-Hinweis und ToDo-Zeile). Die PDF „Erklärung und Freigabe“ hängt automatisch an der Habel-Mail und steht in der Vorschau.",
        "Einstellungen › Erklärung und Freigabe: Reisen (Standard nur 26-030), Stichtag, Testbetrieb/Echtbetrieb, Test-Adresse, Vier-Augen-Prinzip und Mail-Code einzeln schaltbar, Knopf „Jetzt scharf schalten“. Aufforderung und Erinnerung (nach 3 Tagen, höchstens 3) laufen im Minuten-Cron mit.",
        "Tägliche Sicherung enthält jetzt auch die Kilometer-Fahrten und die neuen Tabellen.",
    ]},
    {"version": "3.81", "zeit": "2026-12-03 17:30", "aenderungen": [
        "VMA-Tag: Unter dem Land steht jetzt der gültige Satz („Satz 66.00 / ½ 44.00 EUR“). Im Aufklapper „Land oder Satz manuell ändern“ zeigen die Felder für voller und halber Satz den aktuellen Wert, so ist nach dem Übernehmen sofort zu sehen, womit gerechnet wird.",
    ]},
    {"version": "3.80", "zeit": "2026-12-03 14:45", "aenderungen": [
        "VMA-Tag: Im Aufklapper „Land oder Satz manuell ändern“ lässt sich jetzt auch das Land des Tages wählen (z. B. wenn die Automatik das falsche Land erkannt hat). Es gilt der Länder-Satz des gewählten Landes; ein eigener Satz (z. B. für eine Stadt) kann zusätzlich eingetragen werden. Hat ein Land noch keinen Satz, zeigt der Tag einen Hinweis.",
        "Ein von Hand gesetzter Satz bleibt jetzt auch erhalten, wenn danach Frühstück, Mittag oder Abend angehakt wird (vorher rechnete die Automatik den Satz neu).",
    ]},
    {"version": "3.79", "zeit": "2026-12-03 11:20", "aenderungen": [
        "Abschluss (Seite und PDF): Bewirtungs-Zusatzbelege stehen nicht mehr in der Kostenliste, sondern unter eigener Überschrift „Zusatzbelege Bewirtung (n)“ mit Verweis auf den Originalbeleg. Sie haben keinen Betrag und brauchen keinen Kurs, der Hinweis „Kurs fehlt“ entfällt. In der Zeile des Originalbelegs steht „🍽 Zusatzbeleg … ✓“. Die Zusatzbelege bleiben als Anlagen im Abschluss-PDF und in der Habel-Übergabe enthalten.",
    ]},
    {"version": "3.78", "zeit": "2026-12-02 13:30", "aenderungen": [
        "Outlook-Aktualisierung kürzer: Wechselt ein Eintrag von Flug zu Zug (oder umgekehrt, z. B. Lufthansa Express Rail), steht in der Mail nur noch eine Zeile („Jetzt Zug statt Flug – Zeiten unverändert“) statt fünf Folgezeilen. Der Betreff nennt nur das Wesentliche („Aktualisiert (jetzt Zug): …“). In Aktualisierungs-Mails entfällt der überflüssige Satz „Bei Änderungen der Buchung wird dieser Termin automatisch aktualisiert“.",
    ]},
    {"version": "3.77", "zeit": "2026-12-02 12:35", "aenderungen": [
        "Zusatzbelege Verpflegung: neuer Stichtag „Gilt für Belege ab Nr.“. Ältere Belege brauchen keinen Zusatzbeleg (außer er liegt schon vor), nur neue. Dazu der Knopf „Jetzt scharf schalten“ unter Einstellungen › Zusatzbelege Verpflegung: alle Reisen, Echtbetrieb, Stichtag = nächste Belegnummer.",
    ]},
    {"version": "3.76", "zeit": "2026-12-02 10:17", "aenderungen": [
        "Neu: Unterschriebener Zusatzbeleg zu jedem Restaurant-/Verpflegungsbeleg. Der Reisende bekommt eine Mail mit Link, wählt „Mit Gästen“, „Nur Kollegen“ oder „Nur ich“, trägt Anwesende und Anlass ein und unterschreibt am Bildschirm. Erinnerung nach 3 Tagen (höchstens 3). Fehlt ein Zusatzbeleg, ist die Übergabe an Habel gesperrt; der Organisator kann einen Beleg mit Begründung auf „Entfällt“ setzen.",
        "Zunächst nur für Reise 26-030 im Testbetrieb (Mails an die Test-Adresse). Umschalten unter Einstellungen › Zusatzbelege Verpflegung.",
        "Strengere Prüfung bei Bewirtungsbelegen: Anlass muss konkret sein (nicht nur „Geschäftsessen“), Teilnehmer mit Vor- und Nachnamen, bei Gästen mit Firma. Die gezeichnete Unterschrift ist jetzt Pflicht (bisher optional). Das PDF nennt die Art und die Firma des Bewirtenden.",
    ]},
    {"version": "3.75", "zeit": "2026-11-30 21:37", "aenderungen": [
        "Lufthansa Express Rail (z. B. LH3455/LH3460 Würzburg ↔ Frankfurt in einem Flugbeleg) wird je Segment als Zug erkannt: Kalender („Zug“, „Abfahrt“, „Gleis“) und Abschluss (nicht als Flug gezählt). Neu: Bahnhofs-Code QWU und die Regel „nur eine Seite hat einen Flughafen-Code“.",
        "Wird aus einem Flug ein Zug (oder umgekehrt), bekommt der Kollege eine Aktualisierung des bestehenden Eintrags statt Absage plus neuer Einladung. Schon beendete Einträge werden still nachgezogen.",
    ]},
    {"version": "3.74", "zeit": "2026-11-30 15:37", "aenderungen": [
        "Outlook-Aktualisierung: Die Reisenummer vor dem Titel („26-030 · …“) löst allein keine Mail mehr aus; alte Einträge ohne Nummer werden still nachgezogen.",
        "Mailtext korrigiert: „dein Termin“ statt „deine Termin“ (auch „dieser Termin entfällt“).",
    ]},
    {"version": "3.73", "zeit": "2026-11-30 08:37", "aenderungen": [
        "Outlook-Aktualisierungen gehen nur noch bei echter Änderung raus (Zeit, Ort, Titel, Sitz, Terminal/Gleis, Adresse …). Reine Textbaustein-Änderungen nach einem App-Update werden still nachgezogen.",
        "Was sich geändert hat, steht lesbar im Betreff (z. B. „Aktualisiert (Abflug, Sitzplatz): …“), in der Mail und oben im Kalendereintrag („ÄNDERUNG vom … Uhr“).",
    ]},
    {"version": "3.72", "zeit": "2026-11-23 18:12", "aenderungen": [
        "Bahn-Alarme prüfen jetzt auch die ABFAHRT am Startbahnhof (Verspätung, Ausfall, Gleiswechsel), nicht nur die Ankunft am Ziel. Die Alarm-Mail nennt Abfahrt und Ankunft getrennt mit geplanter und erwarteter Zeit und Gleis.",
    ]},
    {"version": "3.71", "zeit": "2026-11-23 17:59", "aenderungen": [
        "Bahn-Verspätungsalarme laufen jetzt über die neue DB-Schnittstelle OpenBoards (Ankunftstafel des Zielbahnhofs: Verspätung, Ausfall, Gleiswechsel). Die alte Timetables-Schnittstelle bleibt bis zu ihrer Abschaltung als Reserve. Keine neuen Einstellungen nötig.",
    ]},
    {"version": "3.70", "zeit": "2026-11-23 17:54", "aenderungen": [
        "Mail-Eingang: Abwesenheitsnotizen („Automatische Antwort: …“, „Out of Office: …“) und Zustellberichte (Rückläufer) werden nicht mehr als Beleg angelegt, auch wenn ihnen der Kopfzeilen-Vermerk fehlt. Bereits angelegte lassen sich unter Einstellungen › Kalender-Antworten aufräumen löschen.",
        "Von der App versendete Mails tragen jetzt den Vermerk „automatisch erzeugt“, damit Abwesenheits-Systeme gar nicht erst antworten.",
    ]},
    {"version": "3.69", "zeit": "2026-11-23 17:48", "aenderungen": [
        "Vorbereitung auf die neue Bahn-Schnittstelle: Die Deutsche Bahn löst die Timetables-API durch OpenBoards ab (Abschaltung der alten voraussichtlich Mitte 2027). In den Alert-Einstellungen gibt es den Knopf „OpenBoards testen“, der die neue Schnittstelle einmal abruft und die rohe Antwort zeigt. Die Verspätungsalarme laufen unverändert weiter.",
    ]},
    {"version": "3.68", "zeit": "2026-11-18 05:53", "aenderungen": [
        "Korrektur Buchungscode: Bei Mails ohne Anhang überschrieb die App den echten Buchungs-/Reservierungscode mit einer internen Mail-Kennung („MAIL:…“); im Reiseplan stand dann kein oder ein falscher Code (z. B. Viva). Die Kennung hat jetzt eine eigene Spalte, alte Belege werden beim Start repariert, der Reiseplan nimmt bei fehlendem Code den der Buchungsgruppe.",
        "Outlook-Einladungen: Jeder Titel beginnt mit dem Reisekürzel (z. B. „26-004 · ✈ VB 1379 …“). Jede Aktualisierungs-Mail nennt, was sich geändert hat. Die Wartezeit ist 5 statt 2 Minuten (weniger Mehrfach-Mails); Beendetes (gelandet, ausgecheckt) wird nicht mehr aktualisiert.",
        "VMA-Sätze: Automatischer Abruf der amtlichen Sätze einmal im Monat und nach dem Jahreswechsel; es gilt die am Stichtag gültige Periode. Die Ersatztabelle im Programm war bei den meisten Ländern veraltet (An-/Abreisetag fälschlich halber Tagessatz) und entspricht jetzt dem BMF-Stand 1.1.2026.",
    ]},
    {"version": "3.67", "zeit": "2026-11-17 15:02", "aenderungen": [
        "Flug-Abfragen (AeroDataBox) stark reduziert: Bisher löste schon 1 Minute Verspätung einen 10-Minuten-Takt aus, auch während des Flugs (bis zu 45 statt 7 Abfragen pro Flug). Jetzt gilt genau der dokumentierte Prüfplan; bei Verspätung ab 15 Minuten zusätzlich 15 Min vor der neuen Abreise und alle 30 Min zwischen geplanter und neuer Abreise.",
        "Derselbe Flug mehrerer Reisender wird nur einmal abgefragt und löst nur einen Alarm aus; nach einem API-Fehler wartet die App 20 Minuten, statt jede Minute neu zu fragen.",
        "Einstellungen › Flug-/Bahn-Alerts zeigt jetzt, wie viele Abfragen heute, in 7 Tagen und im Monat gezählt wurden.",
    ]},
    {"version": "3.66", "zeit": "2026-11-14 07:42", "aenderungen": [
        "Korrektur Reiseplan (Anzeige, PDF, Portal): Ein Hotel stand doppelt (2x Check-in/Check-out), wenn es als mehrere Belege vorlag, z. B. Buchungsbestätigung + Rechnung oder zweimal hochgeladen. Jetzt gilt gleiche An- und Abreise bei gleichem Hotel (ähnlicher Name oder gleicher Buchungscode) als ein Aufenthalt; Zeiten aus dem Beleg, Adresse und Buchungscode werden daraus ergänzt.",
        "Reiseplan: Bei Flug, Bahn und Mietwagen zählt eine Rechnung ohne Segmente nicht mehr zusätzlich neben der Buchungsbestätigung; offene Flugänderungen erscheinen nicht zusätzlich (wie im Tagesablauf).",
    ]},
    {"version": "3.65", "zeit": "2026-11-13 11:30", "aenderungen": [
        "Reise-PDFs: Der Titel eines Dokuments lässt sich jetzt ändern (Einstellungen › Reise-PDFs › „Titel ändern“), z. B. bei einem Tippfehler. Datei, Zuordnung und QR-Link bleiben gleich; der neue Titel erscheint im Inhaltsverzeichnis, unter dem QR-Code und im Portal.",
    ]},
    {"version": "3.64", "zeit": "2026-11-13 11:06", "aenderungen": [
        "Reisemappe: Große Dokumente wie die Weltpolice werden nicht mehr mitgedruckt. Am Ende des Reiseplans steht nur noch ein QR-Code mit einem dauerhaften Link ins Portal (Einstellungen › Reise-PDFs › „Nur QR-Code“; Datei ersetzen ändert den Link nicht). Nicht im E-Mail-PDF.",
        "Korrektur Hotel-Abgleich: Ein Flug um 7:00 vor dem Standard-Check-out (10:00) oder eine Landung nach dem Standard-Check-in (16:00) steht jetzt in der richtigen Reihenfolge (Reiseplan, Tagesablauf). Die Karte hält ein Hotel nicht mehr fest, wenn der Flug woanders landet.",
        "Korrektur Reisevorbereitung: Flüge und Züge mit deutschem Datum (TT.MM.JJJJ) wurden nicht erkannt und lösten fälschlich „Kein Transport zwischen den Hotels“ aus.",
    ]},
    {"version": "3.63", "zeit": "2026-11-13 06:34", "aenderungen": [
        "Neu: Reisevorbereitung – oben in der Reise (nur für Organisatoren) zeigt ein Hinweis, wie viele Hotelnächte noch nicht gebucht sind. Nachtflüge und Nachtzüge decken die Nacht ab; bei später Ankunft (z.B. 01:30) bleibt die Nacht offen und wird mit Hinweis genannt.",
        "Neu: Hinweis, wenn zwei aufeinanderfolgende Hotels weit auseinander liegen (ab 50 km oder anderes Land) und dazwischen kein Flug, keine Bahn, kein Mietwagen und keine Fahrt gebucht ist.",
        "Neu: Jeder Hinweis lässt sich einzeln mit Grund ausblenden (z.B. privat übernachtet) und wieder einblenden.",
    ]},
    {"version": "3.62", "zeit": "2026-11-12 20:30", "aenderungen": [
        "Neu: Reiseplan-PDF mit hellblauen Tagesbändern, dem Logo oben rechts (Datei static/logo3.png) und einem kleinen Piktogramm vor jedem Ereignis (Flug, Bahn, Mietwagen/Taxi, Hotel, Parken, Termin, Montage, Sonstiges).",
    ]},
    {"version": "3.61", "zeit": "2026-11-12 20:13", "aenderungen": [
        "Neu: Das Reiseplan-PDF hat ein ruhigeres, kompakteres Layout („Zeitleiste“): graues Tagesband, Uhrzeit links mit Zeitleiste, Typ als kleiner grauer Text, keine bunten Farbflächen mehr. Fuß mit Stand und Seitenzahl.",
        "Behoben: Ansprechpartner und Telefon erscheinen im PDF als Klartext („Tel. …“) statt als Kästchen.",
    ]},
    {"version": "3.60", "zeit": "2026-11-12 20:10", "aenderungen": [
        "Neu: Steht im Hotelbeleg keine Check-in- oder Check-out-Zeit, gilt jetzt Check-in 16:00 und Check-out 10:00 (jeweils Ortszeit des Hotels). Im Reiseplan, im Tagesablauf und in der Outlook-Einladung steht dann „ab 16:00“ bzw. „bis 10:00“; Zeiten aus dem Beleg bleiben unverändert.",
        "Verbessert: Die Hotelzeit wird mit der Zeitzone des Hotellands (inkl. Sommer-/Winterzeit) umgerechnet, damit „Aktuell in / Als nächstes“ stimmen. Im Reiseplan sind die Ereignisse eines Tages jetzt auch mit Hotelzeiten korrekt nach Uhrzeit sortiert.",
    ]},
    {"version": "3.59", "zeit": "2026-11-12 13:44", "aenderungen": [
        "Neu: Im Reiseportal der Mitarbeiter steht in der Karte „Reiseunterlagen“ ganz oben der Knopf „Reiseplan (PDF)“. Das PDF (Flüge, Bahn, Hotels, Termine, mit Buchungscodes) wird bei jedem Öffnen neu erstellt und ist daher immer aktuell. Bei abgesagten oder verschobenen Reisen und solange der Reiseplan leer ist, erscheint der Knopf nicht."]},
    {"version": "3.58", "zeit": "2026-11-12 12:53", "aenderungen": [
        "Behoben: In den Länder-Auswahllisten (Reise neu, Land hinzufügen, Land bearbeiten) fehlten viele Länder, z. B. Estland, Lettland und Litauen. Die Auswahl enthält jetzt alle Länder (häufige zuerst, dann A–Z). Die Satzvorschau zeigt die importierten BMF-Sätze; fehlt für ein Land noch ein Satz, steht ein Hinweis auf den Import. Estland, Lettland und Litauen sind zusätzlich mit den amtlichen Sätzen 2026 hinterlegt (39/26, 46/31, 48/32 €)."]},
    {"version": "3.57", "zeit": "2026-11-12 11:25", "aenderungen": [
        "Neu: Einstellungen › „Kalender-Antworten aufräumen“. Die Seite listet alte Belege „Mail: Accepted: …“ (Antworten auf Outlook-Einladungen, die vor Version 3.52 als Beleg abgelegt wurden) und löscht die markierten. Belege mit Betrag, geprüfte, an Habel gesendete und Belege einer Bewirtung oder Bargeld-Buchung bleiben stehen."]},
    {"version": "3.56", "zeit": "2026-11-12 11:08", "aenderungen": [
        "Neu: Reise absagen oder verschieben. Auf der Reise-Seite gibt es den Knopf „Absagen / verschieben“. Beim Verschieben (auch ins nächste Jahr) entsteht automatisch eine neue Reise mit Reisenden, Ländern und Terminen; die alte Reise bleibt mit allen Belegen und Stornokosten als „verschoben“ stehen. Beim Stornieren bleibt sie als „storniert“ stehen. Die Outlook-Einladungen der alten Reise werden sofort abgesagt, auf Wunsch geht eine Info-Mail an die Reisenden.",
        "Neu: Checkliste „Abwicklung“ je abgesagter Reise. Sie führt Flüge, Bahn, Hotels, Mietwagen, Visum, A1, Termine und Vorschuss auf. Je Punkt: Status (kostenlos storniert, Erstattung erwartet, umgebucht, Gutschein …), Betrag, Frist und Notiz. Offene Punkte und erwartete Erstattungen stehen auf der ToDo-Seite, bis alles erledigt ist. Abgesagte Reisen erscheinen nicht mehr im Dashboard, in der Verspätungsprüfung, bei den Portal-Mails und den A1-Aufgaben."]},
    {"version": "3.55", "zeit": "2026-11-12 08:10", "aenderungen": [
        "Neu: Hotels kommen jetzt auch als Outlook-Einladung. Ein ganztägiger Eintrag vom Check-in- bis zum Check-out-Tag (blockiert keine Zeit) mit Hotelname und Adresse im Feld „Ort“, dazu Check-in/-out-Zeit, Nächte, Buchungscode und ein Karten-Link. So öffnet der Reisende die Adresse direkt in Google Maps.",
        "Ein Aufenthalt ergibt einen Eintrag, auch wenn Buchungsbestätigung und Rechnung beide als Beleg vorliegen. Ändern sich Datum oder Adresse, wird der Eintrag aktualisiert, bei Stornierung abgesagt. Hotels ohne Check-in-Datum stehen unter „Nicht berücksichtigt“. Schon beendete Aufenthalte werden nicht mehr eingeladen."]},
    {"version": "3.54", "zeit": "2026-10-27 05:50", "aenderungen": [
        "Sicherheit (Meldung von Render zu eMudhra, Node.js und PHP; wir nutzen weder Node.js noch PHP): Der Mail-Abruf und der Mailversand (IMAP/SMTP) prüfen jetzt das Zertifikat und den Namen des Mailservers, bisher prüften sie nichts. Wird das Zertifikat abgelehnt, nennt die Fehlermeldung den Grund; die Mail-Diagnose zeigt eine Zeile „Zertifikat Mail-Eingang“. Notausgang: In Render MAIL_TLS_PRUEFEN=0 eintragen (nur zur Überbrückung).",
        "requirements.txt: certifi 2026.10.23 fest eingetragen (Zertifikatsliste ohne die kompromittierten eMudhra-Zertifikate; gilt für OpenAI, S3 und alle anderen HTTPS-Abrufe), Pillow 13.0.0, pypdf 6.21.2 und python-multipart 0.0.32 (bekannte Sicherheitslücken beim Lesen manipulierter Bilder, PDFs und Uploads). Die Schwachstellen-Prüfung der ganzen Umgebung meldet danach nichts mehr."]},
    {"version": "3.53", "zeit": "2026-10-26 16:40", "aenderungen": [
        "Fehler behoben: Gescannte PDFs, die der Drucker/das DMS in viele schmale Bildstreifen zerlegt hat (Fall Fly Away, Rechnung 9719: 135 Streifen je Seite), wurden nicht erkannt. Die App schickte nur den ersten Streifen (ein dünner Strich) an die KI, die dann Werte erfand (Berlin → New York, 450 €). Solche Seiten werden jetzt als ganze Seite gerendert und von der KI gelesen.",
        "Kann eine Seite nicht gerendert werden (pypdfium2 fehlt), liest die App sie nur mit einem brauchbaren Einzelbild, sonst gar nicht (Meldung „Kein Text“) – nie mehr mit einem Streifen. Bereits falsch abgelegte Belege: auf der Beleg-Seite „Neu analysieren“."]},
    {"version": "3.52", "zeit": "2026-10-26 11:10", "aenderungen": [
        "Fehler behoben: Zu- und Absagen auf Kalendereinladungen (Betreff „Accepted: …“, „Declined: …“) wurden als Beleg abgelegt und von der KI analysiert. Sie entstehen, wenn ein Reisender die Einladung der App in Google Kalender oder Outlook annimmt: Die Antwort geht an das Reisekosten-Postfach.",
        "Der Mail-Abruf erkennt Kalender-Antworten (und Abwesenheitsnotizen) am Kalender-Teil der Mail, legt keinen Beleg an und lässt die Mail ungelöscht, nur als gelesen markiert. Das Ergebnis „Mails abgerufen“ nennt die Anzahl und den Betreff der übersprungenen Mails."]},
    {"version": "3.51", "zeit": "2026-10-25 08:37", "aenderungen": [
        "Fehler behoben: Beim Umschreiben eines Belegs (Belegart „Einreisegenehmigung“ wählen oder „Als Einreisegenehmigung einstufen“) kam „Object of type Decimal is not JSON serializable“. Die Datenbank liefert Beträge als Dezimalzahl, das wurde nicht in das KI-Datenfeld des Belegs übernommen. Betrag und Datum werden jetzt richtig gespeichert.",
        "Der Fehler trat nur auf dem Live-System (Postgres) auf, nicht im Test mit SQLite. Ein Test bildet diese Eigenheit der Datenbank jetzt nach."]},
    {"version": "3.50", "zeit": "2026-10-25 07:05", "aenderungen": [
        "Neu: Einreisegenehmigungen (eTA, ESTA, eVisa, ETIAS) als eigene Belegart. Die KI erkennt sie (auch am Dateinamen, z. B. „eTA_Kanada.pdf“) und legt sie unter der Kategorie „Visum“ ab: ohne Betrag als „🛂 Einreisegenehmigung“ (keine Pflichtfelder, keine Mahnung wegen Betrag oder Bezahlart), mit Gebühr als Quittung bzw. Rechnung, die in den Kosten der Reise zählt. Das Wort „Visa“ einer Kreditkarte und „ETA“ als Ankunftszeit lösen nichts aus.",
        "Visum-Vorschlag fürs Mitarbeiterprofil: Die Beleg-Seite zeigt Art, Land, Gültigkeit, Einreisen, Aufenthaltsdauer und Antragsnummer, den passenden Mitarbeiter (vorausgewählt nach dem Namen auf dem Dokument) und ob das Visum die Reise abdeckt. Ein Klick übernimmt es ins Visa-Profil, mit der Kopie des Belegs als Datei. Offene Vorschläge stehen unter „Offene Aufgaben“.",
        "Bereits abgelegte Belege (z. B. eTA als „Sonstiges“): Die Beleg-Seite bietet „Als Einreisegenehmigung einstufen“ an; die Angaben werden aus dem Beleg-Text gelesen. Genehmigungen vor der Reise stehen im Tagesverlauf ohne Warnung „Belege außerhalb des Reisezeitraums“."]},
    {"version": "3.49", "zeit": "2026-10-23 10:56", "aenderungen": [
        "VMA-Städtesätze: Die App erkennt Städte jetzt auch in anderer Schreibweise. Beispiel: Der Hotelbeleg sagt „New Delhi“, die amtliche Liste führt „Neu Delhi“ – bisher galt deshalb nur der Landessatz Indien. Ebenso Kolkata = Kalkutta, Bengaluru = Bangalore, Bombay = Mumbai, Milan = Mailand, Rome = Rom, Mexico City = Mexiko Stadt u. a.",
        "Hotel-Adresse: Die Stadt wird nicht mehr nur aus dem letzten Adressteil gelesen. „Janpath, New Delhi 110001, India“ oder „Straße 1, 110001 New Delhi“ werden erkannt (Land am Ende, Postleitzahl vor dem Ort). Straßennamen mit Städtenamen („Rue de Paris“) lösen keinen Städtesatz aus.",
        "Land + Ort von Hand (Reise-Seite „🌍 + Land“, z. B. Indien – Neu Delhi) gilt jetzt auch dann, wenn die Automatik zwar das Land, aber keine Stadt gefunden hat. Eine automatisch erkannte Stadt hat weiter Vorrang."]},
    {"version": "3.48", "zeit": "2026-10-22 09:58", "aenderungen": [
        "A1-Bescheinigung (amtliche Online-Fassung): Bei PDFs ohne Textebene (z. B. „Microsoft: Print To PDF“) hat die App bisher nur eingebettete Bilder gelesen, bei Ihren A1 also nur den grünen Kopfbalken oder gar nichts. Jetzt werden die Seiten als Bild gerendert und von der KI gelesen. Neue Bibliothek: pypdfium2 (neue requirements.txt auf Render einspielen).",
        "A1-Erkennung und -Auswertung verbessert: neuer Formulartitel („Rechtsvorschriften der sozialen Sicherheit …“), Feldnummern 1.2/1.3 (Name mit Vorname), 2.2/2.3 (Zeitraum), 6.10 (Ausstellungsdatum), 6.1 (Krankenkasse), Reiseland aus 5.2 (statt Spanien/Schweden/Portugal aus den Fußnoten). Auch der PDF-Titel „Bescheinigung A1 – Onlineversion“ zählt als Hinweis.",
        "Neue Datei-Seitenbilder werden nur bei „gezeichneten“ Seiten gerendert; Scans und Fotos behalten ihr Originalbild in voller Auflösung."]},
    {"version": "3.47", "zeit": "2026-10-21 16:09", "aenderungen": [
        "Dashboard: Der grüne Haken „Alles in Ordnung“ erscheint nur noch, wenn es keine Alarme, keine offenen Aufgaben und keine Visa-Hinweise gibt.",
        "Offene Aufgaben: „Betrag final noch nicht bestätigt“ betrifft nur noch Bar-Belege in Fremdwährung. Kreditkarten-Belege werden nicht mehr doppelt gemeldet (dafür gibt es den Abgleich mit der Kreditkarten-Abrechnung). Gilt auch für „💶 Betrag final offen“ in der Aufgaben-Tabelle."]},
    {"version": "3.46", "zeit": "2026-10-21 15:49", "aenderungen": [
        "Geschwindigkeit: Die App war langsam, weil sie bei jedem Seitenaufruf sehr viele neue Datenbank-Verbindungen aufgebaut hat (Dashboard und „Offene Aufgaben“ je über 100). Die Verbindungen werden jetzt wiederverwendet. Die A1-Aufgaben werden für alle Reisen gesammelt abgefragt (statt je Reise einzeln). Dashboard und Aufgaben-Liste laden dadurch um ein Vielfaches schneller.",
        "Anmeldeprüfung und Datei-Speicher (S3) sparen sich bei jedem Aufruf die Neuverbindung bzw. den Neuaufbau des Clients; die Anmeldeprüfung blockiert andere Anfragen nicht mehr."]},
    {"version": "3.45", "zeit": "2026-10-21 15:15", "aenderungen": [
        "Reisen-Übersicht: Die Spalte „Status“ steht jetzt ganz links.",
        "Anmeldeschlüssel: Ist SESSION_SECRET in Render nicht eingetragen, erzeugt die App einmalig einen zufälligen Schlüssel und speichert ihn in der Datenbank (bleibt bei jedem Neustart gleich). Die Meldung „Fehlende Pflicht-Einstellungen: SESSION_SECRET“ in der Dokumentation entfällt. Ein in Render eingetragener Wert hat weiter Vorrang. Einmalig müssen sich alle neu anmelden."]},
    {"version": "3.44", "zeit": "2026-10-21 15:04", "aenderungen": [
        "Neu: Visa im Mitarbeiterprofil (Karte „🛂 Visa“). Mit „+ Hinzufügen“ Land wählen, gültig von/bis eintragen und optional die Kopie des Visums hochladen (PDF oder Foto).",
        "Dashboard: Läuft ein Visum in den nächsten 4 Wochen ab oder ist es abgelaufen, erscheint ein Hinweis, bis „OK“ geklickt wird. Reist der Mitarbeiter in das Land, liegt die Visum-Kopie im Portal bereit und hängt an seiner Reisemappe.",
        "Länderliste „Land hinzufügen“: Russland, Ukraine, Slowakei, Slowenien und Serbien ergänzt (alle Länder mit Verpflegungssatz sind jetzt wählbar)."]},
    {"version": "3.43", "zeit": "2026-10-21 14:37", "aenderungen": [
        "Termin hinzufügen: Neue Auswahl „👥 Auch für andere Reisen anlegen“. Es werden nur Reisen vorgeschlagen, die sich zeitlich mit dem Termin überlagern (z. B. Kollegen, die zur selben Zeit unterwegs sind). Der Termin, auch eine mehrtägige Montage, wird für jede gewählte Reise einzeln angelegt; deren Reisende bekommen ihre eigene Outlook-Einladung.",
        "Reise-Seite: Der Knopf „🔍 VMA-Debug“ entfällt. Neu im Tagesverlauf: „↺ Alle Tage auf Auto“ (setzt alle manuell markierten Tage zurück und rechnet neu). Die Diagnose-Seite bleibt per Adresse erreichbar."]},
    {"version": "3.42", "zeit": "2026-10-21 13:44", "aenderungen": [
        "Montage über mehrere Tage: In Outlook kommt jetzt eine einzige Einladung als Terminserie an (eine Mail statt einer je Tag). Abweichende Zeiten am Anreise-/Abreisetag stehen darin als Ausnahmen; geänderte oder gelöschte Tage und die Absage laufen ebenfalls über diese eine Einladung. Bereits versendete ältere Montagen bleiben Einzeltermine.",
        "Portal und Reise-Seite gleichen sich jetzt in beide Richtungen ab: Mahlzeiten, Land, Sätze, halber Satz und Reisezeiten von der Reise-Seite erscheinen im Portal (auch bei geänderten Reisedaten), Eingaben aus dem Portal landen verlässlich auf der Reise-Seite. Die Reise-Seite zeigt zusätzlich Portal-Zeiten, Notizen und Kilometer.",
        "Portal: neue Karte „📄 Reiseunterlagen“ mit Link zur Krankenversicherung (Reise-PDFs aus den Einstellungen) und bei Europa-Reisen zur eigenen A1-Bescheinigung."]},
    {"version": "3.41", "zeit": "2026-10-21 12:36", "aenderungen": [
        "Neu: Einstellungen › 📎 Reise-PDFs. Dort lädt der Organisator PDFs hoch (z. B. Kopie der Krankenversicherung), für alle Mitarbeiter oder nur für einen. Die Reisemappe (Reiseplan-PDF) bekommt sie automatisch hinten angehängt, mit einer Seite „Anlagen“ (Inhaltsverzeichnis) und Lesezeichen. Bei mehreren Reisenden gibt es je Mitarbeiter eine eigene Mappe. Die E-Mail-Variante hat nie Anlagen.",
        "Neu: A1-Bescheinigung für Reisen in Europa (EU, EWR, Schweiz, Vereinigtes Königreich). Die App legt dafür automatisch eine Aufgabe an (Offene Aufgaben und Dashboard), je Reisendem. Die A1 wird auf der Reise-Seite hochgeladen oder per Mail mit dem Reisecode geschickt, am Inhalt erkannt, als Belegart „A1-Bescheinigung“ abgelegt (ohne Betrag, keine Kosten), dem Reisenden zugeordnet und auf Gültigkeit für die ganze Reise geprüft. Sie kommt automatisch in die Reisemappe des Mitarbeiters."]},
    {"version": "3.40", "zeit": "2026-10-20 19:17", "aenderungen": [
        "Beleg-Daten nachtragen: Das Land ist jetzt eine Auswahlliste mit ISO-Code und Klarnamen (z. B. DE – Deutschland, IT – Italien, MX – Mexiko). Häufige Reiseländer stehen oben, darunter alle Länder von A bis Z.",
        "Ein bereits gespeichertes Land, das nicht in der Liste steht, bleibt als eigene Option erhalten und wird nicht stillschweigend überschrieben."]},
    {"version": "3.39", "zeit": "2026-10-19 19:57", "aenderungen": [
        "Portal: Hinter jeder Uhrzeit steht jetzt ein Zeitzonen-Menü. Vorgeschlagen ist immer die Ortszeit des Landes der Tageskarte. Wer eine Zeit in einer anderen Zeitzone kennt (z. B. deutsche Zeit), wählt sie dort aus.",
        "Die Stunden und Zuschläge rechnen die echte verstrichene Zeit (Abflug 06:00 deutsche Zeit, Landung 09:00 Ortszeit Rumänien = 2:00). Nacht, Wochentag und Feiertag richten sich nach der Ortszeit. Abschluss und PDF zeigen abweichende Zeitzonen an."]},
    {"version": "3.38", "zeit": "2026-10-19 17:56", "aenderungen": [
        "Portal: Alle Angaben der Reisenden (Mahlzeiten, Zeiten, Notizen, Kilometer) werden jetzt mit einem einzigen Knopf „💾 Alle Änderungen speichern“ gesichert, der unten am Bildschirm sichtbar bleibt. Die Seite lädt nicht mehr nach jedem Tag neu. Ein Hinweis zeigt ungespeicherte Änderungen, und der Browser fragt nach, bevor man die Seite verlässt.",
        "Gespeichert werden nur Tage, die sich geändert haben (unberührte Tage bleiben automatisch berechnet). Kilometer: mehrere Fahrten in einem Schritt, Löschen per Haken. Eine unlesbare Uhrzeit überspringt nur diesen Tag und wird gemeldet. Die alte Einzel-Speichern-Adresse prüft jetzt, dass der Tag zum eigenen Link gehört."]},
    {"version": "3.37", "zeit": "2026-10-19 17:30", "aenderungen": [
        "Neu: Arbeitsstunden und Zuschläge. Aus den Reise- und Arbeitszeiten, die die Reisenden im Portal eintragen, rechnet die App minutengenau Stunden, Nachtstunden, Samstag, Sonntag, Feiertag und die Zuschlagsstunden aus. Zu sehen im Abschluss (je Tag und Summe je Mitarbeiter, mit Stunden je Zuschlagssatz) und im Abschluss-PDF.",
        "Neu: Einstellungen › ⏱ Zuschläge. Dort stehen Zuschlag Reisezeit (0 %), Arbeitszeit (25 %), Nacht (25 %), Samstag (50 %), Sonntag (100 %), Feiertag (100 %), Beginn von Nacht (22:00) und Tag (06:00), die Wahl „addieren oder nur der höchste“ und das Bundesland für die Feiertage (Bayern). Die Tabelle dafür legt die App beim Start selbst an."]},
    {"version": "3.36", "zeit": "2026-10-19 17:08", "aenderungen": [
        "Neu: Termin-Typ „🔧 Montage“. Beim Hinzufügen eines Termins gibt man das erste Datum und „Montage bis“ an; die App legt für jeden Tag der Spanne einen Termin an, Standard 07:00–16:00 (die Uhrzeiten oben lassen sich ändern). Für den Anreise- und den Abreisetag können eigene Zeiten eingetragen werden.",
        "Geprüft wird: letzter Tag nicht vor dem ersten, höchstens 60 Tage, „bis“ nach „von“, Montage innerhalb des Reisezeitraums. Ein einzelner Tag (Feld „Montage bis“ leer) legt nur einen Termin an."]},
    {"version": "3.35", "zeit": "2026-10-19 16:56", "aenderungen": [
        "Neu: Die VMA-Tage werden jetzt automatisch angelegt, sobald eine Reise erstellt wird, und danach bei jeder Änderung aktualisiert (Reisedaten, Länder, neue, geänderte oder gelöschte Hotel-/Flugbelege, Beleg einer Reise zugeordnet). „VMA berechnen“ ist vor dem Eintragen von Terminen nicht mehr nötig. Wird der Reisezeitraum verkürzt, entfallen die überzähligen Tage (manuell geänderte Tage bleiben).",
        "Neu: Ändert sich Land oder Satz eines Tages gegenüber vorher, zeigt der Tag den Hinweis „Satz geändert: vorher … → jetzt …“ mit Knopf OK. Kann für einen Tag kein Land erkannt werden, steht dort „Land nicht erkannt – es gilt Deutschland“. Die Spalte satz_hinweis wird beim Start automatisch angelegt."]},
    {"version": "3.34", "zeit": "2026-10-19 16:46", "aenderungen": [
        "Neu: Am Bewirtungsbeleg gibt es das Feld „Davon Bewirtung“ (Teilbetrag). Enthält eine Rechnung mehr als die Bewirtung (z. B. Hotelrechnung 520 EUR mit 70 EUR Abendessen für Gäste), trägt der Reisende nur den Bewirtungsanteil ein. Leer = ganze Rechnung ist Bewirtung (wie bisher).",
        "Abschluss, Abschluss-PDF und Reise-Seite weisen Hotel und Bewirtung getrennt aus (z. B. Hotel 450 EUR, Bewirtung 70 EUR); die Gesamtsumme bleibt unverändert. Bei Fremdwährung wird der Anteil im gleichen Verhältnis umgerechnet. Die Spalte wird beim Start automatisch angelegt."]},
    {"version": "3.33", "zeit": "2026-10-19 16:38", "aenderungen": [
        "Neu: Liste „Kreditkarten-Belege Ausland“ (Einstellungen › 🌍) für den Abgleich mit der VISA-Abrechnung. Sie enthält jede mit Kreditkarte bezahlte Rechnung und Quittung aus dem Ausland, in Fremdwährung oder in EUR mit Land außerhalb Deutschlands. Bis zum Abgleich bleibt der Betrag in Originalwährung führend, der Euro-Wert daneben ist geschätzt (≈).",
        "Nachtragen direkt in der Liste: Datum der Kartenabrechnung, Euro-Betrag und Gebühr eintragen oder bei EUR-Belegen „abgeglichen“ ankreuzen. Filter nach Status und Reise, CSV-Export für Excel. Unter „Offene Aufgaben“ steht die Zahl der noch abzugleichenden Belege."]},
    {"version": "3.32", "zeit": "2026-10-19 16:31", "aenderungen": [
        "Neu: Rechnungen und Quittungen lassen sich einzeln an Habel senden, und zwar nur von Hand. Auf der Reise-Seite listet die neue Karte „Belege einzeln an Habel senden“ alle Rechnungen und Quittungen der Reise; der Knopf „Einzeln senden“ schickt eine Mail mit genau diesem Beleg (mit Prüf-Deckblatt). Voraussetzung: Beleg geprüft und Original gespeichert. Ein schon gesendeter Beleg lässt sich nur nach ausdrücklicher Bestätigung erneut senden.",
        "Der Einzelversand wird in einer eigenen Spalte vermerkt (belege.habel_einzel_am, wird beim Start automatisch angelegt) und ändert den Stand „an Habel gesendet“ der Reise nicht. Die Übergabe der ganzen Reise bleibt unverändert und enthält alle Belege."]},
    {"version": "3.31", "zeit": "2026-10-19 16:26", "aenderungen": [
        "Neu: Belege mit der Bezahlart „Durch Kunde“ zählen nie in der Summe (Abschluss, PDF, Kosten-Kachel, Tagessumme) und brauchen keine Rechnung oder Quittung. Eine solche Buchungsbestätigung löst keine Warnung „Jede Buchung braucht eine Rechnung“ mehr aus, und die Hinweise „Betrag final offen“ und „Kurs fehlt“ entfallen.",
        "Vermerk: Im Abschluss und im PDF stehen diese Belege in einer eigenen Zeile „Durch Kunde direkt bezahlt – zählt nicht in der Summe“, im Tagesverlauf mit dem Hinweis „durch Kunde direkt bezahlt“ und ohne Euro-Umrechnung."]},
    {"version": "3.30.1", "zeit": "2026-10-19 16:21", "aenderungen": [
        "Ursache der falschen MwSt. bei Fly Away (Beleg #56) gefunden: Bei Scans und Fotos las die KI nur die erste Seite. Die Rechnung weist die MwSt. aber auf Seite 2 aus („Enthaltene Mehrwertsteuer“: 12,35 EUR, nur 19 % auf die Ticketvermittlung; der Flug hat 0 %). Jetzt liest die KI alle Seiten eines Scans (höchstens 4), beim Hochladen, bei mehrseitigen TIF-Scans und bei „Beleg neu auslesen“.",
        "Ein gescanntes PDF ohne Text (Scanner-PDF) wird beim Hochladen jetzt per Bilderkennung gelesen. Bisher meldete die Analyse „Kein Text vorhanden“. Bei mehreren Steuersätzen auf einem Beleg gilt: MwSt. = Summe der ausgewiesenen Steuerbeträge, Netto = Brutto minus MwSt. Beleg #56: bitte einmal „Beleg neu auslesen“."]},
    {"version": "3.30", "zeit": "2026-10-19 16:15", "aenderungen": [
        "Fehler behoben: Die MwSt. bei Flug- und Bahn-Belegen war falsch (Fall Fly Away, Beleg #56: Die KI rechnete 19 % auf den ganzen Rechnungsbetrag hoch, obwohl die MwSt. bei einem Reisebüro nur für die Servicepauschale gilt, nicht für den Flugpreis). Neue Regel für die KI: MwSt. und Netto nur übernehmen, wenn sie auf dem Beleg stehen. Bei Flug, Bahn-Fernverkehr, Fernbus, Schiff, Reisebüro-Rechnungen und Visa-Gebühren wird nie selbst gerechnet.",
        "Zusätzlich prüft die App selbst: Bei Flug und Bahn werden Netto und MwSt. geleert, wenn die KI sie berechnet hat oder der MwSt.-Betrag nicht im Belegtext steht. Ältere Flug-/Bahn-Belege mit hochgerechneter MwSt. werden beim Start einmalig bereinigt (Foto-Belege bleiben unberührt). „Beleg neu auslesen“ holt eine aufgedruckte MwSt. wieder."]},
    {"version": "3.29.3", "zeit": "2026-10-19 16:09", "aenderungen": [
        "Fehler behoben: Die „Summe Belege“ je Tag im Tagesverlauf addierte Beträge in Fremdwährung als Euro (Fall Reise 26-007: 81012.00 INR + 746.30 EUR + 115.90 EUR ergab 81874.20 EUR). Jetzt rechnet die Summe in Euro nach denselben Regeln wie Abschluss und Kosten-Kachel: Euro-Betrag laut Abrechnung, sonst geschätzter Euro-Wert, Anteil an der Buchung, Gebühren. Buchungen, die durch Rechnungen belegt sind, und Zahlungsnachweise zählen nicht doppelt.",
        "Anzeige: Der Fremdwährungsbetrag bleibt der führende Betrag, der Euro-Wert steht daneben („81012.00 INR (≈ 972.14 EUR)“; ≈ = geschätzt, = laut Abrechnung). Fehlt der Kurs, steht „Kurs fehlt“ und die Summenzeile nennt, wie viele Belege fehlen. Ein Hinweis erklärt, warum ein Betrag nicht oder nur als Rest zählt."]},
    {"version": "3.29.2", "zeit": "2026-10-19 15:36", "aenderungen": [
        "Sicherheit: Die Anmeldung wurde bisher mit einem festen, im Programm stehenden Schlüssel gesichert, wenn SESSION_SECRET nicht eingetragen war (Meldung „Fehlende Pflicht-Einstellungen: SESSION_SECRET“ in der Dokumentation). Wer diesen Standardwert kennt, könnte ein gültiges Login-Cookie bauen. Jetzt leitet die App ohne SESSION_SECRET einen nicht öffentlichen Ersatzschlüssel aus anderen geheimen Einstellungen ab; einen festen Standardwert gibt es nicht mehr.",
        "Einmalig müssen sich alle Benutzer neu anmelden (der Schlüssel ändert sich). Die Dokumentation erklärt, wie SESSION_SECRET in Render eingetragen wird; auch dann ist einmal neues Anmelden nötig."]},
    {"version": "3.29.1", "zeit": "2026-10-19 13:53", "aenderungen": [
        "Fehler behoben: Bei manchen Belegen (Fall Uber-Stornoquittung #216) erschien keine Prüfung. Die KI hatte die Belegart „Sonstiges“ gesetzt, und diese Art ist nicht prüfpflichtig. Jetzt wird ein Beleg mit Betrag, bei dem die KI „Sonstiges“ oder nichts liefert, als Quittung eingestuft; die KI-Anweisung dazu ist präzisiert (Zahlungsbelege, auch Stornogebühren, sind Quittungen).",
        "Bei bereits vorhandenen Belegen mit nicht prüfpflichtiger Belegart zeigt die Beleg-Seite jetzt einen Hinweis mit dem Knopf „Als Quittung einstufen“, statt die Prüfung stillschweigend auszublenden."]},
    {"version": "3.29", "zeit": "2026-10-19 13:41", "aenderungen": [
        "Bildformat TIF/TIFF wird erkannt: beim Hochladen (Beleg-Seite, Portal, Bewirtung) und als Mail-Anhang, auch wenn Browser oder Mail nur „octet-stream“ melden oder die Endung fehlt (Erkennung am Inhalt). Der Scan wird wie ein Foto zu PDF gewandelt und per Bilderkennung gelesen; mehrseitige TIF-Scans ergeben ein PDF mit allen Seiten (höchstens 20), die KI liest die erste Seite.",
        "Bei Bildern mit Transparenz (PNG) ist der Hintergrund im PDF jetzt weiß statt schwarz."]},
    {"version": "3.28", "zeit": "2026-10-16 19:40", "aenderungen": [
        "Zahlungsnachweis: Ein Beleg, der nur die Zahlung belegt (Fall PayU über 194.50 EUR zur IndiGo-Buchung über 19725 INR und ihren Teilrechnungen), wurde bisher zusätzlich zu den Rechnungen gezählt (424.50 statt 194.50 EUR, „Rechnungen liegen über der Buchung“). Jetzt erkennt die App ihn selbst: Eine Quittung oder ein Kartenbeleg neben echten Rechnungen derselben Gruppe zählt nicht extra, wenn er in anderer Währung lautet und die Rechnungen die Buchung schon voll decken, oder wenn sein Betrag genau der Buchung bzw. der Rechnungssumme entspricht. Andere Beträge (z. B. eine zusätzliche Restaurant-Quittung) zählen wie bisher.",
        "Der Zahlungsnachweis liefert den echten Euro-Betrag: Hat die Buchung keinen bestätigten Euro-Betrag, verteilt die App die 194.50 EUR anteilig auf die Rechnungen (94.72 + 99.78). Beleg-Seite, Abschluss und PDF benennen den Zahlungsnachweis („zählt nicht extra“); er geht weiterhin als eigenes PDF an Habel."]},
    {"version": "3.27", "zeit": "2026-10-16 18:54", "aenderungen": [
        "Buchung mit Teilrechnungen, von denen eine keinen erkannten Betrag hat (Fall IndiGo: Buchung 19725 INR, Rechnung 9606 INR, Rechnung ohne Betrag): Der Beleg ohne Betrag wird jetzt namentlich genannt (Beleg-Seite, Abschluss, PDF, Hinweise). Auf der Beleg-Seite steht direkt ein Feld „Betrag speichern“ mit dem Rest der Buchung als Vorschlag (10119.00 INR) und ein Knopf „Beleg neu auslesen“. Bei Fremdwährung wird der Kurs vom Schwester-Beleg übernommen.",
        "Abrechnung: Der echte Euro-Betrag und das Auslandsentgelt aus der Kreditkartenabrechnung liegen meist an der Buchung, nicht an den Teilrechnungen. Bisher gingen sie verloren, sobald die Rechnungen die Buchung belegten. Jetzt bekommt jede Rechnung ohne eigenen bestätigten Euro-Betrag ihren Anteil (Rechnungsbetrag / Buchungsbetrag), auch der noch fehlende Rest. Abschluss, PDF und Kosten-Kachel summieren damit genau den abgerechneten Betrag; in der Tabelle steht „Anteil der Buchung“."]},
    {"version": "3.26.1", "zeit": "2026-10-16 08:50", "aenderungen": [
        "Fehler behoben: Die Seite konnte komplett einfrieren („Antwort hat zu lange gedauert“), bis der Dienst neu gestartet wurde. Ursache: Der Mail-Abruf (Knopf und Cron alle 5 Minuten) wartete ohne Zeitlimit auf den Mailserver und hielt dabei die ganze App an.",
        "Der Abruf läuft jetzt im Hintergrund (eigener Thread), die Seite bleibt währenddessen bedienbar. Am Mailserver gilt ein Zeitlimit von 30 Sekunden je Schritt; danach meldet der Abruf einen Fehler (HTTP 500 beim Cron), statt zu hängen."]},
    {"version": "3.26", "zeit": "2026-10-15 20:02", "aenderungen": [
        "Buchung und Rechnungen: Eine Buchungsbestätigung (Betrag x) mit mehreren Rechnungen/Quittungen (x1 + x2 = x) wird jetzt sauber verknüpft, gerechnet und angezeigt. Die Beleg-Seite zeigt „Buchung 300.00 EUR · Rechnungen 120.00 + 180.00 = 300.00 EUR · vollständig belegt“, macht Vorschläge, wenn die Summe genau passt (ein Klick: „Alle verknüpfen“), und verknüpft mehrere Belege auf einmal per Ankreuzen. Beim Eingang werden Belege mit gleichem Buchungscode in derselben Reise automatisch verknüpft.",
        "Abschluss, PDF und Kosten-Kachel: Eine vollständig belegte Buchung zählt nicht doppelt. Decken die Rechnungen nur einen Teil, steht der offene Rest als Zeile „Rest der Buchung“ in der Summe (vorläufig), ohne Rechnung zählt die ganze Buchung vorläufig. Warnkasten und neue Karte „Buchungen und zugehörige Rechnungen“ zeigen, was fehlt; auch in „Offene Aufgaben“ (nach Rückkehr) und als Hinweis bei der Habel-Übergabe.",
        "Fehler behoben: Eine Rechnung mit demselben Buchungscode wie die Buchungsbestätigung (oder gleichem Betrag, Anbieter und Datum) wurde bisher als Duplikat verworfen oder als „Änderung“ behandelt. Buchung und Rechnung sind jetzt getrennte Belege, ebenso zwei Rechnungen mit verschiedener Rechnungsnummer."]},
    {"version": "3.25", "zeit": "2026-10-15 15:50", "aenderungen": [
        "Neu: Die Adresse /cron/mails holt neue Belege aus dem Postfach (gedacht für einen Cron-Aufruf alle 5 Minuten, z. B. per crontab auf dem Hetzner-Server). Gleiche Verarbeitung wie der Knopf „Mails abrufen“. Es läuft immer nur ein Abruf; bei einem Fehler antwortet die Adresse mit HTTP 500, damit der Cron-Dienst es meldet.",
        "Habel-Info neu gestaltet: Am Beleg steht jetzt der Stand der ganzen Reise (Fortschrittsbalken „n von m Belegen geprüft“, noch offene Belege als Links, Knopf zur Reise-Übergabe). Dashboard und „Offene Aufgaben“ melden Reisen, die zur Übergabe bereit sind, statt einzelner ungesendeter Belege. Die Liste der abgeschlossenen Reisen zeigt den Habel-Stand je Reise."]},
    {"version": "3.24.4", "zeit": "2026-10-15 15:30", "aenderungen": [
        "Mail-Abruf: Ein weitergeleitetes PDF wurde nicht als Anhang erkannt (Fall IndiGo-Rechnung), stattdessen wurde nur der Mailtext zum Beleg. Ursache: Kleine Anhänge, die die Mail als „inline“ markiert (typisch bei Weiterleitung vom Handy), wurden wie Signatur-Logos verworfen. Diese Regel gilt jetzt nur noch für Bilder, nicht mehr für PDF und XML.",
        "Anhänge werden jetzt am Inhalt erkannt (PDF, JPG, PNG, WEBP, HEIC), auch mit falschem Mail-Typ, fehlender Endung oder fehlendem Namen. WEBP- und HEIF-Bilder werden korrekt als Bild verarbeitet.",
        "Neu: Wird nur der Mailtext zum Beleg, obwohl die Mail weitere Teile hat oder im Text einen Anhang nennt, zeigt „Mails abrufen“ die Teile der Mail (Typ, Name, Größe) an."]},
    {"version": "3.24.3", "zeit": "2026-10-15 14:50", "aenderungen": [
        "Abschluss (Seite und PDF): neue Summe der geflogenen Flugsegmente, mit Liste (Datum, Reisender, Flug, Strecke) und Aufteilung je Reisendem. Zugfahrten zählen nicht – auch nicht mit LH-Nummer (Lufthansa Express Rail / Rail&Fly, erkannt an Bahnhof im Ortsnamen, Bahnhofs-Code wie QKL/ZWS oder Zug in der Gesellschaft). Stornierte Flüge zählen nicht.",
        "Der automatische Portal-Link (Cron) geht nur noch an Reisen, die ab dem 16.10.2026 angelegt wurden. Bestandsreisen bekommen keine automatische Mail. Von Hand senden geht weiter."]},
    {"version": "3.24.2", "zeit": "2026-10-15 14:40", "aenderungen": [
        "Portal-Link beginnt jetzt immer mit https:// (aus PORTAL_BASE_URL, sonst aus der von Render gesetzten Adresse, sonst aus der Adresse der aufgerufenen Seite). Vorher stand nur „/portal/…“ in Mail und Reise-Seite. Auf der Reise-Seite ist der Link anklickbar.",
        "Alle Mails tragen jetzt Datum und eine eindeutige Message-ID. Ein erneut gesendeter Portal-Link kam bisher nicht an, vermutlich weil der Empfänger-Server ihn als Doppeltes verworfen hat. „Erneut senden“ setzt zusätzlich „Erneut:“ vor den Betreff."]},
    {"version": "3.24.1", "zeit": "2026-10-15 14:35", "aenderungen": [
        "Handbuch korrigiert: Anmelden können sich nur Organisatoren. Reisende bekommen kein Passwort, sondern nur ihren Portal-Link. Betrifft die Kapitel „Anmeldung, Rollen und Zugriff“, „Mitarbeiter verwalten“ und das Seitenverzeichnis.",
        "Sonst keine Änderung am Programm."]},
    {"version": "3.24", "zeit": "2026-10-15 14:20", "aenderungen": [
        "Neu: Handbuch unter Einstellungen › „📖 Dokumentation“ – als Seite und als PDF. Teil A für Reisende (im Portal über „📖 Anleitung“ und als eigene PDF zum Weitergeben), Teil B für Organisatoren, Teil C Einstellungen und Betrieb mit dem aktuellen Stand aller Einstellungen, Cron-Aufgaben, Fehlersuche, Änderungsverlauf und Seitenverzeichnis.",
        "Das Handbuch wird bei jedem Release mitgepflegt. Automatische Tests schlagen fehl, wenn eine neue Einstellung oder Seite nicht darin steht.",
        "Die Testversand-Seite (Knopf „🧪 Test“) ist entfernt. Die Mail-Diagnose hat jetzt eine eigene Kachel in den Einstellungen."]},
    {"version": "3.23.3", "zeit": "2026-10-15 13:25", "aenderungen": [
        "Mailversand: Alle Einladungen und Portal-Mails eines Laufs gehen jetzt über eine einzige Verbindung (eine Anmeldung statt einer je Mail). Vorher bremste UDAG nach den ersten Mails mit „timed out“.",
        "Bricht die Verbindung ab, wird die Mail einmal mit einer neuen Verbindung wiederholt. Verbindungsaufbau wartet höchstens 15 Sekunden, das Senden selbst weiter SMTP_TIMEOUT (Standard 30)."]},
    {"version": "3.23.2", "zeit": "2026-10-15 13:05", "aenderungen": [
        "Neu: Seite „Mail-Diagnose“ (Knopf auf der Testversand-Seite). Sie prüft Schritt für Schritt Servername, Erreichbarkeit der Postausgangs-Ports, Anmeldename und Anmeldung und nennt am Ende die wahrscheinliche Ursache. Es wird keine Mail gesendet.",
        "Ist der Mailserver nicht erreichbar, bricht der Versand nach dem ersten Fehler ab (statt je Termin 30 Sekunden zu warten). Die SMTP-Verbindung wird nach jedem Versand sauber geschlossen.",
        "Optional: SMTP_TIMEOUT (Sekunden, Standard 30)."]},
    {"version": "3.23.1", "zeit": "2026-10-15 14:35", "aenderungen": [
        "Mailversand: Fehlt eine Einstellung, nennt die Meldung jetzt genau, welche (SMTP_HOST, SMTP_USER/IMAP_USER, SMTP_PASS/IMAP_PASS, bei Habel auch DMS_EMAIL_TO). Vorher stand nur „SMTP nicht konfiguriert“.",
        "Gilt für Outlook-Einladungen, Portal-Mails, Testversand und die Habel-Übergabe."]},
    {"version": "3.23", "zeit": "2026-10-14 16:20", "aenderungen": [
        "Neu: Seite „Testversand“ je Reise (Knopf „🧪 Test“ auf der Reise-Seite). Sie nutzt die vorhandenen Reisen und Belege aus dem IMAP-Bestand und schickt alles nur an eine Testadresse (vorausgefüllt mit Ihrer eigenen).",
        "Outlook-Test: alle Flüge, Züge und Termine der Reise als Test-Einladung – unabhängig vom Haken im Profil. Portal-Test: die Portal-Mail jedes Reisenden mit dessen echtem Link.",
        "Der echte Versandstatus bleibt unberührt: nichts wird als „gesendet“ vermerkt, der automatische Versand läuft später normal."]},
    {"version": "3.22.1", "zeit": "2026-10-14 16:40", "aenderungen": [
        "Habel-Übergabe: Neuer Knopf „Vorschau: Dateien der Mail“. Die Seite zeigt Empfänger, Betreff und Text und listet alle Dateien der Mail zum Anklicken (mit Seiten und Größe) – ohne etwas zu senden. Funktioniert auch, solange noch nicht alle Belege geprüft sind.",
        "Prüf-Deckblatt: „&“ in Anbieternamen wird richtig dargestellt (stand zuvor als „&amp;“)."]},
    {"version": "3.22", "zeit": "2026-10-14 16:10", "aenderungen": [
        "Habel-Übergabe neu: Eine E-Mail je Reise mit der Reisekostenabrechnung und jedem Beleg als eigenem PDF (mit Prüf-Deckblatt). Der Knopf „An Habel“ sitzt jetzt auf der Reise-Seite neben „Abschluss“.",
        "Vor dem Senden zeigt die Seite, welche Belege geprüft sind. Solange ein Beleg nicht geprüft ist oder das Original fehlt, ist das Senden gesperrt. Erneutes Senden braucht einen Haken.",
        "Der Einzel-Knopf „Jetzt an Habel übertragen“ am Beleg entfällt; der Beleg zeigt nur noch den Status und führt zur Reise-Übergabe. Grenze für die Mailgröße: HABEL_MAX_MB (Standard 15)."]},
    {"version": "3.21.3", "zeit": "2026-10-14 15:30", "aenderungen": [
        "Dashboard und Abrechnung: „Auslandsbeleg ohne Wechselkurs – Kurs nachtragen“ erscheint nur noch, wenn wirklich ein Kurs nachzutragen ist.",
        "Nicht mehr gemeldet werden: Bewirtungs- und Vorschussbelege (haben keinen eigenen Kurs) sowie Belege, deren Euro-Betrag schon bestätigt ist."]},
    {"version": "3.21.2", "zeit": "2026-10-14 15:10", "aenderungen": [
        "Bewirtungsbeleg: Er braucht immer einen Originalbeleg (auch einen selbst erstellten Eigenbeleg). Die Option „kein Originalbeleg“ und das Feld Trinkgeld entfallen; Betrag, Trinkgeld und Wechselkurs stehen nur am Originalbeleg. Der Bewirtungsbeleg hat keinen eigenen Betrag und keinen eigenen Kurs mehr.",
        "Wechselkurs der KI-Schätzung war verdreht gespeichert (18,2 MXN je EUR statt 0,0549 EUR je MXN). Neue Analysen speichern ihn richtig, bestehende Belege werden automatisch korrigiert.",
        "Reste aus 3.21.1 (Trinkgeld als Betrag am Bewirtungsbeleg) werden beim Start, über /init und nach jeder Änderung entfernt."]},
    {"version": "3.21.1", "zeit": "2026-10-14 10:20", "aenderungen": [
        "Das Trinkgeld einer Bewirtung zählt jetzt in der Reisekostenabrechnung. Bei Fremdwährung wird der Euro-Wert nach dem Kurs des Rechnungsbelegs gerechnet und folgt automatisch, wenn dieser Kurs später geändert wird.",
        "Selbst erzeugte Belege (Bewirtung, Vorschuss, Bargeld) lassen sich nicht mehr per KI neu analysieren oder anonymisieren – das hatte den Bewirtungsbeleg überschrieben.",
        "Bereits überschriebene Bewirtungs- und Vorschussbelege werden beim Start, über /init und nach jeder Änderung automatisch aus den Buchungsdaten wiederhergestellt."]},
    {"version": "3.21", "zeit": "2026-10-14 10:05", "aenderungen": [
        "Neu: Im Profil gibt es den Haken „Reisetermine als Outlook-Einladung senden“. Dann bekommt der Reisende für jeden Flug, Zug und manuellen Termin eine Einladung (Zeiten, Nummer, Sitz, Terminal/Gleis).",
        "Änderungen und Stornos werden automatisch nachgeführt (aktualisierter bzw. abgesagter Termin). Je Reise: Seite „Outlook-Einladungen“ mit Status und Knopf „Jetzt senden“.",
        "Sitzplatz wird von der KI aus dem Beleg gelesen und lässt sich bei der Umbuchung eintragen. Beim Kürzel-Ändern bleiben jetzt Rollen und Kartendaten erhalten."]},
    {"version": "3.20.1", "zeit": "2026-10-12 09:35", "aenderungen": [
        "Fehler behoben: Bewirtungs- und Vorschussbelege wurden nach „Daten nachtragen“ fälschlich als „Pflichtfelder fehlen“ (Betrag, Eventdatum) markiert.",
        "Bereits falsch markierte Belege werden beim Start bzw. über /init automatisch wieder auf vollständig gesetzt.",
        "Bei diesen selbst erzeugten Belegen entfallen die KI-Knöpfe und das Wechselkurs-Formular."]},
    {"version": "3.20", "zeit": "2026-10-12 08:33", "aenderungen": [
        "Bewirtungsbeleg vereinfacht: nur Beleg wählen, Anlass und Gast eintragen. Tag, Ort, Betrag und Währung kommen aus dem Beleg.",
        "Die Versionsnummer in der oberen Leiste ist jetzt ein Link zu dieser Änderungsliste."]},
    {"version": "3.19.1", "zeit": "2026-10-12 08:20", "aenderungen": [
        "Fehler behoben: Kurs nachtragen bei Belegen ohne Betrag (z. B. Quittungen) brach mit „float() … NoneType“ ab.",
        "Belege ohne Betrag zeigen keinen Hinweis „Kurs fehlt“ mehr."]},
    {"version": "3.19", "zeit": "2026-10-12 08:01", "aenderungen": [
        "Währungsliste erweitert (u. a. MXN) und aus dem gewählten Beleg übernommen.",
        "Beim Bestätigen ist der Name mit dem angemeldeten Mitarbeiter vorausgefüllt.",
        "Neu: Kachel „Versionen“ in den Einstellungen mit diesem Änderungsverlauf."]},
    {"version": "3.18", "zeit": "2026-10-11 01:07", "aenderungen": [
        "Neu: Reisevorschuss / Bargeld-Konto (Auszahlung, Rückgabe, Geldautomat, Kurse von Hand, Bestätigung im Portal).",
        "Bewirtung: Hinweis ab 250 €, Warnung bei mehr als 14 Tagen, Querverweis im Prüf-Deckblatt.",
        "Datensicherung enthält jetzt Bewirtungsbelege und Bargeld-Buchungen."]},
    {"version": "3.17", "zeit": "2026-10-11 00:22", "aenderungen": [
        "Neu: Bewirtungsbeleg im Portal (Eigenbeleg mit elektronischer Bestätigung, PDF, Versionen, Prüfsumme).",
        "Bewirtungsbelege erscheinen in Prüfung, ToDo-Liste und Abschluss."]},
]
APP_VERSION  = VERSIONEN[0]["version"]

# Belegarten, die der Organisator prüft (Prüf-Deckblatt) und die an die DMS-Stelle (Habel) gehen
PRUEF_BELEGARTEN = ("Rechnung", "Quittung", "Bewirtungsbeleg",
                    "Vorschussquittung", "Rueckgabequittung", "Bargeldbeschaffung")
PRUEF_SQL = "(" + ",".join(f"'{a}'" for a in PRUEF_BELEGARTEN) + ")"

# Von der App selbst erzeugte Belege (Eigenbelege): kein Betrag, keine KI-Analyse, keine Rechnungs-Pflichtfelder
EIGENBELEG_ARTEN = ("Bewirtungsbeleg", "Vorschussquittung", "Rueckgabequittung", "Bargeldbeschaffung")
EIGENBELEG_SQL = "(" + ",".join(f"'{a}'" for a in EIGENBELEG_ARTEN) + ")"

# ── CSS + HTML Shell ──────────────────────────────────────────────────────────
# ── CSS + HTML Shell ───────────────────────────────────────────────────────────
CSS = """
:root {
    --bg: #f0f4f8;
    --white: #ffffff;
    --border: #dde3ea;
    --border-strong: #c4cdd8;
    --text: #0d1b2a;
    --muted: #5a6a7a;
    --light: #8fa0b0;
    --blue: #1a56db;
    --blue-d: #1344b8;
    --blue-l: #eff4ff;
    --blue-nav: #0f2d6e;
    --green: #047857;
    --green-l: #ecfdf5;
    --amber: #b45309;
    --amber-l: #fffbeb;
    --red: #c81e1e;
    --red-l: #fef2f2;
    --radius: 10px;
    --radius-s: 6px;
    --shadow: 0 1px 3px rgba(0,0,0,.06), 0 1px 2px rgba(0,0,0,.04);
    --shadow-md: 0 4px 12px rgba(0,0,0,.08);
}
* { box-sizing: border-box; margin: 0; padding: 0; }
body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    font-size: 14px;
    line-height: 1.5;
}

/* Navigation */
nav {
    background: linear-gradient(135deg, #0f2d6e 0%, #1a56db 100%);
    padding: 0 28px;
    display: flex;
    align-items: center;
    gap: 0;
    position: sticky;
    top: 0;
    z-index: 100;
    box-shadow: 0 2px 12px rgba(15,45,110,.3);
    height: 60px;
}
.nav-brand {
    display: flex;
    align-items: center;
    margin-right: 32px;
    padding: 4px 0;
    text-decoration: none;
    flex-shrink: 0;
}
.nav-brand img {
    height: 42px;
    width: auto;
    filter: brightness(0) invert(1);
    opacity: 0.95;
}
.nav-link {
    color: rgba(255,255,255,0.7);
    text-decoration: none;
    font-size: 13px;
    font-weight: 500;
    padding: 20px 14px;
    border-bottom: 3px solid transparent;
    transition: color .15s, border-color .15s;
    white-space: nowrap;
    letter-spacing: .01em;
}
.nav-link:hover { color: white; border-bottom-color: rgba(255,255,255,0.4); }
.nav-link.active { color: white; border-bottom-color: #60a5fa; }
.nav-right { margin-left: auto; font-size: 11px; color: rgba(255,255,255,0.4);
             font-family: monospace; letter-spacing:.05em; }

/* Layout */
main { padding: 28px 28px; max-width: 1200px; margin: 0 auto; }
.page-title { font-size: 22px; font-weight: 700; color: var(--text); margin-bottom: 20px;
              letter-spacing: -.02em; }

/* Karten */
.card {
    background: var(--white);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    box-shadow: var(--shadow);
    margin-bottom: 16px;
}
.card-header {
    padding: 14px 20px;
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
    background: #fafbfc;
    border-radius: var(--radius) var(--radius) 0 0;
}
.card-title { font-size: 14px; font-weight: 600; color: var(--text); }
.card-body { padding: 20px; }

/* Stat-Karten */
.stat-card {
    background: var(--white);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    box-shadow: var(--shadow);
    padding: 20px;
    text-align: center;
    transition: box-shadow .15s, transform .15s;
}
.stat-card:hover { box-shadow: var(--shadow-md); transform: translateY(-1px); }
.stat-num { font-size: 32px; font-weight: 700; letter-spacing: -.03em; }
.stat-label { font-size: 12px; color: var(--muted); margin-top: 4px; font-weight: 500; }

/* Buttons */
.btn {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 8px 16px;
    border-radius: var(--radius-s);
    font-size: 13px;
    font-weight: 600;
    cursor: pointer;
    text-decoration: none;
    border: none;
    transition: all .15s;
    white-space: nowrap;
    letter-spacing: .01em;
}
.btn-primary { background: var(--blue); color: white; }
.btn-primary:hover { background: var(--blue-d); box-shadow: 0 2px 8px rgba(26,86,219,.3); }
.btn-success { background: var(--green); color: white; }
.btn-success:hover { background: #036545; }
.btn-secondary { background: white; color: #374151; border: 1px solid var(--border); }
.btn-secondary:hover { background: #f9fafb; border-color: var(--border-strong); }
.btn-danger { background: var(--red); color: white; }
.btn-danger:hover { background: #a31717; }
.btn-sm { padding: 5px 10px; font-size: 12px; }

/* Formulare */
.form-grid { display: grid; gap: 16px; }
.form-grid-2 { grid-template-columns: 1fr 1fr; }
.form-grid-3 { grid-template-columns: 1fr 1fr 1fr; }
.form-group { display: flex; flex-direction: column; gap: 4px; }
.form-group.full { grid-column: 1 / -1; }
label { font-size: 12px; font-weight: 600; color: #374151; letter-spacing: .01em; }
.required { color: var(--red); margin-left: 2px; }
input[type="text"], input[type="date"], input[type="email"],
input[type="number"], select, textarea {
    width: 100%;
    padding: 8px 12px;
    border: 1px solid var(--border);
    border-radius: var(--radius-s);
    font-size: 13px;
    background: white;
    color: var(--text);
    transition: border-color .15s, box-shadow .15s;
}
input:focus, select:focus, textarea:focus {
    outline: none;
    border-color: var(--blue);
    box-shadow: 0 0 0 3px rgba(26,86,219,.1);
}
.form-hint { font-size: 11px; color: var(--muted); margin-top: 2px; }
.form-actions {
    display: flex;
    gap: 8px;
    padding-top: 16px;
    border-top: 1px solid var(--border);
    margin-top: 20px;
}

/* Tabellen */
.table-wrap { overflow-x: auto; border-radius: 0 0 var(--radius) var(--radius); }
table { width: 100%; border-collapse: collapse; }
th {
    text-align: left;
    padding: 9px 14px;
    font-size: 11px;
    font-weight: 700;
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: .06em;
    border-bottom: 1px solid var(--border);
    background: #fafbfc;
    white-space: nowrap;
}
td {
    padding: 11px 14px;
    font-size: 13px;
    border-bottom: 1px solid #f3f4f6;
    vertical-align: middle;
}
tr:last-child td { border-bottom: none; }
tr:hover td { background: #fafbfe; }
.td-mono { font-family: "SF Mono", "Fira Code", monospace; font-size: 12px; }

/* Badges */
.badge {
    display: inline-flex;
    align-items: center;
    gap: 3px;
    padding: 2px 8px;
    border-radius: 20px;
    font-size: 11px;
    font-weight: 600;
    letter-spacing: .02em;
}
.badge-blue { background: #dbeafe; color: #1e40af; }
.badge-green { background: #d1fae5; color: #065f46; }
.badge-amber { background: #fef3c7; color: #92400e; }
.badge-red { background: var(--red-l); color: #991b1b; }
.badge-gray { background: #f3f4f6; color: #6b7280; }
.badge-purple { background: #ede9fe; color: #5b21b6; }

/* Alerts */
.alert {
    padding: 12px 16px;
    border-radius: var(--radius-s);
    font-size: 13px;
    margin-bottom: 16px;
    border-left: 4px solid;
}
.alert-ok { background: var(--green-l); border-color: #34d399; color: #065f46; }
.alert-warn { background: var(--amber-l); border-color: #fbbf24; color: #92400e; }
.alert-err { background: var(--red-l); border-color: #f87171; color: #991b1b; }
.alert-info { background: var(--blue-l); border-color: #93c5fd; color: #1e40af; }

/* Leerer Zustand */
.empty-state { text-align: center; padding: 40px 20px; color: var(--light); }
.empty-state p { margin-top: 8px; font-size: 13px; }

/* Reise-Sektion Header */
.sektion-header {
    display: flex;
    align-items: center;
    gap: 10px;
    margin: 24px 0 12px;
    padding-bottom: 8px;
    border-bottom: 2px solid var(--border);
}
.sektion-titel {
    font-size: 16px;
    font-weight: 700;
    color: var(--text);
}
.sektion-count {
    background: var(--blue-l);
    color: var(--blue);
    padding: 2px 10px;
    border-radius: 20px;
    font-size: 12px;
    font-weight: 700;
}

@media (max-width: 640px) {
    .form-grid-2, .form-grid-3 { grid-template-columns: 1fr; }
    main { padding: 16px; }
    nav { padding: 0 16px; }
}
"""

def shell(title: str, content: str, page: str = "") -> str:
    def nav(p, label, url):
        cls = "nav-link active" if page == p else "nav-link"
        return f'<a href="{url}" class="{cls}">{label}</a>'
    return f"""<!DOCTYPE html>
<html lang="de">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} – Herrhammer Reisekosten</title>
<style>{CSS}</style>
</head>
<body>
<nav>
  <a href="/" class="nav-brand" style="display:flex;align-items:center;gap:10px;padding:6px 0">
    <img src="/static/logo3.png" alt="Herrhammer" style="height:32px;width:auto">
  </a>
  {nav("start", "Dashboard", "/")}
  {nav("mitarbeiter", "Mitarbeiter", "/mitarbeiter")}
  {nav("reisen", "Reisen", "/reisen")}
  {nav("belege", "Belege", "/belege")}
  {nav("mails", "📬 Mails", "/mails-abrufen")}
  {nav("vma", "VMA-Sätze", "/vma")}
  {nav("einstellungen", "⚙", "/einstellungen")}
  <div class="nav-right"><a href="/einstellungen/versionen" title="Änderungsverlauf" style="color:inherit">v{APP_VERSION}</a> &nbsp;·&nbsp; <a href="/logout" style="color:inherit">🚪 Logout</a></div>
</nav>
<main>
{content}
</main>
</body>
</html>"""

def _ticketnummer_aus_ki(ki_json_str) -> str:
    """E-Ticket-Nummer aus den KI-Daten eines Flugbelegs (oder die nachgetragene), sonst leer."""
    try:
        t = (json.loads(ki_json_str or "{}") or {}).get("ticketnummer")
    except Exception:
        return ""
    if isinstance(t, (list, tuple)):
        t = ", ".join(str(i).strip() for i in t if str(i or "").strip())
    return " ".join(str(t or "").split())


def segmente_aus_ki_json(ki_json_str: str | None) -> list:
    """
    Einzige Stelle im Code, die "segmente" aus dem KI-JSON eines Flug-/Bahn-
    Belegs ausliest. WIRD SOWOHL vom Tagesverlauf (Reise-Detailseite) ALS AUCH
    vom Reiseplan genutzt – vorher gab es zwei fast identische, aber getrennte
    Implementierungen, die dadurch auseinanderlaufen konnten (ein Beleg zeigte
    im Tagesverlauf nur eine zusammengefasste Zeile, im Reiseplan aber korrekt
    alle Einzelsegmente). Jede künftige Stelle, die Segmente braucht, soll
    diese Funktion aufrufen statt eigenes json.loads(...).get("segmente").
    """
    if not ki_json_str:
        return []
    try:
        return json.loads(ki_json_str).get("segmente") or []
    except Exception:
        return []


# ── Geflogene Flugsegmente (Summe im Abschluss) ───────────────────────────────
# Rail&Fly / Lufthansa Express Rail: Die Bahnstrecke steht im Beleg als "Flug" mit LH-Nummer – sie ist KEIN Flug.
# Die Erkennung (6 Regeln) steht seit v3.75 in mod_kalender.segment_ist_zug und gilt für Kalender und Abschluss gleich.
def segment_ist_zug(s: dict, transportart: str = "Flug") -> bool:
    """True, wenn das Segment eine Zugfahrt ist (auch mit LH-Nummer)."""
    return kal.segment_ist_zug(s, transportart)


def _flug_ort_text(s: dict, p: str) -> str:
    ort = str(s.get(f"{p}_ort") or "").strip()
    iata = str(s.get(f"{p}_iata") or "").strip().upper()
    if ort and iata:
        return f"{ort} ({iata})"
    return ort or iata or "?"


def flugsegmente_zaehlen(reise_code: str) -> dict:
    """
    Zählt die tatsächlich GEFLOGENEN Flugsegmente einer Reise (für den Abschluss).
    Nicht gezählt: Zugfahrten (auch mit LH-Nummer, siehe segment_ist_zug),
    stornierte Flüge (Status "cancel" aus der Flugüberwachung), Änderungs-Belege
    (deren Daten stehen nach dem Übernehmen im Original-Beleg).
    Dubletten aus mehreren Belegen werden NICHT automatisch entfernt, sondern über
    die Überschneidungs-Prüfung der Reise geklärt (ueberschneidungen = Anzahl offener Fälle).
    Rückgabe: {summe, je_person [(Name, Anzahl)], gezaehlt [..], zuege, storniert, ueberschneidungen}
    """
    P = ph()
    leer = {"summe": 0, "je_person": [], "gezaehlt": [], "zuege": 0, "storniert": 0, "ueberschneidungen": 0}
    try:
        db = get_db(); cur = db.cursor()
        cur.execute(f"""SELECT id, transportart, reisender, ki_json FROM belege
                        WHERE reise_code={P} AND transportart IN ('Flug','Bahn')
                        AND aenderung_status IS NULL ORDER BY id""", (reise_code,))
        rows = cur.fetchall()
        cur.execute(f"""SELECT fs.beleg_id, fs.segment_index, fs.status FROM flug_status fs
                        JOIN belege b ON b.id = fs.beleg_id WHERE b.reise_code={P}""", (reise_code,))
        stati = {(r[0] if isinstance(r, tuple) else r["beleg_id"],
                  r[1] if isinstance(r, tuple) else r["segment_index"]):
                 str((r[2] if isinstance(r, tuple) else r["status"]) or "").lower()
                 for r in cur.fetchall()}
        cur.execute(f"""SELECT m.klarname FROM mitarbeiter m JOIN reise_mitarbeiter rm ON rm.kuerzel=m.kuerzel
                        WHERE rm.reise_code={P}""", (reise_code,))
        mitarbeiter = [(r[0] if isinstance(r, tuple) else r["klarname"]) for r in cur.fetchall()]
        cur.close(); db.close()
    except Exception:
        return leer

    gezaehlt, zuege, storniert = [], 0, 0
    for r in rows:
        g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
        bid, art = g("id", 0), g("transportart", 1)
        try:
            ki = json.loads(g("ki_json", 3) or "{}")
        except Exception:
            continue
        reisender = (g("reisender", 2) or ki.get("reisender") or "").strip()
        for idx, s in enumerate(ki.get("segmente") or []):
            if segment_ist_zug(s, art):
                zuege += 1
                continue
            if "cancel" in stati.get((bid, idx), ""):
                storniert += 1
                continue
            d = _datum_parsen(s.get("abreise_datum"))
            gezaehlt.append({"beleg": bid, "idx": idx, "datum": d, "zeit": str(s.get("abreise_zeit") or ""),
                             "nummer": str(s.get("transport_nummer") or "").strip(),
                             "von": _flug_ort_text(s, "von"), "nach": _flug_ort_text(s, "nach"),
                             "reisender": reisender,
                             "iata_fehlt": not (str(s.get("von_iata") or "").strip()
                                                and str(s.get("nach_iata") or "").strip())})
    gezaehlt.sort(key=lambda x: (x["datum"] or date.max, x["zeit"], x["beleg"], x["idx"]))

    # Je Person zusammenfassen: Name aus der Reise-Zuordnung, sonst der Name vom Beleg
    gruppen = []                                   # [Anzeigename, Namensteile, Anzahl]
    for f in gezaehlt:
        tok = _namens_tokens(f["reisender"])
        anzeige = f["reisender"] or "ohne Namen"
        if not tok and len(mitarbeiter) == 1:         # Beleg ohne Namen, Reise mit nur einer Person
            anzeige = mitarbeiter[0]; tok = _namens_tokens(anzeige)
        ziel = None
        for gr in gruppen:
            if (tok and gr[1] and (tok & gr[1])) or (not tok and not gr[1]):
                ziel = gr; break
        if ziel is None:
            for kl in mitarbeiter:
                if tok & _namens_tokens(kl):
                    anzeige = kl; break
            ziel = [anzeige, set(tok), 0]
            gruppen.append(ziel)
        ziel[2] += 1
        f["person"] = ziel[0]

    try:
        offen = len(_segment_ueberschneidungen(reise_code))
    except Exception:
        offen = 0
    return {"summe": len(gezaehlt), "je_person": [(gr[0], gr[2]) for gr in gruppen],
            "gezaehlt": gezaehlt, "zuege": zuege, "storniert": storniert, "ueberschneidungen": offen}


def gesamtbetrag_berechnen(betrag_brutto, waehrung, betrag_eur_geschaetzt,
                            betrag_eur_final, nebenkosten_eur, auslandsentgelt_eur=None) -> float:
    """
    Einheitliche Eurobetrag-Logik für einen Beleg:
    1. Betrag Beleg final (manuell, gemäß Abrechnung) hat Vorrang, falls gesetzt.
    2. Sonst der von der KI geschätzte Euro-Gegenwert (bei Fremdwährung).
    3. Sonst der Bruttobetrag selbst, falls bereits in EUR.
    4. Nebenkosten (manuell, z.B. sonstige Zusatzkosten) werden immer addiert.
    5. Auslandsentgelt (automatisch berechnet, siehe auslandsentgelt_neu_berechnen)
       wird ebenfalls immer addiert.
    """
    if betrag_eur_final is not None:
        basis = float(betrag_eur_final)
    elif betrag_eur_geschaetzt is not None:
        basis = float(betrag_eur_geschaetzt)
    elif (waehrung or "EUR") == "EUR" and betrag_brutto is not None:
        basis = float(betrag_brutto)
    else:
        basis = 0.0
    return basis + float(nebenkosten_eur or 0) + float(auslandsentgelt_eur or 0)


def beleg_eur_mit_anteil(betrag_brutto, waehrung, betrag_eur_geschaetzt, betrag_eur_final,
                         nebenkosten_eur, auslandsentgelt_eur, anteil=None) -> float:
    """
    Wie gesamtbetrag_berechnen. Hat die Rechnung einen Anteil an einer Buchung (Euro-Betrag und
    Auslandsentgelt aus der Kreditkartenabrechnung, siehe mod_belegdeckung.anteile_aus_buchung),
    ersetzen die Anteilswerte den Euro-Betrag und das Entgelt; Nebenkosten der Buchung kommen dazu.
    """
    if anteil:
        betrag_eur_final = anteil["eur_final"]
        nebenkosten_eur = float(nebenkosten_eur or 0) + anteil["nebenkosten"]
        if anteil["entgelt"] is not None:
            auslandsentgelt_eur = anteil["entgelt"]
    return gesamtbetrag_berechnen(betrag_brutto, waehrung, betrag_eur_geschaetzt, betrag_eur_final,
                                  nebenkosten_eur, auslandsentgelt_eur)


def auslandsentgelt_neu_berechnen(bid: int, db) -> None:
    """
    Berechnet automatisch die Auslandseinsatzentgelt-Gebühr der Kreditkarte
    (typischerweise 1-2%, je nach Karte unterschiedlich) und speichert sie in
    belege.kreditkarte_auslandsentgelt_eur. Wird bei jeder Änderung der
    Kartenwahl oder des finalen Eurobetrags neu aufgerufen, damit der Wert
    nie veraltet ist. Greift NUR bei Fremdwährungsbelegen (bei EUR-Belegen
    fällt üblicherweise keine gesonderte Auslandsgebühr an) und nur, wenn
    eine Karte zugeordnet ist, die auf ein bekanntes Mitarbeiterkürzel endet.
    Bewusst getrennt von "nebenkosten_eur" (das bleibt ein rein manuelles
    Feld für sonstige Zusatzkosten) – so geht der automatisch berechnete Wert
    nie verloren, nur weil jemand die Nebenkosten aus einem anderen Grund
    bearbeitet.
    """
    P = ph()
    cur = db.cursor()
    cur.execute(f"""SELECT waehrung, betrag_brutto, betrag_eur, betrag_eur_final, kreditkarte_karte,
                           kk_abrechnung_datum
                    FROM belege WHERE id={P}""", (bid,))
    row = cur.fetchone()
    if not row:
        cur.close(); return
    g = lambda k,i: row[k] if hasattr(row,'keys') else row[i]
    if g("kk_abrechnung_datum",5) is not None:
        # Betrag und Gebühr stammen aus der echten Kreditkartenabrechnung -> nie neu berechnen
        cur.close(); return
    waehrung = g("waehrung",0) or "EUR"
    kreditkarte_karte = g("kreditkarte_karte",4)

    wert = None
    if waehrung != "EUR" and kreditkarte_karte:
        basis = g("betrag_eur_final",3)
        if basis is None: basis = g("betrag_eur",2)
        if basis is None: basis = g("betrag_brutto",1)  # letzter Rückfall, ungenau bei Fremdwährung
        # Mitarbeiterkürzel aus "Firmenkreditkarte-RD"/"Privatkreditkarte-RD" extrahieren
        kuerzel = kreditkarte_karte.rsplit("-", 1)[-1].strip() if "-" in kreditkarte_karte else None
        if kuerzel and basis is not None:
            cur.execute(f"""SELECT kreditkarten_auslandsentgelt_prozent
                            FROM mitarbeiter WHERE kuerzel={P}""", (kuerzel,))
            mrow = cur.fetchone()
            if mrow:
                prozent = mrow[0] if isinstance(mrow, tuple) else mrow["kreditkarten_auslandsentgelt_prozent"]
                if prozent is not None:
                    wert = round(float(basis) * float(prozent) / 100, 2)

    cur.execute(f"UPDATE belege SET kreditkarte_auslandsentgelt_eur={P} WHERE id={P}", (wert, bid))
    cur.close()

# ── FastAPI App ────────────────────────────────────────────────────────────────
app = FastAPI(title="Herrhammer Reisekosten", version=APP_VERSION)

# ── FastAPI App ────────────────────────────────────────────────────────────────
app = FastAPI(title="Herrhammer Reisekosten", version=APP_VERSION)

@app.middleware("http")
async def login_erforderlich(request: Request, call_next):
    antwort = await _zugang_pruefen(request, call_next)
    if request.method == "POST" and antwort.status_code < 400 and not request.url.path.startswith("/cron"):
        try:   # beschädigte App-Belege zurücksetzen, Kurs-Schreibweise vereinheitlichen
            from starlette.concurrency import run_in_threadpool
            await run_in_threadpool(bewirtung_kosten_reparieren)
        except Exception:
            pass
    return antwort


async def _zugang_pruefen(request: Request, call_next):
    pfad = request.url.path
    if pfad_ist_offen(pfad):
        return await call_next(request)
    # Die Datenbank-Prüfung läuft im Hintergrund-Thread, damit sie die übrigen Anfragen nicht blockiert;
    # ein bekanntes "Ja" kommt ohne Datenbank aus dem Speicher.
    if passwoerter_bekannt():
        hat_pw = True
    else:
        from starlette.concurrency import run_in_threadpool
        hat_pw = await run_in_threadpool(hat_bereits_passwoerter)
    if not hat_pw:
        # Noch kein Passwort im System vergeben → Ersteinrichtung erlauben
        if pfad != "/setup":
            return RedirectResponse("/setup", status_code=303)
        return await call_next(request)
    if not request.session.get("kuerzel"):
        return RedirectResponse(f"/login?next={pfad}", status_code=303)
    return await call_next(request)

# WICHTIG: erst NACH der eigenen Middleware registrieren, damit SessionMiddleware
# beim Ausführen "außen" liegt und request.session bereits gesetzt ist, bevor
# login_erforderlich darauf zugreift (Starlette: zuletzt hinzugefügt = läuft zuerst).
app.add_middleware(SessionMiddleware, secret_key=SESSION_SECRET,
                    same_site="lax", max_age=60*60*24*14)

@app.on_event("startup")
async def startup():
    print(f"[Startup] Herrhammer Reisekosten {APP_VERSION} gestartet")
    if SESSION_SECRET_HERKUNFT not in ("eingetragen", "datenbank"):
        print(f"[Startup] SESSION_SECRET fehlt und die Datenbank war nicht erreichbar – Ersatzschlüssel ({SESSION_SECRET_HERKUNFT}) aktiv.")
    eigenbelege_pflichtfelder_reparieren()
    bewirtung_kosten_reparieren()
    habel_einzel_spalte_sichern()
    spalte_sichern("belege", "pruef_umrechnung", "TEXT")
    spalte_sichern("reisen", "abgeschlossen_am", "TEXT")
    habel_altbestand_vermerken()
    spalte_sichern("bewirtungen", "teilbetrag", "NUMERIC(10,2)")
    spalte_sichern("bewirtungen", "art", "TEXT DEFAULT 'gaeste'")
    spalte_sichern("vma_tage", "satz_hinweis", "TEXT")
    for _zf in ("reise_beginn_zone", "reise_ende_zone", "arbeit_beginn_zone", "arbeit_ende_zone"):
        spalte_sichern("reisetage_person", _zf, "TEXT")
    spalte_sichern("reisetage_person", "reise_pause_min", "INTEGER")
    spalte_sichern("reisetage_person", "arbeit_pause_min", "INTEGER")
    zs.tabelle_sichern()
    vma_import_tabelle_sichern()
    try:
        n_vma = vma_duplikate_bereinigen()
        if n_vma:
            print(f"[Startup] {n_vma} doppelte VMA-Länderzeile(n) entfernt")
    except Exception as e:
        print(f"[Startup] VMA-Bereinigung übersprungen: {e}")
    spalte_sichern("belege", "a1_kuerzel", "TEXT")
    mail_id_spalte_sichern()
    try:
        n_mail = mail_codes_reparieren()
        if n_mail:
            print(f"[Startup] Buchungscode bei {n_mail} Beleg(en) wiederhergestellt (war durch eine interne Mail-Kennung überschrieben)")
    except Exception as e:
        print(f"[Startup] Mail-Kennungen nicht repariert: {e}")
    spalte_sichern("termine", "serie_id", "TEXT")
    spalte_sichern("reisetage_person", "bearbeitet", "BOOLEAN")
    bearbeitet_nachtragen()
    mod_a1.tabelle_sichern()
    mod_reisepdf.tabelle_sichern()
    mod_visa.tabelle_sichern()
    abw.tabelle_sichern()
    vorb.tabelle_sichern()
    zb.tabelle_sichern()
    erkl.tabelle_sichern()
    einw.tabelle_sichern()
    gegen.tabellen_sichern()
    try:
        n_mwst = mod_beleg.mwst_flug_bahn_reparieren()
        if n_mwst:
            print(f"[Startup] MwSt. bei {n_mwst} Flug-/Bahn-Beleg(en) entfernt (war hochgerechnet, nicht aufgedruckt)")
    except Exception as e:
        print(f"[Startup] MwSt.-Bereinigung übersprungen: {e}")

if not os.path.exists("static"):
    os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

# ── System-Routen ──────────────────────────────────────────────────────────────
# ═══════════════════════════════════════════════════════════════════════════════
# SCHRITT B) – BELEGE VERARBEITEN
# ═══════════════════════════════════════════════════════════════════════════════



# ── App ───────────────────────────────────────────────────────────────────────

@app.on_event("startup")
async def startup():
    print(f"[Startup] Herrhammer Reisekosten {APP_VERSION} gestartet")
    eigenbelege_pflichtfelder_reparieren()
    bewirtung_kosten_reparieren()

if not os.path.exists("static"):
    os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

# ── Beleg-Routen ──────────────────────────────────────────────────────────────
@app.get("/beleg/upload", response_class=HTMLResponse)
def beleg_upload_form():
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("SELECT code, titel, abreise FROM reisen ORDER BY abreise DESC")
        reisen = cur.fetchall()
        cur.execute("SELECT COUNT(*) FROM belege WHERE reise_code IS NULL")
        unzugeordnet = cur.fetchone()[0]
        cur.close(); db.close()
    except: reisen = []

    def get(r,k,i): return r[k] if hasattr(r,'keys') else r[i]

    opts = '<option value="">– Reise wählen (optional) –</option>'
    for r in reisen:
        code = get(r,"code",0); titel = get(r,"titel",1); ab = get(r,"abreise",2)
        opts += f'<option value="{code}">{code} – {titel} ({fmt_date(ab)})</option>'

    content = f"""
    <h1 class="page-title">Beleg hochladen</h1>
    <div class="card" style="max-width:560px">
      <div class="card-body">
        <div class="alert alert-warn" style="margin-bottom:20px">
          Der Beleg wird automatisch:<br>
          1. Zu PDF konvertiert (bei Foto/Bild)<br>
          2. Anonymisiert (Namen, E-Mails, Herrhammer)<br>
          3. Von GPT-4o analysiert (Typ, Betrag, Datum, Segmente)
        </div>
        <form method="post" action="/beleg/upload" enctype="multipart/form-data">
          <div class="form-grid">
            <div class="form-group">
              <label>Reise zuordnen</label>
              <select name="reise_code" class="sel">{opts}</select>
              <div class="form-hint">Oder leer lassen und später zuordnen</div>
            </div>
            <div class="form-group">
              <label>Datei <span class="required">*</span></label>
              <input type="file" name="datei" required
                     accept=".pdf,.jpg,.jpeg,.png,.heic,.webp,.tif,.tiff,.xml"
                     style="width:100%;padding:8px;border:1px solid var(--border);
                            border-radius:var(--radius-s);background:white">
              <div class="form-hint">PDF, JPG, PNG, TIF, HEIC, WebP</div>
            </div>
          </div>
          <div class="form-actions">
            <button type="submit" class="btn btn-primary">
              Hochladen & Analysieren
            </button>
            <a href="/belege" class="btn btn-secondary">Abbrechen</a>
          </div>
        </form>
      </div>
    </div>"""
    return HTMLResponse(shell("Beleg hochladen", content))

@app.post("/beleg/upload")
async def beleg_upload(request: Request,
                       datei: UploadFile = File(...),
                       reise_code: str = Form("")):
    try:
        datei_bytes = await datei.read()
        ct = datei.content_type or "application/octet-stream"
        rc = reise_code.strip() or None

        result = await beleg_verarbeiten(datei_bytes, datei.filename or "upload", rc, ct)
        return RedirectResponse(f"/beleg/{result['beleg_id']}", status_code=303)
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err"><b>Fehler:</b> {e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'
            '<a href="/beleg/upload" class="btn btn-secondary">Zurück</a>'))

def _verknuepfung_karte(bid: int, rcode) -> str:
    """
    Karte „Verknüpfte Belege“ an der Beleg-Seite. Jede Buchung braucht Rechnungen oder Quittungen:
    zeigt Buchung x gegen Rechnungen x1 + x2, was noch fehlt, passende Vorschläge (Summe stimmt genau)
    und die Auswahl weiterer Belege der Reise. Die Rechenregeln stehen in mod_belegdeckung.
    """
    from html import escape as e
    D = deckung_mod

    def karte(inhalt: str) -> str:
        return ('<div class="card"><div class="card-header"><span class="card-title">🔗 Verknüpfte Belege</span></div>'
                f'<div class="card-body">{inhalt}</div></div>')

    leise = 'font-size:11px;color:var(--muted)'
    if not rcode:
        return karte(f'<div style="{leise};font-style:italic">Beleg muss zuerst einer Reise zugeordnet sein.</div>')
    try:
        belege = D.belege_der_reise(rcode)
    except Exception as ex:
        return karte(f'<div class="alert alert-err" style="font-size:12px">Verknüpfungen nicht ladbar: {e(str(ex))}</div>')
    by_id = {b["id"]: b for b in belege}
    me = by_id.get(bid)
    if not me:
        return karte(f'<div style="{leise};font-style:italic">Beleg gehört nicht zu dieser Reise.</div>')

    deckung = D.kategorisieren(belege)["deckung"]
    gid = me.get("beleg_gruppe_id")
    info = deckung.get(gid) if gid else None
    html = ""

    def betrag_s(b):
        return f'{float(b["betrag_brutto"]):.2f} {(b.get("waehrung") or "EUR")}' if D.hat_betrag(b) else "–"

    def zeile_kurz(b):
        art = "Buchung" if D.ist_buchung(b.get("belegart")) else D.art_name(b.get("belegart"))
        return f'<a href="/beleg/{b["id"]}" style="color:#2563eb">#{b["id"]}</a> · {e(art)} · {e(b.get("anbieter") or "–")} · {betrag_s(b)}'

    # 0) dieser Beleg ist ein Zahlungsnachweis (z. B. PayU-Beleg über 194.50 EUR zur Buchung in Rupien)
    if info and bid in info["nachweis_ids"]:
        html += ('<div style="background:#f1f5f9;color:#334155;border-radius:6px;padding:8px 10px;margin-bottom:10px;'
                 'font-size:12px">ℹ <b>Zahlungsnachweis:</b> Dieser Beleg weist die Zahlung der Buchung nach und zählt '
                 'nicht zusätzlich zu den Rechnungen. Er liefert den Euro-Betrag. Er geht trotzdem als eigenes PDF an Habel.</div>')

    # 1) Rechnung: Buchung x gegen Rechnungen x1 + x2
    me_dk = D.ist_durch_kunde(me)
    if me_dk:
        html += ('<div style="background:#eff6ff;color:#1e3a8a;border-radius:6px;padding:8px 10px;margin-bottom:10px;'
                 'font-size:12px">🤝 <b>Durch Kunde direkt bezahlt:</b> Dieser Beleg zählt nicht in der Summe und '
                 'braucht keine Rechnung oder Quittung. Er wird nur vermerkt.</div>')
    elif info and D.status_anzeige(info):
        html += D.zusammenfassung_html(info, by_id)
    elif D.ist_buchung(me.get("belegart")) and not (info and info["finale_ids"]):
        html += ('<div style="background:#fff7ed;color:#9a3412;border-radius:6px;padding:8px 10px;margin-bottom:10px;'
                 'font-size:12px;font-weight:600">⚠ Jede Buchung braucht eine Rechnung oder Quittung. '
                 'Zu dieser Buchung ist noch keine verknüpft.</div>')

    # 1b) Rechnungen/Quittungen ohne erkannten Betrag: direkt hier eintragen (Vorschlag = Rest der Buchung)
    ohne_betrag = [b for b in belege if D.ist_deckender_beleg(b.get("belegart")) and not D.hat_betrag(b)
                   and not D.ist_durch_kunde(b)
                   and "aenderung" not in (b.get("belegart") or "").lower()
                   and "änderung" not in (b.get("belegart") or "").lower()
                   and (b["id"] == bid or (gid and b.get("beleg_gruppe_id") == gid))]
    vorschlag_betrag = None
    if info and len(ohne_betrag) == 1 and info["status"] in ("teilweise", "offen") and info["fehlt"] > 0:
        vorschlag_betrag = (info["fehlt"], info["waehrung"])
    for ob in ohne_betrag:
        wert, w_ob = "", (ob.get("waehrung") or "EUR").upper()
        erklaerung = 'Bitte den Gesamtbetrag der Rechnung/Quittung eintragen.'
        if vorschlag_betrag and len(ohne_betrag) == 1:
            wert, w_ob = f"{vorschlag_betrag[0]:.2f}", vorschlag_betrag[1]
            erklaerung = (f'Vorschlag: Rest der Buchung ({wert} {e(w_ob)}). '
                          'Bitte mit dem Betrag auf der Rechnung vergleichen.')
        html += ('<div style="background:#fff7ed;border-radius:6px;padding:8px 10px;margin-bottom:10px;font-size:12px">'
                 f'<div style="font-weight:600;color:#9a3412"><a href="/beleg/{ob["id"]}" style="color:#9a3412">#{ob["id"]}</a> · '
                 f'{e(D.art_name(ob.get("belegart")))} · {e(ob.get("anbieter") or "–")} hat keinen Betrag.</div>'
                 f'<div style="{leise};margin:2px 0 6px">{erklaerung}</div>'
                 f'<form method="post" action="/beleg/{ob["id"]}/betrag/bearbeiten" '
                 'style="display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin:0">'
                 f'<input type="hidden" name="zurueck" value="/beleg/{bid}">'
                 f'<input type="number" step="0.01" name="betrag_brutto" value="{wert}" placeholder="Betrag" '
                 'style="width:120px" required>'
                 f'<input type="text" name="waehrung" value="{e(w_ob)}" maxlength="3" style="width:56px">'
                 '<button type="submit" class="btn btn-primary btn-sm">Betrag speichern</button></form>'
                 f'<form method="post" action="/beleg/{ob["id"]}/neu-analysieren" style="margin:6px 0 0">'
                 '<button type="submit" class="btn btn-secondary btn-sm">Beleg neu auslesen</button></form></div>')

    # 2) Gruppenmitglieder
    mitglieder = [b for b in belege if gid and b.get("beleg_gruppe_id") == gid and b["id"] != bid]
    if mitglieder:
        html += (f'<div style="{leise};margin-bottom:8px">Dieser Beleg gehört zu einer Gruppe von {len(mitglieder) + 1} Belegen. '
                 'Beim Senden an Habel geht jeder Beleg einzeln als eigenes PDF in der Mail der Reise mit.</div>')
        for m in mitglieder:
            gp = "✓ geprüft" if m.get("geprueft") else "○ noch nicht geprüft"
            if info and m["id"] in info["nachweis_ids"]:
                gp += " · <b>Zahlungsnachweis</b> (zählt nicht extra)"
            html += ('<div style="display:flex;justify-content:space-between;align-items:center;'
                     'background:var(--bg);border-radius:6px;padding:8px 10px;margin-bottom:6px">'
                     f'<span style="font-size:12px">{zeile_kurz(m)} · {gp}</span>'
                     f'<form method="post" action="/beleg/{bid}/aus-gruppe-entfernen/{m["id"]}">'
                     '<button type="submit" class="btn btn-secondary btn-sm">Entfernen</button></form></div>')

    # 3) Vorschläge: Auswahl, deren Summe genau zur Buchung passt (z. B. 120 + 180 = 300)
    def offener_betrag(buchung):
        g = buchung.get("beleg_gruppe_id")
        d = deckung.get(g) if g else None
        if d is None:
            return float(buchung["betrag_brutto"]), (buchung.get("waehrung") or "EUR").upper()
        if d["status"] in ("offen", "teilweise"):
            return d["fehlt"], d["waehrung"]
        return None, None

    frei = [b for b in belege if b["id"] != bid and D.ist_deckender_beleg(b.get("belegart"))
            and D.hat_betrag(b) and not b.get("beleg_gruppe_id") and not D.ist_durch_kunde(b)]
    vorschlaege = []   # (buchung, [beleg_ids], summe, waehrung)
    if D.ist_buchung(me.get("belegart")) and D.hat_betrag(me):
        ziel, w = offener_betrag(me)
        if ziel:
            ids = D.kombination_vorschlag(ziel, [(b["id"], b["betrag_brutto"]) for b in frei
                                                   if D.waehrung_von(b) == w])
            if ids:
                vorschlaege.append((me, ids, ziel, w))
    elif D.ist_deckender_beleg(me.get("belegart")) and D.hat_betrag(me) and not gid:
        pool = frei + [me]
        for buchung in belege:
            if not (D.ist_buchung(buchung.get("belegart")) and D.hat_betrag(buchung)):
                continue
            ziel, w = offener_betrag(buchung)
            if not ziel:
                continue
            ids = D.kombination_vorschlag(ziel, [(b["id"], b["betrag_brutto"]) for b in pool if D.waehrung_von(b) == w],
                                          muss_id=bid)
            if ids:
                vorschlaege.append((buchung, ids, ziel, w))
    for buchung, ids, ziel, w in vorschlaege[:3]:
        teile = " + ".join(f'<a href="/beleg/{i}" style="color:#2563eb">#{i}</a> ({float(by_id[i]["betrag_brutto"]):.2f})' for i in ids)
        html += ('<div style="background:#eff6ff;color:#1e3a8a;border-radius:6px;padding:8px 10px;margin-bottom:10px;font-size:12px">'
                 f'💡 <b>Passender Vorschlag:</b> Buchung <a href="/beleg/{buchung["id"]}" style="color:#1e3a8a">#{buchung["id"]}</a> '
                 f'({e(buchung.get("anbieter") or "–")}): {teile} = <b>{ziel:.2f} {e(w)}</b> – die Summe stimmt genau.'
                 f'<form method="post" action="/beleg/{buchung["id"]}/verknuepfen-mehrere" style="margin-top:6px">'
                 + "".join(f'<input type="hidden" name="ids" value="{i}">' for i in ids)
                 + '<button type="submit" class="btn btn-primary btn-sm">Alle verknüpfen</button></form></div>')

    # 4) Weitere Belege der Reise zum Verknüpfen (Auswahl, mehrere auf einmal)
    cur_norm = None
    for b in belege:
        if b["id"] == bid:
            cur_norm = D.code_normalisieren(b.get("buchungscode"))
    kandidaten = [b for b in belege if b["id"] != bid and not (gid and b.get("beleg_gruppe_id") == gid)]

    def rang(b):
        gleicher_code = bool(cur_norm) and len(cur_norm) >= D.MIN_CODE_LAENGE and D.code_normalisieren(b.get("buchungscode")) == cur_norm
        gleicher_anbieter = bool(me.get("anbieter")) and (b.get("anbieter") or "").strip().lower() == (me.get("anbieter") or "").strip().lower()
        return (0 if gleicher_code else 1 if gleicher_anbieter else 2, -b["id"]), gleicher_code, gleicher_anbieter

    kandidaten.sort(key=lambda b: rang(b)[0])
    zeilen = ""
    for b in kandidaten[:30]:
        _, gleicher_code, gleicher_anbieter = rang(b)
        tags = ""
        if gleicher_code:
            tags += ' <span style="color:#059669;font-weight:600">· gleicher Buchungscode</span>'
        elif gleicher_anbieter:
            tags += ' <span style="color:#2563eb">· gleicher Anbieter</span>'
        if D.ist_durch_kunde(b):
            tags += ' <span style="color:#1e40af">· 🤝 durch Kunde bezahlt</span>'
        elif D.ist_buchung(b.get("belegart")) and D.hat_betrag(b):
            rest, w = offener_betrag(b)
            if rest:
                tags += f' <span style="color:#c2410c">· offen: {rest:.2f} {e(w)}</span>'
        zeilen += ('<label style="display:flex;gap:8px;align-items:center;padding:6px 0;'
                   'border-bottom:1px solid var(--border);font-size:12px;cursor:pointer">'
                   f'<input type="checkbox" name="ids" value="{b["id"]}">'
                   f'<span>{zeile_kurz(b)}{tags}</span></label>')
    if zeilen:
        html += (f'<div style="{leise};margin:10px 0 4px">{"Weitere Belege" if mitglieder else "Belege dieser Reise"} '
                 'verknüpfen (mehrere möglich):</div>'
                 f'<form method="post" action="/beleg/{bid}/verknuepfen-mehrere">{zeilen}'
                 '<button type="submit" class="btn btn-secondary btn-sm" style="margin-top:8px">'
                 '+ Ausgewählte verknüpfen</button></form>')
    if not html:
        html = f'<div style="{leise};font-style:italic">Keine weiteren Belege in dieser Reise gefunden.</div>'
    return karte(html)


# ── Beleg Detailseite ──────────────────────────────────────────────────────────
@app.get("/beleg/{bid}", response_class=HTMLResponse)
def beleg_detail(bid: int, request: Request):
    try:
        benutzer_ist_organisator = ist_organisator(request)
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"""SELECT id, reise_code, transportart, dateiname,
            s3_original, s3_anon, s3_analyse, rohtext, anon_text, ki_json,
            pflichtfelder_ok, fehlende_felder,
            belegdatum, belegart, anbieter, rechnungsnummer, buchungscode,
            reisender, land_beleg,
            betrag_brutto, betrag_netto, betrag_mwst, waehrung,
            event_datum_von, event_datum_bis, event_ort_von, event_ort_bis,
            hotel_name, hotel_checkin_datum, hotel_checkin_zeit,
            hotel_checkout_datum, hotel_checkout_zeit, hotel_naechte,
            tanken_kraftstoff, tanken_menge, tanken_einheit,
            tanken_preis_einheit, tanken_tankstelle, tanken_kennzeichen,
            status, fehler, erstellt,
            kurs_eur, betrag_eur, kurs_datum, kurs_quelle,
            zahlungsart, geprueft, pruef_vermerk, geprueft_von, geprueft_am, dms_versendet_am,
            beleg_gruppe_id, ist_erechnung, erechnung_format, s3_erechnung_xml, kreditkarte_karte,
            betrag_eur_final, nebenkosten_eur, nebenkosten_beschreibung,
            kreditkarte_auslandsentgelt_eur,
            aenderung_status, aenderung_zu_beleg_id, aenderung_diff_json
            FROM belege WHERE id={P}""", (bid,))
        r = cur.fetchone()
        # Reisen für Zuordnung
        cur.execute("SELECT code,titel FROM reisen ORDER BY abreise DESC")
        reisen = cur.fetchall()
        # Mitarbeiter für Kreditkarten-Auswahl (nur bei Bezahlart "Kreditkarte" genutzt)
        cur.execute("SELECT kuerzel, klarname, kreditkarten_typ FROM mitarbeiter WHERE aktiv=" +
                    ("TRUE" if is_postgres() else "1") + " ORDER BY klarname")
        ma_kreditkarte_rows = cur.fetchall()
        cur.close(); db.close()
        if not r:
            return HTMLResponse(shell("Fehler",'<div class="alert alert-err">Beleg nicht gefunden.</div>'))

        def get(row,k,i): return row[k] if hasattr(row,'keys') else row[i]
        bid2=get(r,"id",0); rcode=get(r,"reise_code",1); typ=get(r,"transportart",2)
        dateiname=get(r,"dateiname",3); s3o=get(r,"s3_original",4)
        s3a=get(r,"s3_anon",5); s3an=get(r,"s3_analyse",6)
        rohtext=get(r,"rohtext",7); anon_text=get(r,"anon_text",8)
        ki_json_str=get(r,"ki_json",9)
        pf_ok=get(r,"pflichtfelder_ok",10); fehlend=get(r,"fehlende_felder",11)
        belegdatum=get(r,"belegdatum",12); belegart=get(r,"belegart",13)
        vendor=get(r,"anbieter",14); rechnr=get(r,"rechnungsnummer",15)
        buchungscode=get(r,"buchungscode",16); reisender=get(r,"reisender",17)
        land=get(r,"land_beleg",18)
        betrag_brutto=get(r,"betrag_brutto",19); betrag_netto=get(r,"betrag_netto",20)
        betrag_mwst=get(r,"betrag_mwst",21); waehrung=get(r,"waehrung",22)
        ev_von=get(r,"event_datum_von",23); ev_bis=get(r,"event_datum_bis",24)
        ev_ort_von=get(r,"event_ort_von",25); ev_ort_bis=get(r,"event_ort_bis",26)
        hotel_name=get(r,"hotel_name",27)
        hotel_ci_dat=get(r,"hotel_checkin_datum",28); hotel_ci_zeit=get(r,"hotel_checkin_zeit",29)
        hotel_co_dat=get(r,"hotel_checkout_datum",30); hotel_co_zeit=get(r,"hotel_checkout_zeit",31)
        hotel_naechte=get(r,"hotel_naechte",32)
        tank_kraft=get(r,"tanken_kraftstoff",33); tank_menge=get(r,"tanken_menge",34)
        tank_einh=get(r,"tanken_einheit",35); tank_preis=get(r,"tanken_preis_einheit",36)
        tank_stelle=get(r,"tanken_tankstelle",37); tank_kfz=get(r,"tanken_kennzeichen",38)
        status=get(r,"status",39); fehler=get(r,"fehler",40); erstellt=get(r,"erstellt",41)
        kurs_eur=get(r,"kurs_eur",42); betrag_eur=get(r,"betrag_eur",43)
        kurs_datum=get(r,"kurs_datum",44); kurs_quelle=get(r,"kurs_quelle",45)
        zahlungsart=get(r,"zahlungsart",46); geprueft=bool(get(r,"geprueft",47))
        pruef_vermerk=get(r,"pruef_vermerk",48); geprueft_von=get(r,"geprueft_von",49)
        geprueft_am=get(r,"geprueft_am",50); dms_versendet_am=get(r,"dms_versendet_am",51)
        gruppe_id=get(r,"beleg_gruppe_id",52)
        ist_erechnung=bool(get(r,"ist_erechnung",53)); erechnung_format=get(r,"erechnung_format",54)
        s3_erechnung_xml=get(r,"s3_erechnung_xml",55)
        kreditkarte_karte=get(r,"kreditkarte_karte",56)
        betrag_eur_final=get(r,"betrag_eur_final",57)
        nebenkosten_eur=get(r,"nebenkosten_eur",58)
        nebenkosten_beschreibung=get(r,"nebenkosten_beschreibung",59)
        auslandsentgelt_eur=get(r,"kreditkarte_auslandsentgelt_eur",60)
        aenderung_status=get(r,"aenderung_status",61)
        aenderung_zu=get(r,"aenderung_zu_beleg_id",62)
        aenderung_diff_json=get(r,"aenderung_diff_json",63)
        aenderung_html = _aenderung_panel_html(bid2, aenderung_status, aenderung_zu, aenderung_diff_json)
        aenderung_hinweis_html = _aenderung_hinweis_fuer_original_html(bid2)
        zusammenfassung = f"{typ}: {vendor} – {betrag_brutto} {waehrung}" if vendor else ""

        # KI-JSON parsen
        ki = {}
        try: ki = json.loads(ki_json_str or "{}")
        except: pass

        segmente = ki.get("segmente") or []

        # Typ-Badge
        typ_farben = {
            "Flug":"#dbeafe:#1e40af","Hotel":"#dcfce7:#166534",
            "Bahn":"#e0e7ff:#3730a3","Taxi":"#fef3c7:#92400e",
            "Mietwagen":"#fce7f3:#9d174d","Bewirtung":"#fff7ed:#9a3412",
            "Tanken":"#f0fdf4:#14532d","Visum":"#fef9c3:#854d0e","Sonstiges":"#f1f5f9:#475569"
        }
        tc = typ_farben.get(typ or "Sonstiges","#f1f5f9:#475569").split(":")
        typ_badge = (f'<span style="background:{tc[0]};color:{tc[1]};'
                     f'padding:3px 10px;border-radius:4px;font-size:12px;'
                     f'font-weight:700">{typ}</span>')

        # Segmente Tabelle
        seg_html = ""
        if segmente:
            rows = ""
            for s in segmente:
                ab_tz = s.get("abreise_zeitzone","") or ""
                an_tz = s.get("ankunft_zeitzone","") or ""
                von_iata = s.get("von_iata","") or ""
                von_ort  = s.get("von_ort","") or ""
                nach_iata= s.get("nach_iata","") or ""
                nach_ort = s.get("nach_ort","") or ""
                t_name   = s.get("transport_name","") or ""
                t_nr     = s.get("transport_nummer","") or ""
                ab_dat   = s.get("abreise_datum","") or ""
                ab_zeit  = s.get("abreise_zeit","") or ""
                an_dat   = s.get("ankunft_datum","") or ab_dat
                an_zeit  = s.get("ankunft_zeit","") or ""
                klasse   = s.get("klasse","") or ""
                if s.get("sitzplatz"):
                    klasse = (klasse + " · " if klasse else "") + "Sitz " + str(s.get("sitzplatz"))
                hinweis  = s.get("hinweis","") or ""
                rows += (f'<tr>'
                    f'<td style="text-align:center;color:var(--muted);font-size:12px">{s.get("nr","")}</td>'
                    f'<td style="font-weight:700;color:var(--blue);font-family:monospace;white-space:nowrap">'
                    f'{t_name} {t_nr}</td>'
                    f'<td><b>{von_iata}</b>'
                    f'<div style="font-size:11px;color:var(--muted)">{von_ort}</div></td>'
                    f'<td style="color:var(--muted)">→</td>'
                    f'<td><b>{nach_iata}</b>'
                    f'<div style="font-size:11px;color:var(--muted)">{nach_ort}</div></td>'
                    f'<td style="font-family:monospace;font-size:12px;white-space:nowrap">'
                    f'<b>{ab_dat}</b><br>'
                    f'<span style="color:var(--blue)">{ab_zeit} {ab_tz}</span></td>'
                    f'<td style="font-family:monospace;font-size:12px;white-space:nowrap">'
                    f'<b>{an_dat}</b><br>'
                    f'<span style="color:var(--green)">{an_zeit} {an_tz}</span></td>'
                    f'<td style="font-size:11px;color:var(--muted)">{klasse}</td>'
                    f'<td style="font-size:11px;color:var(--muted);max-width:120px">'
                    f'{hinweis}</td>'
                    f'</tr>')
            seg_html = (f'<div class="card" style="margin-top:16px">'
                f'<div class="card-header"><span class="card-title">'
                f'✈ Reisesegmente ({len(segmente)})</span></div>'
                f'<div class="table-wrap"><table>'
                f'<thead><tr><th>#</th><th>Transport</th><th>Von</th><th></th><th>Nach</th>'
                f'<th>Abflug</th><th>Ankunft</th><th>Klasse</th><th>Hinweis</th></tr></thead>'
                f'<tbody>{rows}</tbody></table></div></div>')

        # Reise-Dropdown
        r_opts = '<option value="">– Keine –</option>'
        for rv in reisen:
            rc2 = rv[0] if isinstance(rv,tuple) else rv["code"]
            rt2 = rv[1] if isinstance(rv,tuple) else rv["titel"]
            sel = ' selected' if rc2==rcode else ""
            r_opts += f'<option value="{rc2}"{sel}>{rc2} – {rt2}</option>'

        status_badge = ('<span class="badge badge-green">OK</span>' if status=="ok"
                        else '<span class="badge badge-red">Fehler</span>' if status=="fehler"
                        else '<span class="badge badge-amber">Ausstehend</span>')

        # Prüfung, Habel-Versand & Verknüpfung (nur bei Umsatzbelegen) – als
        # Variablen vorbereitet, um verschachtelte f-strings zu vermeiden.
        def fmt_zeitstempel(v):
            if not v: return "–"
            if isinstance(v, str):
                try:
                    from datetime import datetime as _dt
                    v = _dt.fromisoformat(v[:19])
                except Exception:
                    return v[:16]
            return v.strftime("%d.%m.%Y, %H:%M Uhr")

        erechnung_karte_html = ""
        if ist_erechnung:
            erechnung_karte_html = f"""<div class="card" style="border:1px solid #86efac;background:#f0fdf4">
            <div class="card-body">
              <div style="display:flex;align-items:center;gap:8px">
                <span style="font-size:18px">📄✓</span>
                <div>
                  <div style="font-weight:700;color:#166534;font-size:13px">eRechnung erkannt ({erechnung_format or 'strukturiertes Format'})</div>
                  <div style="font-size:11px;color:#4b5f4f">Die eingebettete Rechnungsdatei wird unverändert mitgeführt und archiviert.</div>
                </div>
              </div>
              {f'<a href="/beleg/{bid2}/erechnung-xml" target="_blank" class="btn btn-secondary" style="width:100%;text-align:center;display:block;margin-top:10px">⬇ eRechnung-XML herunterladen (Original, unverändert)</a>' if s3_erechnung_xml else ''}
            </div>
          </div>"""

        # Kreditkarten-Auswahl: nur relevant, wenn Bezahlart = Kreditkarte
        kreditkarte_dropdown_html = ""
        if zahlungsart == "Kreditkarte":
            kk_opts = '<option value="">– Karte wählen –</option>'
            ma_kreditkarte_sortiert = sorted(
                ma_kreditkarte_rows,
                key=lambda m: (get(m,"kreditkarten_typ",2) != "firma", get(m,"klarname",1)))
            for m in ma_kreditkarte_sortiert:
                mk = get(m,"kuerzel",0); mn = get(m,"klarname",1)
                mtyp = get(m,"kreditkarten_typ",2) or "privat"
                label_typ = "Privatkreditkarte" if mtyp == "privat" else "Firmenkreditkarte"
                wert = f"{label_typ}-{mk}"
                sel = " selected" if wert == kreditkarte_karte else ""
                kk_opts += f'<option value="{wert}"{sel}>{mk} – {mn} ({label_typ})</option>'
            kreditkarte_dropdown_html = f"""
                <form method="post" action="/beleg/{bid2}/kreditkarte" style="margin-top:6px">
                  <label style="font-size:11px;color:var(--muted)">Welche Karte?</label><br>
                  <select name="kreditkarte_karte" onchange="this.form.submit()"
                          style="padding:4px 8px;font-size:12px;border:1px solid var(--border);
                                 border-radius:6px;background:white;margin-top:2px">
                    {kk_opts}
                  </select>
                </form>
                {f'<div style="font-size:12px;color:var(--muted);margin-top:4px">💳 {kreditkarte_karte}</div>' if kreditkarte_karte else ''}
                {_kk_abgerechnet_hinweis(bid2)}"""

        # Verknüpfung: Buchungsbestätigung (Betrag x) ↔ Rechnungen/Quittungen (x1 + x2 = x), siehe mod_belegdeckung
        verknuepfung_karte_html = _verknuepfung_karte(bid2, rcode)

        # Einreisegenehmigung (eTA/ESTA/eVisa): Vorschlag fürs Visa-Profil des Mitarbeiters (v3.50)
        visum_karte_html = ""
        try:
            if mod_visum.ist_visum_beleg(typ, belegart, ki):
                vs = mod_visum.vorschlag(ki, mod_visa._reisezeitraum(rcode) if rcode else (None, None))
                if vs:
                    wahl, kand = (mod_visum.kandidaten(reisender, rcode)
                                  if benutzer_ist_organisator and vs["status"] == "offen" else ("", []))
                    visum_karte_html = mod_visum.karte_html(bid2, vs, wahl, kand, bool(benutzer_ist_organisator))
            elif (typ or "") in ("", "Sonstiges") and belegart not in (mod_a1.BELEGART, "Buchungsbestaetigung", "Flugaenderung") \
                    and mod_visum.ist_visum_dokument(rohtext or "", f"{dateiname} {ki.get('transportart_freitext') or ''}"):
                visum_karte_html = mod_visum.hinweis_html(bid2, bool(benutzer_ist_organisator))
        except Exception as ex:
            print(f"[Visum] Karte nicht aufgebaut: {ex}")

        bewirtung_karte_html = _bewirtung_karte(bid2) + _vorschuss_karte(bid2)

        pruef_karte_html = ""
        if belegart in PRUEF_BELEGARTEN:
            aktueller_user = request.session.get("klarname") or request.session.get("kuerzel") or "–"
            if geprueft:
                vermerk_teil = f' · "{pruef_vermerk}"' if pruef_vermerk else ""
                pruef_status_html = (
                    '<div class="alert alert-ok" style="font-size:12px">Geprüft von <b>'
                    + (geprueft_von or "–") + "</b> am " + fmt_zeitstempel(geprueft_am) + vermerk_teil + "</div>")
            else:
                pruef_status_html = ('<div class="alert alert-warn" style="font-size:12px">Noch nicht geprüft. '
                                      f'Wird gespeichert unter deinem Login: <b>{aktueller_user}</b></div>')

            pruef_pdf_link_html = (
                f'<a href="/beleg/{bid2}/pruef-pdf" target="_blank" class="btn btn-secondary" '
                f'style="width:100%;text-align:center;display:block;margin-bottom:8px">'
                f'👁 Prüf-PDF ansehen (Deckblatt + Original)</a>') if geprueft else ""

            if dms_versendet_am:
                gesendet_text = fmt_zeitstempel(dms_versendet_am)
            else:
                gesendet_text = ""
            dms_block_html = pruef_pdf_link_html + (
                habel_beleg_block_html(bid2, rcode, gesendet_text) if rcode else
                '<div style="font-size:12px;color:var(--muted)">Beleg zuerst einer Reise zuordnen. '
                'Die Übergabe an Habel erfolgt für die ganze Reise.</div>')

            pruef_button_text = "✓ Prüfung aktualisieren" if geprueft else "✓ Als geprüft markieren"
            try:
                _sperre_db = get_db()
                try:
                    pruef_sperre = pruef_sperre_text(_sperre_db, bid2, request)
                finally:
                    _sperre_db.close()
            except Exception:
                pruef_sperre = None
            if pruef_sperre:
                pruef_formular_html = f'<div class="alert alert-warn" style="font-size:12px;margin-top:10px">{pruef_sperre}</div>'
            else:
                pruef_formular_html = f"""<form method="post" action="/beleg/{bid2}/pruefen" style="margin-top:10px">
                <div class="form-group">
                  <label>Prüfvermerk</label>
                  <input type="text" name="pruef_vermerk" value="{pruef_vermerk or ''}"
                         placeholder="z.B. sachlich korrekt, Reise bestätigt">
                </div>
                <button type="submit" class="btn btn-primary" style="width:100%">{pruef_button_text}</button>
              </form>"""
            pruef_karte_html = f"""<div class="card">
            <div class="card-header"><span class="card-title">✅ Prüfung & Übergabe an Habel</span></div>
            <div class="card-body">
              {pruef_status_html}
              {pruef_formular_html}
              <hr style="border:none;border-top:1px solid var(--border);margin:14px 0">
              {dms_block_html}
            </div>
          </div>"""
        elif (benutzer_ist_organisator and betrag_brutto and belegart not in EIGENBELEG_ARTEN
              and "buchungsbest" not in (belegart or "").lower()
              and "aenderung" not in (belegart or "").lower()):
            # Zahlungsbeleg mit Betrag, aber Belegart nicht prüfpflichtig (z. B. „Sonstiges“): erklären statt schweigen
            pruef_karte_html = f"""<div class="card">
            <div class="card-header"><span class="card-title">✅ Prüfung & Übergabe an Habel</span></div>
            <div class="card-body">
              <div class="alert alert-warn" style="font-size:12px">Dieser Beleg ist noch nicht prüfbar, weil die Belegart
                „{belegart or 'leer'}“ nicht prüfpflichtig ist. Ist es ein Zahlungsbeleg (Kassenbon, Taxi, Gebühr),
                bitte als Quittung einstufen. Danach erscheint hier die Prüfung.</div>
              <form method="post" action="/beleg/{bid2}/belegart" style="margin-top:10px">
                <input type="hidden" name="belegart" value="Quittung">
                <button type="submit" class="btn btn-primary" style="width:100%">Als Quittung einstufen</button>
              </form>
            </div>
          </div>"""

        content = f"""
        <div style="display:flex;align-items:center;gap:12px;margin-bottom:20px;flex-wrap:wrap">
          <a href="/belege" class="btn btn-secondary">← Belege</a>
          {f'<a href="/reise/{rcode}" class="btn btn-secondary">🧳 Reise {rcode}</a>' if rcode else ''}
          <h1 class="page-title" style="margin:0">Beleg #{bid2}</h1>
          {typ_badge}
          {status_badge}
        </div>
        {aenderung_html}{aenderung_hinweis_html}{visum_karte_html}
        {f'''<div class="alert" style="background:#fff7ed;border:1px solid #fed7aa;color:#9a3412;
             padding:12px 16px;border-radius:8px;margin-bottom:16px">
          ✈ Als <b>Flugänderung/Umbuchung</b> erkannt – die neuen Flugdaten stehen unten im Beleg,
          sind aber noch NICHT automatisch mit dem ursprünglichen Flug-Segment in der Reise verknüpft.
          Bitte beim betroffenen Segment auf der Reiseseite auf
          <a href="/beleg/{bid2}/segment/0/umbuchen" style="color:#9a3412;font-weight:700">"✏ Umgebucht"</a>
          gehen (oder über das Dashboard, falls dort schon ein Alarm dazu läuft), um die neuen Zeiten/
          Flugnummer zu übernehmen.</div>''' if belegart == "Flugaenderung" and not aenderung_status else ''}

        <div style="display:grid;grid-template-columns:1fr 1fr;gap:16px">
          <div class="card">
            <div class="card-header">
              <span class="card-title">📊 KI-Analyse</span>
              {f'<a href="/beleg/{bid2}/daten-bearbeiten" class="btn btn-secondary btn-sm">✏ Daten nachtragen</a>' if benutzer_ist_organisator else ''}
            </div>
            <div class="card-body">
              <dl style="display:grid;grid-template-columns:160px 1fr;gap:4px 12px">
                <dt style="color:var(--muted);font-size:12px">Datei</dt>
                <dd style="font-size:12px;color:var(--muted)">{dateiname}</dd>
                <dt style="color:var(--muted);font-size:12px">Transportart</dt>
                <dd>{typ_badge}{f' – {ki.get("transportart_freitext")}' if ki.get("transportart_freitext") else ""}</dd>
                <dt style="color:var(--muted);font-size:12px">Belegart</dt>
                <dd>
                  <form method="post" action="/beleg/{bid2}/belegart" style="display:inline-block">
                    <select name="belegart" onchange="this.form.submit()"
                            style="padding:4px 8px;font-size:12px;border:1px solid var(--border);
                                   border-radius:6px;background:white">
                      <option value=""{' selected' if not belegart else ''}>– wählen –</option>
                      <option value="Rechnung"{' selected' if belegart=='Rechnung' else ''}>Rechnung</option>
                      <option value="Quittung"{' selected' if belegart=='Quittung' else ''}>Quittung</option>
                      <option value="Buchungsbestaetigung"{' selected' if belegart=='Buchungsbestaetigung' else ''}>Buchungsbestätigung</option>
                      <option value="Flugaenderung"{' selected' if belegart=='Flugaenderung' else ''}>✈ Flugänderung/Umbuchung</option>
                      <option value="A1Bescheinigung"{' selected' if belegart=='A1Bescheinigung' else ''}>🛂 A1-Bescheinigung</option>
                      <option value="Einreisegenehmigung"{' selected' if belegart=='Einreisegenehmigung' else ''}>🛂 Einreisegenehmigung (eTA/ESTA/eVisa)</option>
                      <option value="Tankbeleg"{' selected' if belegart=='Tankbeleg' else ''}>Tankbeleg (Rechnung)</option>
                      <option value="Hotel"{' selected' if belegart=='Hotel' else ''}>Hotel</option>
                      <option value="Taxi"{' selected' if belegart=='Taxi' else ''}>Taxi</option>
                      <option value="Bewirtung"{' selected' if belegart=='Bewirtung' else ''}>Bewirtung</option>
                      <option value="Bewirtungsbeleg"{' selected' if belegart=='Bewirtungsbeleg' else ''}>Bewirtungsbeleg (Eigenbeleg)</option>
                      <option value="Vorschussquittung"{' selected' if belegart=='Vorschussquittung' else ''}>Vorschussquittung (Bargeld-Konto)</option>
                      <option value="Bargeldbeschaffung"{' selected' if belegart=='Bargeldbeschaffung' else ''}>Bargeldbeschaffung (Bargeld-Konto)</option>
                      <option value="Rueckgabequittung"{' selected' if belegart=='Rueckgabequittung' else ''}>Rückgabequittung (Bargeld-Konto)</option>
                      <option value="Sonstige Kosten"{' selected' if belegart=='Sonstige Kosten' else ''}>Sonstige Kosten (z.B. Extragepäck)</option>
                      <option value="Sonstiges"{' selected' if belegart=='Sonstiges' else ''}>Sonstiges</option>
                    </select>
                  </form>
                </dd>
                <dt style="color:var(--muted);font-size:12px">Anbieter</dt>
                <dd style="font-weight:600">{vendor or "–"}</dd>
                <dt style="color:var(--muted);font-size:12px">Reisender</dt>
                <dd>{reisender or "–"}</dd>
                <dt style="color:var(--muted);font-size:12px">Land</dt>
                <dd>{land or "–"}</dd>
                <dt style="color:var(--muted);font-size:12px">Betrag brutto</dt>
                <dd style="font-weight:700;color:var(--green);font-size:15px">
                  {f"{float(betrag_brutto):.2f}" if betrag_brutto else "–"} {waehrung}
                  <a href="/beleg/{bid2}/betrag/bearbeiten" style="font-size:12px;color:var(--muted);
                     text-decoration:none;font-weight:400;margin-left:6px">✏</a></dd>
                {'<div class="alert alert-warn" style="margin:8px 0;font-size:12px">Bei Buchungsbestätigungen ist noch kein Betrag nötig – kann später über das ✏ nachgetragen werden.</div>' if not betrag_brutto and belegart == 'Buchungsbestaetigung' else ''}
                <dt style="color:var(--muted);font-size:12px">Bezahlart</dt>
                <dd>
                  <form method="post" action="/beleg/{bid2}/zahlungsart" style="display:inline-block">
                    <select name="zahlungsart" onchange="this.form.submit()"
                            style="padding:4px 8px;font-size:12px;border:1px solid var(--border);
                                   border-radius:6px;background:white">
                      <option value=""{' selected' if not zahlungsart else ''}>– wählen –</option>
                      <option value="Kreditkarte"{' selected' if zahlungsart=='Kreditkarte' else ''}>💳 Kreditkarte</option>
                      <option value="Bar"{' selected' if zahlungsart=='Bar' else ''}>💵 Bar</option>
                      <option value="Ueberweisung"{' selected' if zahlungsart=='Ueberweisung' else ''}>🏦 Überweisung</option>
                      <option value="PayPal"{' selected' if zahlungsart=='PayPal' else ''}>🅿 PayPal</option>
                      <option value="DurchKunde"{' selected' if zahlungsart=='DurchKunde' else ''}>🤝 Durch Kunde</option>
                      <option value="Unbekannt"{' selected' if zahlungsart=='Unbekannt' else ''}>❓ Unbekannt</option>
                    </select>
                  </form>
                  {'' if zahlungsart or belegart in ('Buchungsbestaetigung', 'A1Bescheinigung', 'Einreisegenehmigung') else '<span style="font-size:11px;color:#b45309;margin-left:6px">⚠ bitte nachtragen</span>'}
                  {kreditkarte_dropdown_html}
                </dd>
                {f'<dt style="color:var(--muted);font-size:12px">Netto</dt><dd>{float(betrag_netto):.2f} {waehrung}</dd>' if betrag_netto else ""}
                {f'<dt style="color:var(--muted);font-size:12px">{"MwSt." if land == "DE" else "VAT"}</dt><dd>{float(betrag_mwst):.2f} {waehrung}</dd>' if betrag_mwst else ""}
                <dt style="color:var(--muted);font-size:12px">Belegdatum</dt>
                <dd>{fmt_date(belegdatum)}</dd>
                <dt style="color:var(--muted);font-size:12px">Event</dt>
                <dd>{fmt_date(ev_von)}{f" – {fmt_date(ev_bis)}" if ev_bis else ""}</dd>
                <dt style="color:var(--muted);font-size:12px">Strecke</dt>
                <dd>{ev_ort_von or "–"}{f" → {ev_ort_bis}" if ev_ort_bis else ""}</dd>
                <dt style="color:var(--muted);font-size:12px">Buchungscode</dt>
                <dd style="font-family:monospace">{buchungscode or "–"}</dd>
                {f'<dt style="color:var(--muted);font-size:12px">Ticketnummer</dt><dd style="font-family:monospace">{_bw_e(_ticketnummer_aus_ki(ki_json_str))}</dd>' if _ticketnummer_aus_ki(ki_json_str) else ""}
                <dt style="color:var(--muted);font-size:12px">Rechnungsnr.</dt>
                <dd style="font-family:monospace">{rechnr or "–"}</dd>
                {f'<dt style="color:var(--muted);font-size:12px">Betrag in Euro (geschätzt)</dt><dd style="font-weight:600;color:var(--green)">{float(betrag_eur):.2f} EUR</dd>' if betrag_eur else ('<dt style="color:var(--amber);font-size:12px">Betrag in Euro (geschätzt)</dt><dd style="color:var(--amber);font-size:12px">⚠ Kurs fehlt – bitte nachtragen</dd>' if waehrung and waehrung != "EUR" and betrag_brutto and zahlungsart != "DurchKunde" else "")}
                {f'<dt style="color:var(--muted);font-size:12px">Kurs</dt><dd style="font-family:monospace">{kurs_eur} ({kurs_datum or ""} {kurs_quelle or ""})</dd>' if kurs_eur else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Hotel</dt><dd style="font-weight:600">{hotel_name}</dd>' if hotel_name else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Check-in</dt><dd>{fmt_date(hotel_ci_dat)} {hotel_ci_zeit or ""}</dd>' if hotel_ci_dat else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Check-out</dt><dd>{fmt_date(hotel_co_dat)} {hotel_co_zeit or ""}</dd>' if hotel_co_dat else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Nächte</dt><dd>{hotel_naechte}</dd>' if hotel_naechte else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Kraftstoff</dt><dd>{tank_kraft}</dd>' if tank_kraft else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Menge</dt><dd>{tank_menge} {tank_einh or ""}</dd>' if tank_menge else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Preis/Einheit</dt><dd>{tank_preis} {waehrung}</dd>' if tank_preis else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Tankstelle</dt><dd>{tank_stelle}</dd>' if tank_stelle else ""}
                {f'<dt style="color:var(--muted);font-size:12px">Kennzeichen</dt><dd style="font-family:monospace">{tank_kfz}</dd>' if tank_kfz else ""}
              </dl>
              {f'<div class="alert alert-err" style="margin-top:12px"><b>Fehlende Pflichtfelder:</b> {fehlend}</div>' if not pf_ok else ""}
              {f'<div class="alert alert-err" style="margin-top:8px">{fehler}</div>' if fehler else ""}
            </div>
          </div>

          {erechnung_karte_html}

          <div class="card">
            <div class="card-header"><span class="card-title">📎 Dokumente</span></div>
            <div class="card-body">
              <div style="display:flex;flex-direction:column;gap:8px">
                <a href="/beleg/{bid2}/pdf/original" target="_blank"
                   class="btn btn-secondary">📄 Original-PDF öffnen</a>
                <a href="/beleg/{bid2}/pdf/anon" target="_blank"
                   class="btn btn-secondary">🔒 Anonymisiert öffnen</a>
                <a href="/beleg/{bid2}/pdf/analyse" target="_blank"
                   class="btn btn-secondary">🔍 Analyse-PDF öffnen</a>
              </div>
              {"" if belegart in EIGENBELEG_ARTEN else f'''<form method="post" action="/beleg/{bid2}/neu-anonymisieren" style="margin-top:8px">
                <button type="submit" class="btn btn-secondary" style="width:100%">
                  🔄 Neu anonymisieren
                </button>
              </form>
              <form method="post" action="/beleg/{bid2}/neu-analysieren" style="margin-top:8px">
                <button type="submit" class="btn btn-secondary" style="width:100%">
                  🧠 Neu analysieren
                </button>
              </form>'''}
              <a href="/beleg/{bid2}/loeschen" class="btn btn-secondary"
                 style="display:block;margin-top:8px;text-align:center;color:#b91c1c;border-color:#fca5a5"
                 onclick="return confirm('Diesen Beleg unwiderruflich löschen?')">
                🗑 Beleg löschen
              </a>
              <hr style="border:none;border-top:1px solid var(--border);margin:16px 0">
              <form method="post" action="/beleg/{bid2}/zuordnen">
                <div class="form-group">
                  <label>Reise zuordnen</label>
                  <select name="reise_code">{r_opts}</select>
                </div>
                <button type="submit" class="btn btn-primary" style="margin-top:8px;width:100%">
                  Speichern
                </button>
              </form>
              {"" if waehrung == "EUR" or belegart in EIGENBELEG_ARTEN else f'''
              <hr style="border:none;border-top:1px solid var(--border);margin:16px 0">
              <div style="font-size:12px;font-weight:600;color:var(--muted);margin-bottom:8px">
                💱 Wechselkurs ({waehrung} → EUR)
              </div>
              <form method="post" action="/beleg/{bid2}/kurs">
                <div class="form-grid form-grid-2" style="gap:8px">
                  <div class="form-group" style="margin:0">
                    <label>Kurs (1 {waehrung} = ? EUR)</label>
                    <input type="number" step="0.0001" name="kurs_eur"
                           value="{kurs_eur or ""}" placeholder="z.B. 0.9200"
                           class="inp" style="font-family:monospace">
                  </div>
                  <div class="form-group" style="margin:0">
                    <label>Kursdatum</label>
                    <input type="date" name="kurs_datum" class="inp"
                           value="{str(kurs_datum)[:10] if kurs_datum else ""}">
                  </div>
                  <div class="form-group full" style="margin:0">
                    <label>Quelle (z.B. EZB, Bank)</label>
                    <input type="text" name="kurs_quelle" class="inp"
                           value="{kurs_quelle or ""}" placeholder="EZB / Kreditkarte">
                  </div>
                </div>
                <div style="margin-top:8px;padding:8px;background:var(--blue-l);
                            border-radius:var(--radius-s);font-size:12px;color:var(--blue)">
                  EUR-Betrag: <b>{f"{float(betrag_brutto)*float(kurs_eur):.2f} EUR" if betrag_brutto and kurs_eur else "wird berechnet"}</b>
                </div>
                <button type="submit" class="btn btn-success" style="margin-top:8px;width:100%">
                  💱 Kurs speichern
                </button>
              </form>'''}
            </div>
          </div>

          <div class="card">
            <div class="card-header"><span class="card-title">💰 Eurobetrag – Endabrechnung</span></div>
            <div class="card-body">
              <p style="font-size:12px;color:var(--muted);margin-bottom:10px">
                Der geschätzte Euro-Betrag oben dient als Arbeitsgrundlage. Sobald die echte
                Abrechnung vorliegt (z.B. Kreditkartenbeleg), hier den tatsächlichen Betrag
                eintragen – das hat Vorrang vor der Schätzung.</p>
              <form method="post" action="/beleg/{bid2}/gesamtbetrag">
                <div class="form-grid form-grid-2" style="gap:8px">
                  <div class="form-group" style="margin:0">
                    <label>Betrag Beleg – final, in EUR (gemäß Abrechnung)</label>
                    <input type="number" step="0.01" name="betrag_eur_final"
                           value="{betrag_eur_final if betrag_eur_final is not None else ''}"
                           placeholder="z.B. 47.30" class="inp">
                  </div>
                  <div class="form-group" style="margin:0">
                    <label>Nebenkosten Beleg, in EUR (z.B. Kreditkartengebühr)</label>
                    <input type="number" step="0.01" name="nebenkosten_eur"
                           value="{nebenkosten_eur if nebenkosten_eur is not None else ''}"
                           placeholder="z.B. 1.20" class="inp">
                  </div>
                  <div class="form-group full" style="margin:0">
                    <label>Bezeichnung Nebenkosten</label>
                    <input type="text" name="nebenkosten_beschreibung" class="inp"
                           value="{nebenkosten_beschreibung or ''}" placeholder="Kreditkartengebühr">
                  </div>
                </div>
                <div style="margin-top:10px;padding:10px;background:var(--green-l,#f0fdf4);
                            border-radius:var(--radius-s);font-size:14px;font-weight:700;color:var(--green)">
                  Gesamtbetrag: {gesamtbetrag_berechnen(betrag_brutto, waehrung, betrag_eur, betrag_eur_final, nebenkosten_eur, auslandsentgelt_eur):.2f} EUR
                  {f'<div style="font-size:11px;font-weight:400;color:var(--muted);margin-top:2px">davon {auslandsentgelt_eur:.2f} EUR automatisch berechnetes Auslandsentgelt der Kreditkarte</div>' if auslandsentgelt_eur else ''}
                </div>
                <button type="submit" class="btn btn-success" style="margin-top:8px;width:100%">
                  Speichern
                </button>
              </form>
            </div>
          </div>

          {bewirtung_karte_html}
          {verknuepfung_karte_html}
          {pruef_karte_html}
        </div>

        {seg_html}

        <div class="card" style="margin-top:16px">
          <div class="card-header"><span class="card-title">📄 Rohtext (original)</span></div>
          <div class="card-body">
            <pre style="font-size:11px;white-space:pre-wrap;color:var(--muted);
                        max-height:200px;overflow-y:auto;background:var(--bg);
                        padding:12px;border-radius:var(--radius-s)">{(rohtext or "").replace("<","&lt;")[:3000]}</pre>
          </div>
        </div>"""
        return HTMLResponse(shell(f"Beleg #{bid2}", content))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:400]}</pre>'))

@app.get("/beleg/{bid}/daten-bearbeiten", response_class=HTMLResponse)
def beleg_daten_bearbeiten_form(bid: int, request: Request):
    """Formular zum vollständigen Nachtragen/Korrigieren aller von der KI
    erkannten Felder – nur für Organisatoren zugänglich."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen Beleg-Daten nachtragen.</div>'
            f'<a href="/beleg/{bid}" class="btn btn-secondary">Zurück</a>'), status_code=403)
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"""SELECT transportart, transportart_freitext, anbieter, reisender, land_beleg,
                        belegdatum, event_datum_von, event_datum_bis, event_ort_von, event_ort_bis,
                        buchungscode, rechnungsnummer, event_zeit, ki_json
                        FROM belege WHERE id={P}""", (bid,))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Beleg nicht gefunden.</div>'))
        g = lambda k,i: r[k] if hasattr(r,'keys') else r[i]
        def v(x): return x if x else ""
        transportart_v = g("transportart",0); freitext_v = v(g("transportart_freitext",1))
        anbieter_v = v(g("anbieter",2)); reisender_v = v(g("reisender",3)); land_v = v(g("land_beleg",4))
        belegdatum_v = str(g("belegdatum",5))[:10] if g("belegdatum",5) else ""
        ev_von_v = str(g("event_datum_von",6))[:10] if g("event_datum_von",6) else ""
        ev_bis_v = str(g("event_datum_bis",7))[:10] if g("event_datum_bis",7) else ""
        ort_von_v = v(g("event_ort_von",8)); ort_bis_v = v(g("event_ort_bis",9))
        buchungscode_v = v(g("buchungscode",10)); rechnr_v = v(g("rechnungsnummer",11))
        event_zeit_v = v(g("event_zeit",12))
        ticket_v = _bw_e(_ticketnummer_aus_ki(g("ki_json",13)))

        transportarten = ["Hotel","Flug","Bahn","Mietwagen","Taxi","Tanken","Verpflegung","Bewirtung","Visum","Sonstiges"]
        typ_opts = "".join(f'<option value="{t}"{" selected" if t==transportart_v else ""}>{t}</option>' for t in transportarten)

        content = f"""
        <h1 class="page-title">Beleg-Daten nachtragen – #{bid}</h1>
        <div class="alert alert-warn" style="margin-bottom:16px">
          Nur für Organisatoren: Felder, die die KI nicht erkennen konnte, hier manuell ergänzen.
        </div>
        <div class="card" style="max-width:560px">
          <div class="card-body">
            <form method="post" action="/beleg/{bid}/daten-bearbeiten">
              <div class="form-grid form-grid-2">
                <div class="form-group">
                  <label>Transportart</label>
                  <select name="transportart"><option value="">– wählen –</option>{typ_opts}</select>
                </div>
                <div class="form-group">
                  <label>Freitext (bei Sonstiges)</label>
                  <input type="text" name="transportart_freitext" value="{freitext_v}">
                </div>
                <div class="form-group">
                  <label>Anbieter</label>
                  <input type="text" name="anbieter" value="{anbieter_v}">
                </div>
                <div class="form-group">
                  <label>Reisender</label>
                  <input type="text" name="reisender" value="{reisender_v}">
                </div>
                <div class="form-group">
                  <label>Land</label>
                  <select name="land_beleg">{mod_laender.land_optionen_html(land_v)}</select>
                </div>
                <div class="form-group">
                  <label>Belegdatum</label>
                  <input type="date" name="belegdatum" value="{belegdatum_v}">
                </div>
                <div class="form-group">
                  <label>Event-Datum von</label>
                  <input type="date" name="event_datum_von" value="{ev_von_v}">
                </div>
                <div class="form-group">
                  <label>Event-Datum bis</label>
                  <input type="date" name="event_datum_bis" value="{ev_bis_v}">
                </div>
                <div class="form-group">
                  <label>Uhrzeit (bei Tanken/Maut etc.)</label>
                  <input type="time" name="event_zeit" value="{event_zeit_v}">
                </div>
                <div class="form-group"></div>
                <div class="form-group">
                  <label>Strecke – von</label>
                  <input type="text" name="event_ort_von" value="{ort_von_v}">
                </div>
                <div class="form-group">
                  <label>Strecke – bis</label>
                  <input type="text" name="event_ort_bis" value="{ort_bis_v}">
                </div>
                <div class="form-group">
                  <label>Buchungscode</label>
                  <input type="text" name="buchungscode" value="{buchungscode_v}">
                </div>
                <div class="form-group">
                  <label>Ticketnummer (Flug)</label>
                  <input type="text" name="ticketnummer" value="{ticket_v}" placeholder="z. B. 220-1234567890">
                  <div class="form-hint">Kommt zusammen mit dem Buchungscode in den Kalendereintrag des Flugs.</div>
                </div>
                <div class="form-group">
                  <label>Rechnungsnummer</label>
                  <input type="text" name="rechnungsnummer" value="{rechnr_v}">
                </div>
              </div>
              <div class="form-hint" style="margin:8px 0">
                Betrag, Belegart und Bezahlart werden weiterhin über die eigenen Felder im Beleg-Detail gepflegt.</div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern</button>
                <a href="/beleg/{bid}" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>"""
        return HTMLResponse(shell(f"Beleg #{bid} – Daten nachtragen", content))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/beleg/{bid}/daten-bearbeiten")
async def beleg_daten_bearbeiten(bid: int, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen Beleg-Daten nachtragen.</div>'
            f'<a href="/beleg/{bid}" class="btn btn-secondary">Zurück</a>'), status_code=403)
    form = await request.form()
    def s(name): return (form.get(name) or "").strip() or None

    transportart = s("transportart")
    transportart_freitext = s("transportart_freitext")
    anbieter = s("anbieter")
    reisender = s("reisender")
    land_beleg = (s("land_beleg") or "").upper() or None
    belegdatum = s("belegdatum")
    event_datum_von = s("event_datum_von")
    event_datum_bis = s("event_datum_bis")
    event_zeit = s("event_zeit")
    event_ort_von = s("event_ort_von")
    event_ort_bis = s("event_ort_bis")
    buchungscode = s("buchungscode")
    rechnungsnummer = s("rechnungsnummer")
    ticketnummer = " ".join((form.get("ticketnummer") or "").split())

    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT ki_json FROM belege WHERE id={P}", (bid,))
        _kr = cur.fetchone()
        if _kr is not None:                      # Ticketnummer liegt in den KI-Daten (kein eigenes Feld nötig)
            try:
                _ki = json.loads((_kr["ki_json"] if hasattr(_kr, "keys") else _kr[0]) or "{}") or {}
            except Exception:
                _ki = {}
            if _ticketnummer_aus_ki(json.dumps(_ki)) != ticketnummer:
                if ticketnummer:
                    _ki["ticketnummer"] = ticketnummer
                else:
                    _ki.pop("ticketnummer", None)
                cur.execute(f"UPDATE belege SET ki_json={P} WHERE id={P}", (json.dumps(_ki, ensure_ascii=False), bid))

        # Bei Hotel-Belegen sind "Event"-Zeitraum und Check-in/Check-out
        # inhaltlich dasselbe (Aufenthaltszeitraum) – beim manuellen Nachtragen
        # bisher nur "Event" aktualisiert, Check-in/Check-out blieben auf dem
        # alten (ggf. falschen) KI-Wert stehen. Jetzt generell mitgezogen.
        hotel_checkin_datum = None
        hotel_checkout_datum = None
        hotel_naechte = None
        zusatz_sql = ""
        zusatz_vals = ()
        if transportart == "Hotel" and (event_datum_von or event_datum_bis):
            hotel_checkin_datum = event_datum_von
            hotel_checkout_datum = event_datum_bis
            try:
                d1 = date.fromisoformat(event_datum_von) if event_datum_von else None
                d2 = date.fromisoformat(event_datum_bis) if event_datum_bis else None
                if d1 and d2 and d2 > d1:
                    hotel_naechte = (d2 - d1).days
            except Exception:
                pass
            zusatz_sql = f", hotel_checkin_datum={P}, hotel_checkout_datum={P}, hotel_naechte={P}"
            zusatz_vals = (hotel_checkin_datum, hotel_checkout_datum, hotel_naechte)

        cur.execute(f"""UPDATE belege SET
            transportart={P}, transportart_freitext={P}, anbieter={P}, reisender={P},
            land_beleg={P}, belegdatum={P}, event_datum_von={P}, event_datum_bis={P},
            event_zeit={P}, event_ort_von={P}, event_ort_bis={P},
            buchungscode={P}, rechnungsnummer={P}{zusatz_sql}
            WHERE id={P}""",
            (transportart, transportart_freitext, anbieter, reisender, land_beleg,
             belegdatum, event_datum_von, event_datum_bis, event_zeit,
             event_ort_von, event_ort_bis, buchungscode, rechnungsnummer)
            + zusatz_vals + (bid,))

        # Pflichtfelder neu bewerten (Betrag/Belegart/Bezahlart bleiben wie gepflegt)
        cur.execute(f"""SELECT belegdatum, transportart, anbieter, betrag_brutto, waehrung,
                        event_datum_von, belegart, zahlungsart FROM belege WHERE id={P}""", (bid,))
        r = cur.fetchone()
        if r:
            g = lambda k,i: r[k] if hasattr(r,'keys') else r[i]
            pflicht_werte = {
                "belegdatum": g("belegdatum",0), "transportart": g("transportart",1),
                "anbieter": g("anbieter",2), "betrag_brutto": g("betrag_brutto",3),
                "waehrung": g("waehrung",4), "event_datum_von": g("event_datum_von",5),
                "zahlungsart": g("zahlungsart",7),
            }
            pflicht = list(pflicht_werte.keys())
            if g("belegart",6) == "Buchungsbestaetigung":
                pflicht = [f for f in pflicht if f not in ("betrag_brutto","waehrung","zahlungsart")]
            elif g("belegart",6) in EIGENBELEG_ARTEN:
                # Eigenbelege (Bewirtung, Vorschuss) sind von der App vollständig erzeugt: nur Datum und Titel nötig
                pflicht = [f for f in pflicht if f in ("belegdatum","anbieter")]
            elif g("belegart",6) in (mod_a1.BELEGART, mod_visum.BELEGART):
                pflicht = []              # A1-Bescheinigung / Einreisegenehmigung ohne Betrag: keine Pflichtfelder
            fehlend = [f for f in pflicht if not pflicht_werte.get(f)]
            pflicht_ok = len(fehlend) == 0
            status = "ok" if pflicht_ok else "fehlerhaft"
            cur.execute(f"""UPDATE belege SET pflichtfelder_ok={P}, fehlende_felder={P}, status={P}
                            WHERE id={P}""",
                        (pflicht_ok, json.dumps(fehlend, ensure_ascii=False), status, bid))

        db.commit(); cur.close(); db.close()
        vma_auto_fuer_beleg(bid)          # Land/Hotel-Zeitraum können sich geändert haben
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/beleg/{bid}/betrag/bearbeiten", response_class=HTMLResponse)
def beleg_betrag_bearbeiten_form(bid: int):
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT betrag_brutto, waehrung, anbieter, belegart FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Beleg nicht gefunden.</div>'))
        g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
        betrag_v = g("betrag_brutto",0); waehrung_v = g("waehrung",1) or "EUR"
        anbieter_v = g("anbieter",2) or ""; belegart_v = g("belegart",3) or ""
        hinweis = ('<div class="alert alert-warn" style="margin-bottom:12px">Bei Buchungsbestätigungen ist '
                   'ein Betrag optional.</div>') if belegart_v == "Buchungsbestaetigung" else ""
        content = f"""
        <h1 class="page-title">Betrag bearbeiten – Beleg #{bid}</h1>
        <div class="card" style="max-width:420px">
          <div class="card-body">
            {hinweis}
            <p style="font-size:13px;color:var(--muted);margin-bottom:12px">{anbieter_v}</p>
            <form method="post" action="/beleg/{bid}/betrag/bearbeiten">
              <div class="form-grid form-grid-2">
                <div class="form-group">
                  <label>Betrag brutto</label>
                  <input type="number" step="0.01" name="betrag_brutto"
                         value="{betrag_v if betrag_v is not None else ''}" placeholder="z.B. 107.20">
                </div>
                <div class="form-group">
                  <label>Währung</label>
                  <input type="text" name="waehrung" value="{waehrung_v}" maxlength="3">
                </div>
              </div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern</button>
                <a href="/beleg/{bid}" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>"""
        return HTMLResponse(shell(f"Betrag – Beleg #{bid}", content))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/beleg/{bid}/betrag/bearbeiten")
async def beleg_betrag_bearbeiten(bid: int, request: Request):
    form = await request.form()
    betrag_raw = (form.get("betrag_brutto") or "").strip().replace(",", ".")
    waehrung = (form.get("waehrung") or "EUR").strip().upper()[:3] or "EUR"
    zurueck = (form.get("zurueck") or "").strip()
    ziel = zurueck if re.fullmatch(r"/beleg/\d+", zurueck) else f"/beleg/{bid}"   # nur interne Beleg-Seiten
    betrag = None
    if betrag_raw:
        try: betrag = float(betrag_raw)
        except ValueError:
            return HTMLResponse(shell("Fehler",
                '<div class="alert alert-err">Betrag ist keine gültige Zahl.</div>'
                f'<a href="/beleg/{bid}/betrag/bearbeiten" class="btn btn-secondary">Zurück</a>'))
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        # Wenn ein Betrag manuell eingetragen wird, ist der Beleg vollständig
        if betrag is not None:
            cur.execute(f"UPDATE belege SET betrag_brutto={P}, waehrung={P}, "
                        f"pflichtfelder_ok=TRUE, fehlende_felder='[]', status='ok' WHERE id={P}",
                        (betrag, waehrung, bid))
            # Fremdwährung ohne Euro-Schätzung: Kurs vom Beleg derselben Buchungsgruppe übernehmen
            # (z. B. Teilrechnung 2 von 2), damit der Beleg nicht mit 0 € in der Summe steht
            if waehrung != "EUR" and betrag > 0:
                cur.execute(f"SELECT betrag_eur FROM belege WHERE id={P}", (bid,))
                r_eur = cur.fetchone()
                if r_eur and (r_eur[0] if not hasattr(r_eur, "keys") else r_eur["betrag_eur"]) is None:
                    cur.execute(f"""SELECT betrag_eur, betrag_brutto, kurs_eur FROM belege
                        WHERE beleg_gruppe_id=(SELECT beleg_gruppe_id FROM belege WHERE id={P})
                        AND id!={P} AND waehrung={P} AND betrag_brutto>0 AND betrag_eur IS NOT NULL
                        ORDER BY (kurs_eur IS NULL), id LIMIT 1""", (bid, bid, waehrung))
                    sib = cur.fetchone()
                    if sib:
                        sg = (lambda k, i: sib[k] if hasattr(sib, "keys") else sib[i])
                        cur.execute(f"UPDATE belege SET betrag_eur={P}, kurs_eur={P} WHERE id={P}",
                                    (round(betrag * float(sg("betrag_eur", 0)) / float(sg("betrag_brutto", 1)), 2),
                                     sg("kurs_eur", 2), bid))
        else:
            cur.execute(f"UPDATE belege SET betrag_brutto={P}, waehrung={P} WHERE id={P}",
                        (betrag, waehrung, bid))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/beleg/{bid}/flugstatus/zuruecksetzen")
def beleg_flugstatus_zuruecksetzen(bid: int):
    """
    Löscht den gespeicherten Flug-/Bahnstatus (flug_status) für alle Segmente
    dieses Belegs. Für Fälle, in denen ein einmal gespeicherter Endstatus
    (z.B. "Arrived" mit einer falsch berechneten Verspätung) auf dem
    Dashboard hängen bleibt, weil ein bereits vergangener Flug/Zug laut
    Sicherheitslogik nicht mehr automatisch neu geprüft wird. Nach dem
    Zurücksetzen verschwindet die Meldung vom Dashboard; beim nächsten
    fälligen Checkpoint (oder manuellen Testlauf) wird ggf. neu geprüft.
    """
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"DELETE FROM flug_status WHERE beleg_id={P}", (bid,))
        db.commit(); cur.close(); db.close()
        return RedirectResponse("/", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


@app.get("/beleg/{bid}/segment/{idx}/umbuchen", response_class=HTMLResponse)
def beleg_segment_umbuchen_form(bid: int, idx: int):
    """Formular, um ein einzelnes Flug-/Bahnsegment nach einer Umbuchung
    manuell zu korrigieren (neue Fluggesellschaft/Zugnummer, neue Zeiten)."""
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"SELECT reise_code, transportart, ki_json FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Beleg nicht gefunden.</div>'))
        g = lambda row,k,i: row[k] if hasattr(row,'keys') else row[i]
        reise_code = g(r,"reise_code",0)
        typ = g(r,"transportart",1) or "Flug"
        ki_str = g(r,"ki_json",2) or "{}"
        try:
            segs = json.loads(ki_str).get("segmente") or []
        except Exception:
            segs = []
        if idx >= len(segs):
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Segment nicht gefunden.</div>'))
        s = segs[idx]

        def v(feld): return (s.get(feld) or "")

        content = f"""
        <h1 class="page-title">✏ Umbuchung eintragen</h1>
        <p style="color:var(--muted);font-size:13px;margin-bottom:16px">
          Beleg #{bid}, Segment {idx}. Änderungen werden in den Reiseplan, die Karte,
          die Flug-/Bahn-Überwachung und die VMA-Berechnung übernommen.</p>
        <div class="card" style="max-width:560px">
          <div class="card-body">
            <form method="post" action="/beleg/{bid}/segment/{idx}/umbuchen">
              <div class="form-grid form-grid-2">
                <div class="form-group full">
                  <label>Gesellschaft ({"Airline" if typ=="Flug" else "Bahnunternehmen"})</label>
                  <input type="text" name="transport_name" class="inp" value="{v('transport_name')}">
                </div>
                <div class="form-group">
                  <label>Neue {"Flugnummer" if typ=="Flug" else "Zugnummer"}</label>
                  <input type="text" name="transport_nummer" class="inp" value="{v('transport_nummer')}" required>
                </div>
                <div class="form-group">
                  <label>{"IATA-Code" if typ=="Flug" else "Bahnhof"} – von</label>
                  <input type="text" name="von_ort" class="inp" value="{v('von_ort')}" required>
                </div>
                <div class="form-group">
                  <label>{"IATA-Code" if typ=="Flug" else "Bahnhof"} – nach</label>
                  <input type="text" name="nach_ort" class="inp" value="{v('nach_ort')}" required>
                </div>
                <div class="form-group">
                  <label>Sitzplatz (optional)</label>
                  <input type="text" name="sitzplatz" class="inp" value="{v('sitzplatz')}" placeholder="z.B. 12A oder Wagen 23, Platz 61">
                </div>
                <div class="form-group">
                  <label>Neues Abreisedatum</label>
                  <input type="text" name="abreise_datum" class="inp" placeholder="TT.MM.JJJJ" value="{v('abreise_datum')}" required>
                </div>
                <div class="form-group">
                  <label>Neue Abreisezeit</label>
                  <input type="time" name="abreise_zeit" class="inp" value="{v('abreise_zeit')}" required>
                </div>
                <div class="form-group">
                  <label>Neues Ankunftsdatum</label>
                  <input type="text" name="ankunft_datum" class="inp" placeholder="TT.MM.JJJJ" value="{v('ankunft_datum')}" required>
                </div>
                <div class="form-group">
                  <label>Neue Ankunftszeit</label>
                  <input type="time" name="ankunft_zeit" class="inp" value="{v('ankunft_zeit')}" required>
                </div>
              </div>
              <div class="form-hint" style="margin:10px 0">
                Zeitzonen-Offsets und Koordinaten werden zurückgesetzt und beim nächsten
                Check automatisch neu bestimmt (bei rein innerdeutschen Umbuchungen ohne Belang).
              </div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern & VMA neu berechnen</button>
                <a href="/beleg/{bid}" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>"""
        return HTMLResponse(shell("Umbuchung", content))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'))


@app.post("/beleg/{bid}/segment/{idx}/umbuchen")
async def beleg_segment_umbuchen_speichern(bid: int, idx: int, request: Request):
    """Speichert die manuell korrigierten Umbuchungs-Daten im KI-JSON,
    verwirft den alten Flug-/Bahnstatus und berechnet die VMA der Reise neu."""
    form = await request.form()
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"SELECT reise_code, ki_json FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        if not r:
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Beleg nicht gefunden.</div>'))
        g = lambda row,k,i: row[k] if hasattr(row,'keys') else row[i]
        reise_code = g(r,"reise_code",0)
        ki = json.loads(g(r,"ki_json",1) or "{}")
        segs = ki.get("segmente") or []
        if idx >= len(segs):
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Segment nicht gefunden.</div>'))

        s = segs[idx]
        for feld in ("transport_name", "transport_nummer", "von_ort", "nach_ort",
                     "abreise_datum", "abreise_zeit", "ankunft_datum", "ankunft_zeit", "sitzplatz"):
            wert = (form.get(feld) or "").strip()
            if wert: s[feld] = wert
        # Zeitzonen-Offsets/Koordinaten/IATA-Codes zurücksetzen – die galten für
        # die ALTE Verbindung, bei einer Umbuchung ggf. nicht mehr korrekt.
        # Rückfall-Logik (MESZ, Städtenamen-Erkennung) greift automatisch weiter.
        for feld in ("abreise_utc_offset", "ankunft_utc_offset",
                     "von_iata", "nach_iata", "von_lat", "von_lon", "nach_lat", "nach_lon"):
            s[feld] = None
        ki["segmente"][idx] = s

        cur.execute(f"UPDATE belege SET ki_json={P} WHERE id={P}",
                    (json.dumps(ki, ensure_ascii=False), bid))
        _event_daten_in_db_aktualisieren(cur, bid, ki)
        # Alten (jetzt veralteten) Status für dieses Segment verwerfen
        cur.execute(f"DELETE FROM flug_status WHERE beleg_id={P} AND segment_index={P}", (bid, idx))
        db.commit(); cur.close(); db.close()

        # VMA der betroffenen Reise neu berechnen, falls sich Datum/Land geändert hat
        if reise_code:
            db2 = get_db()
            try:
                vma_tage_generieren(reise_code, db2)
            finally:
                db2.close()

        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'))


def _event_daten_in_db_aktualisieren(cur, bid: int, ki: dict) -> None:
    """Setzt event_datum_von/bis eines Flug-/Bahn-/Mietwagen-Belegs aus seinen
    Segmenten neu. Wichtig, weil z.B. die VMA-Länderermittlung Flüge über diese
    beiden Spalten findet – nach einer Umbuchung auf ein anderes Datum würde der
    Beleg sonst am neuen Tag nicht mehr gefunden."""
    daten = []
    for s in ki.get("segmente") or []:
        for k in ("abreise_datum", "ankunft_datum"):
            d = _datum_parsen(s.get(k))
            if d: daten.append(d)
    if not daten:
        return
    P = ph()
    cur.execute(f"""UPDATE belege SET event_datum_von={P}, event_datum_bis={P}
                    WHERE id={P} AND transportart IN ('Flug','Bahn','Mietwagen')""",
                (min(daten).isoformat(), max(daten).isoformat(), bid))


def _aenderung_panel_html(bid: int, status, zu_id, diff_json) -> str:
    """Vergleichsansicht für einen Änderungs-Beleg: je Unterschied alt/neu/eigener Wert."""
    from html import escape as e
    if not status:
        return ""
    if status != "offen":
        txt = "übernommen" if status == "uebernommen" else "verworfen"
        return ('<div class="alert" style="background:#f1f5f9;border:1px solid #cbd5e1;color:#475569;'
                'padding:12px 16px;border-radius:8px;margin-bottom:16px">'
                f'Änderungs-Beleg zu <a href="/beleg/{zu_id}">Beleg #{zu_id}</a> – Änderungen wurden {txt}.</div>')
    try:
        diffs = json.loads(diff_json or "[]")
    except Exception:
        diffs = []
    zeilen = ""
    for i, d in enumerate(diffs):
        typ = d.get("typ")
        neu_chk = "" if typ == "entfaellt" else " checked"
        alt_chk = " checked" if typ == "entfaellt" else ""
        eigen = ""
        if typ == "aenderung":
            eigen = ('<br><input type="text" name="eigen_%d" placeholder="oder eigener Wert" '
                     'style="width:140px;font-size:12px;margin-top:4px">' % i)
        zeilen += (
            '<tr style="border-top:1px solid #fed7aa">'
            f'<td style="padding:6px 8px;font-size:13px">{e(str(d.get("label", "")))}</td>'
            f'<td style="padding:6px 8px;background:#fef2f2;font-size:13px">{e(str(d.get("alt") or "–"))}</td>'
            f'<td style="padding:6px 8px;background:#f0fdf4;font-size:13px;font-weight:600">{e(str(d.get("neu") or "–"))}</td>'
            '<td style="padding:6px 8px;font-size:12px;white-space:nowrap">'
            f'<label><input type="radio" name="wahl_{i}" value="neu"{neu_chk}> neu</label> &nbsp;'
            f'<label><input type="radio" name="wahl_{i}" value="alt"{alt_chk}> alt</label>{eigen}</td></tr>')
    if not zeilen:
        zeilen = '<tr><td colspan="4" style="padding:8px">Keine Unterschiede gespeichert.</td></tr>'
    return (
        '<div class="card" style="margin-bottom:16px;border:2px solid #fb923c">'
        '<div class="card-header"><span class="card-title">⚠ Änderung zu '
        f'<a href="/beleg/{zu_id}">Beleg #{zu_id}</a> – bitte prüfen</span></div>'
        '<div class="card-body">'
        '<p style="font-size:13px;color:#9a3412;margin:0 0 10px 0">Dieses Dokument weicht vom bereits erfassten Beleg ab. '
        'Es zählt in Reiseplan, Karte und Kosten <b>nicht</b>, bis entschieden ist, welche Werte stimmen.</p>'
        f'<form method="post" action="/beleg/{bid}/aenderung/anwenden">'
        '<div class="table-wrap"><table style="width:100%;border-collapse:collapse"><thead><tr style="text-align:left;font-size:12px">'
        '<th style="padding:6px 8px">Was</th><th style="padding:6px 8px">Bisher</th>'
        '<th style="padding:6px 8px">Neu im Dokument</th><th style="padding:6px 8px">Wert nehmen</th></tr></thead>'
        f'<tbody>{zeilen}</tbody></table></div>'
        '<div style="display:flex;gap:8px;margin-top:12px;flex-wrap:wrap">'
        '<button type="submit" class="btn btn-primary">✅ Auswahl übernehmen</button></div></form>'
        f'<form method="post" action="/beleg/{bid}/aenderung/verwerfen" style="margin-top:8px" '
        'onsubmit="return confirm(\'Alle Änderungen verwerfen und den bisherigen Beleg unverändert lassen?\')">'
        '<button type="submit" class="btn btn-secondary">✖ Alles verwerfen (Bisheriges bleibt)</button></form>'
        '</div></div>')


def _aenderung_hinweis_fuer_original_html(bid: int) -> str:
    """Hinweis am ORIGINAL-Beleg, wenn zu ihm noch ungeklärte Änderungen vorliegen."""
    try:
        P = ph(); db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT id FROM belege WHERE aenderung_zu_beleg_id={P} AND aenderung_status='offen'", (bid,))
        ids = [(r[0] if isinstance(r, tuple) else r["id"]) for r in cur.fetchall()]
        cur.close(); db.close()
    except Exception:
        return ""
    if not ids:
        return ""
    links = ", ".join(f'<a href="/beleg/{i}" style="color:#9a3412;font-weight:700">#{i}</a>' for i in ids)
    return ('<div class="alert" style="background:#fff7ed;border:1px solid #fed7aa;color:#9a3412;'
            'padding:12px 16px;border-radius:8px;margin-bottom:16px">'
            f'⚠ Zu diesem Beleg liegen <b>ungeklärte Änderungen</b> vor (Beleg {links}) – '
            'bitte dort die richtigen Werte auswählen.</div>')


@app.post("/beleg/{bid}/aenderung/anwenden")
async def beleg_aenderung_anwenden(bid: int, request: Request):
    """Übernimmt die gewählten Werte eines Änderungs-Belegs in den Original-Beleg."""
    form = await request.form()
    try:
        P = ph(); db = get_db(); cur = db.cursor()
        g = lambda row, k, i: row[k] if hasattr(row, 'keys') else row[i]
        cur.execute(f"SELECT aenderung_zu_beleg_id, aenderung_diff_json, aenderung_status FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        if not r or g(r, "aenderung_status", 2) != "offen":
            cur.close(); db.close()
            return RedirectResponse(f"/beleg/{bid}", status_code=303)
        orig_id = g(r, "aenderung_zu_beleg_id", 0)
        diffs = json.loads(g(r, "aenderung_diff_json", 1) or "[]")
        cur.execute(f"SELECT reise_code, ki_json FROM belege WHERE id={P}", (orig_id,))
        o = cur.fetchone()
        if not o:
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Original-Beleg nicht gefunden.</div>'))
        reise_code = g(o, "reise_code", 0)
        ki = json.loads(g(o, "ki_json", 1) or "{}")
        segs = ki.get("segmente") or []
        # Geografie-/Zeitzonen-Zwischenwerte gelten nur für die alte Strecke
        GEO = ("abreise_utc_offset", "ankunft_utc_offset", "von_iata", "nach_iata",
               "von_lat", "von_lon", "nach_lat", "nach_lon")
        spalten, entfernen = {}, []
        for i, d in enumerate(diffs):
            typ, pfad = d.get("typ"), d.get("pfad", "")
            wahl = form.get(f"wahl_{i}") or ("alt" if typ == "entfaellt" else "neu")
            eigen = (form.get(f"eigen_{i}") or "").strip()
            if typ == "aenderung":
                if eigen: wert = eigen
                elif wahl == "neu": wert = d.get("neu")
                else: continue
                if pfad.startswith("seg:"):
                    _, oi, feld = pfad.split(":", 2); oi = int(oi)
                    if oi < len(segs):
                        segs[oi][feld] = wert
                        if feld in ("von_ort", "nach_ort"):
                            for gf in GEO: segs[oi][gf] = None
                elif pfad.startswith("feld:"):
                    feld = pfad.split(":", 1)[1]
                    ki[feld] = wert; spalten[feld] = wert
            elif typ == "neu_segment" and wahl == "neu":
                segs.append(d.get("neu_segment") or {})
            elif typ == "entfaellt" and wahl == "neu":
                entfernen.append(int(pfad.split(":", 1)[1]))
        for oi in sorted(set(entfernen), reverse=True):
            if oi < len(segs): segs.pop(oi)
        if segs or "segmente" in ki:
            ki["segmente"] = segs

        set_teile, werte = [f"ki_json={P}"], [json.dumps(ki, ensure_ascii=False)]
        TEXT_SPALTEN = ("hotel_name", "hotel_adresse", "hotel_checkin_zeit", "hotel_checkout_zeit", "waehrung")
        DATUM_SPALTEN = ("event_datum_von", "event_datum_bis", "hotel_checkin_datum", "hotel_checkout_datum")
        for feld, wert in spalten.items():
            if feld in TEXT_SPALTEN:
                set_teile.append(f"{feld}={P}"); werte.append(wert)
            elif feld == "betrag_brutto":
                try:
                    werte.append(float(str(wert).replace(",", "."))); set_teile.append(f"{feld}={P}")
                except ValueError:
                    pass
            elif feld in DATUM_SPALTEN:
                dd = _datum_parsen(wert)
                if dd:
                    set_teile.append(f"{feld}={P}"); werte.append(dd.isoformat())
        cur.execute("UPDATE belege SET " + ", ".join(set_teile) + f" WHERE id={P}", tuple(werte) + (orig_id,))
        if segs:
            _event_daten_in_db_aktualisieren(cur, orig_id, ki)
        # Alter Flug-/Bahnstatus gilt für die alten Zeiten nicht mehr
        cur.execute(f"DELETE FROM flug_status WHERE beleg_id={P}", (orig_id,))
        cur.execute(f"UPDATE belege SET aenderung_status='uebernommen' WHERE id={P}", (bid,))
        db.commit(); cur.close(); db.close()

        if reise_code:
            db2 = get_db()
            try:
                vma_tage_generieren(reise_code, db2)
            finally:
                db2.close()
        return RedirectResponse(f"/beleg/{orig_id}", status_code=303)
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'))


@app.post("/beleg/{bid}/aenderung/verwerfen")
def beleg_aenderung_verwerfen(bid: int):
    try:
        P = ph(); db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE belege SET aenderung_status='verworfen' WHERE id={P} AND aenderung_status='offen'", (bid,))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


@app.get("/beleg/{bid}/loeschen")
def beleg_loeschen(bid: int):
    """Löscht einen Beleg unwiderruflich aus der Datenbank (Dateien in S3 bleiben)."""
    sperre = _bewirtung_sperre(bid) or _vorschuss_sperre(bid)
    if sperre:
        return HTMLResponse(shell("Löschen nicht möglich",
            f'<div class="alert alert-err">{sperre}</div>'
            f'<a href="/beleg/{bid}" class="btn btn-secondary">← Zurück zum Beleg</a>'), status_code=409)
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT reise_code FROM belege WHERE id={P}", (bid,))
        rc_row = cur.fetchone()
        rc_alt = (rc_row[0] if isinstance(rc_row, tuple) else rc_row["reise_code"]) if rc_row else None
        cur.execute(f"DELETE FROM belege WHERE id={P}", (bid,))
        db.commit(); cur.close(); db.close()
        vma_auto_aktualisieren(rc_alt)    # ein gelöschter Hotel-/Flugbeleg ändert Land und Satz
        return RedirectResponse("/belege", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/beleg/{bid}/neu-analysieren")
async def beleg_neu_analysieren_route(bid: int):
    """Führt die KI-Analyse für diesen Beleg erneut aus (z.B. um event_zeit nachzuladen)."""
    result = await beleg_neu_analysieren(bid)
    if result.get("fehler"):
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{result["fehler"]}</div>'
            f'<a href="/beleg/{bid}" class="btn btn-secondary">Zurück</a>'))
    return RedirectResponse(f"/beleg/{bid}", status_code=303)

@app.post("/beleg/{bid}/neu-anonymisieren")
async def beleg_neu_anonymisieren_route(bid: int):
    """Führt die Anonymisierung für diesen Beleg erneut aus (z.B. nach Bugfix)."""
    result = await beleg_neu_anonymisieren(bid)
    if result.get("fehler"):
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{result["fehler"]}</div>'
            f'<a href="/beleg/{bid}" class="btn btn-secondary">Zurück</a>'))
    return RedirectResponse(f"/beleg/{bid}", status_code=303)

def pruef_werte_laden(db, bid: int) -> dict | None:
    """Felder des Belegs, die für die Kreditkarten-Regel und die Prüfseite nötig sind (v3.84)."""
    P = ph()
    cur = db.cursor()
    try:
        cur.execute(f"""SELECT belegart, zahlungsart, waehrung, betrag_brutto, betrag_eur, betrag_eur_final,
                        nebenkosten_eur, nebenkosten_beschreibung, kreditkarte_auslandsentgelt_eur,
                        kreditkarte_karte, kk_abrechnung_datum, pruef_umrechnung
                        FROM belege WHERE id={P}""", (bid,))
        r = cur.fetchone()
    finally:
        cur.close()
    if not r:
        return None
    namen = ["belegart", "zahlungsart", "waehrung", "betrag_brutto", "betrag_eur", "betrag_eur_final",
             "nebenkosten_eur", "nebenkosten_beschreibung", "kreditkarte_auslandsentgelt_eur",
             "kreditkarte_karte", "kk_abrechnung_datum", "pruef_umrechnung"]
    d = {k: (r[k] if hasattr(r, "keys") else r[i]) for i, k in enumerate(namen)}
    d["gesamt"] = gesamtbetrag_berechnen(d["betrag_brutto"], d["waehrung"], d["betrag_eur"], d["betrag_eur_final"],
                                         d["nebenkosten_eur"], d["kreditkarte_auslandsentgelt_eur"])
    return d


def pruef_sperre_text(db, bid: int, request: Request) -> str | None:
    """Warum der angemeldete Benutzer diesen Beleg jetzt nicht prüfen darf (None = darf prüfen). v3.84"""
    t = pr.selbstpruefung_text(db, bid, request.session.get("kuerzel"), request.session.get("klarname"))
    if t:
        return t
    w = pruef_werte_laden(db, bid)
    if w and pr.kk_wartet(w):
        return pr.kk_wartet_text()
    return None


@app.post("/beleg/{bid}/pruefen")
async def beleg_pruefen(bid: int, request: Request):
    """Markiert einen Umsatzbeleg als geprüft, mit Prüfvermerk. Person + Zeitstempel
    kommen automatisch aus dem eingeloggten Benutzer.
    v3.84: Eigene Belege prüft ein Organisator nicht selbst; Kreditkartenbelege in Fremdwährung erst nach
    Nachtrag des Euro-Betrags (dann wird der Stand der Umrechnung festgehalten)."""
    form = await request.form()
    vermerk = (form.get("pruef_vermerk") or "").strip() or None
    geprueft_von = request.session.get("kuerzel") or "?"
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        sperre = pruef_sperre_text(db, bid, request)
        if sperre:
            cur.close(); db.close()
            return HTMLResponse(shell("Prüfung nicht möglich",
                f'<div class="alert alert-err">{sperre}</div>'
                f'<a href="/beleg/{bid}" class="btn btn-secondary">← Zurück zum Beleg</a>'), status_code=409)
        w = pruef_werte_laden(db, bid)
        stand_json = pr.stand_text(pr.stand(w, w["gesamt"])) if w and pr.kk_relevant(w) else None
        if is_postgres():
            cur.execute(f"UPDATE belege SET geprueft=TRUE, pruef_vermerk={P}, "
                        f"geprueft_von={P}, geprueft_am=NOW(), pruef_umrechnung={P} WHERE id={P}",
                        (vermerk, geprueft_von, stand_json, bid))
        else:
            cur.execute(f"UPDATE belege SET geprueft=1, pruef_vermerk={P}, "
                        f"geprueft_von={P}, geprueft_am=datetime('now'), pruef_umrechnung={P} WHERE id={P}",
                        (vermerk, geprueft_von, stand_json, bid))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/beleg/{bid}/verknuepfen/{andere_id}")
def beleg_verknuepfen(bid: int, andere_id: int):
    """
    Fügt zwei Belege zu einer gemeinsamen Gruppe zusammen (z.B. Buchungsbestätigung
    + Rechnung, oder auch 3+ zusammengehörige Belege einer Buchung).
    - Hat noch keiner der beiden eine Gruppe → neue Gruppe für beide anlegen.
    - Hat einer schon eine Gruppe → der andere tritt dieser Gruppe bei.
    - Haben beide schon (unterschiedliche) Gruppen → Gruppen werden zusammengeführt.
    """
    try:
        db = get_db(); cur = db.cursor()
        deckung_mod.gruppe_zusammenfuehren(db, cur, bid, andere_id)
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/beleg/{bid}/verknuepfen-mehrere")
async def beleg_verknuepfen_mehrere(bid: int, request: Request):
    """Verknüpft den Beleg mit mehreren ausgewählten Belegen DERSELBEN Reise auf einmal
    (z.B. Buchungsbestätigung 300 € mit zwei Rechnungen über 120 € und 180 €)."""
    form = await request.form()
    ids = []
    for x in form.getlist("ids"):
        try:
            ids.append(int(x))
        except (TypeError, ValueError):
            pass
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT reise_code FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        rcode = (r[0] if isinstance(r, tuple) else r["reise_code"]) if r else None
        if not rcode:
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Beleg muss zuerst einer Reise zugeordnet sein.</div>'))
        for andere in sorted(set(ids) - {bid}):
            cur.execute(f"SELECT reise_code FROM belege WHERE id={P}", (andere,))
            ra = cur.fetchone()
            if ra and (ra[0] if isinstance(ra, tuple) else ra["reise_code"]) == rcode:
                deckung_mod.gruppe_zusammenfuehren(db, cur, bid, andere)
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/beleg/{bid}/aus-gruppe-entfernen/{ziel_id}")
def beleg_aus_gruppe_entfernen(bid: int, ziel_id: int):
    """Entfernt EIN Mitglied (ziel_id) aus der Gruppe – der Rest der Gruppe bleibt bestehen."""
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE belege SET beleg_gruppe_id=NULL WHERE id={P}", (ziel_id,))
        # Bleibt nur noch 1 Mitglied in der Gruppe übrig, Gruppe komplett auflösen
        cur.execute(f"SELECT beleg_gruppe_id FROM belege WHERE id={P}", (bid,))
        row = cur.fetchone()
        gid = (row[0] if isinstance(row, tuple) else row["beleg_gruppe_id"]) if row else None
        if gid:
            cur.execute(f"SELECT COUNT(*) FROM belege WHERE beleg_gruppe_id={P}", (gid,))
            anzahl = cur.fetchone()[0]
            if anzahl <= 1:
                cur.execute(f"UPDATE belege SET beleg_gruppe_id=NULL WHERE beleg_gruppe_id={P}", (gid,))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

# ── Habel-Übergabe: EINE E-Mail je Reise (Reisekostenabrechnung + jeder Beleg einzeln als PDF) ───────────
# Gesendet wird von der Reise-Seite aus (Knopf neben „Abschluss“). Vorher prüft die Seite, ob alle Belege
# geprüft sind; sonst ist das Senden gesperrt. Welche Belege mitgehen, bestimmt PRUEF_BELEGARTEN.

def _datei_ascii(text, maxlen: int) -> str:
    import unicodedata
    t = str(text or "").translate(str.maketrans({"ä": "ae", "ö": "oe", "ü": "ue", "Ä": "Ae", "Ö": "Oe", "Ü": "Ue", "ß": "ss"}))
    t = unicodedata.normalize("NFKD", t).encode("ascii", "ignore").decode()
    t = re.sub(r"[^A-Za-z0-9]+", "_", t).strip("_")
    return t[:maxlen].strip("_") or "Beleg"


_ART_KURZ = {"Bewirtungsbeleg": "Bewirtung", "Vorschussquittung": "Vorschuss", "Rueckgabequittung": "Rueckgabe",
            "Bargeldbeschaffung": "Bargeld"}


def habel_paket_pruefen(rcode: str) -> dict:
    """Liest, welche Belege der Reise an Habel gehen und ob alles bereit ist (ändert nichts)."""
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT code, titel, abreise, rueckkehr FROM reisen WHERE code={P}", (rcode,))
        r = cur.fetchone()
        if not r:
            return {"reise": None}
        g = lambda row, k, i: row[k] if hasattr(row, "keys") else row[i]
        reise = {"code": g(r, "code", 0), "titel": g(r, "titel", 1) or "", "abreise": g(r, "abreise", 2),
                 "rueckkehr": g(r, "rueckkehr", 3)}
        cur.execute(f"""SELECT m.klarname FROM mitarbeiter m JOIN reise_mitarbeiter rm ON rm.kuerzel=m.kuerzel
                        WHERE rm.reise_code={P} ORDER BY m.klarname""", (rcode,))
        namen = [g(x, "klarname", 0) for x in cur.fetchall()]
        cur.execute(f"""SELECT id, belegart, anbieter, belegdatum, betrag_brutto, waehrung, geprueft, s3_original,
                        dms_versendet_am, habel_einzel_am FROM belege WHERE reise_code={P} AND belegart IN {PRUEF_SQL}
                        ORDER BY belegdatum NULLS LAST, id""", (rcode,))
        zeilen = cur.fetchall()
    finally:
        cur.close(); db.close()
    belege = []
    for nr, z in enumerate(zeilen, start=1):
        bid, art, anb = g(z, "id", 0), g(z, "belegart", 1) or "", g(z, "anbieter", 2) or ""
        datum = str(g(z, "belegdatum", 3) or "")[:10]
        belege.append({
            "id": bid, "art": art, "anbieter": anb, "datum": datum, "betrag": g(z, "betrag_brutto", 4),
            "waehrung": g(z, "waehrung", 5) or "EUR", "geprueft": bool(g(z, "geprueft", 6)),
            "original": bool(g(z, "s3_original", 7)), "gesendet_am": g(z, "dms_versendet_am", 8),
            "einzel_am": g(z, "habel_einzel_am", 9),
            "name": f"{nr:02d}_{_datei_ascii(_ART_KURZ.get(art, art), 14)}_{_datei_ascii(anb, 22)}_{datum}_Nr{bid}.pdf".replace("__", "_")})
    offen = [b for b in belege if not b["geprueft"]]
    ohne_original = [b for b in belege if b["geprueft"] and not b["original"]]
    try:   # Buchungen ohne (vollständige) Rechnung/Quittung: nur ein Hinweis, kein Sendehindernis
        luecken_h = deckung_mod.luecken(deckung_mod.belege_der_reise(rcode))
    except Exception:
        luecken_h = []
    try:   # v3.82: gültige Erklärungen der Reisenden gehen als eigene PDF mit
        _db_e = get_db()
        try:
            erklaerungen = erkl.gueltige_erklaerungen(_db_e, rcode)
        finally:
            _db_e.close()
    except Exception:
        erklaerungen = []
    try:   # v3.84: Kreditkartenbelege in Fremdwährung: Euro-Betrag nachgetragen und Prüfseite aktuell?
        _db_u = get_db()
        try:
            for b in belege:
                b["umrechnung_problem"] = None
                if b["art"] in pr.KK_BELEGARTEN and b["geprueft"] and not b["gesendet_am"] and not b["einzel_am"]:
                    w = pruef_werte_laden(_db_u, b["id"])
                    if w and pr.kk_relevant(w):
                        if pr.kk_wartet(w):
                            b["umrechnung_problem"] = "Euro-Betrag laut Kartenabrechnung fehlt"
                        elif not pr.stand_gleich(pr.stand_laden(w.get("pruef_umrechnung")), pr.stand(w, w["gesamt"])):
                            b["umrechnung_problem"] = "Werte seit der Prüfung geändert, bitte erneut prüfen"
        finally:
            _db_u.close()
    except Exception as ex:
        print(f"[Prüfung] Umrechnungsstand nicht geprüft: {ex}")
    try:
        _db_a = get_db()
        try:
            abrechnung_da = habel_abrechnung_gesendet(_db_a, reise["code"])
        finally:
            _db_a.close()
    except Exception:
        abrechnung_da = False
    try:   # v3.88: Gegenzeichnung des Projektleiters und Quittungen der Barauszahlung gehen als eigene PDF mit
        _db_g = get_db()
        try:
            unterschriften = gegen.anhang_liste(_db_g, rcode)
        finally:
            _db_g.close()
    except Exception as ex:
        print(f"[Habel] Unterschriften-PDF nicht ermittelt: {ex}")
        unterschriften = []
    alle_belege_raus = all(b["gesendet_am"] for b in belege)
    return {"reise": reise, "mitarbeiter": namen, "belege": belege, "offen": offen, "ohne_original": ohne_original,
            "luecken": luecken_h, "bereits": bool(belege) and alle_belege_raus,
            "abrechnung_gesendet": abrechnung_da, "fertig": alle_belege_raus and abrechnung_da,
            "erklaerungen": erklaerungen, "unterschriften": unterschriften}


def habel_hindernisse(info: dict) -> list:
    """Gründe, warum jetzt nicht gesendet werden darf (leer = bereit)."""
    h = []
    if not dms_konfiguriert():
        h.append("Der Mail-Versand an Habel ist nicht eingerichtet (SMTP_HOST, SMTP_USER, SMTP_PASS oder DMS_EMAIL_TO fehlen).")
    if info["offen"]:
        h.append("Es sind noch nicht alle Belege geprüft (%d offen: %s)."
                 % (len(info["offen"]), ", ".join("#%s" % b["id"] for b in info["offen"])))
    if info["ohne_original"]:
        h.append("Für diese Belege ist kein Original-Dokument gespeichert: %s."
                 % ", ".join("#%s" % b["id"] for b in info["ohne_original"]))
    umr = [b for b in info.get("belege", []) if b.get("umrechnung_problem")]
    if umr:
        h.append("Kreditkartenprüfung in Fremdwährung nicht vollständig: %s. Euro-Betrag nachtragen und den Beleg erneut prüfen."
                 % "; ".join("#%s (%s)" % (b["id"], b["umrechnung_problem"]) for b in umr))
    zusatz = zb.offene_fuer_reise(((info.get("reise") or {}).get("code")) or "")
    if zusatz:
        h.append(zb.sperrtext(zusatz))
    erklaerung = erkl.offene_fuer_reise(((info.get("reise") or {}).get("code")) or "")
    if erklaerung:
        h.append(erkl.sperrtext(erklaerung))
    fehlende = gegen.sperrtext(gegen.offene_fuer_reise(((info.get("reise") or {}).get("code")) or ""))
    if fehlende:
        h.append(fehlende)
    return h


def _zeitstempel_text(v) -> str:
    """Zeitstempel aus der Datenbank als „19.10.2026, 16:30 Uhr“."""
    if not v:
        return "–"
    if isinstance(v, str):
        try:
            from datetime import datetime as _dt
            v = _dt.fromisoformat(v[:19])
        except Exception:
            return v[:16]
    return v.strftime("%d.%m.%Y, %H:%M Uhr")


# ── Einzelversand an Habel: nur von Hand, nur Rechnungen und Quittungen ───────────────────────────────────
EINZEL_ARTEN = ("Rechnung", "Quittung")


def spalte_sichern(tabelle: str, spalte: str, typ: str) -> None:
    """Legt eine neue Spalte an, falls /init noch nicht gelaufen ist (ein Neustart genügt). Ändert sonst nichts.
    Nur feste Namen aus dem Programm übergeben (kein Benutzereingabe-Text)."""
    try:
        db = get_db(); cur = db.cursor()
        if is_postgres():
            cur.execute(f"ALTER TABLE {tabelle} ADD COLUMN IF NOT EXISTS {spalte} {typ}")
        else:
            cur.execute(f"PRAGMA table_info({tabelle})")
            if spalte not in {(r["name"] if hasattr(r, "keys") else r[1]) for r in cur.fetchall()}:
                cur.execute(f"ALTER TABLE {tabelle} ADD COLUMN {spalte} {typ}")
        db.commit(); cur.close(); db.close()
    except Exception as ex:
        print(f"[Startup] Spalte {tabelle}.{spalte} nicht angelegt (bitte /init aufrufen): {ex}")


def habel_einzel_spalte_sichern():
    """Spalte für den Einzelversand an Habel (belege.habel_einzel_am)."""
    spalte_sichern("belege", "habel_einzel_am", "TIMESTAMP")


def habel_einzel_hindernisse(b: dict) -> list:
    """Gründe, warum dieser Beleg jetzt nicht einzeln gesendet werden darf (leer = bereit)."""
    h = []
    if b["art"] not in EINZEL_ARTEN:
        h.append("Einzeln gesendet werden nur Rechnungen und Quittungen.")
    if not dms_konfiguriert():
        h.append("Der Mail-Versand an Habel ist nicht eingerichtet (SMTP_HOST, SMTP_USER, SMTP_PASS oder DMS_EMAIL_TO fehlen).")
    if not b["geprueft"]:
        h.append("Der Beleg ist noch nicht geprüft.")
    elif not b["original"]:
        h.append("Für den Beleg ist kein Original-Dokument gespeichert.")
    elif b.get("umrechnung_problem"):
        h.append("Kreditkartenprüfung: %s." % b["umrechnung_problem"])
    return h


def habel_einzel_karte_html(rcode: str) -> str:
    """Karte auf der Reise-Seite: Rechnungen und Quittungen der Reise mit Knopf „Einzeln senden“ (nur von Hand)."""
    from html import escape as e
    try:
        info = habel_paket_pruefen(rcode)
    except Exception:
        return ""
    liste = [b for b in info.get("belege", []) if b["art"] in EINZEL_ARTEN]
    if not liste:
        return ""
    konfiguriert = dms_konfiguriert()
    zeilen = ""
    for b in liste:
        bet = f'{float(b["betrag"]):.2f} {e(b["waehrung"])}' if b["betrag"] else "–"
        if not b["geprueft"]:
            aktion = f'<a href="/beleg/{b["id"]}" style="color:#b91c1c;font-size:12px">✗ erst prüfen</a>'
        elif not b["original"]:
            aktion = '<span style="color:#b91c1c;font-size:12px">✗ kein Original</span>'
        elif b.get("umrechnung_problem"):
            aktion = (f'<a href="/beleg/{b["id"]}" style="color:#b91c1c;font-size:12px" '
                      f'title="{e(b["umrechnung_problem"])}">✗ erneut prüfen (Kreditkarte)</a>')
        elif not konfiguriert:
            aktion = ('<button type="button" class="btn btn-secondary btn-sm" disabled style="opacity:.4;cursor:not-allowed" '
                      'title="Mail-Versand an Habel ist nicht eingerichtet">📤 Einzeln senden</button>')
        else:
            schon = bool(b["einzel_am"] or b["gesendet_am"])
            frage = (f"Beleg #{b['id']} wurde schon an Habel gesendet. Trotzdem erneut einzeln senden?" if schon
                     else f"Beleg #{b['id']} jetzt einzeln an Habel senden?")
            aktion = (f'<form method="post" action="/reise/{e(rcode)}/habel/beleg/{b["id"]}/senden" style="margin:0" '
                      f'onsubmit="return confirm(\'{frage}\')">'
                      f'<input type="hidden" name="erneut" value="{"1" if schon else ""}">'
                      f'<button type="submit" class="btn btn-secondary btn-sm">📤 {"Erneut einzeln senden" if schon else "Einzeln senden"}</button></form>')
        stand = []
        if b["einzel_am"]:
            stand.append(f'einzeln gesendet {e(_zeitstempel_text(b["einzel_am"]))}')
        if b["gesendet_am"]:
            stand.append(f'mit der Reise gesendet {e(_zeitstempel_text(b["gesendet_am"]))}')
        zeilen += (f'<tr><td><a href="/beleg/{b["id"]}">#{b["id"]}</a></td><td>{e(b["art"])}</td>'
                   f'<td>{e(b["anbieter"] or "–")}</td><td>{fmt_date(b["datum"]) if b["datum"] else "–"}</td>'
                   f'<td style="text-align:right">{bet}</td>'
                   f'<td style="font-size:12px;color:var(--muted)">{" · ".join(stand) or "–"}</td>'
                   f'<td style="text-align:right">{aktion}</td></tr>')
    return ('<div class="card" style="margin-top:16px"><div class="card-header">'
            '<span class="card-title">📤 Belege einzeln an Habel senden</span></div>'
            '<div class="card-body" style="padding-bottom:0">'
            '<p style="font-size:12px;color:var(--muted);margin:0 0 8px 0">Nur von Hand, nur Rechnungen und Quittungen, '
            'nur geprüfte Belege. Jeder Knopf schickt <b>eine</b> Mail mit diesem Beleg (mit Prüf-Deckblatt) an '
            f'<b>{e(DMS_EMAIL_TO or "– nicht eingerichtet –")}</b>. Die Übergabe der ganzen Reise (Knopf „An Habel“ oben) '
            'enthält diese Belege trotzdem noch einmal.</p></div>'
            '<div class="table-wrap"><table><thead><tr><th>Beleg</th><th>Art</th><th>Anbieter</th><th>Datum</th>'
            '<th style="text-align:right">Betrag</th><th>Stand</th><th></th></tr></thead>'
            f'<tbody>{zeilen}</tbody></table></div></div>')


def habel_beleg_block_html(bid: int, rcode: str, gesendet_text: str = "") -> str:
    """Habel-Info am einzelnen Beleg. Einzelne Belege gehen nicht an Habel: Die Übergabe erfolgt einmal für die
    ganze Reise, sobald alle prüfpflichtigen Belege geprüft sind. Der Block zeigt den Stand der Reise.
    Rechnungen und Quittungen lassen sich zusätzlich von Hand einzeln senden (Karte auf der Reise-Seite)."""
    from html import escape as e
    try:
        info = habel_paket_pruefen(rcode)
    except Exception:
        return ""
    if not info.get("reise"):
        return ""
    n = len(info["belege"]); n_ok = sum(1 for b in info["belege"] if b["geprueft"])
    prozent = int(round(100 * n_ok / n)) if n else 0
    bereit = n > 0 and not info["offen"] and not info["ohne_original"]
    def link(b):
        mark = " (dieser Beleg)" if b["id"] == bid else ""
        return f'<a href="/beleg/{b["id"]}" style="color:#2563eb">#{b["id"]}</a>{mark}'
    einzel = next((b.get("einzel_am") for b in info["belege"] if b["id"] == bid), None)
    einzel_html = ""
    if einzel:
        einzel_html = ('<div class="alert alert-ok" style="font-size:12px;margin:8px 0">📤 Einzeln an Habel gesendet am '
                       f'<b>{e(_zeitstempel_text(einzel))}</b></div>')
    if gesendet_text:
        status = ('<div class="alert alert-ok" style="font-size:12px;margin:8px 0">📤 Mit der Reise an Habel gesendet am '
                  f'<b>{e(gesendet_text)}</b></div>')
    elif bereit:
        status = ('<div class="alert alert-ok" style="font-size:12px;margin:8px 0">✓ Alle Belege der Reise sind geprüft. '
                  'Die Reise kann jetzt an Habel übergeben werden.</div>')
    else:
        punkte = ""
        if info["offen"]:
            punkte += ('<div>• %d Beleg%s noch nicht geprüft: %s</div>'
                       % (len(info["offen"]), "" if len(info["offen"]) == 1 else "e", ", ".join(link(b) for b in info["offen"])))
        if info["ohne_original"]:
            punkte += '<div>• Kein Original gespeichert: %s</div>' % ", ".join(link(b) for b in info["ohne_original"])
        if not punkte:
            punkte = "<div>• Die Reise hat noch keine prüfpflichtigen Belege.</div>"
        status = ('<div class="alert alert-warn" style="font-size:12px;margin:8px 0"><b>Übergabe noch nicht möglich:</b>%s</div>' % punkte)
    knopf_klasse = "btn-primary" if (bereit and not gesendet_text) else "btn-secondary"
    return (
        f'<div style="font-weight:700;font-size:13px;margin-bottom:4px">📤 Übergabe an Habel – Reise {e(rcode)}</div>'
        '<div style="font-size:12px;color:var(--muted);margin-bottom:8px">Die Übergabe an Habel erfolgt für die ganze Reise: '
        'Sind alle Belege geprüft, geht sie in <b>einer</b> Mail raus (Reisekostenabrechnung und jeder Beleg als eigenes PDF). '
        'Einzelne Rechnungen und Quittungen können Sie auf der Reise-Seite von Hand senden.</div>'
        '<div style="background:var(--bg);border-radius:6px;height:8px;overflow:hidden">'
        f'<div style="width:{prozent}%;height:8px;background:#16a34a"></div></div>'
        f'<div style="font-size:12px;margin-top:4px">{n_ok} von {n} Belegen der Reise geprüft</div>'
        f'{status}{einzel_html}'
        f'<a href="/reise/{e(rcode)}/habel" class="btn {knopf_klasse}" '
        'style="width:100%;text-align:center;display:block;margin-top:8px">'
        f'📤 {"Zur Übergabe an Habel" if (bereit and not gesendet_text) else "Übergabe ansehen"}</a>')


def habel_reise_status_html(code: str) -> str:
    """Kurzer Habel-Stand einer Reise (für die Liste „Offene Aufgaben“)."""
    try:
        info = habel_paket_pruefen(code)
    except Exception:
        return "–"
    if not info.get("reise") or not info["belege"]:
        return '<span style="color:var(--muted)">keine prüfpflichtigen Belege</span>'
    n = len(info["belege"]); n_ok = sum(1 for b in info["belege"] if b["geprueft"])
    if info["fertig"]:
        return '<span style="color:#166534">✓ an Habel gesendet</span>'
    if n_ok == n and not info["ohne_original"]:
        return '<span style="color:#166534;font-weight:600">✓ bereit zur Übergabe</span>'
    return f'<span style="color:#b45309">{n_ok} von {n} Belegen geprüft</span>'


HABEL_ZEIT_BUDGET_S = 70          # so lange darf ein Sende-Klick höchstens laufen; der Rest folgt beim nächsten Klick


def habel_abrechnung_gesendet(db, rcode: str) -> bool:
    """Wurde die Reisekostenabrechnung (mit Erklärungen) dieser Reise schon an Habel gesendet?"""
    cur = db.cursor()
    try:
        cur.execute(f"SELECT 1 FROM app_einstellungen WHERE schluessel={ph()}", ("habel_abrechnung:" + rcode,))
        return cur.fetchone() is not None
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        return False
    finally:
        cur.close()


def habel_abrechnung_vermerken(rcode: str) -> None:
    """Merkt sich, dass die Abrechnung der Reise gesendet wurde."""
    db = get_db()
    try:
        erkl.tabelle_sichern(db)
        cur = db.cursor()
        P = ph()
        cur.execute(f"INSERT INTO app_einstellungen (schluessel, wert) VALUES ({P},{P}) "
                    f"ON CONFLICT (schluessel) DO UPDATE SET wert=EXCLUDED.wert",
                    ("habel_abrechnung:" + rcode, datetime.now().strftime("%Y-%m-%d %H:%M")))
        db.commit(); cur.close()
    finally:
        db.close()


def habel_altbestand_vermerken() -> None:
    """Einmalig beim Start (v3.85): Reisen, deren Belege alle schon mit der früheren Sammel-Mail an Habel gingen,
    gelten als „Abrechnung gesendet“ (die frühere Mail enthielt sie). Sonst würde die Übergabe sie erneut anbieten."""
    try:
        db = get_db()
        erkl.tabelle_sichern(db)
        cur = db.cursor()
        P = ph()
        cur.execute(f"SELECT 1 FROM app_einstellungen WHERE schluessel={P}", ("habel_altbestand_385",))
        if cur.fetchone():
            cur.close(); db.close(); return
        cur.execute(f"""SELECT reise_code FROM belege WHERE reise_code IS NOT NULL AND belegart IN {PRUEF_SQL}
                        GROUP BY reise_code
                        HAVING COUNT(*) > 0 AND COUNT(*) = COUNT(dms_versendet_am)""")
        codes = [(r[0] if isinstance(r, tuple) else r["reise_code"]) for r in cur.fetchall()]
        jetzt = datetime.now().strftime("%Y-%m-%d %H:%M")
        for c in codes:
            cur.execute(f"INSERT INTO app_einstellungen (schluessel, wert) VALUES ({P},{P}) "
                        f"ON CONFLICT (schluessel) DO NOTHING", ("habel_abrechnung:" + c, jetzt))
        cur.execute(f"INSERT INTO app_einstellungen (schluessel, wert) VALUES ({P},{P}) "
                    f"ON CONFLICT (schluessel) DO NOTHING", ("habel_altbestand_385", jetzt))
        db.commit(); cur.close(); db.close()
        if codes:
            print(f"[Startup] Habel: Abrechnung bei {len(codes)} früher gesendeten Reise(n) als gesendet vermerkt")
    except Exception as ex:
        print(f"[Startup] Habel-Altbestand nicht vermerkt: {ex}")


def _betreff_text(*teile, maxlen: int = 110) -> str:
    """Einzeiliger Betreff (Zeilenumbrüche und doppelte Leerzeichen weg, gekürzt)."""
    t = " ".join(" ".join(str(x or "") for x in teile).split())
    return t if len(t) <= maxlen else t[:maxlen - 1].rstrip() + "…"


def habel_beleg_mail(info: dict, b: dict) -> tuple:
    """Betreff und Text der Mail zu EINEM Beleg. Der Betreff beginnt mit „26-030 Habel“: Kommt die Mail oder ihr
    Inhalt zurück, erkennt die App die Reise und dass der Beleg schon bei Habel liegt."""
    reise = info["reise"]; rcode = reise["code"]
    bet = ("%.2f %s" % (float(b["betrag"]), b["waehrung"])) if b["betrag"] else "ohne Betrag"
    betreff = _betreff_text(rcode, "Habel –", b["art"], b["anbieter"] or "", "(Beleg Nr. %s)" % b["id"])
    text = ("Beleg zur Reise %s – %s\nZeitraum: %s – %s\nReisende: %s\n\n"
            "Anhang:\n - %s  (%s, %s, %s, %s)\n\n"
            "Der Beleg ist geprüft (Prüf-Deckblatt im PDF).\n"
            % (rcode, reise["titel"], fmt_date(reise["abreise"]), fmt_date(reise["rueckkehr"]),
               ", ".join(info["mitarbeiter"]) or "–", b["name"], b["art"], b["anbieter"] or "–",
               fmt_date(b["datum"]) if b["datum"] else "ohne Datum", bet))
    return betreff, text


def habel_abrechnung_mail(info: dict) -> tuple:
    """Betreff und Text der Mail mit Reisekostenabrechnung und Erklärungen der Reisenden (ohne Belege)."""
    reise = info["reise"]; rcode = reise["code"]
    erk = info.get("erklaerungen") or []
    erk_zeilen = "".join(" - %s  (Erklärung des Reisenden %s und Freigabe)\n" % (x["name"], x["klarname"]) for x in erk)
    unt = info.get("unterschriften") or []
    erk_zeilen += "".join(" - %s  (%s)\n" % (x["name"], x["label"]) for x in unt)
    betreff = _betreff_text(rcode, "Habel – Reisekostenabrechnung", reise["titel"])
    text = ("Reisekostenabrechnung %s – %s\nZeitraum: %s – %s\nReisende: %s\n\n"
            "Anhänge (%d PDF-Dateien):\n - Reisekostenabrechnung_%s.pdf  (Abrechnung)\n%s\n"
            "Die Belege dieser Reise gehen einzeln in eigenen E-Mails (Betreff beginnt mit „%s Habel“).\n%s"
            % (rcode, reise["titel"], fmt_date(reise["abreise"]), fmt_date(reise["rueckkehr"]),
               ", ".join(info["mitarbeiter"]) or "–", 1 + len(erk) + len(unt), rcode, erk_zeilen, rcode,
               "Die Erklärung des Reisenden (digital unterschrieben) und die Freigabe liegen vor.\n" if erk else ""))
    return betreff, text


def habel_mails_bauen(info: dict, erneut: bool = False, grenze_pruefen: bool = True) -> list:
    """Alle Mails, die jetzt an Habel gehen: je Beleg eine (ohne die schon gesendeten, außer erneut) und zuletzt
    eine mit der Reisekostenabrechnung und den Erklärungen (falls noch nicht gesendet, oder erneut).
    Jede Mail: {"art", "rcode", "betreff", "text", "anhaenge": [(bytes, name)], "beleg_id"}. Wirft ValueError mit lesbarer Meldung."""
    rcode = info["reise"]["code"]
    mails = []
    for b in info["belege"]:
        if b["gesendet_am"] and not erneut:
            continue
        try:
            daten = pruef_pdf_fuer_beleg(b["id"])
        except Exception as e:
            raise ValueError(f"Beleg #{b['id']} konnte nicht vorbereitet werden: {e}")
        betreff, text = habel_beleg_mail(info, b)
        mails.append({"art": "beleg", "rcode": rcode, "betreff": betreff, "text": text,
                      "anhaenge": [(daten, b["name"])], "beleg_id": b["id"]})
    if erneut or not info.get("abrechnung_gesendet"):
        namen = {b["id"]: b["name"] for b in info["belege"]}
        antwort = abschluss_pdf_antwort(rcode, mit_originalen=False, anlagen_namen=namen)
        if getattr(antwort, "media_type", "") != "application/pdf":
            raise ValueError("Die Reisekostenabrechnung konnte nicht erzeugt werden.")
        anhaenge = [(antwort.body, f"Reisekostenabrechnung_{rcode}.pdf")]
        if info.get("erklaerungen"):
            _db_e = get_db()
            try:
                for e_ in info["erklaerungen"]:
                    anhaenge.append((erkl.pdf_bauen(_db_e, rcode, e_["kuerzel"]), e_["name"]))
            except Exception as ex:
                raise ValueError(f"Die Erklärung des Reisenden konnte nicht erzeugt werden: {ex}")
            finally:
                _db_e.close()
        if info.get("unterschriften"):
            _db_u3 = get_db()
            try:
                for u_ in info["unterschriften"]:
                    anhaenge.append((gegen.pdf_fuer_anhang(_db_u3, rcode, u_["art"], u_["kuerzel"]), u_["name"]))
            except Exception as ex:
                raise ValueError(f"Gegenzeichnung bzw. Quittung konnte nicht erzeugt werden: {ex}")
            finally:
                _db_u3.close()
        betreff, text = habel_abrechnung_mail(info)
        mails.append({"art": "abrechnung", "rcode": rcode, "betreff": betreff, "text": text,
                      "anhaenge": anhaenge, "beleg_id": None})
    if grenze_pruefen:
        for m in mails:
            groesse = sum(len(x[0]) for x in m["anhaenge"])
            if groesse > HABEL_MAX_MB * 1024 * 1024:
                was = ("Beleg #%s" % m["beleg_id"]) if m["beleg_id"] else "Die Abrechnung"
                raise ValueError(f"{was} wäre als Mail {groesse / 1048576:.1f} MB groß (Grenze {HABEL_MAX_MB:g} MB). "
                                 "Bitte verkleinern oder die Grenze (HABEL_MAX_MB) anheben.")
    return mails


def habel_mails_senden(mails: list) -> dict:
    """Sendet die Mails nacheinander über eine Verbindung. Jeder gesendete Beleg wird sofort vermerkt, damit ein
    Abbruch nichts doppelt sendet. Hört nach HABEL_ZEIT_BUDGET_S auf (Rest beim nächsten Klick).
    Ergebnis: {"gesendet": n, "rest": n, "fehler": text oder None}"""
    import time as _t
    t0 = _t.monotonic()
    gesendet = 0
    P = ph()
    with smtp_sitzung():
        for i, m in enumerate(mails):
            if _t.monotonic() - t0 > HABEL_ZEIT_BUDGET_S:
                return {"gesendet": gesendet, "rest": len(mails) - i, "fehler": None}
            a = m["anhaenge"]
            erg = sende_dms_mail(m["betreff"], m["text"], a[0][0], a[0][1], weitere_anhaenge=a[1:])
            if erg.get("fehler"):
                was = ("Beleg #%s" % m["beleg_id"]) if m["beleg_id"] else "Die Abrechnung"
                return {"gesendet": gesendet, "rest": len(mails) - i,
                        "fehler": "%s konnte nicht gesendet werden: %s" % (was, erg["fehler"])}
            gesendet += 1
            if m["art"] == "beleg":
                db = get_db(); cur = db.cursor()
                jetzt = "NOW()" if is_postgres() else "datetime('now')"
                cur.execute(f"UPDATE belege SET dms_versendet_am={jetzt} WHERE id={P}", (m["beleg_id"],))
                db.commit(); cur.close(); db.close()
            else:
                habel_abrechnung_vermerken(m["rcode"])
    return {"gesendet": gesendet, "rest": 0, "fehler": None}


def _habel_seite(info: dict, fehler: list | None = None, ok: bool = False, versendet: int = 0, hinweis: str = "") -> str:
    from html import escape as e
    reise = info["reise"]; rcode = reise["code"]
    hind = habel_hindernisse(info)
    zeilen = ""
    for b in info["belege"]:
        pruef = ('<span style="color:#166534">✓ geprüft</span>' if b["geprueft"] else
                 f'<a href="/beleg/{b["id"]}" style="color:#b91c1c;font-weight:600">✗ nicht geprüft – jetzt prüfen</a>')
        if b["geprueft"] and not b["original"]:
            pruef = '<span style="color:#b91c1c">✗ kein Original gespeichert</span>'
        bet = f'{float(b["betrag"]):.2f} {e(b["waehrung"])}' if b["betrag"] else "–"
        gesendet = fmt_date(b["gesendet_am"]) if b["gesendet_am"] else "–"
        zeilen += (f'<tr><td><a href="/beleg/{b["id"]}">#{b["id"]}</a></td><td>{e(b["art"])}</td>'
                   f'<td>{e(b["anbieter"] or "–")}</td><td>{fmt_date(b["datum"]) if b["datum"] else "–"}</td>'
                   f'<td style="text-align:right">{bet}</td><td>{pruef}</td>'
                   f'<td style="font-size:12px;color:var(--muted)">{gesendet}</td></tr>')
    if not zeilen:
        zeilen = ('<tr><td colspan="7"><div class="empty-state">Keine Belege zum Senden. '
                  'Es geht nur die Reisekostenabrechnung raus.</div></td></tr>')
    n = len(info["belege"]); n_ok = sum(1 for b in info["belege"] if b["geprueft"])
    banner = ""
    if ok:
        banner += ('<div class="alert alert-ok" style="margin-bottom:16px">✓ Gesendet an <b>%s</b>: '
                   'jeder noch offene Beleg in einer eigenen E-Mail, dazu eine E-Mail mit der Reisekostenabrechnung.</div>'
                   % e(DMS_EMAIL_TO or "Habel"))
    if hinweis:
        banner += '<div class="alert alert-warn" style="margin-bottom:16px">%s</div>' % e(hinweis)
    if fehler:
        banner += ('<div class="alert alert-err" style="margin-bottom:16px"><b>Nicht gesendet:</b>%s</div>'
                   % "".join("<div>• %s</div>" % e(x) for x in fehler))
    elif hind and not ok:
        banner += ('<div class="alert alert-warn" style="margin-bottom:16px"><b>Senden noch gesperrt:</b>%s</div>'
                   % "".join("<div>• %s</div>" % e(x) for x in hind))
    if info.get("luecken") and not ok:
        banner += ('<div class="alert alert-warn" style="margin-bottom:16px"><b>Hinweis (hindert das Senden nicht):</b> '
                   'Jede Buchung braucht Rechnungen oder Quittungen. Es fehlt noch etwas zu:%s</div>'
                   % "".join("<div>• %s</div>" % e(x) for x in deckung_mod.luecken_texte(info["luecken"])))
    erneut = ""
    if info["fertig"]:
        erneut = ('<label style="display:block;margin:10px 0;font-size:13px"><input type="checkbox" name="erneut" value="1" '
                  'style="width:auto;margin-right:6px"> Alles ist schon einmal gesendet worden – '
                  'trotzdem alle Belege und die Abrechnung erneut senden</label>')
    teilweise = ""
    if not info["fertig"] and (any(b["gesendet_am"] for b in info["belege"]) or info["abrechnung_gesendet"]):
        teilweise = ('<div style="font-size:12px;color:var(--muted);margin-top:8px">Ein Teil ist schon bei Habel (früher gesendet '
                     'oder laut eingegangener Mail mit Buchhaltung in An/CC). Es gehen nur die übrigen Belege raus.</div>')
    knopf_attr = ('disabled title="Erst alle Hinweise oben erledigen" style="width:100%;opacity:.4;cursor:not-allowed"'
                  if hind else 'style="width:100%"')
    offen_mails = sum(1 for b in info["belege"] if not b["gesendet_am"]) + (0 if info["abrechnung_gesendet"] else 1)
    content = (
        '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px;flex-wrap:wrap;gap:8px">'
        f'<div><h1 class="page-title" style="margin:0">📤 Übergabe an Habel {e(rcode)}</h1>'
        f'<div style="color:var(--muted);font-size:13px">{e(reise["titel"])}</div></div>'
        '<div style="display:flex;gap:8px;flex-wrap:wrap">'
        f'<a href="/reise/{e(rcode)}/habel/vorschau" class="btn btn-primary">👁 Vorschau: Dateien der Mail</a>'
        f'<a href="/reise/{e(rcode)}" class="btn btn-secondary">← Reise</a>'
        f'<a href="/reise/{e(rcode)}/abschluss" class="btn btn-secondary">🧾 Abschluss</a></div></div>'
        f'{banner}'
        '<div class="card" style="margin-bottom:16px"><div class="card-header">'
        f'<span class="card-title">1. Sind alle Belege geprüft? ({n_ok} von {n})</span></div>'
        '<div class="table-wrap"><table><thead><tr><th>Beleg</th><th>Art</th><th>Anbieter</th><th>Datum</th>'
        '<th style="text-align:right">Betrag</th><th>Prüfung</th><th>Früher gesendet</th></tr></thead>'
        f'<tbody>{zeilen}</tbody></table></div></div>'
        '<div class="card"><div class="card-header"><span class="card-title">2. Senden</span></div><div class="card-body">'
        f'<p style="margin:0 0 8px 0;font-size:13px">An <b>{e(DMS_EMAIL_TO or "– nicht eingerichtet –")}</b> gehen '
        f'<b>{offen_mails} E-Mail{"" if offen_mails == 1 else "s"}</b>: jeder noch nicht gesendete Beleg in einer eigenen Mail '
        '(mit Prüf-Deckblatt) und zuletzt eine Mail mit der Reisekostenabrechnung. Der Betreff beginnt mit dem Reisecode und „Habel“.</p>'
        f'<form method="post" action="/reise/{e(rcode)}/habel/senden" style="margin:0">{erneut}'
        f'<button type="submit" class="btn btn-success" {knopf_attr}>📤 Jetzt an Habel senden</button></form>'
        f'{teilweise}'
        '</div></div>')
    return shell("Übergabe an Habel %s" % rcode, content, "reisen")


@app.get("/reise/{code}/habel", response_class=HTMLResponse)
def reise_habel_anzeigen(code: str, request: Request, ok: str = ""):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    info = habel_paket_pruefen(code.upper())
    if not info["reise"]:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    return HTMLResponse(_habel_seite(info, ok=bool(ok)))


def _habel_vorschau_seite(info: dict, erneut: bool = False) -> str:
    """Zeigt alle Mails (Empfänger, Betreff, Text) und ihre Dateien zum Anklicken – ohne etwas zu senden."""
    from html import escape as e
    import pypdf
    rcode = info["reise"]["code"]
    fehler_html = ""
    try:
        mails = habel_mails_bauen(info, erneut=erneut, grenze_pruefen=False)
    except ValueError as ex:
        mails = []
        fehler_html = '<div class="alert alert-err" style="margin-bottom:16px">%s</div>' % e(str(ex))
    n_erk = len(info.get("erklaerungen") or [])
    karten = ""; gesamt = 0
    for nr, m in enumerate(mails, start=1):
        zeilen = ""
        for i, (daten, name) in enumerate(m["anhaenge"]):
            gesamt += len(daten)
            try:
                seiten = len(pypdf.PdfReader(io.BytesIO(daten)).pages)
            except Exception:
                seiten = "?"
            if m["art"] == "abrechnung" and i == 0:
                link, was = f"/reise/{e(rcode)}/habel/datei/abrechnung", "Reisekostenabrechnung"
            elif m["art"] == "abrechnung" and i - 1 < n_erk:
                x_ = info["erklaerungen"][i - 1]
                link, was = f"/reise/{e(rcode)}/habel/datei/erkl-{e(x_['kuerzel'])}", f"Erklärung und Freigabe · {e(x_['klarname'])}"
            elif m["art"] == "abrechnung":
                u_ = info["unterschriften"][i - 1 - n_erk]
                link, was = f"/reise/{e(rcode)}/habel/datei/{e(u_['art'])}-{e(u_['kuerzel'])}", e(u_["label"])
            else:
                b_ = next(x for x in info["belege"] if x["id"] == m["beleg_id"])
                link = f"/reise/{e(rcode)}/habel/datei/{b_['id']}"
                bet = ("%.2f %s" % (float(b_["betrag"]), b_["waehrung"])) if b_["betrag"] else "ohne Betrag"
                was = "%s · %s · %s" % (e(b_["art"]), e(b_["anbieter"] or "–"), bet)
            zeilen += ('<tr><td><a href="%s" target="_blank" style="font-family:monospace;font-size:12px">%s</a></td>'
                       '<td style="font-size:12px">%s</td><td style="text-align:right">%s</td>'
                       '<td style="text-align:right;font-size:12px">%.0f KB</td></tr>'
                       % (link, e(name), was, seiten, len(daten) / 1024))
        karten += ('<div class="card" style="margin-bottom:12px"><div class="card-header"><span class="card-title">'
                   f'Mail {nr} von {len(mails)}</span></div><div class="card-body" style="font-size:13px">'
                   f'<div><b>An:</b> {e(DMS_EMAIL_TO or "– nicht eingerichtet –")}</div>'
                   f'<div style="margin-top:4px"><b>Betreff:</b> {e(m["betreff"])}</div>'
                   f'<pre style="margin:10px 0;padding:10px;background:#f8fafc;border:1px solid var(--border);border-radius:8px;'
                   f'white-space:pre-wrap;font-size:12px">{e(m["text"])}</pre>'
                   '<div class="table-wrap"><table><thead><tr><th>Datei</th><th>Inhalt</th>'
                   '<th style="text-align:right">Seiten</th><th style="text-align:right">Größe</th></tr></thead>'
                   f'<tbody>{zeilen}</tbody></table></div></div></div>')
    if not mails and not fehler_html:
        karten = '<div class="alert alert-ok">Alles ist schon bei Habel. Es wäre nichts zu senden.</div>'
    offen = ""
    if info["offen"] or info["ohne_original"]:
        offen = ('<div class="alert alert-warn" style="margin-bottom:16px">Vorschau – gesendet werden darf erst, wenn alle Belege '
                 'geprüft sind (noch offen: %s).</div>'
                 % e(", ".join("#%s" % b["id"] for b in info["offen"] + info["ohne_original"])))
    ueberspringt = [b for b in info["belege"] if b["gesendet_am"]] if not erneut else []
    skip = ""
    if ueberspringt:
        skip = ('<div style="font-size:12px;color:var(--muted);margin-bottom:12px">Schon bei Habel, daher nicht in der Vorschau: %s</div>'
                % e(", ".join("#%s" % b["id"] for b in ueberspringt)))
    content = (
        '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px;flex-wrap:wrap;gap:8px">'
        f'<div><h1 class="page-title" style="margin:0">👁 Vorschau Habel-Mails {e(rcode)}</h1>'
        f'<div style="color:var(--muted);font-size:13px">{e(info["reise"]["titel"])} · {len(mails)} Mail{"" if len(mails) == 1 else "s"}, '
        f'zusammen {gesamt / 1048576:.1f} MB</div></div>'
        '<div style="display:flex;gap:8px">'
        f'<a href="/reise/{e(rcode)}/habel" class="btn btn-secondary">← Übergabe an Habel</a>'
        f'<a href="/reise/{e(rcode)}" class="btn btn-secondary">Reise</a></div></div>'
        '<div class="alert alert-ok" style="margin-bottom:16px">Nur eine Vorschau: Es wird nichts gesendet. '
        'Die Dateien sind genau die, die später in den Mails hängen.</div>'
        f'{offen}{fehler_html}{skip}{karten}')
    return shell("Vorschau Habel-Mails %s" % rcode, content, "reisen")


@app.get("/reise/{code}/habel/vorschau", response_class=HTMLResponse)
def reise_habel_vorschau(code: str, request: Request, erneut: str = ""):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    info = habel_paket_pruefen(code.upper())
    if not info["reise"]:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    return HTMLResponse(_habel_vorschau_seite(info, erneut=bool(erneut)))


@app.get("/reise/{code}/habel/datei/{datei}")
def reise_habel_datei(code: str, datei: str, request: Request):
    """Eine Datei der Habel-Mail zur Ansicht ('abrechnung' oder Beleg-Nr.). Nur Belege, die auch gesendet würden."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    rcode = code.upper()
    info = habel_paket_pruefen(rcode)
    if not info["reise"]:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    from fastapi.responses import Response
    try:
        if datei == "abrechnung":
            namen = {b["id"]: b["name"] for b in info["belege"]}
            antwort = abschluss_pdf_antwort(rcode, mit_originalen=False, anlagen_namen=namen)
            if getattr(antwort, "media_type", "") != "application/pdf":
                raise ValueError("Die Reisekostenabrechnung konnte nicht erzeugt werden.")
            daten, name = antwort.body, f"Reisekostenabrechnung_{rcode}.pdf"
        elif datei.startswith("erkl-"):
            x_ = next((x for x in info.get("erklaerungen", []) if x["kuerzel"] == datei[5:]), None)
            if not x_:
                return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Zu diesem Reisenden liegt keine gültige Erklärung vor.</div>'), status_code=404)
            _db_e = get_db()
            try:
                daten, name = erkl.pdf_bauen(_db_e, rcode, x_["kuerzel"]), x_["name"]
            finally:
                _db_e.close()
        elif datei.startswith(("gegen-", "quitt-")):
            u_ = next((x for x in info.get("unterschriften", []) if datei == x["art"] + "-" + x["kuerzel"]), None)
            if not u_:
                return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Dazu liegt keine gültige Unterschrift vor.</div>'), status_code=404)
            _db_u4 = get_db()
            try:
                daten, name = gegen.pdf_fuer_anhang(_db_u4, rcode, u_["art"], u_["kuerzel"]), u_["name"]
            finally:
                _db_u4.close()
        else:
            b = next((x for x in info["belege"] if str(x["id"]) == datei), None)
            if not b:
                return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Diese Datei gehört nicht zur Habel-Mail dieser Reise.</div>'), status_code=404)
            daten, name = pruef_pdf_fuer_beleg(b["id"]), b["name"]
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{ex}</div>'), status_code=500)
    return Response(content=daten, media_type="application/pdf", headers={"Content-Disposition": f'inline; filename="{name}"'})


@app.post("/reise/{code}/habel/senden")
def reise_habel_senden(code: str, request: Request, erneut: str = Form("")):
    """Sendet jeden noch nicht gesendeten Beleg in einer eigenen Mail an Habel und zuletzt die Reisekostenabrechnung.
    Geprüft wird hier erneut (nicht nur auf der Seite). Jeder gesendete Beleg wird sofort vermerkt."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    rcode = code.upper()
    info = habel_paket_pruefen(rcode)
    if not info["reise"]:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    fehler = habel_hindernisse(info)
    if not fehler and info["fertig"] and not erneut:
        fehler.append("Diese Reise wurde schon an Habel gesendet. Zum erneuten Senden bitte den Haken setzen.")
    mails = []
    if not fehler:
        try:
            mails = habel_mails_bauen(info, erneut=bool(erneut))
        except ValueError as ex:
            fehler.append(str(ex))
    if fehler:
        return HTMLResponse(_habel_seite(info, fehler=fehler), status_code=409)
    erg = habel_mails_senden(mails)
    info = habel_paket_pruefen(rcode)
    if erg["fehler"]:
        return HTMLResponse(_habel_seite(info, fehler=[
            "%d von %d Mails sind raus. %s Beim nächsten Klick gehen nur die übrigen." % (erg["gesendet"], len(mails), erg["fehler"])]),
            status_code=502)
    if erg["rest"]:
        return HTMLResponse(_habel_seite(info, hinweis=(
            "%d von %d Mails sind raus. Es sind noch %d übrig: bitte noch einmal auf „Jetzt an Habel senden“ klicken."
            % (erg["gesendet"], len(mails), erg["rest"]))))
    return RedirectResponse(f"/reise/{rcode}/habel?ok=1", status_code=303)


def _habel_einzel_ergebnis_seite(rcode: str, bid: int, fehler: list | None = None, ok_text: str = "") -> str:
    from html import escape as e
    if fehler:
        banner = ('<div class="alert alert-err" style="margin-bottom:16px"><b>Nicht gesendet:</b>%s</div>'
                  % "".join("<div>• %s</div>" % e(x) for x in fehler))
    else:
        banner = '<div class="alert alert-ok" style="margin-bottom:16px">%s</div>' % ok_text
    content = (f'<h1 class="page-title">📤 Beleg #{bid} einzeln an Habel</h1>{banner}'
               f'<a href="/reise/{e(rcode)}" class="btn btn-primary">← Zurück zur Reise {e(rcode)}</a> '
               f'<a href="/beleg/{bid}" class="btn btn-secondary">Zum Beleg</a>')
    return shell("Einzelversand an Habel", content, "reisen")


@app.post("/reise/{code}/habel/beleg/{bid}/senden")
def reise_habel_beleg_senden(code: str, bid: int, request: Request, erneut: str = Form("")):
    """Sendet EINEN Beleg (nur Rechnung oder Quittung, geprüft, mit Original) von Hand an Habel.
    Die Reise-Übergabe (dms_versendet_am) bleibt unberührt; der Einzelversand steht in belege.habel_einzel_am."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    rcode = code.upper()
    info = habel_paket_pruefen(rcode)
    if not info["reise"]:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    b = next((x for x in info["belege"] if x["id"] == bid), None)
    if not b:
        return HTMLResponse(_habel_einzel_ergebnis_seite(rcode, bid, fehler=[
            "Dieser Beleg gehört nicht zu dieser Reise oder ist keine Rechnung/Quittung."]), status_code=404)
    fehler = habel_einzel_hindernisse(b)
    if not fehler and any(o["id"] == bid for o in zb.offene_fuer_reise(rcode)):
        fehler.append("Zu diesem Verpflegungsbeleg fehlt noch der unterschriebene Zusatzbeleg (Anwesende und Anlass).")
    if not fehler and (b["einzel_am"] or b["gesendet_am"]) and not erneut:
        fehler.append("Dieser Beleg wurde schon an Habel gesendet. Zum erneuten Senden bitte den Knopf erneut bestätigen.")
    daten = None
    if not fehler:
        try:
            daten = pruef_pdf_fuer_beleg(bid)
        except Exception as ex:
            fehler.append(f"Beleg #{bid} konnte nicht vorbereitet werden: {ex}")
        if daten is not None and len(daten) > HABEL_MAX_MB * 1024 * 1024:
            fehler.append(f"Die Mail wäre {len(daten) / 1048576:.1f} MB groß (Grenze {HABEL_MAX_MB:g} MB).")
    if fehler:
        return HTMLResponse(_habel_einzel_ergebnis_seite(rcode, bid, fehler=fehler), status_code=409)
    reise = info["reise"]
    bet = ("%.2f %s" % (float(b["betrag"]), b["waehrung"])) if b["betrag"] else "ohne Betrag"
    betreff, text = habel_beleg_mail(info, b)
    ergebnis = sende_dms_mail(betreff, text, daten, b["name"])
    if ergebnis.get("fehler"):
        return HTMLResponse(_habel_einzel_ergebnis_seite(rcode, bid, fehler=[
            "Der Versand ist fehlgeschlagen: %s" % ergebnis["fehler"]]), status_code=502)
    P = ph()
    db = get_db(); cur = db.cursor()
    jetzt = "NOW()" if is_postgres() else "datetime('now')"
    cur.execute(f"UPDATE belege SET habel_einzel_am={jetzt} WHERE id={P}", (bid,))
    db.commit(); cur.close(); db.close()
    from html import escape as e
    return HTMLResponse(_habel_einzel_ergebnis_seite(rcode, bid, ok_text=(
        "✓ Beleg #%s gesendet an <b>%s</b> (eine Mail, eine PDF-Datei: %s)." % (bid, e(DMS_EMAIL_TO or "Habel"), e(b["name"])))))


@app.post("/beleg/{bid}/zahlungsart")
async def beleg_zahlungsart_speichern(bid: int, request: Request):
    """Speichert manuell gewählte Bezahlart (Kreditkarte/Bar/Überweisung)."""
    form = await request.form()
    zahlungsart = (form.get("zahlungsart") or "").strip() or None
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"UPDATE belege SET zahlungsart={P} WHERE id={P}", (zahlungsart, bid))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.post("/beleg/{bid}/kreditkarte")
async def beleg_kreditkarte_speichern(bid: int, request: Request):
    """Speichert, welche Kreditkarte (Privat-/Firmenkreditkarte + Mitarbeiterkürzel)
    für die Zahlung genutzt wurde – nur relevant, wenn Bezahlart = Kreditkarte."""
    form = await request.form()
    kreditkarte_karte = (form.get("kreditkarte_karte") or "").strip() or None
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"UPDATE belege SET kreditkarte_karte={P} WHERE id={P}", (kreditkarte_karte, bid))
        auslandsentgelt_neu_berechnen(bid, db)
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.post("/beleg/{bid}/belegart")
async def beleg_belegart_speichern(bid: int, request: Request):
    """Speichert manuell gewählte Belegart (Rechnung/Quittung/etc.)."""
    form = await request.form()
    belegart = (form.get("belegart") or "").strip() or None
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"UPDATE belege SET belegart={P} WHERE id={P}", (belegart, bid))
        if belegart == "Buchungsbestaetigung":
            # Betrag ist bei Buchungsbestätigungen optional – fehlender Betrag
            # allein macht den Beleg nicht mehr unvollständig.
            cur.execute(f"""SELECT betrag_brutto, event_datum_von, belegdatum, transportart, anbieter
                            FROM belege WHERE id={P}""", (bid,))
            r = cur.fetchone()
            g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
            if r and g("event_datum_von",1) and g("belegdatum",2) and g("transportart",3) and g("anbieter",4):
                cur.execute(f"UPDATE belege SET pflichtfelder_ok=TRUE, fehlende_felder='[]', "
                            f"status='ok' WHERE id={P}", (bid,))
        if belegart == mod_visum.BELEGART:
            # erst speichern und die Verbindung schließen, damit die zweite Verbindung den Beleg nicht blockiert
            db.commit(); cur.close(); db.close()
            mod_visum.beleg_einstufen(bid)       # liest die Visum-Angaben, setzt Kategorie „Visum“, Land und Pflichtfelder
            return RedirectResponse(f"/beleg/{bid}", status_code=303)
        if belegart == mod_a1.BELEGART:
            # A1-Bescheinigung: kein Betrag, keine Pflichtfelder der Kostenbelege
            cur.execute(f"UPDATE belege SET pflichtfelder_ok=TRUE, fehlende_felder='[]', "
                        f"status='ok' WHERE id={P}", (bid,))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

# ── Einreisegenehmigung (eTA/ESTA/eVisa): Vorschlag ins Visa-Profil übernehmen (v3.50) ─────────────

@app.post("/beleg/{bid}/visum/uebernehmen")
async def beleg_visum_uebernehmen(bid: int, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren können ein Visum ins Profil übernehmen.</div>'), status_code=403)
    form = await request.form()
    try:
        mod_visum.uebernehmen(bid, form.get("kuerzel") or "", form.get("land") or "", form.get("von") or "",
                              form.get("bis") or "", form.get("notiz") or "")
    except ValueError as ex:
        return HTMLResponse(shell("Visum übernehmen",
            f'<div class="alert alert-err" style="margin-bottom:12px">{_bw_e(str(ex))}</div>'
            f'<a href="/beleg/{bid}#visum" class="btn btn-secondary">← Zurück zum Beleg</a>'), status_code=400)
    except Exception as ex:
        return HTMLResponse(shell("Visum übernehmen",
            f'<div class="alert alert-err" style="margin-bottom:12px">Übernehmen fehlgeschlagen: {_bw_e(str(ex))}</div>'
            f'<a href="/beleg/{bid}#visum" class="btn btn-secondary">← Zurück zum Beleg</a>'), status_code=500)
    return RedirectResponse(f"/beleg/{bid}#visum", status_code=303)


@app.post("/beleg/{bid}/visum/verwerfen")
async def beleg_visum_verwerfen(bid: int, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    mod_visum.status_setzen(bid, "verworfen")
    return RedirectResponse(f"/beleg/{bid}#visum", status_code=303)


@app.post("/beleg/{bid}/visum/offen")
async def beleg_visum_offen(bid: int, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    mod_visum.status_setzen(bid, "offen")
    return RedirectResponse(f"/beleg/{bid}#visum", status_code=303)


@app.post("/beleg/{bid}/zuordnen")
async def beleg_zuordnen(bid: int, request: Request):
    form = await request.form()
    rcode = (form.get("reise_code") or "").strip() or None
    sperre = _bewirtung_sperre(bid) or _vorschuss_sperre(bid)
    if sperre:
        return HTMLResponse(shell("Zuordnung nicht möglich",
            f'<div class="alert alert-err">{sperre}</div>'
            f'<a href="/beleg/{bid}" class="btn btn-secondary">← Zurück zum Beleg</a>'), status_code=409)
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT reise_code FROM belege WHERE id={P}", (bid,))
        rc_row = cur.fetchone()
        rc_alt = (rc_row[0] if isinstance(rc_row, tuple) else rc_row["reise_code"]) if rc_row else None
        cur.execute(f"UPDATE belege SET reise_code={P} WHERE id={P}", (rcode, bid))
        db.commit(); cur.close(); db.close()
        for rc_x in {rc_alt, rcode}:      # alte und neue Reise aktualisieren
            vma_auto_aktualisieren(rc_x)
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

def pruef_pdf_fuer_beleg(bid: int) -> bytes:
    """Baut das Prüf-PDF (Deckblatt + Original) für einen geprüften Beleg."""
    P = ph()
    db = get_db(); cur = db.cursor()
    cur.execute(f"""SELECT reise_code, geprueft_von, geprueft_am, pruef_vermerk,
                    anbieter, betrag_brutto, waehrung, belegdatum, s3_original
                    FROM belege WHERE id={P}""", (bid,))
    r = cur.fetchone()
    cur.close(); db.close()
    if not r:
        raise ValueError("Beleg nicht gefunden")
    g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
    rcode = g("reise_code",0); geprueft_von = g("geprueft_von",1); geprueft_am = g("geprueft_am",2)
    vermerk = g("pruef_vermerk",3); anbieter = g("anbieter",4)
    zusatz = _bewirtung_vermerk_zusatz(bid)
    if zusatz:
        vermerk = (str(vermerk) + "\n" if vermerk else "") + zusatz
    betrag = g("betrag_brutto",5); waehrung = g("waehrung",6) or "EUR"
    belegdat = g("belegdatum",7); s3o = g("s3_original",8)
    if not s3o:
        raise ValueError("Kein Original-Dokument in S3 vorhanden")

    deckblatt = pruefkopf_pdf_erzeugen(rcode, geprueft_von, geprueft_am, vermerk,
                                        anbieter, float(betrag) if betrag else None,
                                        waehrung, belegdat)
    original = s3_download(s3o)
    pdf = beleg_mit_pruefkopf(original, deckblatt)
    return pruefseite_anhaengen(bid, pdf, geprueft_von, geprueft_am, rcode, anbieter, belegdat)


def pruefseite_anhaengen(bid: int, pdf: bytes, geprueft_von, geprueft_am, rcode, anbieter, belegdat) -> bytes:
    """Kreditkartenbeleg in Fremdwährung: Prüfseite „Währungsumrechnung“ hinter den Beleg hängen (v3.84).
    Es zählt der Stand beim Prüfen; fehlt er (Prüfung vor v3.84), gelten die aktuellen Werte."""
    db = get_db()
    try:
        w = pruef_werte_laden(db, bid)
        if not w or not pr.kk_relevant(w):
            return pdf
        stand = pr.stand_laden(w.get("pruef_umrechnung")) or pr.stand(w, w["gesamt"])
        cur = db.cursor()
        cur.execute(f"SELECT rechnungsnummer, reisender FROM belege WHERE id={ph()}", (bid,))
        r = cur.fetchone(); cur.close()
        rechnr = (r[0] if r else None); reisender = (r[1] if r else None)
    finally:
        db.close()
    seite = pr.pruefseite_pdf(stand, geprueft_von, geprueft_am, rcode, anbieter, belegdat, rechnr, reisender)
    return pr.pdf_anhaengen(pdf, seite)

@app.get("/beleg/{bid}/erechnung-xml")
def beleg_erechnung_xml(bid: int):
    """Liefert die eingebettete eRechnung-XML unverändert im Original."""
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT s3_erechnung_xml, dateiname FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r:
            return JSONResponse({"fehler": "Nicht gefunden"}, status_code=404)
        g = lambda k,i: r[k] if hasattr(r,'keys') else r[i]
        key = g("s3_erechnung_xml",0); dateiname = g("dateiname",1) or f"beleg_{bid}"
        if not key:
            return JSONResponse({"fehler": "Keine eRechnung-XML vorhanden"}, status_code=404)
        from fastapi.responses import Response
        data = s3_download(key)
        xml_name = re.sub(r"\.pdf$", "", dateiname, flags=re.IGNORECASE) + ".xml"
        return Response(content=data, media_type="application/xml",
                        headers={"Content-Disposition": f"attachment; filename={xml_name}"})
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.get("/beleg/{bid}/pruef-pdf")
def beleg_pruef_pdf(bid: int):
    """Zeigt das Prüf-PDF (Deckblatt + Original) zur Kontrolle, bevor an Habel übertragen wird."""
    try:
        data = pruef_pdf_fuer_beleg(bid)
        from fastapi.responses import Response
        return Response(content=data, media_type="application/pdf",
                        headers={"Content-Disposition": f"inline; filename=beleg_{bid}_pruef.pdf"})
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.get("/beleg/{bid}/pdf/{typ}")
def beleg_pdf(bid: int, typ: str):
    """Liefert Original-, Anon- oder Analyse-PDF aus S3."""
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT s3_original,s3_anon,s3_analyse FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r: return JSONResponse({"fehler": "Nicht gefunden"}, status_code=404)
        def get(row,k,i): return row[k] if hasattr(row,'keys') else row[i]
        keys = {"original": get(r,"s3_original",0),
                "anon": get(r,"s3_anon",1),
                "analyse": get(r,"s3_analyse",2)}
        key = keys.get(typ)
        if not key: return JSONResponse({"fehler": "Ungültiger Typ"}, status_code=400)
        from fastapi.responses import Response
        data = s3_download(key)
        return Response(content=data, media_type="application/pdf",
                        headers={"Content-Disposition": f"inline; filename=beleg_{bid}_{typ}.pdf"})
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.get("/unzugeordnet", response_class=HTMLResponse)
def belege_unzugeordnet():
    """Alle Belege ohne Reisezuordnung – müssen zugeordnet werden."""
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("""SELECT id, transportart, transportart_freitext,
            dateiname, anbieter, betrag_brutto, waehrung,
            belegdatum, status, erstellt
            FROM belege WHERE reise_code IS NULL
            ORDER BY erstellt DESC""")
        rows = cur.fetchall()
        cur.execute("SELECT code, titel, abreise FROM reisen ORDER BY abreise DESC")
        reisen = cur.fetchall()
        cur.close(); db.close()

        def get(r,k,i): return r[k] if hasattr(r,'keys') else r[i]

        if not rows:
            return HTMLResponse(shell("Alle Belege zugeordnet", """
            <div style="text-align:center;padding:60px 20px">
              <div style="font-size:48px;margin-bottom:16px">✅</div>
              <h1 style="font-size:20px;font-weight:700;margin-bottom:8px">
                Alle Belege zugeordnet</h1>
              <p style="color:#64748b;margin-bottom:20px">
                Es gibt keine offenen Belege.</p>
              <a href="/" class="btn btn-secondary">← Dashboard</a>
            </div>"""))

        # Reisen-Optionen für Dropdown
        r_opts = '<option value="">– Reise wählen –</option>'
        for rv in reisen:
            rc = get(rv,"code",0); rt = get(rv,"titel",1); ab = get(rv,"abreise",2)
            r_opts += f'<option value="{rc}">{rc} – {rt} ({fmt_date(ab)})</option>'

        typ_farben = {
            "Flug":"#dbeafe:#1e40af","Hotel":"#dcfce7:#166534",
            "Bahn":"#e0e7ff:#3730a3","Taxi":"#fef3c7:#92400e",
            "Mietwagen":"#fce7f3:#9d174d","Bewirtung":"#fff7ed:#9a3412",
            "Tanken":"#f0fdf4:#14532d","Visum":"#fef9c3:#854d0e","Sonstiges":"#f1f5f9:#475569"
        }

        karten = ""
        for r in rows:
            bid=get(r,"id",0); typ=get(r,"transportart",1)
            freitext=get(r,"transportart_freitext",2) or ""
            datei=get(r,"dateiname",3); vendor=get(r,"anbieter",4)
            betrag=get(r,"betrag_brutto",5); waehrung=get(r,"waehrung",6)
            bd=get(r,"belegdatum",7); zusamm=get(r,"status",8)

            tc = typ_farben.get(typ or "Sonstiges","#f1f5f9:#475569").split(":")
            typ_badge = (f'<span style="background:{tc[0]};color:{tc[1]};'
                        f'padding:2px 8px;border-radius:4px;font-size:11px;'
                        f'font-weight:700">{typ or "?"}</span>')
            bet_s = f"{float(betrag):.2f} {waehrung}" if betrag else "–"

            karten += f"""
            <div class="card" style="border-left:4px solid #ef4444">
              <div class="card-body">
                <div style="display:flex;justify-content:space-between;
                            align-items:flex-start;gap:16px;flex-wrap:wrap">
                  <div style="flex:1;min-width:200px">
                    <div style="display:flex;gap:8px;align-items:center;margin-bottom:8px">
                      {typ_badge}
                      <span style="font-size:12px;color:#64748b">{datei[:40]}</span>
                    </div>
                    <div style="font-weight:700;font-size:15px;margin-bottom:4px">
                      {vendor or "Unbekannter Anbieter"}</div>
                    <div style="display:flex;gap:16px;flex-wrap:wrap">
                      <span style="font-weight:700;color:#059669">{bet_s}</span>
                      <span style="color:#64748b">{fmt_date(bd)}</span>
                    </div>
                    {f'<div style="font-size:12px;color:#94a3b8;margin-top:4px">{zusamm}</div>' if zusamm else ''}
                  </div>
                  <div style="display:flex;flex-direction:column;gap:8px;min-width:280px">
                    <form method="post" action="/beleg/{bid}/zuordnen"
                          style="display:flex;gap:8px">
                      <select name="reise_code" style="flex:1;padding:7px 10px;
                              border:1px solid #d1d5db;border-radius:6px;font-size:13px">
                        {r_opts}
                      </select>
                      <button type="submit" class="btn btn-success btn-sm"
                              style="white-space:nowrap">✓ Zuordnen</button>
                    </form>
                    <a href="/beleg/{bid}" class="btn btn-secondary btn-sm"
                       style="text-align:center">Detail ansehen</a>
                  </div>
                </div>
              </div>
            </div>"""

        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;
                    margin-bottom:20px">
          <div>
            <h1 class="page-title" style="margin:0">⚠ Unzugeordnete Belege</h1>
            <p style="color:#64748b;margin-top:4px;font-size:13px">
              {len(rows)} Beleg{"e" if len(rows)!=1 else ""} ohne Reisezuordnung.
              Bitte jeden Beleg einer Reise zuordnen.
            </p>
          </div>
          <a href="/" class="btn btn-secondary">← Dashboard</a>
        </div>
        {karten}"""
        return HTMLResponse(shell("Unzugeordnete Belege", content))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:400]}</pre>'))


_MONATSNAMEN = ["Januar", "Februar", "März", "April", "Mai", "Juni", "Juli", "August",
                "September", "Oktober", "November", "Dezember"]


def _beleg_datum(x):
    """Datum aus date/datetime/Text (SQLite) oder None."""
    if not x:
        return None
    if isinstance(x, datetime):
        return x.date()
    if isinstance(x, date):
        return x
    try:
        return date.fromisoformat(str(x)[:10])
    except Exception:
        return None


@app.get("/belege", response_class=HTMLResponse)
def belege_liste(request: Request):
    """Belegliste mit Filtern: Jahr, Monat, Reise (auch 'nicht zugeordnet'),
    Prüfstatus, Problem-Art, Freitextsuche und Sortierung. Gefiltert wird in Python,
    damit es mit PostgreSQL und SQLite gleich funktioniert."""
    from html import escape as esc
    from urllib.parse import urlencode
    try:
        qp = request.query_params
        f_jahr = (qp.get("jahr") or "").strip()
        f_monat = (qp.get("monat") or "").strip()
        f_reise = (qp.get("reise") or "").strip()
        f_geprueft = (qp.get("geprueft") or "").strip()
        f_problem = (qp.get("problem") or "").strip()
        f_suche = (qp.get("suche") or "").strip()
        f_sort = (qp.get("sort") or "neu").strip()
        f_alle = (qp.get("alle") or "") == "1"
        if not f_jahr.isdigit():
            f_jahr = ""
        if not (f_monat.isdigit() and 1 <= int(f_monat) <= 12):
            f_monat = ""

        db = get_db(); cur = db.cursor()
        cur.execute("""SELECT b.id, b.reise_code, b.transportart, b.anbieter, b.betrag_brutto,
            b.waehrung, b.belegdatum, b.status, b.dateiname, b.pflichtfelder_ok, b.ist_erechnung,
            b.geprueft, b.zahlungsart, b.belegart, b.aenderung_status, b.event_datum_von,
            b.erstellt, b.rechnungsnummer
            FROM belege b ORDER BY b.id DESC""")
        rows = cur.fetchall()
        cur.execute("SELECT code, titel FROM reisen ORDER BY abreise DESC")
        reisen = cur.fetchall()
        cur.close(); db.close()

        # Kreditkarten-Abgleich separat laden: die Spalte entsteht erst mit /init
        kk_abgeglichen = set()
        try:
            db2 = get_db(); cur2 = db2.cursor()
            cur2.execute("SELECT id FROM belege WHERE kk_abrechnung_datum IS NOT NULL")
            kk_abgeglichen = {(r[0] if isinstance(r, tuple) else r["id"]) for r in cur2.fetchall()}
            cur2.close(); db2.close()
        except Exception:
            kk_abgeglichen = set()

        def get(r, k, i): return r[k] if hasattr(r, 'keys') else r[i]

        items = []
        for r in rows:
            bd = _beleg_datum(get(r, "belegdatum", 6))
            sortdatum = bd or _beleg_datum(get(r, "event_datum_von", 15)) or _beleg_datum(get(r, "erstellt", 16))
            items.append({
                "id": get(r, "id", 0), "reise": get(r, "reise_code", 1), "typ": get(r, "transportart", 2),
                "anbieter": get(r, "anbieter", 3), "betrag": get(r, "betrag_brutto", 4),
                "waehrung": get(r, "waehrung", 5), "datum": bd, "sortdatum": sortdatum,
                "status": get(r, "status", 7), "datei": get(r, "dateiname", 8) or "",
                "pf_ok": bool(get(r, "pflichtfelder_ok", 9)), "erechnung": bool(get(r, "ist_erechnung", 10)),
                "geprueft": bool(get(r, "geprueft", 11)), "zahlungsart": get(r, "zahlungsart", 12),
                "belegart": get(r, "belegart", 13), "aenderung": get(r, "aenderung_status", 14),
                "rechnungsnr": get(r, "rechnungsnummer", 17) or "",
            })

        jahre = sorted({it["sortdatum"].year for it in items if it["sortdatum"]}, reverse=True)
        if f_jahr and int(f_jahr) not in jahre:
            jahre.append(int(f_jahr)); jahre.sort(reverse=True)

        def passt(it):
            sd = it["sortdatum"]
            if f_jahr and (not sd or sd.year != int(f_jahr)):
                return False
            if f_monat and (not sd or sd.month != int(f_monat)):
                return False
            if f_reise == "_ohne" and it["reise"]:
                return False
            if f_reise and f_reise != "_ohne" and it["reise"] != f_reise:
                return False
            if f_geprueft == "nein" and it["geprueft"]:
                return False
            if f_geprueft == "ja" and not it["geprueft"]:
                return False
            if f_problem == "pflicht" and it["pf_ok"]:
                return False
            if f_problem == "fehler" and it["status"] != "fehler":
                return False
            if f_problem == "zahlungsart" and (it["zahlungsart"] or it["belegart"] in ("Buchungsbestaetigung", "A1Bescheinigung", "Einreisegenehmigung")):
                return False
            if f_problem == "kreditkarte" and not (it["zahlungsart"] == "Kreditkarte" and it["id"] not in kk_abgeglichen):
                return False
            if f_problem == "aenderung" and it["aenderung"] != "offen":
                return False
            if f_suche:
                s = f_suche.lstrip("#").lower()
                heu = " ".join([str(it["id"]), it["anbieter"] or "", it["datei"], it["rechnungsnr"],
                                it["reise"] or ""]).lower()
                if s not in heu:
                    return False
            return True

        treffer = [it for it in items if passt(it)]
        if f_sort == "datum":
            treffer.sort(key=lambda it: (it["sortdatum"] or date.min, it["id"]), reverse=True)
        limit = 300
        gekuerzt = (not f_alle) and len(treffer) > limit
        anzeige = treffer if f_alle else treffer[:limit]

        typ_farben = {
            "Flug": "badge-blue", "Hotel": "badge-green", "Bahn": "badge-blue",
            "Taxi": "badge-amber", "Mietwagen": "badge-red", "Tanken": "badge-green",
            "Verpflegung": "badge-amber", "Bewirtung": "badge-amber", "Visum": "badge-amber", "Sonstiges": "badge-gray"
        }
        zeilen = ""
        for it in anzeige:
            bid = it["id"]; rcode = it["reise"]; typ = it["typ"]
            bc = typ_farben.get(typ or "", "badge-gray")
            bet_s = f"{float(it['betrag']):.2f} {it['waehrung']}" if it["betrag"] else "–"
            stat_b = ('<span class="badge badge-green">✓</span>' if it["status"] == "ok"
                      else '<span class="badge badge-red">✗</span>' if it["status"] == "fehler"
                      else '<span class="badge badge-amber">…</span>')
            geprueft_b = ('<span class="badge badge-green" title="geprüft">✓</span>' if it["geprueft"]
                          else '<span style="color:var(--muted)">–</span>')
            erechnung_badge = ' <span class="badge badge-green" title="eRechnung">📄✓</span>' if it["erechnung"] else ""
            aenderung_badge = (' <span class="badge badge-amber" title="Änderung offen">⚠ Änderung</span>'
                               if it["aenderung"] == "offen" else "")
            name = esc((it["anbieter"] or it["datei"] or "")[:30])
            reise_zelle = (f'<a href="/reise/{esc(rcode)}" style="font-family:monospace;font-size:12px;'
                           f'color:var(--blue)">{esc(rcode)}</a>') if rcode else (
                           '<span class="badge badge-amber">nicht zugeordnet</span>')
            zeilen += (f'<tr>'
                f'<td><a href="/beleg/{bid}" style="color:var(--blue);font-weight:600">#{bid}</a></td>'
                f'<td><span class="badge {bc}">{esc(typ or "?")}</span>{erechnung_badge}{aenderung_badge}</td>'
                f'<td style="font-weight:500">{name}</td>'
                f'<td style="font-weight:600;color:var(--green)">{bet_s}</td>'
                f'<td>{fmt_date(it["datum"])}</td>'
                f'<td>{reise_zelle}</td>'
                f'<td>{stat_b}</td>'
                f'<td>{geprueft_b}</td>'
                f'<td><a href="/beleg/{bid}" class="btn btn-secondary btn-sm">Detail</a></td>'
                f'</tr>')

        def sel(name, optionen, aktuell):
            opts = ""
            for wert, label in optionen:
                markiert = " selected" if str(wert) == str(aktuell) else ""
                opts += f'<option value="{esc(str(wert))}"{markiert}>{esc(label)}</option>'
            return (f'<select name="{name}" onchange="this.form.submit()" '
                    f'style="width:auto;max-width:240px;padding:6px 8px;font-size:13px;'
                    f'border:1px solid var(--border);border-radius:6px;background:white">{opts}</select>')

        jahr_opts = [("", "Alle Jahre")] + [(j, str(j)) for j in jahre]
        monat_opts = [("", "Alle Monate")] + [(i + 1, n) for i, n in enumerate(_MONATSNAMEN)]
        reise_opts = [("", "Alle Reisen"), ("_ohne", "Nicht zugeordnet")] + [
            (get(r, "code", 0), f'{get(r, "code", 0)} – {(get(r, "titel", 1) or "")[:40]}') for r in reisen]
        pruef_opts = [("", "Prüfung: alle"), ("nein", "Nicht geprüft"), ("ja", "Geprüft")]
        problem_opts = [("", "Problem: alle"), ("pflicht", "Pflichtfelder fehlen"),
                        ("fehler", "Fehler bei Analyse"), ("zahlungsart", "Zahlungsart fehlt"),
                        ("kreditkarte", "Kreditkarte nicht abgeglichen"), ("aenderung", "Änderung offen")]
        sort_opts = [("neu", "Sortierung: zuletzt eingegangen"), ("datum", "Sortierung: Belegdatum")]

        def chip(label, **params):
            return (f'<a href="/belege?{urlencode(params)}" class="btn btn-secondary btn-sm">{label}</a>'
                    if params else f'<a href="/belege" class="btn btn-secondary btn-sm">{label}</a>')

        filter_aktiv = any([f_jahr, f_monat, f_reise, f_geprueft, f_problem, f_suche])
        filter_html = f"""
        <form method="get" action="/belege" class="card" style="margin-bottom:16px">
          <div class="card-body" style="display:flex;flex-wrap:wrap;gap:8px;align-items:center">
            {sel("jahr", jahr_opts, f_jahr)}
            {sel("monat", monat_opts, f_monat)}
            {sel("reise", reise_opts, f_reise)}
            {sel("geprueft", pruef_opts, f_geprueft)}
            {sel("problem", problem_opts, f_problem)}
            {sel("sort", sort_opts, f_sort)}
            <input type="text" name="suche" value="{esc(f_suche)}" placeholder="Suche: Anbieter, Datei, Nr."
                   style="width:auto;padding:6px 8px;font-size:13px;border:1px solid var(--border);border-radius:6px;min-width:220px">
            <button type="submit" class="btn btn-primary btn-sm">Filtern</button>
            {'<a href="/belege" class="btn btn-secondary btn-sm">Zurücksetzen</a>' if filter_aktiv else ''}
          </div>
          <div class="card-body" style="padding-top:0;display:flex;flex-wrap:wrap;gap:6px;align-items:center">
            <span style="font-size:12px;color:var(--muted)">Schnellauswahl:</span>
            {chip("Nicht zugeordnet", reise="_ohne")}
            {chip("Nicht geprüft", geprueft="nein")}
            {chip("Pflichtfelder fehlen", problem="pflicht")}
            {chip("Änderung offen", problem="aenderung")}
            {chip("Kreditkarte nicht abgeglichen", problem="kreditkarte")}
            {chip("Dieses Jahr", jahr=date.today().year)}
          </div>
        </form>"""

        hinweis = ""
        if gekuerzt:
            rest_params = {k: v for k, v in (("jahr", f_jahr), ("monat", f_monat), ("reise", f_reise),
                           ("geprueft", f_geprueft), ("problem", f_problem), ("suche", f_suche),
                           ("sort", f_sort)) if v}
            rest_params["alle"] = "1"
            hinweis = (f'<div class="alert alert-warn" style="margin-bottom:12px">Es werden die ersten {limit} '
                       f'von {len(treffer)} Treffern angezeigt. '
                       f'<a href="/belege?{urlencode(rest_params)}">Alle anzeigen</a></div>')

        anzahl_txt = (f"{len(treffer)} von {len(items)}" if filter_aktiv else f"{len(items)}")
        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:20px">
          <h1 class="page-title" style="margin:0">Belege ({anzahl_txt})</h1>
          <div style="display:flex;gap:8px">
            <a href="/mails-abrufen" class="btn btn-success">📬 Mails abrufen</a>
            <a href="/beleg/upload" class="btn btn-primary">+ Beleg hochladen</a>
          </div>
        </div>
        {filter_html}
        {hinweis}
        <div class="card">
          <div class="table-wrap"><table>
            <thead><tr>
              <th>#</th><th>Typ</th><th>Anbieter</th><th>Betrag</th>
              <th>Datum</th><th>Reise</th><th>Status</th><th>Geprüft</th><th></th>
            </tr></thead>
            <tbody>
              {zeilen or '<tr><td colspan="9"><div class="empty-state">Keine Belege für diese Auswahl.</div></td></tr>'}
            </tbody>
          </table></div>
        </div>"""
        return HTMLResponse(shell("Belege", content, "belege"))
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{ex}</div>'))


@app.get("/debug-anon")
def debug_anon():
    """Zeigt welche Namen für Anonymisierung geladen werden."""
    namen, mails = lade_ma_daten()
    return {"namen": namen, "mails": mails,
            "anzahl": len(namen),
            "hinweis": "Wenn leer: Mitarbeiter neu anlegen unter /mitarbeiter/neu"}


# ═══════════════════════════════════════════════════════════════════════════════
# MAIL-IMPORT
# ═══════════════════════════════════════════════════════════════════════════════

import imaplib, email as _email_mod
from email.header import decode_header as _decode_header


# ── Mail-Route ────────────────────────────────────────────────────────────────
_MAIL_ABRUF = {"aktiv": False}


async def _mail_abruf_ausfuehren():
    """Holt die Mails. Es läuft immer nur EIN Abruf (Knopf und Cron teilen sich die Sperre), sonst würden zwei
    Läufe dieselben Mails gleichzeitig verarbeiten. Gibt None zurück, wenn schon ein Abruf läuft."""
    if _MAIL_ABRUF["aktiv"]:
        return None
    _MAIL_ABRUF["aktiv"] = True
    try:
        # WICHTIG: fetch_mails nutzt blockierendes IMAP. Direkt in dieser async-Funktion würde ein langsamer oder
        # nicht antwortender Mailserver die GANZE Webseite einfrieren. Darum läuft der Abruf in einem eigenen Thread
        # (mit eigener Ereignisschleife); die Seite bleibt währenddessen bedienbar.
        import asyncio
        return await asyncio.to_thread(lambda: asyncio.run(fetch_mails()))
    finally:
        _MAIL_ABRUF["aktiv"] = False


@app.get("/mails-abrufen", response_class=HTMLResponse)
async def mails_abrufen():
    """Holt ungelesene Mails und verarbeitet sie als Belege."""
    result = await _mail_abruf_ausfuehren()
    if result is None:
        return HTMLResponse(shell("Mails abrufen",
            '<h1 class="page-title">📬 Mails abrufen</h1>'
            '<div class="alert alert-warn">Es läuft gerade schon ein Abruf (z. B. der automatische). '
            'Bitte in einer Minute noch einmal versuchen.</div>'
            '<a href="/belege" class="btn btn-secondary">← Zurück</a>'))

    if "fehler" in result and "importiert" not in result:
        body = f'''
        <div class="alert alert-err">
          <b>Fehler:</b> {result["fehler"]}
        </div>
        <a href="/belege" class="btn btn-secondary">← Zurück</a>'''
    else:
        fehler_html = ""
        if result.get("fehler_details"):
            items = "".join(f'<li style="white-space:pre-wrap;font-family:monospace;font-size:12px">{d}</li>'
                             for d in result["fehler_details"])
            fehler_html = f'<div class="alert alert-warn" style="margin-top:12px"><b>Fehlerdetails:</b><ul>{items}</ul></div>'
        if result.get("hinweise"):
            from html import escape as _he
            items_h = "".join(f'<li style="margin:4px 0;font-size:12px">{_he(d)}</li>' for d in result["hinweise"])
            fehler_html += (f'<div class="alert alert-warn" style="margin-top:12px"><b>⚠ Mails ohne erkannten Anhang:</b>'
                            f'<ul style="padding-left:16px">{items_h}</ul></div>')

        skip_html = ""
        if result.get("uebersprungen_details"):
            from html import escape as _he2
            items_s = "".join(f'<li style="margin:4px 0;font-size:12px">{_he2(d)}</li>' for d in result["uebersprungen_details"])
            skip_html = (f'<div class="alert alert-info" style="margin-top:12px"><b>Übersprungen (kein Beleg, Mail bleibt als gelesen im Postfach):</b>'
                         f'<ul style="padding-left:16px">{items_s}</ul></div>')

        body = f'''
        <h1 class="page-title">📬 Mails abgerufen</h1>
        <div class="alert alert-ok" style="margin-bottom:16px">
          ✓ {result.get("importiert",0)} Mails verarbeitet &nbsp;·&nbsp;
          {result.get("belege_erstellt",0)} Belege erstellt &nbsp;·&nbsp;
          {result.get("duplikate",0)} Duplikate &nbsp;·&nbsp;
          {result.get("fehler",0)} Fehler
          {f'&nbsp;·&nbsp; {result["bei_habel"]} Beleg(e) liegen laut Mail schon bei Habel (als gesendet markiert)' if result.get("bei_habel") else ""}
          {f'&nbsp;·&nbsp; {result["uebersprungen"]} übersprungen (Kalender-Antworten, Abwesenheitsnotizen, Zustellberichte)' if result.get("uebersprungen") else ""}
        </div>
        {fehler_html}
        {skip_html}
        <div style="display:flex;gap:8px;margin-top:16px">
          <a href="/belege" class="btn btn-primary">📋 Belege ansehen</a>
          <a href="/unzugeordnet" class="btn btn-secondary">📬 Posteingang</a>
          <a href="/" class="btn btn-secondary">← Dashboard</a>
        </div>'''

    return HTMLResponse(shell("Mails abrufen", body))


# ═══════════════════════════════════════════════════════════════════════════════
# VMA-TAGE LOGIK
# ═══════════════════════════════════════════════════════════════════════════════


# ── VMA-Routen ────────────────────────────────────────────────────────────────
@app.get("/reise/{code}/vma-generieren")
async def vma_generieren(code: str):
    """Generiert VMA-Tage aus Belegen und Länder-Einträgen."""
    try:
        db = get_db()
        n = vma_tage_generieren(code.upper(), db)
        db.close()
        return RedirectResponse(f"/reise/{code.upper()}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.post("/reise/{code}/vma/{vid}/speichern")
async def vma_tag_speichern(code: str, vid: int, request: Request):
    """Speichert manuell geänderten VMA-Tag."""
    form = await request.form()
    frueh   = bool(form.get("fruehstueck"))
    mittag  = bool(form.get("mittagessen"))
    abend   = bool(form.get("abendessen"))
    lcode   = (form.get("land_code") or "DE").strip().upper()
    ist_halb= bool(form.get("ist_halber_satz"))
    notiz   = (form.get("notiz") or "").strip()
    # Fluchtklappe: falls die automatische Stadt-/Länder-Erkennung für einen
    # Sonderfall mal nicht ausreicht, kann hier ein eigener Satz eingetragen
    # werden, der dann in jedem Fall Vorrang hat (echte manuelle Übersteuerung,
    # kein Rätselraten mehr nötig).
    voll_manuell = (form.get("voll_manuell") or "").strip()
    halb_manuell = (form.get("halb_manuell") or "").strip()

    if not (len(lcode) == 2 and lcode.isalpha()):
        return JSONResponse({"fehler": "Ungültiger Ländercode"}, status_code=400)

    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        rcode = code.upper()

        # Bisheriger Stand des Tages: daran sieht man, ob das Land bewusst geändert wurde
        cur.execute(f"SELECT reise_code, datum, land_code, land_name FROM vma_tage WHERE id={P}", (vid,))
        r = cur.fetchone()
        if not r:
            cur.close(); db.close()
            return JSONResponse({"fehler": "Tag nicht gefunden"}, status_code=404)
        g = lambda k,i: r[k] if hasattr(r,'keys') else r[i]
        alt_lcode = (g("land_code",2) or "").strip().upper()
        alt_lname = g("land_name",3) or ""
        land_geaendert = (lcode != alt_lcode)
        satz_hinweis_neu = None
        klarname = lambda c: VMA_SAETZE.get(c, {}).get("name") or mod_laender.land_name(c) or c

        if voll_manuell and halb_manuell:
            # Expliziter manueller Satz -> hat immer Vorrang, keine weitere
            # Automatik-Erkennung nötig. Bleibt das Land gleich, bleibt auch
            # der bisherige Name (z.B. "Indien – Neu Delhi") erhalten.
            voll = float(voll_manuell); halb = float(halb_manuell)
            lname = alt_lname if (not land_geaendert and alt_lname) else klarname(lcode)
        else:
            # WICHTIG (allgemeingültig): Die vollständige Tages-Erkennung
            # (land_fuer_tag) erneut durchlaufen, statt nur den nackten
            # Länder-Satz nachzuschlagen – sonst geht eine bereits erkannte
            # Städte-Zuordnung (z.B. "Spanien – Madrid") bei jedem einfachen
            # Häkchen-Setzen verloren und springt auf den Landesdurchschnitt
            # zurück. Nur wenn der/die Nutzer:in das Land im Dropdown
            # tatsächlich auf ein ANDERES Land als das automatisch erkannte
            # ändert, gilt das als bewusste Übersteuerung -> dann schlichter
            # Länder-Satz ohne Stadt-Rätselraten.
            tag_datum = _datum_parsen(g("datum",1))
            auto_override = None
            auto_lcode = None
            if tag_datum:
                cur.execute(f"SELECT abreise, rueckkehr FROM reisen WHERE code={P}", (rcode,))
                rr = cur.fetchone()
                gr = lambda k,i: rr[k] if hasattr(rr,'keys') else rr[i]
                ab_d = _datum_parsen(gr("abreise",0)); zu_d = _datum_parsen(gr("rueckkehr",1))
                tage_ges = (zu_d - ab_d).days + 1
                ist_letzter = (tag_datum == zu_d)
                eintaegig_ges = (tage_ges == 1)
                auto_lcode, _, _, auto_override = land_fuer_tag(rcode, tag_datum, db, ist_letzter, eintaegig_ges)

            if lcode == auto_lcode and auto_override:
                voll = auto_override["voll"]; halb = auto_override["halb"]
                ort_txt = auto_override.get("ort")
                lname = (f'{klarname(lcode)} – {ort_txt}' if ort_txt else klarname(lcode))
            else:
                # WICHTIG: Immer zuerst die importierte Liste (offizielle
                # BMF-Quelle) fragen, genau wie bei der Automatik – die
                # statische VMA_SAETZE im Code ist nur ein Rückfall.
                info = vma_fuer_land_erweitert(cur, lcode, ort=None)
                voll = info["voll"]; halb = info["halb"]
                lname = klarname(lcode)
                if land_geaendert and str(info.get("quelle", "")).startswith("code") and lcode not in VMA_SAETZE:
                    satz_hinweis_neu = (f"Für {lname} ist noch kein Satz hinterlegt – {voll:.2f}/{halb:.2f} EUR sind nur "
                                        f"ein Platzhalter. Bitte den Satz unten manuell eintragen oder die VMA-Sätze importieren.")

        brutto, netto = vma_berechnen(voll, halb, ist_halb, frueh, mittag, abend)
        cur.execute(f"""UPDATE vma_tage SET
            land_code={P}, land_name={P}, vma_satz_voll={P}, vma_satz_halb={P},
            ist_halber_satz={P}, fruehstueck={P}, mittagessen={P}, abendessen={P},
            vma_brutto={P}, vma_netto={P}, quelle='manuell', notiz={P}
            WHERE id={P}""",
            (lcode, lname, voll, halb, ist_halb, frueh, mittag, abend,
             brutto, netto, notiz or None, vid))
        if land_geaendert:      # alter Hinweis („Satz geändert“) passt nicht mehr zum neuen Land
            cur.execute(f"UPDATE vma_tage SET satz_hinweis={P} WHERE id={P}", (satz_hinweis_neu, vid))
        cur.execute(f"SELECT datum FROM vma_tage WHERE id={P}", (vid,))
        rd = cur.fetchone()
        tag_portal = (rd["datum"] if hasattr(rd, "keys") else rd[0]) if rd else None
        db.commit(); cur.close(); db.close()
        if tag_portal:      # Änderung auf der Reise-Seite auch im Portal der Reisenden zeigen
            von_reise_uebernehmen(rcode, tag_portal, mahlzeiten="alle")
        ziel = request.headers.get("referer") or f"/reise/{code.upper()}"
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.post("/reise/{code}/vma-alle-zuruecksetzen")
def vma_alle_zuruecksetzen(code: str, request: Request):
    """
    Setzt ALLE Tage der Reise auf einmal von "manuell" zurück auf
    "automatisch" und berechnet danach neu – statt jeden betroffenen Tag
    einzeln über "↺ Auto" zurücksetzen zu müssen. Sinnvoll, wenn nach einer
    Reihe von Fixes mehrere Tage noch alte, eingefrorene Werte zeigen (z.B.
    weil sie vor einem Fix schon manuell/automatisch verändert wurden) und
    uneinheitliche Sätze für denselben Ort anzeigen.
    """
    rcode = code.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE vma_tage SET quelle='auto' WHERE reise_code={P}", (rcode,))
        db.commit()
        vma_tage_generieren(rcode, db)
        cur.close(); db.close()
        ziel = request.headers.get("referer") or f"/reise/{rcode}/vma-debug"
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


@app.post("/reise/{code}/vma/{vid}/reset-und-neu")
def vma_tag_reset_und_neu(code: str, vid: int, request: Request):
    """
    Kombiniert Zurücksetzen (quelle -> auto) und die komplette Neuberechnung
    der Reise in EINEM Server-Aufruf, ohne Zwischenschritt/Redirect – schließt
    jede Möglichkeit aus, dass ein Klick zwischen zwei Einzelschritten verloren
    geht oder die Reihenfolge durcheinanderkommt.
    """
    rcode = code.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE vma_tage SET quelle='auto' WHERE id={P}", (vid,))
        db.commit()
        vma_tage_generieren(rcode, db)
        cur.close(); db.close()
        ziel = request.headers.get("referer") or f"/reise/{rcode}/vma-debug"
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


@app.post("/reise/{code}/vma/{vid}/hinweis-ok")
def vma_hinweis_ok(code: str, vid: int, request: Request):
    """Bestätigt den Hinweis „Satz geändert“ an einem Tag (der Hinweis verschwindet)."""
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE vma_tage SET satz_hinweis=NULL WHERE id={P} AND reise_code={P}", (vid, code.upper()))
        db.commit(); cur.close(); db.close()
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)
    return RedirectResponse(request.headers.get("referer") or f"/reise/{code.upper()}", status_code=303)


@app.post("/reise/{code}/vma/{vid}/zuruecksetzen")
def vma_tag_zuruecksetzen(code: str, vid: int, request: Request):
    """
    Setzt einen einzelnen VMA-Tag von "manuell" zurück auf "automatisch" –
    damit greift bei der nächsten "VMA neu berechnen" wieder die normale
    Erkennungslogik (Flug-/Bahn-Segment, Hotel, Rückreisetag-Regel) für
    GENAU DIESEN Tag. Nötig, weil ein einmal manuell gesetzter/über das
    Portal befüllter Tag sonst dauerhaft von der Neuberechnung übersprungen
    wird, selbst wenn sich die zugrunde liegende Logik später verbessert.
    """
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE vma_tage SET quelle='auto' WHERE id={P}", (vid,))
        db.commit(); cur.close(); db.close()
        ziel = request.headers.get("referer") or f"/reise/{code.upper()}"
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


@app.get("/reise/{code}/vma-debug", response_class=HTMLResponse)
def vma_debug(code: str):
    """Zeigt für jeden Tag der Reise, was die Rückreisetag-Länderregel sieht
    und warum sie zu ihrem Ergebnis kommt – zum gezielten Fehlersuchen."""
    rcode = code.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT abreise, rueckkehr FROM reisen WHERE code={P}", (rcode,))
        r = cur.fetchone()
        if not r:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'))
        g = lambda row,k,i: row[k] if hasattr(row,'keys') else row[i]
        ab = _datum_parsen(g(r,"abreise",0)); zu = _datum_parsen(g(r,"rueckkehr",1))
        tage = (zu - ab).days + 1
        eintaegig = (tage == 1)

        bloecke = ""
        for i in range(tage):
            tag = ab + timedelta(days=i)
            ist_letzter_tag = (i == tage - 1)

            # Gespeicherten Zustand dieses Tages immer mit anzeigen – zeigt
            # sofort, ob der Tag als "manuell" eingefroren ist und deshalb
            # von "VMA neu berechnen" übersprungen wird.
            cur.execute(f"""SELECT id, quelle, land_code, land_name, vma_satz_voll, vma_satz_halb
                            FROM vma_tage WHERE reise_code={P} AND datum={P}""",
                        (rcode, tag.isoformat()))
            gerow = cur.fetchone()
            if gerow:
                vid_tag = g(gerow,"id",0)
                q = g(gerow,"quelle",1) or "?"
                lc = g(gerow,"land_code",2) or "?"
                ln = g(gerow,"land_name",3) or "?"
                vv = g(gerow,"vma_satz_voll",4); vh = g(gerow,"vma_satz_halb",5)
                farbe_q = "#ef4444" if q == "manuell" else "#059669"
                fix_btn = (f'<form method="post" action="/reise/{rcode}/vma/{vid_tag}/reset-und-neu" style="display:inline">'
                           f'<button type="submit" style="font-size:12px;color:white;background:#2563eb;'
                           f'border:none;border-radius:6px;padding:4px 10px;cursor:pointer;margin-left:8px">'
                           f'🔧 Diesen Tag jetzt zurücksetzen &amp; neu berechnen</button></form>'
                           if q == "manuell" else "")
                gespeichert_txt = (f'<div style="font-size:12px;margin-top:4px">Gespeichert: '
                                    f'<b style="color:{farbe_q}">quelle={q}</b> · {ln} ({lc}) · '
                                    f'voll {float(vv):.2f} € / halb {float(vh):.2f} €'
                                    f'{" ⚠ manuell -> wird bei Neuberechnung ÜBERSPRUNGEN" if q=="manuell" else ""}'
                                    f'{fix_btn}</div>')
            else:
                gespeichert_txt = '<div style="font-size:12px;color:#ef4444;margin-top:4px">Kein vma_tage-Eintrag vorhanden</div>'

            if not ist_letzter_tag:
                # Hotel-Beleg-Abgleich nachvollziehbar machen: welche Hotels
                # wurden für diesen Tag geprüft, welches hat gematcht (falls
                # keins matcht, greift der Länder-Rückfall bzw. Deutschland).
                cur.execute(f"""SELECT id, anbieter, hotel_name, land_beleg,
                                hotel_checkin_datum, hotel_checkout_datum
                                FROM belege WHERE reise_code={P} AND transportart='Hotel'""",
                            (rcode,))
                hotel_kandidaten = cur.fetchall()
                hotel_diag = ""
                treffer_gefunden = False
                for hb in hotel_kandidaten:
                    hci = _datum_parsen(g(hb,"hotel_checkin_datum",4))
                    hco = _datum_parsen(g(hb,"hotel_checkout_datum",5))
                    matcht = bool(hci and hco and hci <= tag <= hco)
                    if matcht: treffer_gefunden = True
                    farbe_h = "#059669" if matcht else "#94a3b8"
                    hotel_diag += (f'<div style="font-size:12px;color:{farbe_h};margin:2px 0">'
                                    f'Beleg #{g(hb,"id",0)}: {g(hb,"hotel_name",2) or g(hb,"anbieter",1)} · '
                                    f'Land "{g(hb,"land_beleg",3)}" · '
                                    f'Checkin {hci.strftime("%d.%m.") if hci else "?"} – '
                                    f'Checkout {hco.strftime("%d.%m.") if hco else "?"} '
                                    f'-> Treffer: {matcht}</div>')
                if not hotel_kandidaten:
                    hotel_diag = '<i style="font-size:12px;color:#ef4444">Keine Hotel-Belege für diese Reise gefunden</i>'
                elif not treffer_gefunden:
                    hotel_diag += ('<div style="font-size:12px;color:#ef4444;margin-top:4px">'
                                    'Kein Hotel deckt diesen Tag ab -> fällt auf "Standard" (Deutschland) zurück, '
                                    'außer ein Flugsegment oder ein manueller Reise-Land-Eintrag greift zuerst.</div>')
                bloecke += f"""<div class="card" style="margin-bottom:12px"><div class="card-body">
                  <b>{tag.strftime("%d.%m.%Y")}</b> – kein Rückreisetag, normale Logik (Flug-Segment/Hotel) greift.
                  <div style="margin-top:6px;font-size:12px;font-weight:600">Hotel-Abgleich:</div>
                  {hotel_diag}
                  {gespeichert_txt}
                </div></div>"""
                continue
            land, override, diag = land_fuer_letzten_tag(rcode, tag, db, eintaegig, debug=True)
            seg_html = ""
            for s in diag["segmente_heute"]:
                farbe = "#059669" if s["treffer"] else "#94a3b8"
                seg_html += (f'<div style="font-size:12px;color:{farbe};margin:2px 0">'
                             f'Beleg #{s["beleg_id"]}: abreise_datum="{s["abreise_datum_im_segment"]}" '
                             f'von_iata="{s["von_iata"]}" von_ort="{s["von_ort"]}" '
                             f'abreise_zeit="{s["abreise_zeit"]}" -> Treffer: {s["treffer"]}</div>')
            override_txt = (f' · Städte-Satz: {override["ort"]} (voll {override["voll"]:.2f} € / '
                             f'halb {override["halb"]:.2f} €)') if override else ' · kein Städte-Satz gefunden, Landesdurchschnitt greift'
            bloecke += f"""<div class="card" style="margin-bottom:12px">
              <div class="card-body">
                <b>{tag.strftime("%d.%m.%Y")} (Rückreisetag)</b><br>
                <span style="font-size:12px;color:var(--muted)">Gesucht: {diag['gesuchtes_datum']}</span><br>
                <span style="font-size:12px">Belege mit passendem event_datum_von/bis: {diag['belege_gefunden']}
                &nbsp;·&nbsp; Segmente insgesamt in diesen Belegen: {diag['segmente_gesamt']}</span>
                <div style="margin-top:6px">{seg_html or '<i style="font-size:12px;color:#ef4444">Keine Segmente gefunden</i>'}</div>
                <div style="margin-top:6px;font-weight:700">Berechnet: {land or 'None (Rückfall auf normale Logik)'}{override_txt if land else ''}</div>
                {f'<div style="font-size:12px;color:#ef4444;margin-top:4px">{diag["hinweis"]}</div>' if diag["hinweis"] else ''}
                {gespeichert_txt}
              </div>
            </div>"""
        cur.close(); db.close()
        content = f"""<h1 class="page-title">🔍 VMA-Debug {rcode}</h1>
        <form method="post" action="/reise/{rcode}/vma-alle-zuruecksetzen" style="margin-bottom:16px">
          <button type="submit" class="btn btn-primary"
                  onclick="return confirm('ALLE Tage dieser Reise von manuell zurück auf automatisch setzen und neu berechnen?')">
            🔄 Alle Tage zurücksetzen &amp; neu berechnen
          </button>
        </form>
        {bloecke}"""
        return HTMLResponse(shell(f"VMA-Debug {rcode}", content))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:1500]}</pre>'))


@app.post("/reise/{code}/vma/{vid}/trennungspauschale")
async def vma_trennungspauschale_speichern(code: str, vid: int, request: Request):
    """Speichert eine manuell korrigierte Trennungspauschale für einen Wochenend-Reisetag."""
    form = await request.form()
    try:
        wert = float((form.get("trennungspauschale") or "0").strip())
    except ValueError:
        wert = 0.0
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"""UPDATE vma_tage SET trennungspauschale={P},
                        trennungspauschale_quelle='manuell' WHERE id={P}""", (wert, vid))
        db.commit(); cur.close(); db.close()
        ziel = request.headers.get("referer") or f"/reise/{code.upper()}"
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.post("/reise/{code}/vma/{vid}/tatsaechliche-zeit")
async def vma_tatsaechliche_zeit_speichern(code: str, vid: int, request: Request):
    """
    Speichert die tatsächliche Uhrzeit des Reiseantritts (erster Reisetag) bzw.
    der Reisebeendigung (letzter Reisetag) – kann vom Abflug/Ankunft abweichen,
    z.B. wenn der Mitarbeiter schon vor dem Flug losfährt oder nach der
    Zugankunft noch mit dem eigenen Auto nach Hause fährt.
    Rechnet direkt danach auch die Trennungspauschale neu (12-Uhr-Regel an
    Wochenend-An-/Abreisetagen), statt erst auf die nächste manuelle
    "VMA neu berechnen" zu warten – sonst sähe der Reisende nach dem
    Eintragen der Uhrzeit fälschlich weiter den alten Pauschal-Wert.
    """
    form = await request.form()
    uhrzeit = (form.get("tatsaechliche_uhrzeit") or "").strip() or None
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"""SELECT reise_code, datum, ist_halber_satz, trennungspauschale_quelle
                        FROM vma_tage WHERE id={P}""", (vid,))
        row = cur.fetchone()
        g = lambda k,i: row[k] if hasattr(row,'keys') else row[i]
        cur.execute(f"UPDATE vma_tage SET tatsaechliche_uhrzeit={P} WHERE id={P}", (uhrzeit, vid))

        if row and (g("trennungspauschale_quelle",3) or "auto") != "manuell":
            rcode2 = g("reise_code",0)
            tag = _datum_parsen(g("datum",1))
            ist_halb2 = bool(g("ist_halber_satz",2))
            cur.execute(f"SELECT abreise, rueckkehr FROM reisen WHERE code={P}", (rcode2,))
            rr = cur.fetchone()
            gr = lambda k,i: rr[k] if hasattr(rr,'keys') else rr[i]
            abreise_d = _datum_parsen(gr("abreise",0)); rueckkehr_d = _datum_parsen(gr("rueckkehr",1))
            ist_erster = (tag == abreise_d); ist_letzter = (tag == rueckkehr_d)
            neue_trennung = trennungspauschale_berechnen(tag, ist_halb2, ist_erster, ist_letzter, uhrzeit)
            cur.execute(f"UPDATE vma_tage SET trennungspauschale={P} WHERE id={P}", (neue_trennung, vid))

        db.commit(); cur.close(); db.close()
        if row:             # Zeit auch im Portal der Reisenden zeigen (erster Tag = Reisebeginn, letzter = Reiseende)
            tatsaechliche_zeit_uebernehmen(g("reise_code",0), g("datum",1), uhrzeit)
        ziel = request.headers.get("referer") or f"/reise/{code.upper()}"
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.get("/reise/{code}/uebersicht", response_class=HTMLResponse)
def reise_uebersicht_redirect(code: str):
    """Die separate Tages-Übersicht wurde in die Reise-Detailseite integriert
    (Tagesverlauf & VMA) – alte Links/Lesezeichen leiten hierher um."""
    return RedirectResponse(f"/reise/{code.upper()}", status_code=301)


# ── System-Routen ─────────────────────────────────────────────────────────────
@app.post("/beleg/{bid}/kurs")
async def beleg_kurs_speichern(bid: int, request: Request):
    """Speichert Wechselkurs für Auslandsbeleg."""
    form = await request.form()
    try:
        kurs = float(form.get("kurs_eur") or 0) or None
        kurs_datum = (form.get("kurs_datum") or "").strip() or None
        kurs_quelle = (form.get("kurs_quelle") or "").strip() or None
        P = ph()
        db = get_db(); cur = db.cursor()
        # Betrag_eur berechnen
        cur.execute(f"SELECT betrag_brutto FROM belege WHERE id={P}", (bid,))
        r = cur.fetchone()
        roh = (r[0] if isinstance(r,tuple) else r["betrag_brutto"]) if r else None
        brutto = float(roh) if roh is not None else 0     # Belege ohne Betrag (z. B. Quittungen): nur Kurs speichern
        betrag_eur = round(brutto * kurs, 2) if kurs and brutto else None
        cur.execute(f"""UPDATE belege SET
            kurs_eur={P}, betrag_eur={P}, kurs_datum={P}, kurs_quelle={P}
            WHERE id={P}""",
            (kurs, betrag_eur, kurs_datum, kurs_quelle, bid))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)

@app.post("/beleg/{bid}/gesamtbetrag")
async def beleg_gesamtbetrag_speichern(bid: int, request: Request):
    """Speichert den finalen Euro-Betrag (gemäß Abrechnung) und Nebenkosten
    (z.B. Kreditkartengebühr) – hat Vorrang vor dem KI-geschätzten Euro-Betrag."""
    form = await request.form()
    try:
        def parse_num(feld):
            v = (form.get(feld) or "").strip()
            return float(v) if v else None
        betrag_eur_final = parse_num("betrag_eur_final")
        nebenkosten_eur = parse_num("nebenkosten_eur")
        nebenkosten_beschreibung = (form.get("nebenkosten_beschreibung") or "").strip() or None
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"""UPDATE belege SET
            betrag_eur_final={P}, nebenkosten_eur={P}, nebenkosten_beschreibung={P}
            WHERE id={P}""",
            (betrag_eur_final, nebenkosten_eur, nebenkosten_beschreibung, bid))
        auslandsentgelt_neu_berechnen(bid, db)
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/beleg/{bid}", status_code=303)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


def _hotel_namensschluessel(name) -> str:
    """Vergleichsschlüssel für Hotelnamen: 'Hotel Campos Eliseos' == 'CAMPOS ELISEOS Hotel' (v3.66)."""
    import re as _re
    woerter = [w for w in _re.sub(r"[^a-z0-9äöüß]+", " ", str(name or "").lower()).split()
               if w not in ("hotel", "hotels", "the", "und", "and", "resort")]
    return "".join(woerter)


def _hotels_zusammenfuehren(kandidaten: list) -> list:
    """v3.66: Dieselbe Hotelbuchung kann als mehrere Belege vorliegen (Buchungsbestätigung + Rechnung, doppelt hochgeladen).
    Gleiche An- und Abreise UND gleiches Hotel (Name ähnlich oder gleicher Buchungscode) = ein Aufenthalt. Aus allen Belegen wird
    der vollständigste Eintrag gebildet: Zeiten aus dem Beleg gehen vor angenommenen Standardzeiten; Adresse, Koordinaten und
    Buchungscode werden ergänzt. Verschiedene Hotels mit gleichen Daten bleiben getrennt."""
    gruppen = []
    for k in kandidaten:
        ziel = None
        for gr in gruppen:
            e = gr[0]
            if e["ci"] != k["ci"] or e["co"] != k["co"]:
                continue
            ka, kb = e["key"], k["key"]
            gleicher_code = bool(k["code_echt"]) and k["code_echt"] in {x["code_echt"] for x in gr if x["code_echt"]}
            aehnlich = bool(ka and kb) and (ka == kb or (min(len(ka), len(kb)) >= 5 and (ka in kb or kb in ka)))
            if gleicher_code or aehnlich:
                ziel = gr
                break
        if ziel is None:
            gruppen.append([k])
        else:
            ziel.append(k)
    erg = []
    for gr in gruppen:
        haupt = dict(max(gr, key=lambda x: ((not x["ci_ang"]) + (not x["co_ang"]) + bool(x["adresse"]) + bool(x["koord"]),
                                            -gr.index(x))))
        for x in gr:
            if x is haupt:
                continue
            if haupt["ci_ang"] and not x["ci_ang"]:
                haupt["ci_z"], haupt["ci_ang"] = x["ci_z"], False
            if haupt["co_ang"] and not x["co_ang"]:
                haupt["co_z"], haupt["co_ang"] = x["co_z"], False
            if not haupt["adresse"] and x["adresse"]:
                haupt["adresse"] = x["adresse"]
            if not haupt["koord"] and x["koord"]:
                haupt["koord"] = x["koord"]
        echte = list(dict.fromkeys(x["code_echt"] for x in gr if x["code_echt"]))
        sonst = list(dict.fromkeys(x["code"] for x in gr if x["code"]))
        haupt["code"] = ", ".join(echte or sonst)
        erg.append(haupt)
    return erg


def _hotelzeit_abgleichen(art: str, datum, zeit: str, angenommen: bool, h_koord, fahrten) -> tuple:
    """v3.64: Angenommene Hotel-Standardzeit gegen Flug/Bahn/Mietwagen AM HOTELORT abgleichen.
    art: 'ci' (Check-in) oder 'co' (Check-out); fahrten: [(typ, d_ab, ab_zeit, d_an, an_zeit, von_koord, nach_koord)].
    Rückgabe: (Sortierzeit, Anzeigetext oder None). Eine Zeit aus dem Beleg bleibt immer unverändert."""
    if datum is None:
        return zeit, None
    if art == "co":
        abreisen = [f[2] for f in fahrten
                    if f[1] == datum and f[2] and f[0] in ("flug", "bahn", "mietwagen") and ort_passt(f[5], h_koord)]
        return checkout_vor_abreise(zeit, angenommen, abreisen)
    ankuenfte = [f[4] for f in fahrten
                 if f[3] == datum and f[4] and f[0] in ("flug", "bahn") and ort_passt(f[6], h_koord)]
    return checkin_nach_ankunft(zeit, angenommen, ankuenfte)


def _echter_buchungscode(code, ki_json_str=None) -> str:
    """Echte Buchungsnummer eines Belegs. Eine alte interne Mail-Kennung („MAIL:…“, bis v3.67 im Feld Buchungscode)
    zählt nicht; dann gilt, falls vorhanden, der Code aus den gespeicherten KI-Daten."""
    c = str(code or "").strip()
    if not ist_mail_kennung(c):
        return c
    try:
        c2 = str((json.loads(ki_json_str or "{}") or {}).get("buchungscode") or "").strip()
    except Exception:
        c2 = ""
    return "" if ist_mail_kennung(c2) else c2


def reiseplan_daten_laden(reise_code: str):
    """
    Sammelt alle Reiseplan-relevanten Ereignisse für eine Reise – BEWUSST OHNE
    jegliche Preisangaben, nur Zeiten, Buchungsnummern, Adressen und
    Ansprechpartner. Gedacht für den Versand an den Reisenden vor Abreise.
    Gibt {"titel","abreise","rueckkehr","tage": {datum: [ereignis,...]}} zurück,
    oder None wenn die Reise nicht existiert.
    """
    db = get_db(); cur = db.cursor()
    P = ph()
    cur.execute(f"SELECT titel, abreise, rueckkehr FROM reisen WHERE code={P}", (reise_code,))
    r = cur.fetchone()
    if not r:
        cur.close(); db.close()
        return None
    g = lambda row,k,i: row[k] if hasattr(row,'keys') else row[i]
    titel = g(r,"titel",0); abreise = g(r,"abreise",1); rueckkehr = g(r,"rueckkehr",2)

    ereignisse = []  # (datum, sortierzeit, ereignis-dict)

    cur.execute(f"""SELECT transportart, anbieter, buchungscode, rechnungsnummer,
                    ki_json, hotel_name, hotel_adresse, hotel_checkin_datum, hotel_checkin_zeit,
                    hotel_checkout_datum, hotel_checkout_zeit, transportart_freitext,
                    event_datum_von, event_datum_bis, event_ort_von, hotel_lat, hotel_lon,
                    belegart, beleg_gruppe_id
                    FROM belege WHERE reise_code={P}
                    AND transportart IN ('Flug','Bahn','Mietwagen','Hotel','Sonstiges')
                    AND aenderung_status IS NULL ORDER BY id""", (reise_code,))
    beleg_zeilen = cur.fetchall()
    # v3.66: Wie im Tagesablauf der Reise: Eine Buchungsbestätigung, zu der es in derselben Gruppe eine Rechnung/Quittung gibt,
    # ist Duplikat (bei Flug/Bahn/Mietwagen gilt die Bestätigung mit Segmenten als maßgeblich). Hotels werden unten zusammengeführt.
    arten_je_gruppe, gruppen_mit_segmenten = {}, set()
    for b in beleg_zeilen:
        gid = g(b,"beleg_gruppe_id",18)
        if not gid: continue
        arten_je_gruppe.setdefault(gid, set()).add(g(b,"belegart",17) or "")
        if (g(b,"belegart",17) or "") == "Buchungsbestaetigung" and g(b,"transportart",0) in ("Flug","Bahn","Mietwagen") \
                and segmente_aus_ki_json(g(b,"ki_json",4)):
            gruppen_mit_segmenten.add(gid)
    code_je_gruppe = {}
    for b in beleg_zeilen:
        gid = g(b,"beleg_gruppe_id",18)
        c = _echter_buchungscode(g(b,"buchungscode",2), g(b,"ki_json",4))
        if gid and c:
            code_je_gruppe.setdefault(gid, c)
    hotel_kandidaten = []
    for b in beleg_zeilen:
        typ = g(b,"transportart",0); anbieter = g(b,"anbieter",1) or ""
        gid = g(b,"beleg_gruppe_id",18)
        if gid and typ in ("Flug","Bahn","Mietwagen"):
            if gid in gruppen_mit_segmenten:
                if not segmente_aus_ki_json(g(b,"ki_json",4)):
                    continue
            elif (g(b,"belegart",17) or "") == "Buchungsbestaetigung" and arten_je_gruppe.get(gid, set()) & {"Rechnung", "Quittung"}:
                continue
        # v3.68: echter Code des Belegs; fehlt er, der echte Code eines anderen Belegs derselben Gruppe (z. B. Bestätigung + Rechnung)
        buchungscode = (_echter_buchungscode(g(b,"buchungscode",2), g(b,"ki_json",4))
                        or (code_je_gruppe.get(gid) if gid else "") or g(b,"rechnungsnummer",3) or "")
        if typ == "Sonstiges":
            # Allgemeingültig: JEDE "Sonstiges"-Position mit einem echten
            # Datums-ZEITRAUM (von != bis, z.B. Parkplatzreservierung am
            # Flughafen: Einstellen am Abreisetag, Abholen bei Rückkehr) wird
            # wie ein Hotel mit Start-/Ende-Eintrag behandelt – nicht nur
            # Parken speziell, auch andere mehrtägige "Sonstiges"-Belege.
            # Belege mit nur einem Einzeldatum (die meisten Tank-/Maut-/
            # Parkscheine) werden bewusst NICHT aufgenommen, sonst würde der
            # Reiseplan mit lauter Kleinbelegen überladen.
            freitext = g(b,"transportart_freitext",11) or "Sonstiges"
            s_von = _datum_parsen(g(b,"event_datum_von",12))
            s_bis = _datum_parsen(g(b,"event_datum_bis",13))
            s_ort = g(b,"event_ort_von",14) or ""
            if s_von and s_bis and s_von != s_bis:
                ist_park = "park" in freitext.lower()
                ereignisse.append((s_von, "", {
                    "icon": "🅿️" if ist_park else "📌", "typ": "parken" if ist_park else "sonstiges",
                    "titel": f"{freitext}: Beginn" + (f" – {anbieter}" if anbieter else ""),
                    "zeit": "", "sub": s_ort,
                    "extra": f"Buchungsnr.: {buchungscode}" if buchungscode else "", "ist_buchungscode": True}))
                ereignisse.append((s_bis, "", {
                    "icon": "🅿️" if ist_park else "📌", "typ": "parken" if ist_park else "sonstiges",
                    "titel": f"{freitext}: Ende" + (f" – {anbieter}" if anbieter else ""),
                    "zeit": "", "sub": s_ort, "extra": "", "ist_buchungscode": False}))
            continue
        if typ == "Hotel":
            hname = g(b,"hotel_name",5) or anbieter or "Hotel"
            hadresse = g(b,"hotel_adresse",6) or ""
            ci_d = _datum_parsen(g(b,"hotel_checkin_datum",7))
            co_d = _datum_parsen(g(b,"hotel_checkout_datum",9))
            # v3.60: Fehlt die Zeit im Beleg, gilt Check-in 16:00 / Check-out 10:00 (Ortszeit des Hotels),
            # angezeigt als "ab 16:00" / "bis 10:00"; eine Zeit aus dem Beleg steht unverändert da.
            ci_z, ci_ang = hotel_zeit(g(b,"hotel_checkin_zeit",8), HOTEL_CHECKIN_STANDARD)
            co_z, co_ang = hotel_zeit(g(b,"hotel_checkout_zeit",10), HOTEL_CHECKOUT_STANDARD)
            try:
                h_lat, h_lon = g(b,"hotel_lat",15), g(b,"hotel_lon",16)
                h_koord = (float(h_lat), float(h_lon)) if h_lat is not None and h_lon is not None else None
            except (TypeError, ValueError):
                h_koord = None
            hotel_kandidaten.append({
                "name": hname, "key": _hotel_namensschluessel(hname), "adresse": hadresse, "koord": h_koord,
                "ci": ci_d, "co": co_d, "ci_z": ci_z, "ci_ang": ci_ang, "co_z": co_z, "co_ang": co_ang,
                "code": buchungscode, "code_echt": _echter_buchungscode(g(b,"buchungscode",2), g(b,"ki_json",4))})
        else:
            segs = segmente_aus_ki_json(g(b,"ki_json",4))
            icon = {"Flug": "✈", "Bahn": "🚆", "Mietwagen": "🚗"}.get(typ, "📍")
            typ_key = {"Flug": "flug", "Bahn": "bahn", "Mietwagen": "mietwagen"}.get(typ, "sonstiges")
            for s in segs:
                d_ab = _datum_parsen(s.get("abreise_datum"))
                if not d_ab: continue
                von_ort = s.get("von_ort") or s.get("von_iata") or ""
                nach_ort = s.get("nach_ort") or s.get("nach_iata") or ""
                nummer = s.get("transport_nummer") or anbieter
                terminal = s.get("abreise_terminal")
                zeit_txt = f'{s.get("abreise_zeit","")}–{s.get("ankunft_zeit","")}'.strip("–")

                def _k(praefix, s=s):
                    try:
                        return (float(s.get(f"{praefix}_lat")), float(s.get(f"{praefix}_lon")))
                    except (TypeError, ValueError):
                        return None
                ereignisse.append((d_ab, s.get("abreise_zeit") or "", {
                    "icon": icon, "typ": typ_key, "titel": f"{nummer}: {von_ort} → {nach_ort}", "zeit": zeit_txt,
                    "sub": f"Terminal {terminal}" if terminal else "",
                    "extra": f"Buchungsnr.: {buchungscode}" if buchungscode else "", "ist_buchungscode": True,
                    "_fahrt": (typ_key, d_ab, str(s.get("abreise_zeit") or ""),
                               _datum_parsen(s.get("ankunft_datum")) or d_ab, str(s.get("ankunft_zeit") or ""),
                               _k("von"), _k("nach"))}))

    for h in _hotels_zusammenfuehren(hotel_kandidaten):
        if h["ci"]:
            ereignisse.append((h["ci"], h["ci_z"], {
                "icon": "🏨", "typ": "hotel", "titel": f"Check-in: {h['name']}", "zeit": ("ab " if h["ci_ang"] else "") + h["ci_z"],
                "sub": h["adresse"], "extra": f"Buchungsnr.: {h['code']}" if h["code"] else "", "ist_buchungscode": True,
                "_hotel": ("ci", h["ci_ang"], h["koord"])}))
        if h["co"]:
            ereignisse.append((h["co"], h["co_z"], {
                "icon": "🏨", "typ": "hotel", "titel": f"Check-out: {h['name']}", "zeit": ("bis " if h["co_ang"] else "") + h["co_z"],
                "sub": h["adresse"], "extra": "", "ist_buchungscode": False,
                "_hotel": ("co", h["co_ang"], h["koord"])}))

    TERMIN_ICON = {"termin": "🤝", "kundenbesuch": "🤝", "fahrt": "🚕",
                   "mietwagen": "🚗", "hotel": "🏨", "montage": "🔧", "sonstiges": "📌"}
    cur.execute(f"""SELECT datum, uhrzeit_von, uhrzeit_bis, titel, typ, ort, ansprechpartner, telefon, notiz
                    FROM termine WHERE reise_code={P} ORDER BY datum, uhrzeit_von""", (reise_code,))
    for t in cur.fetchall():
        d = _datum_parsen(g(t,"datum",0))
        if not d: continue
        von = g(t,"uhrzeit_von",1) or ""; bis = g(t,"uhrzeit_bis",2) or ""
        titel_t = g(t,"titel",3) or "Termin"; typ_t = g(t,"typ",4) or "termin"
        ort_t = g(t,"ort",5) or ""; ansprech_t = g(t,"ansprechpartner",6) or ""
        tel_t = g(t,"telefon",7) or ""; notiz_t = g(t,"notiz",8) or ""
        sub_parts = [p for p in (ort_t, f"👤 {ansprech_t}" if ansprech_t else "",
                                  f"📞 {tel_t}" if tel_t else "") if p]
        ereignisse.append((d, von, {
            "icon": TERMIN_ICON.get(typ_t, "📌"), "typ": "termin", "titel": titel_t,
            "zeit": f"{von}–{bis}" if von and bis else von,
            # WICHTIG: "extra" ist hier eine NOTIZ, kein Buchungscode – bleibt
            # deshalb auch in der Buchungscode-freien PDF-Variante erhalten.
            "sub": " · ".join(sub_parts), "extra": notiz_t, "ist_buchungscode": False}))
    cur.close(); db.close()

    # v3.64: Angenommene Hotel-Standardzeiten gegen Flug/Bahn/Mietwagen am Hotelort abgleichen:
    # Flug 07:00 -> Check-out davor ("vor 07:00"); Landung 19:00 -> Check-in danach ("ab 19:00").
    # Eine Zeit aus dem Beleg bleibt unverändert; Flüge an anderen Orten ändern nichts.
    fahrten_alle = [e2["_fahrt"] for _d, _sz, e2 in ereignisse if e2.get("_fahrt")]
    neu_liste = []
    for d, sz, ev in ereignisse:
        h = ev.get("_hotel")
        if h:
            art, angenommen, h_koord = h
            sz, anzeige = _hotelzeit_abgleichen(art, d, str(sz or ""), angenommen, h_koord, fahrten_alle)
            if anzeige:
                ev["zeit"] = anzeige
        neu_liste.append((d, sz, ev))
    ereignisse = neu_liste
    for _d, _sz, ev in ereignisse:
        ev.pop("_hotel", None); ev.pop("_fahrt", None)

    # Sortierung nach der Sortierzeit (nicht nach dem Anzeigetext, der bei Hotels "ab 16:00" lautet)
    tage = {}
    for d, sz, ev in ereignisse:
        tage.setdefault(d, []).append((str(sz or ""), ev))
    for d in tage:
        tage[d] = [ev for _sz, ev in sorted(tage[d], key=lambda x: x[0])]
    return {"titel": titel, "abreise": abreise, "rueckkehr": rueckkehr, "tage": tage}


@app.get("/reise/{code}/reiseplan", response_class=HTMLResponse)
def reiseplan_anzeigen(code: str):
    """Reiseplan für den Reisenden – nur Zeiten/Orte/Buchungsnummern, KEINE Preise."""
    rcode = code.upper()
    daten = reiseplan_daten_laden(rcode)
    if not daten:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'))
    wochentage = ["Mo","Di","Mi","Do","Fr","Sa","So"]
    tage_html = ""
    for d in sorted(daten["tage"].keys()):
        datum_txt = f"{wochentage[d.weekday()]} {d.strftime('%d.%m.%Y')}"
        zeilen = ""
        for ev in daten["tage"][d]:
            sub_html = f'<div style="font-size:12px;color:var(--muted);margin-top:2px">{ev["sub"]}</div>' if ev["sub"] else ""
            extra_html = f'<div style="font-size:11px;color:#7c3aed;margin-top:2px">{ev["extra"]}</div>' if ev["extra"] else ""
            zeilen += f"""<div style="display:flex;gap:12px;padding:10px 16px;border-bottom:1px solid var(--border)">
                <div style="width:90px;flex-shrink:0;font-size:13px;font-weight:600;color:var(--muted)">{ev["zeit"] or "–"}</div>
                <div style="flex:1">
                  <div style="font-size:14px"><span style="margin-right:6px">{ev["icon"]}</span>{ev["titel"]}</div>
                  {sub_html}{extra_html}
                </div>
              </div>"""
        tage_html += f"""<div class="card" style="margin-bottom:16px">
          <div class="card-header"><span class="card-title">{datum_txt}</span></div>
          <div>{zeilen}</div>
        </div>"""
    content = f"""
    {_ueberschneidungs_banner_fuer_reise(rcode)}
    <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px">
      <div>
        <h1 class="page-title" style="margin:0">🗺 Reiseplan {rcode}</h1>
        <div style="color:var(--muted);font-size:13px">{daten["titel"]} · {fmt_date(daten["abreise"])} – {fmt_date(daten["rueckkehr"])}</div>
      </div>
      <div style="display:flex;gap:8px;flex-wrap:wrap;justify-content:flex-end">
        <a href="/reise/{rcode}/termin/neu?zurueck=reiseplan" class="btn btn-primary">+ Ereignis</a>
        {_reisemappe_buttons(rcode)}
        <a href="/reise/{rcode}/reiseplan/pdf?ohne_buchungscode=1" class="btn btn-secondary">📄 PDF zum Emailversand</a>
        <a href="/reise/{rcode}/kalender" class="btn btn-secondary">📅 Outlook-Einladungen</a>
        <a href="/reise/{rcode}" class="btn btn-secondary">← Reise</a>
      </div>
    </div>
    <p style="font-size:12px;color:var(--muted);margin-bottom:16px">
      Reine Zeit-/Orts-/Buchungsübersicht ohne Preisangaben – zum Versand an den Reisenden vor Abreise. Die Reisemappe enthält hinten automatisch die PDFs aus Einstellungen › Reise-PDFs (z. B. Krankenversicherung) und die A1-Bescheinigung des Mitarbeiters; die E-Mail-Variante enthält nie Anlagen.
      Über "+ Ereignis" lassen sich Kundenbesuche (mit Adresse/Ansprechpartner/Telefon), Taxifahrten,
      Messebesuche o.ä. manuell ergänzen.</p>
    {tage_html or '<div class="alert alert-warn">Noch keine Flug-/Bahn-/Hotel-/Termindaten vorhanden.</div>'}
    """
    return HTMLResponse(shell(f"Reiseplan {rcode}", content, "reisen"))


# ── Piktogramme für das Reiseplan-PDF (v3.62) ─────────────────────────────────────────────
# Die PDF-Standardschrift kann keine Emojis darstellen. Darum werden die kleinen Symbole als
# Vektorgrafik direkt gezeichnet (Zeichenfläche 10 x 10 Einheiten, einfarbig).

def _pikto_name(ev: dict) -> str:
    """Welches Piktogramm gehört zu einem Ereignis des Reiseplans?"""
    typ = (ev or {}).get("typ")
    if typ == "termin":
        sym = (ev or {}).get("icon") or ""
        if sym in ("🚕", "🚗"): return "auto"
        if sym == "🏨": return "hotel"
        if sym == "🔧": return "zahnrad"
        if sym == "📌": return "pin"
        return "kalender"
    return {"flug": "flug", "bahn": "bahn", "mietwagen": "auto", "hotel": "hotel", "parken": "parken"}.get(typ, "pin")


def _pikto_zeichnen(c, name: str, x: float, y: float, groesse: float, farbe) -> None:
    """Zeichnet das Piktogramm mit linker unterer Ecke (x, y) und Kantenlänge 'groesse' (in Punkt)."""
    import math
    c.saveState()
    c.translate(x, y)
    c.scale(groesse / 10.0, groesse / 10.0)
    c.setFillColor(farbe); c.setStrokeColor(farbe); c.setLineWidth(0.9)

    def weiss(): c.setFillColorRGB(1, 1, 1); c.setStrokeColorRGB(1, 1, 1)
    def farbig(): c.setFillColor(farbe); c.setStrokeColor(farbe)
    def poly(punkte, fill=1, stroke=0):
        p = c.beginPath(); p.moveTo(*punkte[0])
        for q in punkte[1:]: p.lineTo(*q)
        p.close(); c.drawPath(p, fill=fill, stroke=stroke)

    if name == "flug":
        c.translate(5, 5); c.rotate(45); c.translate(-5, -5)
        poly([(5, 10), (5.8, 8.6), (5.8, 6.2), (10, 3.6), (10, 2.4), (5.8, 4), (5.8, 1.8), (7.2, 0.8), (7.2, 0),
              (5, 0.6), (2.8, 0), (2.8, 0.8), (4.2, 1.8), (4.2, 4), (0, 2.4), (0, 3.6), (4.2, 6.2), (4.2, 8.6)])
    elif name == "bahn":
        c.roundRect(2, 2.6, 6, 7.4, 1.3, stroke=0, fill=1)
        weiss(); c.rect(3.1, 6.3, 3.8, 2.5, stroke=0, fill=1)
        c.circle(3.9, 4.1, 0.65, stroke=0, fill=1); c.circle(6.1, 4.1, 0.65, stroke=0, fill=1)
        farbig(); c.setLineWidth(1.1)
        c.line(3.2, 2.6, 2.0, 0.2); c.line(6.8, 2.6, 8.0, 0.2); c.line(1.2, 0.2, 8.8, 0.2)
    elif name == "auto":
        c.roundRect(0, 2.4, 10, 3.3, 1.0, stroke=0, fill=1)
        poly([(2.1, 5.5), (3.5, 8.6), (6.9, 8.6), (8.3, 5.5)])
        weiss(); poly([(3.0, 5.9), (3.9, 7.9), (5.1, 7.9), (5.1, 5.9)]); poly([(5.6, 5.9), (5.6, 7.9), (6.6, 7.9), (7.4, 5.9)])
        c.setLineWidth(0.9)
        c.circle(2.7, 2.4, 1.75, stroke=1, fill=0); c.circle(7.3, 2.4, 1.75, stroke=1, fill=0)
        farbig(); c.circle(2.7, 2.4, 1.35, stroke=0, fill=1); c.circle(7.3, 2.4, 1.35, stroke=0, fill=1)
    elif name == "hotel":
        c.rect(1.5, 0, 7, 10, stroke=0, fill=1)
        weiss()
        for fx in (2.8, 5.6):
            for fy in (6.6, 4.2):
                c.rect(fx, fy, 1.6, 1.6, stroke=0, fill=1)
        c.rect(4.2, 0, 1.6, 2.6, stroke=0, fill=1)
    elif name == "parken":
        c.roundRect(0.3, 0.3, 9.4, 9.4, 1.8, stroke=0, fill=1)
        weiss(); c.setFont("Helvetica-Bold", 8.6); c.drawCentredString(5, 2.2, "P")
    elif name == "kalender":
        c.roundRect(0.8, 0.3, 8.4, 8.4, 1.0, stroke=1, fill=0)
        c.rect(0.8, 6.3, 8.4, 2.4, stroke=0, fill=1)
        c.setLineWidth(1.1); c.line(3, 7.6, 3, 10); c.line(7, 7.6, 7, 10)
        for fx in (2.2, 4.3, 6.4):
            for fy in (1.6, 3.7):
                c.rect(fx, fy, 1.4, 1.4, stroke=0, fill=1)
    elif name == "zahnrad":
        c.translate(5, 5)
        for i in range(8):
            c.saveState(); c.rotate(i * 45); c.rect(-0.9, 3.2, 1.8, 1.8, stroke=0, fill=1); c.restoreState()
        c.circle(0, 0, 3.6, stroke=0, fill=1)
        weiss(); c.circle(0, 0, 1.4, stroke=0, fill=1)
    else:   # pin (Ort / Sonstiges)
        c.circle(5, 6.4, 3.4, stroke=0, fill=1)
        poly([(1.9, 5.2), (5, 0), (8.1, 5.2)])
        weiss(); c.circle(5, 6.4, 1.3, stroke=0, fill=1)
    c.restoreState()


def _reiseplan_pdf_bauen(rcode: str, daten: dict, ohne_buchungscode: bool, qr_links=None) -> bytes:
    """
    Baut das Reiseplan-PDF (Layout „Zeitleiste“, v3.61). Zwei Varianten über ohne_buchungscode:
    - False: für den Reisenden selbst, mit allen Buchungscodes.
    - True: identischer Inhalt, aber ohne Buchungscodes – z.B. zum Weitergeben an Kunden/Dritte.
    Aufbau: je Tag ein dezentes hellblaues Band, darunter die Ereignisse mit Uhrzeit links, einer
    Zeitleiste (Linie mit Punkt) und einem kleinen Piktogramm vor dem Titel. Der Typ (FLUG, HOTEL …)
    steht als kleiner grauer Text hinter dem Titel.
    Kopf: Reisecode, Titel, Zeitraum und (wenn vorhanden) das Logo oben rechts; Fuß: Stand und Seitenzahl.
    qr_links (v3.64): [{titel, url}] – nur für die Reisemappe. Ans Ende kommt je Dokument ein QR-Code mit dem dauerhaften
    Portal-Link (z. B. die Weltpolice), statt das ganze Dokument zu drucken.
    """
    from reportlab.lib.pagesizes import A4
    from reportlab.platypus import (BaseDocTemplate, PageTemplate, Frame, Paragraph, Spacer, Table,
                                    TableStyle, KeepTogether, Flowable, Image)
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.lib import colors
    from reportlab.lib.utils import ImageReader

    TXT = colors.HexColor("#1f2937"); GRAU = colors.HexColor("#6b7280")
    LINIE = colors.HexColor("#d1d5db"); BAND = colors.HexColor("#e3ebf7"); AKZ = colors.HexColor("#0f2d6e")

    def esc(s):
        return (str(s) if s is not None else "").replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

    def pdf_text(s):
        """Emojis (👤 📞 🏨 …) kann die PDF-Standardschrift nicht darstellen (würden als Kästchen erscheinen):
        Ansprechpartner/Telefon werden zu Klartext, alle übrigen Emojis entfallen. Die HTML-Ansicht behält sie."""
        t = str(s or "").replace("👤 ", "").replace("👤", "").replace("📞 ", "Tel. ").replace("📞", "Tel. ")
        t = "".join(ch for ch in t if not (0x1F000 <= ord(ch) <= 0x1FFFF or ord(ch) in (0xFE0F, 0x200D)))
        return " ".join(t.split())

    PDF_TYP_LABEL = {
        "flug": "FLUG", "bahn": "BAHN", "mietwagen": "MIETWAGEN",
        "hotel": "HOTEL", "termin": "TERMIN", "parken": "PARKEN", "sonstiges": "SONSTIGES",
    }
    wochentage = ["Montag","Dienstag","Mittwoch","Donnerstag","Freitag","Samstag","Sonntag"]

    def stil(name, **kw):
        basis = dict(fontName="Helvetica", fontSize=9, leading=11.5, textColor=TXT)
        basis.update(kw)
        return ParagraphStyle(name, **basis)

    s_titel = stil("RpTitel", fontName="Helvetica-Bold", fontSize=17, leading=20, textColor=AKZ)
    s_kopf = stil("RpKopf", fontSize=9.5, textColor=GRAU)
    s_tag = stil("RpTag", fontName="Helvetica-Bold", fontSize=10, leading=12, textColor=AKZ)
    s_zeit = stil("RpZeit", fontName="Helvetica-Bold", fontSize=8.8, alignment=2)
    s_ev = stil("RpEv", fontName="Helvetica-Bold", fontSize=9.2)
    s_sub = stil("RpSub", fontSize=8, leading=10, textColor=GRAU)

    class Zeile(Flowable):
        """Eine Ereigniszeile: Uhrzeit links, Zeitleiste (Linie + Punkt), Titel und Details rechts."""
        def __init__(self, ev, erste, letzte):
            super().__init__()
            self.erste, self.letzte = erste, letzte
            self.pikto = _pikto_name(ev)
            self.zeit = Paragraph(esc(pdf_text(ev.get("zeit"))), s_zeit)
            label = PDF_TYP_LABEL.get(ev.get("typ"), "SONSTIGES")
            self.titel = Paragraph(esc(pdf_text(ev.get("titel"))) + '&nbsp;&nbsp;<font size="7" color="#6b7280">%s</font>' % label, s_ev)
            teile = [esc(pdf_text(ev.get("sub")))]
            # Buchungscode nur zeigen, wenn NICHT die buchungscode-freie Variante gewählt ist UND dieses
            # "extra"-Feld tatsächlich ein Buchungscode ist (bei Terminen ist "extra" nur eine Notiz).
            if ev.get("extra") and not (ohne_buchungscode and ev.get("ist_buchungscode")):
                teile.append(esc(pdf_text(ev.get("extra"))))
            zeile = " · ".join(t for t in teile if t)
            self.sub = Paragraph(zeile, s_sub) if zeile else None

        def wrap(self, aw, ah):
            self.w = aw
            tw = aw - 43 * mm
            self.h1 = self.titel.wrap(tw, ah)[1]
            self.h2 = self.sub.wrap(tw, ah)[1] if self.sub else 0
            self.zeit.wrap(22 * mm, ah)
            self.height = self.h1 + self.h2 + 7
            return aw, self.height

        def draw(self):
            c = self.canv; x = 27 * mm; h = self.height
            c.setStrokeColor(LINIE); c.setLineWidth(1)
            c.line(x, h - 8.5 if self.letzte else 0, x, h - 8.5 if self.erste else h)
            c.setFillColor(AKZ); c.setStrokeColor(colors.white); c.setLineWidth(1.5)
            c.circle(x, h - 8.5, 2.2, stroke=1, fill=1)
            self.zeit.drawOn(c, 0, h - 3.5 - self.zeit.height + 0.5)
            _pikto_zeichnen(c, self.pikto, 34 * mm, h - 3.5 - 9.6, 9.6, AKZ)
            self.titel.drawOn(c, 43 * mm, h - 3.5 - self.h1)
            if self.sub:
                self.sub.drawOn(c, 43 * mm, h - 3.5 - self.h1 - self.h2)

    stand = datetime.now(zeitzone.land_zone("DE")).strftime("%d.%m.%Y")

    def fuss(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5); canvas.setFillColor(GRAU)
        canvas.drawString(15 * mm, 9 * mm, f"Reiseplan {rcode} · Stand {stand}")
        canvas.drawRightString(195 * mm, 9 * mm, f"Seite {doc.page}")
        canvas.restoreState()

    buf = io.BytesIO()
    doc = BaseDocTemplate(buf, pagesize=A4, leftMargin=15 * mm, rightMargin=15 * mm, topMargin=14 * mm, bottomMargin=16 * mm)
    doc.addPageTemplates([PageTemplate(id="rp", onPage=fuss, frames=[
        Frame(15 * mm, 16 * mm, 180 * mm, 267 * mm, leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)])])

    kopf_links = [Paragraph(f"Reiseplan {esc(rcode)}", s_titel),
                  Paragraph(esc(pdf_text(daten["titel"])) + f" · {fmt_date(daten['abreise'])} – {fmt_date(daten['rueckkehr'])}", s_kopf)]
    # Logo oben rechts (dieselbe Datei wie im übrigen Programm); fehlt sie, bleibt der Kopf ohne Logo.
    logo = None
    for kandidat in (os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "logo3.png"),
                     os.path.join("static", "logo3.png")):
        if os.path.exists(kandidat):
            try:
                iw, ih = ImageReader(kandidat).getSize()
                hoehe = 11 * mm; breite = min(hoehe * iw / float(ih), 42 * mm); hoehe = breite * ih / float(iw)
                logo = Image(kandidat, width=breite, height=hoehe, mask="auto")
                logo.hAlign = "RIGHT"
                logo_breite = breite
            except Exception:
                logo = None
            break
    if logo is not None:
        kopf = Table([[kopf_links, logo]], colWidths=[180 * mm - logo_breite - 4 * mm, logo_breite + 4 * mm])
        kopf.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"), ("ALIGN", (1, 0), (1, 0), "RIGHT"),
                                  ("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                                  ("TOPPADDING", (0, 0), (-1, -1), 0), ("BOTTOMPADDING", (0, 0), (-1, -1), 0)]))
        story = [kopf, Spacer(1, 3 * mm)]
    else:
        story = kopf_links + [Spacer(1, 3 * mm)]

    for d in sorted(daten["tage"].keys()):
        band = Table([[Paragraph(f'{wochentage[d.weekday()]}, {d.strftime("%d.%m.%Y")}', s_tag)]], colWidths=[180 * mm])
        band.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, -1), BAND),
            ("TOPPADDING", (0, 0), (-1, -1), 3.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 3.5), ("LEFTPADDING", (0, 0), (-1, -1), 6)]))
        evs = daten["tage"][d]
        zeilen = [Zeile(ev, i == 0, i == len(evs) - 1) for i, ev in enumerate(evs)]
        # Tagesband bleibt nie allein am Seitenende: es wandert mit dem ersten Ereignis zusammen.
        story.append(KeepTogether([band, Spacer(1, 1.5 * mm)] + zeilen[:1]))
        story.extend(zeilen[1:])
        story.append(Spacer(1, 4 * mm))

    if qr_links:
        try:
            from reportlab.graphics.barcode.qr import QrCodeWidget
            from reportlab.graphics.shapes import Drawing
            band = Table([[Paragraph("Dokumente jederzeit abrufbar", s_tag)]], colWidths=[180 * mm])
            band.setStyle(TableStyle([
                ("BACKGROUND", (0, 0), (-1, -1), BAND),
                ("TOPPADDING", (0, 0), (-1, -1), 3.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 3.5), ("LEFTPADDING", (0, 0), (-1, -1), 6)]))
            bloecke = [band, Spacer(1, 2 * mm)]
            for q in qr_links:
                w = QrCodeWidget(q["url"], barLevel="M")
                x0, y0, x1, y1 = w.getBounds()
                kante = 30 * mm
                zeichnung = Drawing(kante, kante, transform=[kante / (x1 - x0), 0, 0, kante / (y1 - y0), 0, 0])
                zeichnung.add(w)
                texte = [Paragraph("<b>%s</b>" % esc(pdf_text(q["titel"])), s_ev),
                         Spacer(1, 1 * mm),
                         Paragraph("QR-Code mit der Handykamera scannen: Das Dokument öffnet sich sofort und ist jederzeit abrufbar "
                                   "(auch unterwegs und ohne Anmeldung).", s_sub),
                         Spacer(1, 1 * mm),
                         Paragraph(esc(q["url"]), s_sub)]
                zeile_qr = Table([[zeichnung, texte]], colWidths=[34 * mm, 146 * mm])
                zeile_qr.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                                              ("LEFTPADDING", (0, 0), (-1, -1), 6), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                                              ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2)]))
                bloecke.append(zeile_qr)
                bloecke.append(Spacer(1, 3 * mm))
            story.append(KeepTogether(bloecke))
        except Exception as ex:
            print(f"[Reiseplan] QR-Code nicht gedruckt: {ex}")

    doc.build(story)
    return buf.getvalue()


# ── A1-Bescheinigung und Reisemappe mit Anlagen (v3.41) ──────────────────────────────────

def _reisende_kn(rcode: str) -> list:
    """[(kuerzel, klarname)] der Reisenden einer Reise."""
    erg = []
    for r in reisende_der_reise(rcode):
        erg.append((r[0] if isinstance(r, tuple) else r["kuerzel"], r[1] if isinstance(r, tuple) else r["klarname"]))
    return erg


def _reisemappe_mit_anlagen(rcode: str, daten: dict, pdf_bytes: bytes, kuerzel: str = "", ohne_ids=()) -> tuple:
    """
    Hängt an die Reisemappe (Reiseplan-PDF) hinten die Reise-PDFs aus den Einstellungen (z. B. Krankenversicherung)
    und die A1-Bescheinigung des Mitarbeiters an. Nur für die Reisemappe, nie für die E-Mail-Variante.
    Hat die Reise genau einen Reisenden, gilt er automatisch. Bei mehreren Reisenden ohne Auswahl
    kommen nur die Dokumente „für alle Mitarbeiter“ dazu.
    Rückgabe: (pdf_bytes, gewähltes_kuerzel). Ein Fehler hier darf die Reisemappe nie verhindern.
    """
    try:
        reisende = _reisende_kn(rcode)
        gueltig = {k.upper(): k for k, _n in reisende}
        k = gueltig.get((kuerzel or "").strip().upper(), "")
        if not k and len(reisende) == 1:
            k = reisende[0][0]
        anlagen = mod_reisepdf.anhaenge_fuer(k or None, ohne_ids)   # ohne_ids: stehen als QR-Code im Reiseplan
        if k:
            st = mod_a1.a1_status(rcode, reisende_der_reise(rcode))
            person = next((x for x in st["personen"] if x["kuerzel"] == k), None)
            if st["noetig"] and person:
                if person["beleg"]:
                    anlagen.append(mod_reisepdf.a1_anlage(person["beleg"]["id"], f"A1-Bescheinigung ({person['klarname']})"))
                elif person["status"] == "fehlt":
                    anlagen.append({"titel": "A1-Bescheinigung", "bytes": None, "fehler": "liegt noch nicht vor"})
            try:                       # Visa-Kopien für Länder dieser Reise (v3.44) – ein Fehler hier stoppt nichts
                anlagen += mod_visa.anlagen_fuer(rcode, k, dict(reisende).get(k, ""))
            except Exception as ex:
                print(f"[Reisemappe] Visa nicht angehängt: {ex}")
        neu, _probleme = mod_reisepdf.mappe_zusammenbauen(
            pdf_bytes, anlagen, kopf=f"Reise {rcode} – {daten.get('titel') or ''}")
        return neu, k
    except Exception as ex:
        print(f"[Reisemappe] Anlagen nicht angehängt: {ex}")
        return pdf_bytes, kuerzel


def _reisemappe_buttons(rcode: str) -> str:
    """Knöpfe für die Reisemappe: bei mehreren Reisenden je Mitarbeiter ein eigenes PDF (mit seinen Anlagen)."""
    try:
        reisende = _reisende_kn(rcode)
    except Exception:
        reisende = []
    if len(reisende) <= 1:
        return f'<a href="/reise/{rcode}/reiseplan/pdf" class="btn btn-secondary">📄 PDF für Reisemappe Mitarbeiter</a>'
    return "".join(f'<a href="/reise/{rcode}/reiseplan/pdf?kuerzel={_bw_e(k)}" class="btn btn-secondary">'
                   f'📄 Reisemappe {_bw_e(n)}</a>' for k, n in reisende)


def a1_karte_html(rcode: str, request: Request) -> str:
    """Karte „A1-Bescheinigung“ an der Reise: Status je Reisendem, Hochladen, Zuordnen, „nicht nötig“."""
    try:
        reisende = reisende_der_reise(rcode)
        st = mod_a1.a1_status(rcode, reisende)
    except Exception as ex:
        print(f"[A1] Karte nicht aufgebaut: {ex}")
        return ""
    hat_a1 = any(p["beleg"] for p in st["personen"]) or st["nicht_zugeordnet"]
    if not st["noetig"] and not hat_a1:
        return ""
    org = ist_organisator(request)
    leise = "font-size:11px;color:var(--muted)"
    kn = [(p["kuerzel"], p["klarname"]) for p in st["personen"]]

    def upload_form(kuerzel: str, text: str) -> str:
        return (f'<form method="post" action="/reise/{rcode}/a1/upload" enctype="multipart/form-data" '
                f'style="display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin:4px 0 0">'
                f'<input type="hidden" name="kuerzel" value="{_bw_e(kuerzel)}">'
                f'<input type="file" name="datei" accept=".pdf,image/*" required style="font-size:12px;max-width:230px">'
                f'<button type="submit" class="btn btn-primary btn-sm">{text}</button></form>')

    zeilen = ""
    for p in st["personen"]:
        b = p["beleg"]
        if p["status"] == "ok":
            gueltig = f" · gültig {fmt_date(b['von'])} – {fmt_date(b['bis'])}" if b["von"] and b["bis"] else ""
            status = (f'<span style="color:#15803d;font-weight:600">✅ A1 vorhanden</span>{gueltig} · '
                      f'<a href="/beleg/{b["id"]}" style="color:var(--blue)">Beleg #{b["id"]}</a>')
            aktion = f'<details><summary style="{leise};cursor:pointer">andere A1 hochladen</summary>{upload_form(p["kuerzel"], "🛂 Hochladen")}</details>'
        elif p["status"] == "pruefen":
            status = (f'<span style="color:#b45309;font-weight:600">⚠ A1 prüfen</span> · {_bw_e(p["hinweis"])} · '
                      f'<a href="/beleg/{b["id"]}" style="color:var(--blue)">Beleg #{b["id"]}</a>')
            aktion = f'<details><summary style="{leise};cursor:pointer">neue A1 hochladen</summary>{upload_form(p["kuerzel"], "🛂 Hochladen")}</details>'
        elif p["status"] == "befreit":
            grund = f" ({_bw_e(p['hinweis'])})" if p["hinweis"] else ""
            status = f'<span style="color:var(--muted)">➖ A1 nicht nötig{grund}</span>'
            aktion = ""
            if org:
                aktion = (f'<form method="post" action="/reise/{rcode}/a1/befreiung" style="margin:4px 0 0">'
                          f'<input type="hidden" name="kuerzel" value="{_bw_e(p["kuerzel"])}">'
                          f'<input type="hidden" name="aktion" value="aufheben">'
                          f'<button type="submit" class="btn btn-secondary btn-sm">A1 doch erforderlich</button></form>')
        else:
            status = '<span style="color:#b91c1c;font-weight:600">❌ A1 fehlt noch</span>'
            aktion = upload_form(p["kuerzel"], "🛂 A1 hochladen")
            if org and st["noetig"]:
                aktion += (f'<form method="post" action="/reise/{rcode}/a1/befreiung" '
                           f'style="display:flex;gap:6px;align-items:center;margin:6px 0 0">'
                           f'<input type="hidden" name="kuerzel" value="{_bw_e(p["kuerzel"])}">'
                           f'<input type="hidden" name="aktion" value="setzen">'
                           f'<input type="text" name="grund" placeholder="Grund, z. B. Mitarbeiter wohnt in der Schweiz" '
                           f'style="font-size:12px;flex:1;min-width:160px;max-width:300px">'
                           f'<button type="submit" class="btn btn-secondary btn-sm">nicht nötig</button></form>')
        zeilen += (f'<div style="padding:8px 0;border-bottom:1px solid var(--border)">'
                   f'<div><b>{_bw_e(p["kuerzel"])}</b> – {_bw_e(p["klarname"])}</div>'
                   f'<div style="font-size:13px;margin-top:2px">{status}</div>{aktion}</div>')
    if not st["personen"]:
        zeilen = f'<div style="{leise}">Dieser Reise ist noch kein Reisender zugeordnet.</div>'

    lose = ""
    for b in st["nicht_zugeordnet"]:
        opts = "".join(f'<option value="{_bw_e(k)}">{_bw_e(n)}</option>' for k, n in kn)
        name_im_doc = _bw_e(b["reisender"]) if b["reisender"] else "Name nicht erkannt"
        lose += (f'<form method="post" action="/reise/{rcode}/a1/zuordnen" '
                 f'style="display:flex;gap:6px;align-items:center;flex-wrap:wrap;padding:6px 0">'
                 f'<span style="font-size:13px">🛂 <a href="/beleg/{b["id"]}" style="color:var(--blue)">Beleg #{b["id"]}</a>'
                 f' · {name_im_doc} – gehört zu:</span>'
                 f'<input type="hidden" name="beleg_id" value="{b["id"]}">'
                 f'<select name="kuerzel" style="font-size:12px;max-width:260px">{opts}</select>'
                 f'<button type="submit" class="btn btn-secondary btn-sm">Zuordnen</button></form>') if kn else ""
    if lose:
        lose = (f'<div style="margin-top:10px;padding:8px 10px;background:#fef3c7;border-radius:6px">'
                f'<div style="font-size:12px;color:#92400e;margin-bottom:4px">A1 ohne passenden Reisenden – bitte zuordnen:</div>{lose}</div>')

    if st["noetig"]:
        intro = (f'Reise nach <b>{mod_a1.laender_text(st["laender"])}</b>: Jeder Reisende muss eine A1-Bescheinigung '
                 f'mitführen. Sie kommt automatisch in die Reisemappe des Mitarbeiters. Die Datei kann hier hochgeladen '
                 f'oder per Mail mit <b>{_bw_e(rcode)}</b> im Betreff gesendet werden – sie wird als A1 erkannt.')
    else:
        intro = 'Für die Länder dieser Reise ist keine A1 nötig; vorhandene Bescheinigungen sind hier aufgeführt.'
    return (f'<div class="card" id="a1" style="margin-top:16px">'
            f'<div class="card-header"><span class="card-title">🛂 A1-Bescheinigung</span></div>'
            f'<div class="card-body"><p style="{leise};margin-bottom:8px">{intro}</p>{zeilen}{lose}</div></div>')


def _a1_zurueck(rcode: str) -> RedirectResponse:
    return RedirectResponse(f"/reise/{rcode}#a1", status_code=303)


@app.post("/reise/{code}/a1/upload")
async def reise_a1_upload(code: str, request: Request, datei: UploadFile = File(...), kuerzel: str = Form("")):
    """A1-Bescheinigung für einen Reisenden hochladen: wird als Beleg „A1-Bescheinigung“ abgelegt."""
    rcode = code.upper()
    try:
        daten_b = await datei.read()
        if not daten_b:
            raise ValueError("Die Datei ist leer.")
        k = (kuerzel or "").strip()
        if k not in {x for x, _n in _reisende_kn(rcode)}:
            k = ""
        result = await beleg_verarbeiten(daten_b, datei.filename or "A1.pdf", rcode,
                                         datei.content_type or "application/octet-stream",
                                         dokumentart=mod_a1.BELEGART, a1_kuerzel=k or None)
        if result.get("duplikat"):
            mod_a1.bestehende_zuordnen(result["beleg_id"], rcode, k or None)
        return _a1_zurueck(rcode)
    except Exception as e:
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err"><b>A1 konnte nicht gespeichert werden:</b> {_bw_e(str(e))}</div>'
            f'<a href="/reise/{rcode}#a1" class="btn btn-secondary">Zurück zur Reise</a>'), status_code=500)


@app.post("/reise/{code}/a1/zuordnen")
async def reise_a1_zuordnen(code: str, request: Request, beleg_id: int = Form(...), kuerzel: str = Form("")):
    """Eine erkannte A1 einem Reisenden dieser Reise fest zuordnen."""
    rcode = code.upper()
    kn = dict(_reisende_kn(rcode))
    if kuerzel not in kn or beleg_id not in {b["id"] for b in mod_a1.a1_belege(rcode)}:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Zuordnung nicht möglich: '
            'Beleg oder Mitarbeiter gehört nicht zu dieser Reise.</div>'
            f'<a href="/reise/{rcode}#a1" class="btn btn-secondary">Zurück zur Reise</a>'), status_code=400)
    mod_a1.a1_zuordnen(beleg_id, kuerzel, kn[kuerzel])
    return _a1_zurueck(rcode)


@app.post("/reise/{code}/a1/befreiung")
async def reise_a1_befreiung(code: str, request: Request, kuerzel: str = Form(""), aktion: str = Form("setzen"),
                             grund: str = Form("")):
    """Organisator: „A1 nicht nötig“ für einen Reisenden dieser Reise merken oder wieder aufheben."""
    rcode = code.upper()
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen das ändern.</div>'), status_code=403)
    if kuerzel in dict(_reisende_kn(rcode)):
        if aktion == "aufheben":
            mod_a1.befreiung_loeschen(rcode, kuerzel)
        else:
            mod_a1.befreiung_setzen(rcode, kuerzel, grund)
    return _a1_zurueck(rcode)


@app.get("/reise/{code}/reiseplan/pdf")
def reiseplan_pdf(request: Request, code: str, ohne_buchungscode: bool = False, kuerzel: str = "", anlagen: int = 1):
    """
    Reiseplan als PDF. Zwei Varianten über den Query-Parameter:
    - /reise/{code}/reiseplan/pdf  -> für den Reisenden, mit Buchungscodes
    - /reise/{code}/reiseplan/pdf?ohne_buchungscode=1 -> identisch, aber ohne
      Buchungscodes (z.B. zum Weitergeben an Kunden/Dritte); nie mit Anlagen
    Die Reisemappe (erste Variante) bekommt hinten die Reise-PDFs aus den Einstellungen und die A1-Bescheinigung
    des Mitarbeiters (?kuerzel=XY bei mehreren Reisenden; ?anlagen=0 schaltet die Anlagen ab).
    v3.64: Dokumente, die in den Einstellungen als „nur QR-Code“ markiert sind (z. B. die Weltpolice), werden nicht
    angehängt; am Ende des Reiseplans steht stattdessen ein QR-Code mit dem dauerhaften Portal-Link. Nur Reisemappe.
    """
    rcode = code.upper()
    daten = reiseplan_daten_laden(rcode)
    if not daten:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>'))
    try:
        qr = []
        if not ohne_buchungscode:
            try:
                qr = mod_reisepdf.qr_eintraege(basis_url(str(request.base_url)))
            except Exception as ex:
                print(f"[Reiseplan] QR-Links nicht ermittelt: {ex}")
        pdf_bytes = _reiseplan_pdf_bauen(rcode, daten, ohne_buchungscode, qr)
        from fastapi.responses import Response
        zusatz = ""
        if not ohne_buchungscode and anlagen:
            pdf_bytes, k_gewaehlt = _reisemappe_mit_anlagen(rcode, daten, pdf_bytes, kuerzel, {q["id"] for q in qr})
            zusatz = ("_" + re.sub(r"[^A-Za-z0-9]", "", k_gewaehlt)) if k_gewaehlt else ""
        dateiname = f"Reiseplan_{rcode}" + ("_Emailversand" if ohne_buchungscode else "_Reisemappe" + zusatz) + ".pdf"
        return Response(content=pdf_bytes, media_type="application/pdf",
                        headers={"Content-Disposition": f"inline; filename={dateiname}"})
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:800]}</pre>'))


@app.get("/reise/{code}/abschluss", response_class=HTMLResponse)
def reise_abschluss(code: str):
    """
    Abschluss-Übersicht einer Reise:
    - VMA-Tabelle komplett
    - Kostenaufstellung (nur Rechnungen/Quittungen)
    - Hinweise bei fehlenden Rechnungen
    - Wechselkurs-Status
    """
    rcode = code.upper()
    try:
        db = get_db(); cur = db.cursor()
        P = ph()

        cur.execute(f"""SELECT code,titel,abreise,rueckkehr,notiz
            FROM reisen WHERE code={P}""", (rcode,))
        r = cur.fetchone()
        if not r:
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler",
                '<div class="alert alert-err">Reise nicht gefunden</div>'))
        def g(row,k,i): return row[k] if hasattr(row,'keys') else row[i]
        titel=g(r,"titel",1); ab=g(r,"abreise",2); zu=g(r,"rueckkehr",3)

        # Mitarbeiter
        cur.execute(f"""SELECT m.kuerzel, m.klarname FROM mitarbeiter m
            JOIN reise_mitarbeiter rm ON rm.kuerzel=m.kuerzel
            WHERE rm.reise_code={P} ORDER BY m.klarname""", (rcode,))
        ma_rows = cur.fetchall()

        # VMA-Tage
        cur.execute(f"""SELECT datum,land_code,land_name,vma_satz_voll,vma_satz_halb,
            ist_halber_satz,fruehstueck,mittagessen,abendessen,vma_brutto,vma_netto,
            trennungspauschale,tatsaechliche_uhrzeit
            FROM vma_tage WHERE reise_code={P} ORDER BY datum""", (rcode,))
        vma_rows = cur.fetchall()

        # Tatsächliche Reisezeit: Uhrzeit vom ersten bzw. letzten Reisetag
        antritt_zeit = g(vma_rows[0],"tatsaechliche_uhrzeit",12) if vma_rows else None
        ende_zeit = g(vma_rows[-1],"tatsaechliche_uhrzeit",12) if vma_rows else None

        # Reise-/Arbeitszeiten je Person und Tag (vom Reisenden im Portal erfasst)
        cur.execute(f"""SELECT kuerzel, datum, reise_beginn, reise_ende, arbeit_beginn, arbeit_ende,
            reise_beginn_zone, reise_ende_zone, arbeit_beginn_zone, arbeit_ende_zone, land_code,
            reise_pause_min, arbeit_pause_min
            FROM reisetage_person WHERE reise_code={P} ORDER BY kuerzel, datum""", (rcode,))
        zeiten_rows = cur.fetchall()

        # Gefahrene Kilometer mit Firmen-/Privat-Pkw (vom Reisenden im Portal erfasst)
        cur.execute(f"""SELECT kuerzel, datum, kennzeichen, km
            FROM kilometer_fahrten WHERE reise_code={P} ORDER BY kuerzel, datum""", (rcode,))
        km_rows = cur.fetchall()

        # Alle Belege
        cur.execute(f"""SELECT id,belegart,transportart,transportart_freitext,
            anbieter,rechnungsnummer,belegdatum,
            betrag_brutto,betrag_netto,betrag_mwst,waehrung,
            land_beleg,betrag_eur,kurs_eur,kurs_datum,kurs_quelle,
            s3_original,status,beleg_gruppe_id,betrag_eur_final,nebenkosten_eur,
            nebenkosten_beschreibung,geprueft,kreditkarte_auslandsentgelt_eur,zahlungsart
            FROM belege WHERE reise_code={P} AND (belegart IS NULL OR belegart <> 'A1Bescheinigung')
            ORDER BY belegdatum NULLS LAST, id""", (rcode,))
        belege = cur.fetchall()
        cur.close(); db.close()
        try:   # Bewirtung mit Teilbetrag (z. B. 70 von 520 EUR auf einer Hotelrechnung): getrennt ausweisen
            _db_t = get_db()
            try:
                teil_map = bw.teilbetraege_der_reise(_db_t, rcode)
                zusatz_info = bw.zusatzbelege_der_reise(_db_t, rcode)
            finally:
                _db_t.close()
        except Exception:
            teil_map, zusatz_info = {}, {}
        zusatz_nach_haupt = {}       # Zusatzbelege hängen am Originalbeleg (Hinweis in dessen Zeile)
        for _zi in zusatz_info.values():
            if _zi["status"] == "bestaetigt" and _zi["haupt"]:
                zusatz_nach_haupt.setdefault(_zi["haupt"], []).append(_zi)

        # VMA berechnen
        vma_total_netto = sum(float(g(v,"vma_netto",10) or 0) for v in vma_rows)
        trennung_total = sum(float(g(v,"trennungspauschale",11) or 0) for v in vma_rows)

        # Belege kategorisieren – die Regeln stehen in mod_belegdeckung (Buchung x gegen Rechnungen x1 + x2):
        #   rechnungen    endgültige Belege (Rechnung, Quittung, Tankbeleg ...) – zählen immer
        #   vorlaeufig    Buchungsbestätigung mit Betrag, aber ohne Rechnung/Quittung – zählt vorläufig voll mit
        #   bestaetigung  Buchungsbestätigung ohne Betrag und ohne Rechnung – fehlt in der Summe
        #   rest_zeilen   Rechnungen decken eine Buchung nur teilweise – der offene Rest zählt vorläufig mit
        #   kurs_fehlt    Auslandsbelege ohne Kurs
        # Eine vollständig durch Rechnungen belegte Buchung zählt NICHT mit (kein Doppelzählen).
        def kurs_fehlt_bei(b) -> bool:
            """Kurs nachzutragen? Nur bei Fremdwährung mit Betrag, ohne Kurs und ohne bestätigten Euro-Betrag.
            Selbst erzeugte Belege (Bewirtungsbeleg, Vorschuss) haben keinen eigenen Kurs."""
            return bool((g(b,"waehrung",10) or "EUR") != "EUR" and not g(b,"kurs_eur",13)
                        and g(b,"betrag_brutto",7) and g(b,"betrag_eur_final",19) is None
                        and (g(b,"belegart",1) or "") not in EIGENBELEG_ARTEN)

        deck_belege = [{"id": g(b,"id",0), "belegart": g(b,"belegart",1), "beleg_gruppe_id": g(b,"beleg_gruppe_id",18),
                        "betrag_brutto": g(b,"betrag_brutto",7), "waehrung": g(b,"waehrung",10),
                        "betrag_eur": g(b,"betrag_eur",12), "betrag_eur_final": g(b,"betrag_eur_final",19),
                        "nebenkosten_eur": g(b,"nebenkosten_eur",20),
                        "kreditkarte_auslandsentgelt_eur": g(b,"kreditkarte_auslandsentgelt_eur",23),
                        "anbieter": g(b,"anbieter",4), "transportart": g(b,"transportart",2),
                        "zahlungsart": g(b,"zahlungsart",24)} for b in belege]
        deck_by_id = {d["id"]: d for d in deck_belege}
        kat = deckung_mod.kategorisieren(deck_belege)
        ids_final, ids_vorl, ids_ohne = set(kat["final"]), set(kat["vorlaeufig"]), set(kat["ohne_betrag"])
        rechnungen, bestaetigung, vorlaeufig, kurs_fehlt = [], [], [], []
        for b in belege:
            bid_k = g(b,"id",0)
            if bid_k in ids_final:
                rechnungen.append(b)
            elif bid_k in ids_vorl:
                vorlaeufig.append(b)
            elif bid_k in ids_ohne:
                bestaetigung.append(b)
                continue
            else:
                continue   # durch Rechnungen in derselben Gruppe belegt
            if kurs_fehlt_bei(b):
                kurs_fehlt.append(b)
        rest_zeilen = kat["rest"]
        luecken_liste = deckung_mod.luecken(deck_belege, kat)

        # Rechnungen einer Buchung bekommen ihren Anteil am echten Euro-Betrag/Auslandsentgelt der Buchung
        kosten_eur = sum(
            beleg_eur_mit_anteil(g(b,"betrag_brutto",7), g(b,"waehrung",10), g(b,"betrag_eur",12),
                                 g(b,"betrag_eur_final",19), g(b,"nebenkosten_eur",20),
                                 g(b,"kreditkarte_auslandsentgelt_eur",23), kat["anteile"].get(g(b,"id",0)))
            for b in (rechnungen + vorlaeufig)) + sum(((r["fehlt_eur"] or 0.0) + r["gebuehr_eur"]) for r in rest_zeilen)

        # Wochentage
        wt = ["Mo","Di","Mi","Do","Fr","Sa","So"]
        mo = ["Jan","Feb","Mär","Apr","Mai","Jun",
              "Jul","Aug","Sep","Okt","Nov","Dez"]

        def fdat(d):
            if not d: return "–"
            if isinstance(d, date): return d.strftime("%d.%m.%Y")
            try: return date.fromisoformat(str(d)[:10]).strftime("%d.%m.%Y")
            except: return str(d)[:10]

        # ── VMA-Tabelle ───────────────────────────────────────────────────────
        vma_html = ""
        for v in vma_rows:
            dat = g(v,"datum",0)
            if isinstance(dat,str): dat = date.fromisoformat(dat[:10])
            lcode=g(v,"land_code",1); lname=g(v,"land_name",2)
            voll=float(g(v,"vma_satz_voll",3) or 0)
            halb=float(g(v,"vma_satz_halb",4) or 0)
            ist_halb=bool(g(v,"ist_halber_satz",5))
            frueh=bool(g(v,"fruehstueck",6))
            mitt=bool(g(v,"mittagessen",7))
            abend=bool(g(v,"abendessen",8))
            netto=float(g(v,"vma_netto",10) or 0)
            trennung_v = float(g(v,"trennungspauschale",11) or 0)

            abzuege = []
            if frueh: abzuege.append("Frühstück")
            if mitt: abzuege.append("Mittagessen")
            if abend: abzuege.append("Abendessen")

            vma_html += f"""<tr>
                <td>{wt[dat.weekday()]} {dat.strftime("%d.%m.%Y")}</td>
                <td><span style="font-family:monospace;font-size:11px;
                    background:#f1f5f9;padding:1px 6px;border-radius:4px">{lcode}</span>
                    {lname}</td>
                <td style="text-align:right;font-family:monospace">
                    {"½ " if ist_halb else ""}{halb if ist_halb else voll:.2f} €</td>
                <td style="font-size:12px;color:#64748b">
                    {", ".join(abzuege) if abzuege else "–"}</td>
                <td style="text-align:right;font-weight:600;color:#059669;
                    font-family:monospace">{netto:.2f} €</td>
                <td style="text-align:right;font-weight:600;color:#7c3aed;
                    font-family:monospace">{f"{trennung_v:.2f} €" if trennung_v else "–"}</td>
            </tr>"""

        # ── Kosten-Tabelle ────────────────────────────────────────────────────
        kosten_html = ""
        summen = {}  # pro Transportart
        vorlaeufig_ids = {g(b,"id",0) for b in vorlaeufig}
        zusatz_rows = [b for b in rechnungen if (g(b,"belegart",1) or "") == "Bewirtungsbeleg"]
        for b in rechnungen + vorlaeufig:
            if (g(b,"belegart",1) or "") == "Bewirtungsbeleg":
                continue                 # Zusatzbelege stehen unten unter eigener Überschrift (kein Betrag, kein Kurs)
            bid2=g(b,"id",0); art=g(b,"belegart",1) or "–"
            ist_vorlaeufig = bid2 in vorlaeufig_ids
            typ=g(b,"transportart",2) or "Sonstiges"
            freitext=g(b,"transportart_freitext",3) or ""
            anbieter=g(b,"anbieter",4) or "–"
            rechnr=g(b,"rechnungsnummer",5) or "–"
            bd=g(b,"belegdatum",6)
            brutto=g(b,"betrag_brutto",7); netto_b=g(b,"betrag_netto",8)
            mwst=g(b,"betrag_mwst",9); waehrung=g(b,"waehrung",10) or "EUR"
            land=g(b,"land_beleg",11) or ""
            betrag_eur_b=g(b,"betrag_eur",12); kurs=g(b,"kurs_eur",13)
            betrag_eur_final_b=g(b,"betrag_eur_final",19); nebenkosten_b=g(b,"nebenkosten_eur",20)
            nebenkosten_besch_b=g(b,"nebenkosten_beschreibung",21)
            auslandsentgelt_b=g(b,"kreditkarte_auslandsentgelt_eur",23)
            an_b = kat["anteile"].get(bid2)    # Anteil an der Buchung (echter Euro-Betrag, Entgelt)
            if an_b:
                betrag_eur_final_b = an_b["eur_final"]
                nebenkosten_b = float(nebenkosten_b or 0) + an_b["nebenkosten"]
                if an_b["entgelt"] is not None:
                    auslandsentgelt_b = an_b["entgelt"]

            typ_label = typ + (f" – {freitext}" if freitext else "")
            if ist_vorlaeufig:
                typ_label += ' <span style="color:#c2410c;font-weight:600">· vorläufig</span>'
            else:
                d_b = kat["deckung"].get(g(b,"beleg_gruppe_id",18))
                if d_b and d_b["buchung_ids"] and bid2 not in d_b["buchung_ids"]:
                    typ_label += (f' <a href="/beleg/{d_b["buchung_ids"][0]}" style="color:#2563eb;font-size:10px;'
                                  f'text-decoration:none" title="Gehört zu dieser Buchungsbestätigung">🔗 Buchung #{d_b["buchung_ids"][0]}</a>')

            eur_val = gesamtbetrag_berechnen(brutto, waehrung, betrag_eur_b, betrag_eur_final_b, nebenkosten_b, auslandsentgelt_b)

            # Betrag-Spalte
            if waehrung == "EUR":
                bet_s = f"{float(brutto):.2f} EUR" if brutto else "–"
                mwst_s = (f"MwSt: {float(mwst):.2f} EUR"
                          if mwst and land == "DE" else
                          "VAT: nicht abzugsfähig (Ausland)" if mwst and land != "DE"
                          else "")
            else:
                bet_s = f"{float(brutto):.2f} {waehrung}" if brutto else "–"
                if betrag_eur_final_b:
                    bet_s += f" = {float(betrag_eur_final_b):.2f} EUR" + (" (Anteil der Buchung)" if an_b else "")
                elif betrag_eur_b:
                    bet_s += f" ≈ {float(betrag_eur_b):.2f} EUR (Kurs: {kurs})"
                elif brutto:
                    bet_s += f' <span style="color:#ef4444">⚠ Kurs fehlt</span>'
                mwst_s = "Ausland"
            if nebenkosten_b:
                bet_s += f'<br><span style="font-size:10px;color:#64748b">+ {float(nebenkosten_b):.2f} EUR {nebenkosten_besch_b or "Nebenkosten"}</span>'
            if auslandsentgelt_b:
                bet_s += f'<br><span style="font-size:10px;color:#64748b">+ {float(auslandsentgelt_b):.2f} EUR Auslandsentgelt</span>'
            if ist_vorlaeufig:
                mwst_s += (' <span style="color:#c2410c;font-size:10px">(nur Buchungsbestätigung)</span>')

            # Spalte "Final": bei Fremdwährung zeigt sie, ob der endgültige Betrag
            # schon bestätigt ist oder noch auf einer KI-Schätzung beruht
            if waehrung == "EUR":
                final_s = '<span style="color:#059669">✓ EUR</span>'
            elif betrag_eur_final_b:
                final_s = '<span style="color:#059669" title="Finaler Betrag bestätigt">✓ final</span>'
            elif betrag_eur_b:
                final_s = '<span style="color:#b45309" title="Nur KI-Schätzung, noch nicht final bestätigt">⚠ geschätzt</span>'
            else:
                final_s = '<span style="color:#ef4444">✗ fehlt</span>'

            geprueft_b = bool(g(b,"geprueft",22))
            geprueft_s = ('<span style="color:#059669;font-weight:700" title="Geprüft">✓</span>'
                          if geprueft_b else
                          '<span style="color:#ef4444;font-weight:700" title="Noch nicht geprüft">✗</span>')

            tb = teil_map.get(bid2)
            if (tb and brutto and waehrung == tb["waehrung"] and 0 < tb["teilbetrag"] < float(brutto) - 0.004
                    and typ != "Bewirtung"):
                eur_bw = eur_val * tb["teilbetrag"] / float(brutto)
                summen[typ] = summen.get(typ, 0) + (eur_val - eur_bw)
                summen["Bewirtung"] = summen.get("Bewirtung", 0) + eur_bw
                bet_s += (f'<br><span style="font-size:10px;color:#7c3aed">davon Bewirtung {tb["teilbetrag"]:.2f} {waehrung}'
                          + (f' = {eur_bw:.2f} EUR' if waehrung != "EUR" else "")
                          + f' ({tb["nummer"]}) · übrige Leistungen {eur_val - eur_bw:.2f} EUR</span>')
            else:
                summen[typ] = summen.get(typ, 0) + eur_val

            zus_marker = "".join(
                f'<br><a href="/bewirtung/{z["bw_id"]}" style="font-size:10px;color:#7c3aed;text-decoration:none" '
                f'title="Unterschriebener Zusatzbeleg zu diesem Beleg">🍽 Zusatzbeleg {_bw_e(z["nummer"])} ✓</a>'
                for z in zusatz_nach_haupt.get(bid2, []))
            kosten_html += f"""<tr{' style="background:#fff7ed"' if ist_vorlaeufig else ''}>
                <td>{fdat(bd)}</td>
                <td><span style="font-size:11px;background:#f1f5f9;padding:1px 6px;
                    border-radius:4px">{typ_label}</span></td>
                <td><b>{anbieter}</b>{zus_marker}</td>
                <td style="font-family:monospace;font-size:11px;color:#64748b">{rechnr}</td>
                <td style="text-align:right;font-family:monospace">
                    {bet_s}</td>
                <td style="text-align:right;font-family:monospace;font-size:11px">
                    {f"{float(mwst):.2f} €" if mwst and waehrung=="EUR" and land=="DE" else "–"}</td>
                <td style="font-size:11px;color:#64748b">{mwst_s}</td>
                <td style="text-align:center;font-size:11px">{final_s}</td>
                <td style="text-align:center">{geprueft_s}</td>
                <td>
                  <a href="/beleg/{bid2}" style="color:var(--blue);font-weight:600;
                     text-decoration:none;margin-right:8px">#{bid2}</a>
                  <a href="/beleg/{bid2}/pdf/original" target="_blank"
                     class="btn btn-secondary btn-sm">PDF</a>
                </td>
            </tr>"""

        # Buchung nur teilweise durch Rechnungen belegt: der offene Rest steht als eigene (orange) Zeile
        # in der Summe, bis die fehlende Rechnung/Quittung verknüpft ist
        for r_rest in rest_zeilen:
            bu_id = r_rest["buchung_ids"][0]
            bu = deck_by_id[bu_id]
            bu_row = next(x for x in belege if g(x,"id",0) == bu_id)
            typ_r = bu.get("transportart") or "Sonstiges"
            fe = r_rest["fehlt_eur"]
            if fe is not None:
                fe += r_rest["gebuehr_eur"]      # inkl. Anteil am Auslandsentgelt der Buchung
            summen[typ_r] = summen.get(typ_r, 0) + (fe or 0.0)
            w_r = r_rest["waehrung"]
            bet_r = f"{r_rest['fehlt']:.2f} {w_r}"
            if w_r != "EUR":
                bet_r += (f" ≈ {fe:.2f} EUR" if fe is not None
                          else ' <span style="color:#ef4444">⚠ Kurs fehlt</span>')
            kosten_html += f"""<tr style="background:#fff7ed">
                <td>{fdat(g(bu_row,"belegdatum",6))}</td>
                <td><span style="font-size:11px;background:#f1f5f9;padding:1px 6px;border-radius:4px">{typ_r}
                    <span style="color:#c2410c;font-weight:600">· vorläufig</span></span></td>
                <td><b>{bu.get("anbieter") or "–"}</b></td>
                <td style="font-size:11px;color:#c2410c">Rest der Buchung</td>
                <td style="text-align:right;font-family:monospace">{bet_r}</td>
                <td style="text-align:right;font-family:monospace;font-size:11px">–</td>
                <td style="font-size:11px;color:#c2410c">Rechnung/Quittung fehlt noch</td>
                <td style="text-align:center;font-size:11px">–</td>
                <td style="text-align:center">–</td>
                <td><a href="/beleg/{bu_id}" style="color:var(--blue);font-weight:600;text-decoration:none">#{bu_id}</a></td>
            </tr>"""

        zusatz_html = _zusatz_abschnitt_html(_zusatz_eintraege(zusatz_rows, zusatz_info, belege, g, 0, 4, 6, 22))

        # Prüfstatus-Zusammenfassung (für den grünen/roten Gesamthinweis)
        alle_geprueft = all(bool(g(b,"geprueft",22)) for b in (rechnungen + vorlaeufig)) if (rechnungen or vorlaeufig) else True
        n_ungeprueft = sum(1 for b in (rechnungen + vorlaeufig) if not bool(g(b,"geprueft",22)))

        # Summen pro Kategorie
        summen_html = ""
        for typ, summe in sorted(summen.items()):
            summen_html += f"""<tr style="background:#f8fafc">
                <td colspan="4" style="text-align:right;font-size:12px;
                    color:#64748b;padding:6px 14px">Summe {typ}</td>
                <td style="text-align:right;font-family:monospace;
                    font-weight:600;padding:6px 14px">{summe:.2f} EUR</td>
                <td colspan="5"></td>
            </tr>"""

        # Buchungsbestätigungen (Hinweis)
        best_html = ""
        if bestaetigung:
            items = ""
            for b in bestaetigung:
                typ=g(b,"transportart",2) or "?"
                anbieter=g(b,"anbieter",4) or "–"
                bid2=g(b,"id",0)
                items += (f'<li style="margin:4px 0">{typ}: {anbieter} – ' 
                          f'<a href="/beleg/{bid2}" style="color:var(--blue)">'
                          f'Beleg #{bid2}</a> ' 
                          f'<span style="color:#ef4444;font-size:11px">'
                          f'⚠ Keine Rechnung, kein Betrag erkannt</span></li>')
            best_html = f"""
            <div class="alert alert-warn" style="margin-top:16px">
              <b>⚠ Nur Buchungsbestätigung ohne erkennbaren Betrag – fehlt in der Kostensumme:</b>
              <ul style="margin-top:8px;padding-left:16px">{items}</ul>
            </div>"""

        # Belege mit Bezahlart „Durch Kunde“: zählen nie in der Summe, werden nur vermerkt
        kunde_html = ""
        if kat["durch_kunde"]:
            from html import escape as _h_escape
            items = ""
            for kid in kat["durch_kunde"]:
                kb = deck_by_id[kid]
                betrag_k = (f' – {float(kb["betrag_brutto"]):.2f} {kb.get("waehrung") or "EUR"}'
                            if kb.get("betrag_brutto") else "")
                items += (f'<li style="margin:4px 0"><a href="/beleg/{kid}" style="color:var(--blue)">'
                          f'Beleg #{kid}</a>: {_h_escape(str(kb.get("anbieter") or "–"))}{betrag_k}</li>')
            kunde_html = f"""
            <div class="alert alert-info" style="margin-top:8px">
              <b>🤝 Durch Kunde direkt bezahlt – zählt nicht in der Summe:</b>
              <ul style="margin-top:8px;padding-left:16px">{items}</ul>
            </div>"""

        # Fehlende Kurse
        kurs_html = ""
        if kurs_fehlt:
            items = ""
            for b in kurs_fehlt:
                bid2=g(b,"id",0); w=g(b,"waehrung",10); brutto=g(b,"betrag_brutto",7)
                anbieter=g(b,"anbieter",4) or "–"
                items += (f'<li style="margin:4px 0">' 
                          f'<a href="/beleg/{bid2}" style="color:var(--blue)">' 
                          f'Beleg #{bid2}</a>: {anbieter} – {brutto} {w} ' 
                          f'<span style="color:#ef4444">⚠ Kurs fehlt</span></li>')
            kurs_html = f"""
            <div class="alert alert-err" style="margin-top:8px">
              <b>❌ Wechselkurs fehlt – bitte nachtragen:</b>
              <ul style="margin-top:8px;padding-left:16px">{items}</ul>
            </div>"""

        ma_str = " · ".join(f"{g(m,'kuerzel',0)} – {g(m,'klarname',1)}"
                             for m in ma_rows)

        # Start/Ende der Reise mit tatsächlicher Uhrzeit (falls erfasst)
        start_txt = fdat(ab) + (f" · {antritt_zeit} Uhr" if antritt_zeit else "")
        ende_txt = fdat(zu) + (f" · {ende_zeit} Uhr" if ende_zeit else "")

        # Reise-/Arbeitszeiten (aus dem Reisenden-Portal erfasst) – v.a. für
        # Monteure relevant, die ihre Zeiten dort eintragen
        zeiten_html = ""
        if zeiten_rows:
            zs_erg = None
            zs_cfg = {}
            try:   # Stunden und Zuschläge aus den Zeiten (Einstellungen: Zuschläge)
                zs_cfg = zs.einstellungen_laden()
                zs_erg = zs.zeiten_auswerten([_zeiten_zeile(z) for z in zeiten_rows], zs_cfg)
            except Exception as ex_zs:
                print(f"[Zuschlag] Auswertung nicht möglich: {ex_zs}")
            zeilen_z = ""
            for i_z, z in enumerate(zeiten_rows):
                kuerzel_z = g(z,"kuerzel",0); datum_z = g(z,"datum",1)
                zz_z = _zeiten_zeile(z)
                def _zt(feld, _z=zz_z):
                    return zeitzone.zeit_mit_zone(_z[feld], zeitzone.zone_normalisieren(_z[feld + "_zone"], _z["land_code"]))
                rb = _zt("reise_beginn"); re_ = _zt("reise_ende")
                ab_z = _zt("arbeit_beginn"); ae_z = _zt("arbeit_ende")
                extra_z = ""
                if zs_erg and i_z < len(zs_erg["tage"]):
                    tz = zs_erg["tage"][i_z]
                    nacht_z = tz["reise"]["nacht"] + tz["arbeit"]["nacht"]
                    zus_z = tz["reise"]["zuschlag"] + tz["arbeit"]["zuschlag"]
                    art_z = ({"Samstag": "Sa", "Sonntag": "So", "Feiertag": "Feiertag"}.get(tz["tagesart"], ""))
                    art_html = (f' <span style="font-size:10px;background:#fef3c7;color:#92400e;padding:1px 6px;'
                                f'border-radius:10px">{art_z}</span>') if art_z else ""
                    hinweis_z = "; ".join(tz["hinweise"])
                    pz_ges = tz["pause"]["gesamt"]
                    pz_txt = (zs.stunden_text(pz_ges) + (' <span title="gesetzliche Mindestpause ergänzt (§ 4 ArbZG)">⚖</span>'
                                                         if tz["pause"]["ergaenzt"] else "")) if pz_ges else "–"
                    extra_z = (f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(tz["reise"]["min"]) if tz["reise"]["min"] else "–"}</td>'
                               f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(tz["arbeit"]["min"]) if tz["arbeit"]["min"] else "–"}</td>'
                               f'<td style="text-align:right;font-family:monospace">{pz_txt}</td>'
                               f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(nacht_z) if nacht_z else "–"}</td>'
                               f'<td style="text-align:right;font-family:monospace;font-weight:600">{zs.zuschlag_stunden_text(zus_z) if zus_z else "–"}</td>'
                               f'<td style="font-size:11px;color:#c2410c">{hinweis_z}</td>')
                    datum_zelle = f"{fdat(datum_z)}{art_html}"
                else:
                    datum_zelle = f"{fdat(datum_z)}"
                zeilen_z += f"""<tr>
                    <td>{datum_zelle}</td><td>{kuerzel_z}</td>
                    <td style="text-align:right;font-family:monospace">{rb} – {re_}</td>
                    <td style="text-align:right;font-family:monospace">{ab_z} – {ae_z}</td>{extra_z}
                </tr>"""
            kopf_extra = ('<th style="text-align:right">Reise</th><th style="text-align:right">Arbeit</th>'
                          '<th style="text-align:right" title="Pause: eingetragen oder gesetzliche Mindestpause (⚖)">Pause</th>'
                          '<th style="text-align:right">Nacht</th><th style="text-align:right" title="Zuschlagsstunden = Stunden × Zuschlag">Zuschlag (h)</th>'
                          '<th>Hinweis</th>') if zs_erg else ""
            summen_z = ""
            if zs_erg:
                zeilen_p = ""
                def _zeile_p(name, p):
                    ges = {k: p["reise"][k] + p["arbeit"][k] for k in ("min", "nacht", "samstag", "sonntag", "feiertag", "zuschlag")}
                    je_satz = dict(p["reise"]["je_satz"])
                    for satz_k, mi_k in p["arbeit"]["je_satz"].items():
                        je_satz[satz_k] = je_satz.get(satz_k, 0) + mi_k
                    return (f"<tr><td><b>{name}</b></td>"
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(p["reise"]["min"])}</td>'
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(p["arbeit"]["min"])}</td>'
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(p["reise"]["pause"] + p["arbeit"]["pause"])}</td>'
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(ges["nacht"])}</td>'
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(ges["samstag"])}</td>'
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(ges["sonntag"])}</td>'
                            f'<td style="text-align:right;font-family:monospace">{zs.stunden_text(ges["feiertag"])}</td>'
                            f'<td style="text-align:right;font-family:monospace;font-weight:700">{zs.zuschlag_stunden_text(ges["zuschlag"])}</td>'
                            f'<td style="font-size:11px">{zs.je_satz_text(je_satz)}</td></tr>')
                for kz_p, p in sorted(zs_erg["personen"].items(), key=lambda x: str(x[0])):
                    zeilen_p += _zeile_p(kz_p, p)
                if len(zs_erg["personen"]) > 1:
                    zeilen_p += _zeile_p("Gesamt", zs_erg["gesamt"])
                summen_z = f"""<div class="table-wrap" style="border-top:1px solid var(--border)">
                  <table>
                    <thead><tr><th>Summe</th><th style="text-align:right">Reise</th><th style="text-align:right">Arbeit</th>
                      <th style="text-align:right">Pause</th><th style="text-align:right">Nacht</th><th style="text-align:right">Samstag</th>
                      <th style="text-align:right">Sonntag</th><th style="text-align:right">Feiertag</th>
                      <th style="text-align:right">Zuschlag (h)</th><th>Stunden je Zuschlagssatz</th></tr></thead>
                    <tbody>{zeilen_p}</tbody>
                  </table>
                </div>
                <div style="padding:8px 16px;font-size:11px;color:var(--muted)">{zs.regeln_text(zs_cfg)}
                  Reise und Arbeit sind die Stunden <b>nach Abzug der Pausen</b> (⚖ = gesetzliche Mindestpause ergänzt).
                  Zuschlagsstunden = Stunden × Zuschlag. Änderbar unter
                  <a href="/einstellungen/zuschlaege">Einstellungen › Zuschläge</a>.</div>"""
            zeiten_html = f"""<div class="card" style="margin-bottom:16px">
              <div class="card-header"><span class="card-title">⏱ Reise-/Arbeitszeiten</span></div>
              <div class="table-wrap">
                <table>
                  <thead><tr><th>Datum</th><th>Kürzel</th>
                    <th style="text-align:right">Reisezeit</th>
                    <th style="text-align:right">Arbeitszeit</th>{kopf_extra}</tr></thead>
                  <tbody>{zeilen_z}</tbody>
                </table>
              </div>{summen_z}
            </div>"""

        # Gefahrene Kilometer (Firmen-/Privat-Pkw) – vom Reisenden im Portal
        # erfasst; bei Mietwagen steht die Info bereits auf der Mietwagen-
        # rechnung, taucht hier also bewusst nicht separat auf.
        km_html = ""
        if km_rows:
            zeilen_km = ""
            km_summe = 0.0
            for k in km_rows:
                kuerzel_k = g(k,"kuerzel",0)
                kennz_k = g(k,"kennzeichen",2); km_k = float(g(k,"km",3) or 0)
                km_summe += km_k
                zeilen_km += f"""<tr>
                    <td>{kuerzel_k}</td>
                    <td>{kennz_k}</td>
                    <td style="text-align:right;font-family:monospace">{km_k:.0f} km</td>
                </tr>"""
            km_html = f"""<div class="card" style="margin-bottom:16px">
              <div class="card-header">
                <span class="card-title">🚗 Gefahrene Kilometer (Firmen-/Privat-Pkw)</span>
                <span style="font-size:13px;font-weight:600">{km_summe:.0f} km gesamt</span>
              </div>
              <div class="table-wrap">
                <table>
                  <thead><tr><th>Kürzel</th><th>Kennzeichen</th>
                    <th style="text-align:right">Kilometer</th></tr></thead>
                  <tbody>{zeilen_km}</tbody>
                </table>
              </div>
            </div>"""

        # Geflogene Flugsegmente (ohne Züge, auch nicht mit LH-Nummer)
        from html import escape as _h
        flug = flugsegmente_zaehlen(rcode)
        flug_html = ""
        if flug["summe"] or flug["zuege"] or flug["storniert"]:
            zeilen_f = ""
            for f in flug["gezaehlt"]:
                warn = (' <span style="color:#b45309;font-size:11px">⚠ Flughafencode fehlt – bitte prüfen</span>'
                        if f["iata_fehlt"] else "")
                zeilen_f += f"""<tr>
                    <td>{fdat(f["datum"])} {_h(f["zeit"])}</td>
                    <td>{_h(f["person"])}</td>
                    <td style="font-family:monospace">{_h(f["nummer"]) or "–"}</td>
                    <td>{_h(f["von"])} → {_h(f["nach"])}{warn}</td>
                    <td><a href="/beleg/{f["beleg"]}" style="color:var(--blue);font-weight:600;
                        text-decoration:none">#{f["beleg"]}</a></td>
                </tr>"""
            je_person_f = " · ".join(f"{_h(n)}: {c}" for n, c in flug["je_person"]) if len(flug["je_person"]) > 1 else ""
            nicht_f = []
            if flug["zuege"]:
                nicht_f.append(f'{flug["zuege"]} Zugfahrt{"en" if flug["zuege"] != 1 else ""} (auch mit LH-Nummer)')
            if flug["storniert"]:
                nicht_f.append("1 stornierter Flug" if flug["storniert"] == 1
                               else f'{flug["storniert"]} stornierte Flüge')
            ueb_f = (f'<div style="padding:8px 16px;background:#fef2f2;color:#991b1b;font-size:12px;font-weight:600">'
                     f'⚠ {flug["ueberschneidungen"]} ungeklärte Überschneidung(en) – die Summe kann Dubletten enthalten. '
                     f'<a href="/reise/{rcode}/ueberschneidungen" style="color:#991b1b">Jetzt klären →</a></div>'
                     if flug["ueberschneidungen"] else "")
            flug_html = f"""<div class="card" style="margin-bottom:16px">
              <div class="card-header">
                <span class="card-title">✈ Geflogene Flugsegmente</span>
                <span style="font-size:13px;font-weight:600">{flug["summe"]} gesamt{f" · {je_person_f}" if je_person_f else ""}</span>
              </div>
              {ueb_f}
              <div class="table-wrap">
                <table>
                  <thead><tr><th>Abflug</th><th>Reisender</th><th>Flug</th><th>Strecke</th><th>Beleg</th></tr></thead>
                  <tbody>{zeilen_f or '<tr><td colspan="5" class="empty-state">Keine Flugsegmente</td></tr>'}</tbody>
                </table>
              </div>
              {f'<div style="padding:8px 16px;font-size:12px;color:var(--muted)">Nicht mitgezählt: {", ".join(nicht_f)}</div>' if nicht_f else ''}
            </div>"""

        # Warnkasten: Buchungen ohne (vollständige) Rechnung/Quittung. „Kein Betrag erkannt“ steht schon in best_html.
        luecken_box_html = deckung_mod.luecken_html([l for l in luecken_liste if l["art"] != "ohne_betrag"], deck_by_id)
        gruppen_html = deckung_mod.gruppen_uebersicht_html(kat["deckung"], deck_by_id)
        gruppen_block_html = f'<div style="margin-top:16px">{gruppen_html}</div>' if gruppen_html else ""

        _zb_offen = zb.offene_fuer_reise(rcode)
        zb_banner = (f'<div class="alert alert-err" style="margin-bottom:16px"><b>Abschluss gesperrt:</b> {_bw_e(zb.sperrtext(_zb_offen))} '
                     f'<a href="/reise/{rcode}#zusatzbeleg" style="font-weight:600">Zur Reise →</a></div>') if _zb_offen else ""
        _erk_offen = erkl.offene_fuer_reise(rcode)
        zb_banner += (f'<div class="alert alert-err" style="margin-bottom:16px"><b>Abschluss gesperrt:</b> {_bw_e(erkl.sperrtext(_erk_offen))} '
                      f'<a href="/reise/{rcode}#erklaerung" style="font-weight:600">Zur Reise →</a></div>') if _erk_offen else ""
        content = f"""
        {zb_banner}
        <div style="display:flex;align-items:flex-start;justify-content:space-between;
                    margin-bottom:20px;flex-wrap:wrap;gap:12px">
          <div style="display:flex;gap:14px;align-items:flex-start">
            <img src="/static/logo3.png" alt="Herrhammer" style="height:44px;width:auto;margin-top:2px">
            <div>
              <div style="font-family:monospace;font-size:12px;color:#64748b">{rcode}</div>
              <h1 class="page-title" style="margin:4px 0">{titel}</h1>
              <div style="font-size:13px;color:#64748b">
                🚀 Start: {start_txt} &nbsp;·&nbsp; 🏁 Ende: {ende_txt}<br>
                👤 {ma_str}{f" &nbsp;·&nbsp; ✈ {flug['summe']} Flugsegment{'e' if flug['summe'] != 1 else ''}" if flug["summe"] else ""}
              </div>
            </div>
          </div>
          <div style="display:flex;gap:8px;flex-wrap:wrap">
            <a href="/reise/{rcode}/abschluss/pdf" class="btn btn-primary">
              📄 PDF-Export
            </a>
            <a href="/reise/{rcode}/habel" class="btn btn-secondary">📤 An Habel</a>
            <a href="/reise/{rcode}" class="btn btn-secondary">← Reise</a>
          </div>
        </div>

        <!-- Zusammenfassung -->
        <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:20px">
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:24px;font-weight:600;color:#059669">{vma_total_netto:.2f} €</div>
            <div style="font-size:12px;color:#64748b">VMA gesamt (netto)</div>
          </div></div>
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:24px;font-weight:600;color:#7c3aed">{trennung_total:.2f} €</div>
            <div style="font-size:12px;color:#64748b">Trennungspauschale</div>
          </div></div>
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:24px;font-weight:600">{kosten_eur:.2f} €</div>
            <div style="font-size:12px;color:#64748b">Kosten (Rechnungen)</div>
          </div></div>
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:24px;font-weight:600;color:#2563eb">
              {vma_total_netto + trennung_total + kosten_eur:.2f} €</div>
            <div style="font-size:12px;color:#64748b">Gesamt zur Abrechnung</div>
          </div></div>
        </div>

        {kurs_html}
        {best_html}
        {kunde_html}
        {luecken_box_html}
        {zeiten_html}
        {km_html}
        {flug_html}
        {_vorschuss_abschluss_html(rcode)}

        <!-- VMA-Tabelle -->
        <div class="card" style="margin-bottom:16px">
          <div class="card-header">
            <span class="card-title">🌍 Verpflegungsmehraufwand</span>
            <span style="font-size:13px;font-weight:600;color:#059669">
              {vma_total_netto:.2f} EUR{f' <span style="color:#7c3aed">+ {trennung_total:.2f} EUR Trennungspauschale</span>' if trennung_total else ''}</span>
          </div>
          <div class="table-wrap">
            <table>
              <thead><tr>
                <th>Datum</th><th>Land</th><th style="text-align:right">Satz</th>
                <th>Abzüge</th><th style="text-align:right">Netto</th>
                <th style="text-align:right">Trennungspauschale</th>
              </tr></thead>
              <tbody>
                {vma_html or '<tr><td colspan="6" class="empty-state">Keine VMA-Daten – bitte Übersicht aufrufen</td></tr>'}
              </tbody>
              <tfoot><tr style="border-top:2px solid var(--border)">
                <td colspan="4" style="text-align:right;font-weight:600;padding:10px 14px">
                  Gesamt:</td>
                <td style="text-align:right;font-weight:700;font-size:15px;
                    color:#059669;padding:10px 14px">{vma_total_netto:.2f} EUR</td>
                <td style="text-align:right;font-weight:700;font-size:15px;
                    color:#7c3aed;padding:10px 14px">{trennung_total:.2f} EUR</td>
              </tr></tfoot>
            </table>
          </div>
        </div>

        <!-- Kosten-Tabelle -->
        <div class="card">
          <div class="card-header">
            <span class="card-title">🧾 Belege (Rechnungen & Quittungen)</span>
            <span style="font-size:13px;font-weight:600">{kosten_eur:.2f} EUR</span>
          </div>
          {f'<div style="padding:8px 16px;background:#fef2f2;color:#991b1b;font-size:12px;font-weight:600">⚠ {n_ungeprueft} Beleg{"e" if n_ungeprueft!=1 else ""} noch nicht geprüft</div>' if n_ungeprueft else '<div style="padding:8px 16px;background:#ecfdf5;color:#065f46;font-size:12px;font-weight:600">✓ Alle Belege geprüft</div>'}
          <div class="table-wrap">
            <table>
              <thead><tr>
                <th>Datum</th><th>Art</th><th>Anbieter</th>
                <th>Rechnungsnr.</th><th style="text-align:right">Betrag</th>
                <th style="text-align:right">MwSt</th><th>Hinweis</th>
                <th style="text-align:center">Final</th><th style="text-align:center">Geprüft</th><th>Beleg</th>
              </tr></thead>
              <tbody>
                {kosten_html or '<tr><td colspan="10" class="empty-state">Keine Rechnungen vorhanden</td></tr>'}
                {summen_html}
              </tbody>
              <tfoot><tr style="border-top:2px solid var(--border);background:#f0fdf4">
                <td colspan="4" style="text-align:right;font-weight:600;padding:10px 14px">
                  Gesamt Kosten:</td>
                <td style="text-align:right;font-weight:700;font-size:15px;
                    color:#059669;padding:10px 14px">{kosten_eur:.2f} EUR</td>
                <td colspan="5"></td>
              </tr></tfoot>
            </table>
          </div>
        </div>
        {zusatz_html}
        {gruppen_block_html}"""

        return HTMLResponse(shell(f"Abschluss {rcode}", content, "reisen"))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'))


@app.get("/reise/{code}/abschluss/pdf")
def reise_abschluss_pdf(code: str):
    """Erzeugt den Abschlussbericht (VMA + Kosten) als PDF zum Download/Öffnen."""
    return abschluss_pdf_antwort(code)


def abschluss_pdf_antwort(code: str, mit_originalen: bool = True, anlagen_namen: dict | None = None):
    """Abschlussbericht als PDF-Antwort. mit_originalen=False: nur der Bericht, die Belege liegen dann als eigene
    Dateien bei (Habel-Mail); anlagen_namen = {beleg_id: Dateiname} für das Anlagenverzeichnis."""
    rcode = code.upper()
    try:
        db = get_db(); cur = db.cursor()
        P = ph()

        cur.execute(f"SELECT code,titel,abreise,rueckkehr FROM reisen WHERE code={P}", (rcode,))
        r = cur.fetchone()
        if not r:
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden</div>'))
        def g(row,k,i): return row[k] if hasattr(row,'keys') else row[i]
        titel = g(r,"titel",1); ab = g(r,"abreise",2); zu = g(r,"rueckkehr",3)

        cur.execute(f"""SELECT m.kuerzel, m.klarname FROM mitarbeiter m
            JOIN reise_mitarbeiter rm ON rm.kuerzel=m.kuerzel
            WHERE rm.reise_code={P} ORDER BY m.klarname""", (rcode,))
        ma_rows = cur.fetchall()

        cur.execute(f"""SELECT datum,land_code,land_name,vma_satz_voll,vma_satz_halb,
            ist_halber_satz,fruehstueck,mittagessen,abendessen,vma_netto,trennungspauschale,
            tatsaechliche_uhrzeit
            FROM vma_tage WHERE reise_code={P} ORDER BY datum""", (rcode,))
        vma_rows = cur.fetchall()
        antritt_zeit = g(vma_rows[0],"tatsaechliche_uhrzeit",11) if vma_rows else None
        ende_zeit = g(vma_rows[-1],"tatsaechliche_uhrzeit",11) if vma_rows else None

        cur.execute(f"""SELECT kuerzel, datum, reise_beginn, reise_ende, arbeit_beginn, arbeit_ende,
            reise_beginn_zone, reise_ende_zone, arbeit_beginn_zone, arbeit_ende_zone, land_code,
            reise_pause_min, arbeit_pause_min
            FROM reisetage_person WHERE reise_code={P} ORDER BY kuerzel, datum""", (rcode,))
        zeiten_rows = cur.fetchall()

        cur.execute(f"""SELECT kuerzel, datum, kennzeichen, km
            FROM kilometer_fahrten WHERE reise_code={P} ORDER BY kuerzel, datum""", (rcode,))
        km_rows = cur.fetchall()

        cur.execute(f"""SELECT id,belegart,anbieter,belegdatum,betrag_brutto,waehrung,betrag_eur,
            beleg_gruppe_id,s3_original,dateiname,betrag_eur_final,nebenkosten_eur,
            betrag_mwst,land_beleg,geprueft,kreditkarte_auslandsentgelt_eur,zahlungsart
            FROM belege WHERE reise_code={P} AND (belegart IS NULL OR belegart <> 'A1Bescheinigung')
            ORDER BY belegdatum""", (rcode,))
        belege = cur.fetchall()
        cur.close(); db.close()
        try:   # Bewirtung mit Teilbetrag: getrennt ausweisen (Gesamtsumme unverändert)
            _db_t = get_db()
            try:
                teil_map = bw.teilbetraege_der_reise(_db_t, rcode)
                zusatz_info = bw.zusatzbelege_der_reise(_db_t, rcode)
            finally:
                _db_t.close()
        except Exception:
            teil_map, zusatz_info = {}, {}

        vma_total_netto = sum(float(g(v,"vma_netto",9) or 0) for v in vma_rows)
        trennung_total = sum(float(g(v,"trennungspauschale",10) or 0) for v in vma_rows)

        # Gleiche Logik wie /abschluss (HTML), Regeln in mod_belegdeckung: Eine Buchungsbestätigung zählt
        # nicht mit, wenn Rechnungen/Quittungen sie vollständig belegen (Buchung x = Rechnungen x1 + x2).
        # Ohne Rechnung zählt sie vorläufig voll mit, bei nur teilweiser Deckung der offene Rest.
        deck_belege = [{"id": g(b,"id",0), "belegart": g(b,"belegart",1), "beleg_gruppe_id": g(b,"beleg_gruppe_id",7),
                        "betrag_brutto": g(b,"betrag_brutto",4), "waehrung": g(b,"waehrung",5),
                        "betrag_eur": g(b,"betrag_eur",6), "betrag_eur_final": g(b,"betrag_eur_final",10),
                        "nebenkosten_eur": g(b,"nebenkosten_eur",11),
                        "kreditkarte_auslandsentgelt_eur": g(b,"kreditkarte_auslandsentgelt_eur",15),
                        "anbieter": g(b,"anbieter",2), "zahlungsart": g(b,"zahlungsart",16)} for b in belege]
        deck_by_id = {d["id"]: d for d in deck_belege}
        kat = deckung_mod.kategorisieren(deck_belege)
        ids_zaehlen = set(kat["final"]) | set(kat["vorlaeufig"])
        rechnungen = [b for b in belege if g(b,"id",0) in ids_zaehlen]   # inkl. vorläufig mitgezählter Buchungen
        rest_zeilen = kat["rest"]
        luecken_liste = deckung_mod.luecken(deck_belege, kat)

        kosten_eur = sum(
            beleg_eur_mit_anteil(g(b,"betrag_brutto",4), g(b,"waehrung",5), g(b,"betrag_eur",6),
                                 g(b,"betrag_eur_final",10), g(b,"nebenkosten_eur",11),
                                 g(b,"kreditkarte_auslandsentgelt_eur",15), kat["anteile"].get(g(b,"id",0)))
            for b in rechnungen) + sum(((r["fehlt_eur"] or 0.0) + r["gebuehr_eur"]) for r in rest_zeilen)

        from reportlab.lib.pagesizes import A4
        from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image
        from reportlab.lib.styles import getSampleStyleSheet
        from reportlab.lib.units import mm
        from reportlab.lib import colors

        def esc(s):
            return (str(s) if s is not None else "–").replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

        def zelle(s):    # Tabellenzellen sind reiner Text (kein Markup): nicht escapen, sonst steht „&amp;“ im PDF
            return str(s) if s is not None else "–"

        def tbl_style(fusszeile=True):
            style = [
                ("BACKGROUND",(0,0),(-1,0),colors.HexColor("#f1f5f9")),
                ("FONTNAME",(0,0),(-1,0),"Helvetica-Bold"),
                ("FONTSIZE",(0,0),(-1,-1),8),
                ("LINEBELOW",(0,0),(-1,0),0.5,colors.HexColor("#cbd5e1")),
                ("ALIGN",(2,0),(-1,-1),"RIGHT"),
                ("BOTTOMPADDING",(0,0),(-1,-1),3), ("TOPPADDING",(0,0),(-1,-1),3),
            ]
            if fusszeile:
                style += [("LINEABOVE",(0,-1),(-1,-1),1,colors.HexColor("#94a3b8")),
                          ("FONTNAME",(0,-1),(-1,-1),"Helvetica-Bold")]
            return TableStyle(style)

        buf = io.BytesIO()
        doc = SimpleDocTemplate(buf, pagesize=A4,
            leftMargin=16*mm, rightMargin=16*mm, topMargin=14*mm, bottomMargin=14*mm)
        styles = getSampleStyleSheet()
        story = []

        ma_namen = ", ".join(g(m,"klarname",1) for m in ma_rows) or "–"
        start_txt = fmt_date(ab) + (f" · {antritt_zeit} Uhr" if antritt_zeit else "")
        ende_txt = fmt_date(zu) + (f" · {ende_zeit} Uhr" if ende_zeit else "")

        kopf_zeilen = [Paragraph(f"Reisekostenabrechnung {esc(rcode)}", styles["Title"]),
                       Paragraph(esc(titel), styles["Heading2"])]
        if os.path.exists("static/logo3.png"):
            try:
                logo_img = Image("static/logo3.png", width=32*mm, height=13*mm)
                kopf_tbl = Table([[kopf_zeilen, logo_img]], colWidths=[130*mm, 34*mm])
                kopf_tbl.setStyle(TableStyle([("VALIGN",(0,0),(-1,-1),"TOP"),
                                               ("ALIGN",(1,0),(1,0),"RIGHT")]))
                story.append(kopf_tbl)
            except Exception:
                story.extend(kopf_zeilen)
        else:
            story.extend(kopf_zeilen)
        story.append(Spacer(1, 3*mm))
        story.append(Paragraph(f"🚀 Start: {esc(start_txt)} &nbsp;&nbsp; 🏁 Ende: {esc(ende_txt)}", styles["Normal"]))
        story.append(Paragraph(f"Reisende: {esc(ma_namen)}", styles["Normal"]))
        story.append(Spacer(1, 6*mm))

        if zeiten_rows:
            story.append(Paragraph("Reise-/Arbeitszeiten", styles["Heading2"]))
            zs_erg = None
            zs_cfg = {}
            try:   # Stunden und Zuschläge aus den Zeiten (Einstellungen: Zuschläge)
                zs_cfg = zs.einstellungen_laden()
                zs_erg = zs.zeiten_auswerten([_zeiten_zeile(z) for z in zeiten_rows], zs_cfg)
            except Exception as ex_zs:
                print(f"[Zuschlag] Auswertung nicht möglich: {ex_zs}")
            if zs_erg:
                zeiten_daten = [["Datum","Kürzel","Reisezeit","Arbeitszeit","Reise","Arbeit","Pause","Nacht","Zuschl. (h)"]]
                pause_ergaenzt_pdf = False
                hinweise_pdf = []
                for i_z, z in enumerate(zeiten_rows):
                    tz = zs_erg["tage"][i_z]
                    nacht_z = tz["reise"]["nacht"] + tz["arbeit"]["nacht"]
                    zus_z = tz["reise"]["zuschlag"] + tz["arbeit"]["zuschlag"]
                    art_z = {"Samstag": " (Sa)", "Sonntag": " (So)", "Feiertag": " (Feiertag)"}.get(tz["tagesart"], "")
                    zeiten_daten.append([
                        fmt_date(g(z,"datum",1)) + art_z, zelle(g(z,"kuerzel",0)),
                        f"{g(z,'reise_beginn',2) or '–'} – {g(z,'reise_ende',3) or '–'}",
                        f"{g(z,'arbeit_beginn',4) or '–'} – {g(z,'arbeit_ende',5) or '–'}",
                        zs.stunden_text(tz["reise"]["min"]) if tz["reise"]["min"] else "–",
                        zs.stunden_text(tz["arbeit"]["min"]) if tz["arbeit"]["min"] else "–",
                        (zs.stunden_text(tz["pause"]["gesamt"]) + ("*" if tz["pause"]["ergaenzt"] else "")) if tz["pause"]["gesamt"] else "–",
                        zs.stunden_text(nacht_z) if nacht_z else "–",
                        zs.zuschlag_stunden_text(zus_z) if zus_z else "–"])
                    if tz["pause"]["ergaenzt"]:
                        pause_ergaenzt_pdf = True
                    for h_z in tz["hinweise"]:
                        hinweise_pdf.append(f"{fmt_date(g(z,'datum',1))} {g(z,'kuerzel',0)}: {h_z}")
                zeiten_tbl = Table(zeiten_daten, colWidths=[28*mm,12*mm,24*mm,24*mm,14*mm,14*mm,14*mm,14*mm,19*mm])
                zeiten_tbl.setStyle(tbl_style(fusszeile=False))
                story.append(zeiten_tbl)
                if pause_ergaenzt_pdf:
                    story.append(Paragraph(esc("* gesetzliche Mindestpause (§ 4 ArbZG) ergänzt. Reise und Arbeit sind die Stunden nach Abzug der Pausen."), styles["Normal"]))
                for h_pdf in hinweise_pdf:
                    story.append(Paragraph(esc("Hinweis: " + h_pdf), styles["Normal"]))
                for z_zone in zeiten_rows:
                    zd = _zeiten_zeile(z_zone)
                    zh = zeitzone.zonen_hinweis(zd, zd["land_code"])
                    if zh:
                        story.append(Paragraph(esc(f"Zeitzone {fmt_date(zd['datum'])} {zd['kuerzel']}: {zh}"), styles["Normal"]))
                story.append(Spacer(1, 3*mm))
                summe_daten = [["Summe","Reise","Arbeit","Pause","Nacht","Samstag","Sonntag","Feiertag","Zuschl. (h)"]]
                je_satz_zeilen = []
                def _summe_zeile(name, p):
                    ges = {k: p["reise"][k] + p["arbeit"][k] for k in ("min", "nacht", "samstag", "sonntag", "feiertag", "zuschlag")}
                    je_satz = dict(p["reise"]["je_satz"])
                    for satz_k, mi_k in p["arbeit"]["je_satz"].items():
                        je_satz[satz_k] = je_satz.get(satz_k, 0) + mi_k
                    summe_daten.append([zelle(name), zs.stunden_text(p["reise"]["min"]), zs.stunden_text(p["arbeit"]["min"]),
                                        zs.stunden_text(p["reise"]["pause"] + p["arbeit"]["pause"]),
                                        zs.stunden_text(ges["nacht"]), zs.stunden_text(ges["samstag"]),
                                        zs.stunden_text(ges["sonntag"]), zs.stunden_text(ges["feiertag"]),
                                        zs.zuschlag_stunden_text(ges["zuschlag"])])
                    je_satz_zeilen.append(f"{name}: {zs.je_satz_text(je_satz)}")
                for kz_p, p in sorted(zs_erg["personen"].items(), key=lambda x: str(x[0])):
                    _summe_zeile(str(kz_p), p)
                if len(zs_erg["personen"]) > 1:
                    _summe_zeile("Gesamt", zs_erg["gesamt"])
                summe_tbl = Table(summe_daten, colWidths=[22*mm,17*mm,17*mm,17*mm,17*mm,17*mm,17*mm,17*mm,21*mm])
                summe_tbl.setStyle(tbl_style(fusszeile=False))
                story.append(summe_tbl)
                story.append(Paragraph(esc("Stunden je Zuschlagssatz – " + " | ".join(je_satz_zeilen)), styles["Normal"]))
                story.append(Paragraph(esc(zs.regeln_text(zs_cfg) + " Zuschlagsstunden = Stunden × Zuschlag."), styles["Normal"]))
            else:
                zeiten_daten = [["Datum","Kürzel","Reisezeit","Arbeitszeit","Pause (Min.)"]]
                for z in zeiten_rows:
                    zd_p = _zeiten_zeile(z)
                    pause_p = " / ".join(str(x) for x in (zd_p["reise_pause_min"], zd_p["arbeit_pause_min"]) if x) or "–"
                    zeiten_daten.append([
                        fmt_date(g(z,"datum",1)), zelle(g(z,"kuerzel",0)),
                        f"{g(z,'reise_beginn',2) or '–'} – {g(z,'reise_ende',3) or '–'}",
                        f"{g(z,'arbeit_beginn',4) or '–'} – {g(z,'arbeit_ende',5) or '–'}", pause_p])
                zeiten_tbl = Table(zeiten_daten, colWidths=[28*mm,20*mm,40*mm,40*mm,25*mm])
                zeiten_tbl.setStyle(tbl_style(fusszeile=False))
                story.append(zeiten_tbl)
                for z_zone in zeiten_rows:
                    zd = _zeiten_zeile(z_zone)
                    zh = zeitzone.zonen_hinweis(zd, zd["land_code"])
                    if zh:
                        story.append(Paragraph(esc(f"Zeitzone {fmt_date(zd['datum'])} {zd['kuerzel']}: {zh}"), styles["Normal"]))
            story.append(Spacer(1, 5*mm))

        if km_rows:
            story.append(Paragraph("Gefahrene Kilometer (Firmen-/Privat-Pkw)", styles["Heading2"]))
            km_daten = [["Kürzel","Kennzeichen","Kilometer"]]
            km_summe_pdf = 0.0
            for k in km_rows:
                km_wert = float(g(k,"km",3) or 0); km_summe_pdf += km_wert
                km_daten.append([
                    zelle(g(k,"kuerzel",0)), zelle(g(k,"kennzeichen",2)), f"{km_wert:.0f} km"])
            km_daten.append(["", "Gesamt:", f"{km_summe_pdf:.0f} km"])
            km_tbl = Table(km_daten, colWidths=[30*mm,50*mm,38*mm])
            km_tbl.setStyle(tbl_style())
            story.append(km_tbl)
            story.append(Spacer(1, 5*mm))

        flug_pdf = flugsegmente_zaehlen(rcode)
        if flug_pdf["summe"] or flug_pdf["zuege"] or flug_pdf["storniert"]:
            story.append(Paragraph("Geflogene Flugsegmente", styles["Heading2"]))
            flug_daten = [["Abflug","Reisender","Flug","Strecke"]]
            for f in flug_pdf["gezaehlt"]:
                flug_daten.append([
                    (fmt_date(f["datum"]) if f["datum"] else "–") + (f" {f['zeit']}" if f["zeit"] else ""),
                    zelle(f["person"]), zelle(f["nummer"] or "–"), zelle(f"{f['von']} – {f['nach']}")])
            je_p = " · ".join(f"{n}: {c}" for n, c in flug_pdf["je_person"]) if len(flug_pdf["je_person"]) > 1 else ""
            flug_daten.append(["", "", "Gesamt:", f"{flug_pdf['summe']} Flugsegmente" + (f" ({je_p})" if je_p else "")])
            flug_tbl = Table(flug_daten, colWidths=[30*mm,38*mm,20*mm,90*mm])
            flug_tbl.setStyle(tbl_style())
            flug_tbl.setStyle(TableStyle([("ALIGN",(0,0),(-1,-1),"LEFT")]))
            story.append(flug_tbl)
            hinweise_f = []
            if flug_pdf["zuege"]:
                hinweise_f.append(f"{flug_pdf['zuege']} Zugfahrt(en), auch mit LH-Nummer")
            if flug_pdf["storniert"]:
                hinweise_f.append(f"{flug_pdf['storniert']} stornierte(r) Flug/Flüge")
            if hinweise_f:
                story.append(Paragraph("Nicht mitgezählt: " + esc(", ".join(hinweise_f)), styles["Normal"]))
            if flug_pdf["ueberschneidungen"]:
                story.append(Paragraph(f"Hinweis: {flug_pdf['ueberschneidungen']} Überschneidung(en) ungeklärt – "
                                       "die Summe kann Dubletten enthalten.", styles["Normal"]))
            story.append(Spacer(1, 5*mm))

        story.append(Paragraph("Verpflegungsmehraufwand", styles["Heading2"]))
        vma_daten = [["Datum","Land","Satz","Abzüge","Netto","Trennung"]]
        for v in vma_rows:
            dat = g(v,"datum",0)
            if isinstance(dat,str): dat = date.fromisoformat(dat[:10])
            lcode = g(v,"land_code",1) or "–"
            voll = float(g(v,"vma_satz_voll",3) or 0); halb = float(g(v,"vma_satz_halb",4) or 0)
            ist_halb = bool(g(v,"ist_halber_satz",5))
            frueh = bool(g(v,"fruehstueck",6)); mitt = bool(g(v,"mittagessen",7)); abend = bool(g(v,"abendessen",8))
            netto = float(g(v,"vma_netto",9) or 0)
            trenn = float(g(v,"trennungspauschale",10) or 0)
            abz = [x for x, ok in (("F",frueh),("M",mitt),("A",abend)) if ok]
            vma_daten.append([
                dat.strftime("%d.%m.%Y") if dat else "–", zelle(lcode),
                f"{'½ ' if ist_halb else ''}{(halb if ist_halb else voll):.2f} €",
                "/".join(abz) if abz else "–", f"{netto:.2f} €",
                f"{trenn:.2f} €" if trenn else "–"
            ])
        vma_daten.append(["", "", "", "Gesamt:", f"{vma_total_netto:.2f} €", f"{trennung_total:.2f} €"])
        vma_tbl = Table(vma_daten, colWidths=[25*mm,15*mm,25*mm,20*mm,25*mm,25*mm])
        vma_tbl.setStyle(tbl_style())
        story.append(vma_tbl)
        story.append(Spacer(1, 6*mm))

        story.append(Paragraph("Kosten (Rechnungen/Quittungen)", styles["Heading2"]))
        n_ungeprueft_pdf = sum(1 for b in rechnungen if not bool(g(b,"geprueft",14)))
        if n_ungeprueft_pdf:
            story.append(Paragraph(f"⚠ {n_ungeprueft_pdf} Beleg(e) noch nicht geprüft",
                                    styles["Normal"]))
        else:
            story.append(Paragraph("✓ Alle Belege geprüft", styles["Normal"]))
        story.append(Spacer(1, 2*mm))
        if rechnungen or rest_zeilen:
            kosten_daten = [["Datum","Anbieter","Betrag","MwSt","Final","Geprüft"]]
            for b in rechnungen:
                if (g(b,"belegart",1) or "") == "Bewirtungsbeleg":
                    continue             # Zusatzbelege stehen unten unter eigener Überschrift
                bd = g(b,"belegdatum",3)
                if isinstance(bd,str):
                    try: bd = date.fromisoformat(bd[:10])
                    except Exception: bd = None
                betrag = g(b,"betrag_brutto",4); waehrung = g(b,"waehrung",5) or "EUR"
                betrag_eur = g(b,"betrag_eur",6); betrag_eur_final = g(b,"betrag_eur_final",10)
                an_b = kat["anteile"].get(g(b,"id",0))
                if an_b:
                    betrag_eur_final = an_b["eur_final"]      # Anteil am echten Euro-Betrag der Buchung
                mwst_b = g(b,"betrag_mwst",12); land_b = g(b,"land_beleg",13) or ""
                geprueft_b = bool(g(b,"geprueft",14))
                bet_txt = f"{float(betrag):.2f} {waehrung}" if betrag else "–"
                if waehrung != "EUR" and (betrag_eur_final or betrag_eur):
                    bet_txt += f" ({float(betrag_eur_final or betrag_eur):.2f} €)"
                mwst_txt = f"{float(mwst_b):.2f} €" if mwst_b and waehrung=="EUR" and land_b=="DE" else "–"
                if waehrung == "EUR":
                    final_txt = "✓"
                elif betrag_eur_final:
                    final_txt = "✓"
                elif betrag_eur:
                    final_txt = "⚠ Schätz."
                else:
                    final_txt = "✗"
                kosten_daten.append([bd.strftime("%d.%m.%Y") if bd else "–",
                                      zelle(g(b,"anbieter",2) or "–"), bet_txt, mwst_txt,
                                      final_txt, "✓" if geprueft_b else "✗"])
            for r_rest in rest_zeilen:
                bu = deck_by_id[r_rest["buchung_ids"][0]]
                bu_row = next(x for x in belege if g(x,"id",0) == bu["id"])
                bd_r = g(bu_row,"belegdatum",3)
                if isinstance(bd_r,str):
                    try: bd_r = date.fromisoformat(bd_r[:10])
                    except Exception: bd_r = None
                bet_r = f"{r_rest['fehlt']:.2f} {r_rest['waehrung']}"
                if r_rest["waehrung"] != "EUR" and r_rest["fehlt_eur"] is not None:
                    bet_r += f" ({r_rest['fehlt_eur'] + r_rest['gebuehr_eur']:.2f} €)"
                kosten_daten.append([bd_r.strftime("%d.%m.%Y") if bd_r else "–",
                                      zelle(f"Rest Buchung #{bu['id']}: {bu.get('anbieter') or '–'}"),
                                      bet_r, "–", "vorl.", "–"])
            kosten_daten.append(["", "Gesamt:", f"{kosten_eur:.2f} €", "", "", ""])
            kosten_tbl = Table(kosten_daten, colWidths=[22*mm,58*mm,38*mm,18*mm,16*mm,18*mm])
            kosten_tbl.setStyle(tbl_style())
            story.append(kosten_tbl)
            teil_zeilen = []
            for b in rechnungen:
                tb = teil_map.get(g(b,"id",0))
                brutto_t = g(b,"betrag_brutto",4); w_t = g(b,"waehrung",5) or "EUR"
                if tb and brutto_t and w_t == tb["waehrung"] and 0 < tb["teilbetrag"] < float(brutto_t) - 0.004:
                    eur_ges = beleg_eur_mit_anteil(brutto_t, w_t, g(b,"betrag_eur",6), g(b,"betrag_eur_final",10),
                                                   g(b,"nebenkosten_eur",11), g(b,"kreditkarte_auslandsentgelt_eur",15),
                                                   kat["anteile"].get(g(b,"id",0)))
                    eur_bw = eur_ges * tb["teilbetrag"] / float(brutto_t)
                    teil_zeilen.append(
                        f"Beleg #{g(b,'id',0)} ({g(b,'anbieter',2) or '–'}, {float(brutto_t):.2f} {w_t}): "
                        f"davon Bewirtung {tb['teilbetrag']:.2f} {w_t} = {eur_bw:.2f} € ({tb['nummer']}), "
                        f"übrige Leistungen {eur_ges - eur_bw:.2f} €")
            if teil_zeilen:
                story.append(Spacer(1, 2*mm))
                story.append(Paragraph("Aufteilung Rechnung und Bewirtung (die Gesamtsumme bleibt unverändert):", styles["Normal"]))
                for zeile_t in teil_zeilen:
                    story.append(Paragraph("– " + esc(zeile_t), styles["Normal"]))
            zus_eintraege = _zusatz_eintraege([b for b in rechnungen if (g(b,"belegart",1) or "") == "Bewirtungsbeleg"],
                                              zusatz_info, belege, g, 0, 2, 3, 14)
            if zus_eintraege:
                story.append(Spacer(1, 3*mm))
                story.append(Paragraph(f"Zusatzbelege Bewirtung ({len(zus_eintraege)})", styles["Heading3"]))
                story.append(Paragraph("Eigenbelege mit Anwesenden, Anlass und Unterschrift – ohne eigenen Betrag, der Betrag steht im Originalbeleg:",
                                       styles["Normal"]))
                for e_z in zus_eintraege:
                    story.append(Paragraph("– " + esc(f"{e_z['nummer']} · {e_z['art']} · zu Beleg #{e_z['haupt_id'] or '–'} {e_z['haupt']} · "
                                                      f"Beleg #{e_z['beleg_id']} · geprüft: {'ja' if e_z['geprueft'] else 'nein'}"),
                                           styles["Normal"]))
            for nid in kat["nachweis"]:
                nb = deck_by_id[nid]
                story.append(Spacer(1, 2*mm))
                story.append(Paragraph(esc(f"Zahlungsnachweis #{nid} ({nb.get('anbieter') or '–'}, "
                                           f"{float(nb['betrag_brutto']):.2f} {nb.get('waehrung') or 'EUR'}) "
                                           "belegt die Zahlung und zählt nicht zusätzlich."), styles["Normal"]))
            if luecken_liste:
                story.append(Spacer(1, 2*mm))
                story.append(Paragraph("Hinweis: Jede Buchung braucht Rechnungen oder Quittungen. Es fehlen:", styles["Normal"]))
                for zeile_l in deckung_mod.luecken_texte(luecken_liste):
                    story.append(Paragraph("– " + esc(zeile_l), styles["Normal"]))
        else:
            story.append(Paragraph("Keine Rechnungen/Quittungen erfasst.", styles["Normal"]))

        if kat["durch_kunde"]:
            story.append(Spacer(1, 2*mm))
            story.append(Paragraph("Durch Kunde direkt bezahlt (zählt nicht in der Summe):", styles["Normal"]))
            for kid in kat["durch_kunde"]:
                kb = deck_by_id[kid]
                betrag_k = (f", {float(kb['betrag_brutto']):.2f} {kb.get('waehrung') or 'EUR'}"
                            if kb.get("betrag_brutto") else "")
                story.append(Paragraph("– " + esc(f"Beleg #{kid} ({kb.get('anbieter') or '–'}{betrag_k})"),
                                       styles["Normal"]))

        vs_daten = _vorschuss_abschluss_pdf_daten(rcode)
        if vs_daten:
            story.append(Spacer(1, 4*mm))
            story.append(Paragraph("Reisevorschuss / Bargeld-Konto (Beträge in der jeweiligen Währung)", styles["Heading3"]))
            vs_tbl = Table(vs_daten, colWidths=[34*mm,12*mm,24*mm,24*mm,22*mm,24*mm,38*mm])
            vs_tbl.setStyle(tbl_style(fusszeile=False))
            story.append(vs_tbl)
            story.append(Paragraph("Ein ausgezahlter Vorschuss ist in „Gesamt zur Abrechnung“ nicht abgezogen.",
                                   styles["Normal"]))

        story.append(Spacer(1, 6*mm))
        gesamt = vma_total_netto + trennung_total + kosten_eur
        story.append(Paragraph(f"<b>Gesamt zur Abrechnung: {gesamt:.2f} €</b>", styles["Heading2"]))

        # Anlagenverzeichnis für die im Folgenden angehängten Original-Belege
        anhaenge = [b for b in rechnungen if g(b,"s3_original",8)]
        ohne_original = [b for b in rechnungen if not g(b,"s3_original",8)]
        if anhaenge or ohne_original:
            story.append(Spacer(1, 10*mm))
            namen_mail = anlagen_namen or {}
            story.append(Paragraph("Anlagen: Original-Belege" if mit_originalen
                                   else "Anlagen: Belege als eigene PDF-Dateien in dieser E-Mail", styles["Heading2"]))
            anlagen_daten = [["Nr.", "Anbieter", "Betrag", "Seite folgt" if mit_originalen else "Datei in dieser E-Mail"]]
            for idx, b in enumerate(anhaenge, start=1):
                brutto = g(b,"betrag_brutto",4); waehrung = g(b,"waehrung",5) or "EUR"
                bet_s = f"{float(brutto):.2f} {waehrung}" if brutto else "–"
                if mit_originalen:
                    letzte = "ja"
                else:
                    letzte = zelle(namen_mail.get(g(b,"id",0)) or "nicht in dieser E-Mail")
                anlagen_daten.append([str(idx), zelle(g(b,"anbieter",2) or "–"), bet_s, letzte])
            for b in ohne_original:
                brutto = g(b,"betrag_brutto",4); waehrung = g(b,"waehrung",5) or "EUR"
                bet_s = f"{float(brutto):.2f} {waehrung}" if brutto else "–"
                anlagen_daten.append(["–", zelle(g(b,"anbieter",2) or "–"), bet_s, "kein Original vorhanden"])
            anlagen_tbl = Table(anlagen_daten, colWidths=([15*mm,80*mm,35*mm,40*mm] if mit_originalen
                                                          else [10*mm,46*mm,28*mm,82*mm]))
            anlagen_tbl.setStyle(tbl_style(fusszeile=False))
            story.append(anlagen_tbl)

        doc.build(story)
        report_bytes = buf.getvalue()

        # Original-Belege als Anhang anfügen (jeweils alle Seiten des Originals)
        import pypdf
        writer = pypdf.PdfWriter()
        for seite in pypdf.PdfReader(io.BytesIO(report_bytes)).pages:
            writer.add_page(seite)
        anhang_fehler = []
        for b in (anhaenge if mit_originalen else []):
            try:
                original_bytes = s3_download(g(b,"s3_original",8))
                for seite in pypdf.PdfReader(io.BytesIO(original_bytes)).pages:
                    writer.add_page(seite)
            except Exception as e:
                anhang_fehler.append(f'Beleg #{g(b,"id",0)}: {e}')
        out = io.BytesIO()
        writer.write(out)
        pdf_bytes = out.getvalue()

        from fastapi.responses import Response
        return Response(content=pdf_bytes, media_type="application/pdf",
                        headers={"Content-Disposition": f"inline; filename=Abschluss_{rcode}.pdf"})
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:800]}</pre>'))


@app.get("/test-openai")
async def test_openai():
    """Testet die OpenAI API-Verbindung."""
    import httpx, os
    if not OPENAI_KEY:
        return {"status": "fehler", "detail": "OPENAI_API_KEY nicht gesetzt"}
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                OPENAI_URL,
                headers={"Authorization": f"Bearer {OPENAI_KEY}",
                         "Content-Type": "application/json"},
                json={"model": OPENAI_MODEL,
                      "messages": [{"role": "user",
                                    "content": "Antworte nur mit: OK"}],
                      "max_tokens": 5})
            if resp.status_code == 200:
                antwort = resp.json()["choices"][0]["message"]["content"]
                return {"status": "ok", "antwort": antwort, "modell": OPENAI_MODEL}
            else:
                return {"status": "fehler", "http": resp.status_code,
                        "detail": resp.text[:200]}
    except Exception as e:
        import traceback
        return {"status": "fehler", "detail": str(e),
                "trace": traceback.format_exc()[:500]}


# ── Login / Logout / Ersteinrichtung ───────────────────────────────────────────
def login_seite(fehler: str = "", next_url: str = "/") -> str:
    return f"""<!DOCTYPE html>
<html lang="de"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Login – Herrhammer Reisekosten</title><style>{CSS}</style></head>
<body>
<main style="max-width:380px;margin:80px auto">
  <div style="text-align:center;margin-bottom:24px">
    <img src="/static/logo3.png" alt="Herrhammer" style="height:40px">
  </div>
  <div class="card"><div class="card-body">
    <h1 class="page-title" style="font-size:18px;margin-bottom:16px">Anmelden</h1>
    {f'<div class="alert alert-err" style="margin-bottom:12px">{fehler}</div>' if fehler else ''}
    <form method="post" action="/login">
      <input type="hidden" name="next" value="{next_url}">
      <div class="form-group">
        <label>Kürzel</label>
        <input type="text" name="kuerzel" required autofocus maxlength="5" style="text-transform:uppercase">
      </div>
      <div class="form-group">
        <label>Passwort</label>
        <input type="password" name="passwort" required>
      </div>
      <button type="submit" class="btn btn-primary" style="width:100%;margin-top:8px">Anmelden</button>
    </form>
  </div></div>
</main>
</body></html>"""

@app.get("/login", response_class=HTMLResponse)
def login_form(next: str = "/"):
    return HTMLResponse(login_seite(next_url=next))

@app.post("/login")
async def login_post(request: Request):
    form = await request.form()
    kuerzel = (form.get("kuerzel") or "").strip()
    passwort = (form.get("passwort") or "")
    next_url = (form.get("next") or "/").strip() or "/"
    ma = login_pruefen(kuerzel, passwort)
    if not ma:
        return HTMLResponse(login_seite("Kürzel oder Passwort falsch.", next_url))
    request.session["kuerzel"] = ma["kuerzel"]
    request.session["klarname"] = ma["klarname"]
    return RedirectResponse(next_url if next_url.startswith("/") else "/", status_code=303)

@app.get("/logout")
def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login", status_code=303)

@app.get("/setup", response_class=HTMLResponse)
def setup_form():
    if hat_bereits_passwoerter():
        return HTMLResponse(shell("Gesperrt",
            '<div class="alert alert-err">Die Ersteinrichtung ist bereits abgeschlossen. '
            'Bitte über <a href="/login">Login</a> anmelden.</div>'))
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("SELECT kuerzel, klarname FROM mitarbeiter WHERE aktiv=TRUE ORDER BY klarname")
        rows = cur.fetchall()
        cur.close(); db.close()
        opts = "".join(
            f'<option value="{(r[0] if isinstance(r,tuple) else r["kuerzel"])}">'
            f'{(r[0] if isinstance(r,tuple) else r["kuerzel"])} – {(r[1] if isinstance(r,tuple) else r["klarname"])}</option>'
            for r in rows)
    except Exception:
        opts = ""
    content = f"""
    <div style="max-width:420px;margin:0 auto">
      <div class="card"><div class="card-body">
        <h1 class="page-title" style="font-size:18px">Ersteinrichtung – erstes Passwort vergeben</h1>
        <p style="font-size:13px;color:var(--muted);margin-bottom:16px">
          Es ist noch kein Login im System hinterlegt. Wähle einen bestehenden Mitarbeiter
          und vergib das erste Passwort. Danach ist diese Seite gesperrt.</p>
        {'<div class="alert alert-warn">Es sind noch keine Mitarbeiter angelegt – lege zuerst über die Datenbank/Import einen an, oder wende dich an den Entwickler.</div>' if not opts else f'''
        <form method="post" action="/setup">
          <div class="form-group">
            <label>Mitarbeiter</label>
            <select name="kuerzel" required>{opts}</select>
          </div>
          <div class="form-group">
            <label>Neues Passwort</label>
            <input type="password" name="passwort" required minlength="8">
          </div>
          <div class="form-group">
            <label>Passwort wiederholen</label>
            <input type="password" name="passwort2" required minlength="8">
          </div>
          <button type="submit" class="btn btn-primary" style="width:100%">Passwort setzen</button>
        </form>'''}
      </div></div>
    </div>"""
    return HTMLResponse(shell("Ersteinrichtung", content))

@app.post("/setup")
async def setup_post(request: Request):
    if hat_bereits_passwoerter():
        return HTMLResponse(shell("Gesperrt", '<div class="alert alert-err">Ersteinrichtung bereits abgeschlossen.</div>'))
    form = await request.form()
    kuerzel = (form.get("kuerzel") or "").strip().upper()
    pw1 = form.get("passwort") or ""; pw2 = form.get("passwort2") or ""
    if not kuerzel or len(pw1) < 8 or pw1 != pw2:
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Passwörter fehlen, stimmen nicht überein oder sind zu kurz (min. 8 Zeichen).</div>'
            '<a href="/setup" class="btn btn-secondary">Zurück</a>'))
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE mitarbeiter SET passwort_hash={P} WHERE kuerzel={P}",
                    (passwort_hashen(pw1), kuerzel))
        db.commit(); cur.close(); db.close()
        return RedirectResponse("/login", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

def eigenbelege_pflichtfelder_reparieren() -> None:
    """Setzt Eigenbelege (Bewirtung, Vorschuss), die fälschlich als 'fehlende Pflichtfelder' markiert wurden,
    wieder auf vollständig. Idempotent, ändert nur diese Belegarten."""
    try:
        db = get_db(); cur = db.cursor()
        cur.execute(f"""UPDATE belege SET pflichtfelder_ok = {'TRUE' if is_postgres() else '1'},
                        fehlende_felder = '[]', status = 'ok'
                        WHERE belegart IN {EIGENBELEG_SQL}
                        AND pflichtfelder_ok = {'FALSE' if is_postgres() else '0'}""")
        db.commit(); cur.close(); db.close()
    except Exception:
        pass


def bewirtung_kosten_reparieren() -> None:
    """Hält Belege in Ordnung (idempotent, günstig):
    1. beschädigte Bewirtungs-/Vorschussbelege aus den Buchungsdaten wiederherstellen,
    2. Bewirtungsbeleg ohne eigenen Betrag/Kurs (siehe bw.kosten_abgleichen),
    3. Wechselkurse in der Schreibweise 'Fremdwährung je 1 EUR' auf 'EUR je 1 Fremdwährung' umstellen."""
    try:
        db = get_db()
        try:
            bw.eigenbelege_wiederherstellen(db)
            vs.eigenbelege_wiederherstellen(db)
            bw.kosten_abgleichen(db)
            mod_beleg.kurse_vereinheitlichen(db)
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
    except Exception:
        pass


@app.get("/init")
def init():
    """Legt Tabellen an. Bestehende Tabellen werden NICHT gelöscht."""
    try:
        db = get_db(); cur = db.cursor()
        for sql in get_schema():
            cur.execute(sql)
        db.commit()
        for sql in get_migrations():
            try:
                cur.execute(sql)
                db.commit()
            except Exception:
                db.rollback()
        cur.close(); db.close()
        repair_legacy_columns()
        migriere_verknuepfungen_zu_gruppen()
        eigenbelege_pflichtfelder_reparieren()
        bewirtung_kosten_reparieren()
        mod_visa.tabelle_sichern()
        return {"status": "ok", "version": APP_VERSION,
                "db": "postgresql" if is_postgres() else "sqlite"}
    except Exception as e:
        return {"status": "fehler", "detail": str(e)}

@app.get("/init-reset")
def init_reset(confirm: str = ""):
    """
    Löscht ALLE Tabellen und legt sie neu an.
    Nur aufrufen mit ?confirm=ja
    """
    if confirm != "ja":
        return {"status": "warten",
                "hinweis": "Aufruf mit ?confirm=ja um alle Daten zu löschen und neu anzulegen"}
    try:
        db = get_db(); cur = db.cursor()
        # Tabellen in richtiger Reihenfolge löschen (Foreign Keys beachten)
        for tbl in ["belege", "reise_laender", "reise_mitarbeiter", "reisen", "mitarbeiter"]:
            try:
                cur.execute(f"DROP TABLE IF EXISTS {tbl} CASCADE")
            except: pass
        db.commit()
        # Neu anlegen
        for sql in get_schema():
            cur.execute(sql)
        db.commit(); cur.close(); db.close()
        return {"status": "ok", "aktion": "reset+init", "version": APP_VERSION,
                "db": "postgresql" if is_postgres() else "sqlite"}
    except Exception as e:
        return {"status": "fehler", "detail": str(e)}

@app.get("/health")
def health():
    """
    Bewusst extrem leichter, öffentlicher Endpunkt OHNE Datenbankzugriff –
    gedacht zum reinen "Wach halten" des Servers (Render-Free-Tier schläft
    nach 15 Min. ganz ohne Traffic ein). Unabhängig von der Flug-/Bahn-Alert-
    Logik, damit die App auch wach bleibt, falls jener Cron-Job mal ausfällt
    oder deaktiviert wird.
    """
    return {"status": "ok"}

@app.get("/version")
def version():
    return {"version": APP_VERSION,
            "db": "postgresql" if is_postgres() else "sqlite"}

# ── Dashboard ──────────────────────────────────────────────────────────────────

def todo_liste_laden() -> list:
    """
    Konsolidierte Aufgabenliste für Organisatoren: alles, was noch offen ist,
    bis eine Reise final abgerechnet werden kann. Zeigt IMMER alle Belege/
    Reisen (nicht auf einzelne Mitarbeiter gefiltert) – nur für Organisatoren
    gedacht. Alle Zeilen verlinken auf die zentrale /todo-Seite (dort als
    anklickbare Tabelle statt pauschal zur ganzen Belegliste).
    """
    db = get_db(); cur = db.cursor()
    P = ph()
    today = date.today().isoformat()
    aufgaben = []

    try:
        # 1. Betrag final noch nicht bestätigt: nur Bar-Belege in Fremdwährung (nur KI-Schätzung vorhanden).
        #    Kreditkarten-Belege stehen unter 1b (Abgleich mit der VISA-Abrechnung) und werden hier nicht doppelt gemeldet.
        cur.execute(f"""SELECT COUNT(*) FROM belege
            WHERE waehrung != 'EUR' AND betrag_eur_final IS NULL AND betrag_brutto IS NOT NULL
            AND zahlungsart = 'Bar' AND {rab.sql_beleg_reise_offen()}""")
        n = cur.fetchone()[0]
        if n:
            aufgaben.append({"icon": "💶", "prio": "warn",
                "text": f'Betrag final noch nicht bestätigt ({n} Bar-Beleg{"e" if n!=1 else ""})',
                "sub": "Bar in Fremdwährung, nur KI-Schätzung vorhanden",
                "url": "/todo"})
    except Exception: pass

    try:
        # 1b. Kreditkarten-Belege aus dem Ausland, noch nicht mit der VISA-Abrechnung abgeglichen
        cur.execute(f"SELECT COUNT(*) FROM belege b WHERE {_KK_AUSLAND_WHERE} AND b.kk_abrechnung_datum IS NULL "
                    f"AND {rab.sql_beleg_reise_offen('b')}")
        n = cur.fetchone()[0]
        if n:
            aufgaben.append({"icon": "🌍", "prio": "warn",
                "text": f'Kreditkarte Ausland: {n} Beleg{"e" if n!=1 else ""} mit der VISA-Abrechnung abgleichen',
                "sub": "Fremdwährung oder EUR im Ausland, Euro-Betrag und Gebühr nachtragen",
                "url": "/einstellungen/kreditkarten/ausland"})
    except Exception: pass

    try:
        # 2. Belege noch nicht geprüft, obwohl die Reise bereits zurück ist
        cur.execute(f"""SELECT COUNT(*) FROM belege b
            JOIN reisen r ON r.code = b.reise_code
            WHERE b.belegart IN {PRUEF_SQL} AND b.geprueft = {'FALSE' if is_postgres() else '0'}
            AND r.rueckkehr < {P} AND COALESCE(r.status,'aktiv') = 'aktiv' AND r.abgeschlossen_am IS NULL""", (today,))
        n = cur.fetchone()[0]
        if n:
            aufgaben.append({"icon": "✅", "prio": "danger",
                "text": f'Belege noch nicht geprüft ({n})',
                "sub": "Reise bereits abgeschlossen",
                "url": "/todo"})
    except Exception: pass

    try:
        # 3. Reisen, bei denen alle prüfpflichtigen Belege geprüft sind, die aber noch nicht an Habel gesendet wurden
        #    (seit v3.85 geht jeder Beleg in einer eigenen Mail, die Abrechnung zuletzt; die Aufgabe bleibt, bis beides raus ist)
        cur.execute(f"""SELECT r.code FROM reisen r
            WHERE r.rueckkehr < {P} AND r.abgeschlossen_am IS NULL
            AND EXISTS (SELECT 1 FROM belege b WHERE b.reise_code = r.code AND b.belegart IN {PRUEF_SQL})
            AND (EXISTS (SELECT 1 FROM belege b WHERE b.reise_code = r.code
                         AND b.belegart IN {PRUEF_SQL} AND b.dms_versendet_am IS NULL)
                 OR NOT EXISTS (SELECT 1 FROM app_einstellungen e WHERE e.schluessel = 'habel_abrechnung:' || r.code))
            AND NOT EXISTS (SELECT 1 FROM belege b WHERE b.reise_code = r.code
                        AND b.belegart IN {PRUEF_SQL} AND b.geprueft = {'FALSE' if is_postgres() else '0'})
            ORDER BY r.rueckkehr""", (today,))
        codes_habel = [(x[0] if isinstance(x, tuple) else x["code"]) for x in cur.fetchall()]
        if codes_habel:
            n_h = len(codes_habel)
            aufgaben.append({"icon": "📤", "prio": "info",
                "text": f'{n_h} Reise{"n" if n_h != 1 else ""} bereit zur Übergabe an Habel',
                "sub": ", ".join(codes_habel[:5]) + (" …" if n_h > 5 else ""),
                "url": f"/reise/{codes_habel[0]}/habel" if n_h == 1 else "/todo"})
    except Exception: pass

    try:
        # 4. Fehlende Pflichtfelder
        cur.execute(f"""SELECT COUNT(*) FROM belege
            WHERE pflichtfelder_ok = {'FALSE' if is_postgres() else '0'} AND {rab.sql_beleg_reise_offen()}""")
        n = cur.fetchone()[0]
        if n:
            aufgaben.append({"icon": "⚠", "prio": "danger",
                "text": f'Pflichtfelder fehlen ({n})',
                "sub": "",
                "url": "/todo"})
    except Exception: pass

    try:
        # 5. Reisen abgeschlossen (Rückkehr liegt bereits zurück), aber noch
        # mindestens ein Rechnungs-/Quittungsbeleg ungeprüft oder ungesendet
        cur.execute(f"""SELECT DISTINCT r.code, r.titel FROM reisen r
            WHERE r.rueckkehr < {P} AND COALESCE(r.status,'aktiv') = 'aktiv' AND r.abgeschlossen_am IS NULL AND EXISTS (
                SELECT 1 FROM belege b WHERE b.reise_code = r.code
                AND b.belegart IN {PRUEF_SQL}
                AND (b.geprueft = {'FALSE' if is_postgres() else '0'} OR b.dms_versendet_am IS NULL)
            )""", (today,))
        rows = cur.fetchall()
        if rows:
            aufgaben.append({"icon": "🧾", "prio": "info",
                "text": f'Reisen abgeschlossen, aber noch nicht final abgerechnet ({len(rows)})',
                "sub": "Rückkehr liegt bereits zurück",
                "url": "/todo"})
    except Exception: pass

    try:
        # 6. Bargeld-Konto / Reisevorschuss: unbestätigte Buchungen, offene Rückgabe, Bar-Belege ohne Zuordnung
        vs_reisen = _vorschuss_todo_laden()
        if vs_reisen:
            aufgaben.append({"icon": "💵", "prio": "warn",
                "text": f'Reisevorschuss: offene Punkte bei {len(vs_reisen)} Reise{"n" if len(vs_reisen)!=1 else ""}',
                "sub": "Bestätigung, Rückgabe oder Bar-Belege klären",
                "url": "/todo"})
    except Exception: pass

    try:
        # 7. A1-Bescheinigung bei Reisen in Europa (vor der Abreise nötig)
        a1_t = rab.ohne_abgeschlossene(mod_a1.a1_todos())
        if a1_t:
            bald = [t for t in a1_t if t["abreise"] and (t["abreise"] - date.today()).days <= 14]
            aufgaben.append({"icon": "🛂", "prio": "danger" if bald else "warn",
                "text": f'A1-Bescheinigung offen bei {len(a1_t)} Reise{"n" if len(a1_t)!=1 else ""}',
                "sub": ", ".join(t["reise_code"] for t in a1_t[:5]) + (" …" if len(a1_t) > 5 else ""),
                "url": f"/reise/{a1_t[0]['reise_code']}#a1" if len(a1_t) == 1 else "/todo"})
    except Exception: pass

    try:
        # 8. Einreisegenehmigung (eTA/ESTA/eVisa): Vorschlag fürs Visa-Profil noch nicht übernommen
        vv = rab.ohne_abgeschlossene(mod_visum.offene_vorschlaege())
        if vv:
            aufgaben.append({"icon": "🛂", "prio": "warn",
                "text": f'Visum-Vorschlag prüfen ({len(vv)})',
                "sub": ", ".join(mod_visum.todo_text(t) for t in vv[:3]) + (" …" if len(vv) > 3 else ""),
                "url": f"/beleg/{vv[0]['id']}#visum" if len(vv) == 1 else "/todo"})
    except Exception: pass

    try:
        # 10. Zusatzbelege zur Verpflegung fehlen (Abschluss gesperrt)
        for t in rab.ohne_abgeschlossene(zb.alle_offenen()):
            aufgaben.append({"icon": "🍽", "prio": "warn",
                "text": f'Zusatzbeleg Verpflegung fehlt bei {t["reise_code"]} ({t["anzahl"]})',
                "sub": "Anwesende, Anlass und Unterschrift – ohne sie ist der Abschluss gesperrt",
                "url": f'/reise/{t["reise_code"]}#zusatzbeleg'})
    except Exception: pass

    try:
        # 10b. v3.82: Erklärung des Reisenden fehlt bzw. Freigabe wartet
        for t in rab.ohne_abgeschlossene(erkl.alle_offenen()):
            if t["fehlt"]:
                aufgaben.append({"icon": "✍", "prio": "warn",
                    "text": f'Erklärung des Reisenden fehlt bei {t["reise_code"]} ({t["fehlt"]})',
                    "sub": "Unterschrift unter die Abrechnung – ohne sie ist die Übergabe an Habel gesperrt",
                    "url": f'/reise/{t["reise_code"]}#erklaerung'})
            if t["freigabe"]:
                aufgaben.append({"icon": "✅", "prio": "warn",
                    "text": f'Freigabe wartet bei {t["reise_code"]} ({t["freigabe"]})',
                    "sub": "Abrechnung prüfen und freigeben (Vier-Augen-Prinzip)",
                    "url": f'/reise/{t["reise_code"]}#erklaerung'})
    except Exception: pass

    try:
        # 9. Abgesagte/verschobene Reisen: offene Punkte der Abwicklung und erwartete Erstattungen
        for t in rab.ohne_abgeschlossene(abw.offene_aufgaben(), "code"):
            teile = []
            if t["offen"]:
                teile.append(f'{t["offen"]} Punkt{"e" if t["offen"] != 1 else ""} offen')
            if t["erstattung"]:
                teile.append(f'Erstattung erwartet{(" " + abw.euro(t["erstattung_summe"])) if t["erstattung_summe"] else ""}')
            aufgaben.append({"icon": "🚫", "prio": "warn",
                "text": f'Abwicklung {t["code"]} ({"verschoben" if t["status"] == "verschoben" else "storniert"})',
                "sub": " · ".join(teile) + (f' – {t["titel"]}' if t["titel"] else ""),
                "url": f'/reise/{t["code"]}/abwicklung'})
    except Exception: pass

    cur.close(); db.close()
    return aufgaben


def todo_belege_laden() -> list:
    """
    Liefert JEDEN betroffenen Beleg genau einmal, mit ALLEN auf ihn
    zutreffenden Problemen als Liste – für die anklickbare Tabelle auf /todo.
    """
    db = get_db(); cur = db.cursor()
    P = ph()
    today = date.today().isoformat()

    cur.execute(f"""SELECT b.id, b.reise_code, b.anbieter, b.betrag_brutto, b.waehrung,
            b.belegdatum, b.betrag_eur_final, b.geprueft, b.dms_versendet_am,
            b.pflichtfelder_ok, b.belegart,
            CASE WHEN COALESCE(r.status,'aktiv') = 'aktiv' THEN r.rueckkehr ELSE NULL END AS rueckkehr, b.zahlungsart
        FROM belege b LEFT JOIN reisen r ON r.code = b.reise_code
        WHERE r.abgeschlossen_am IS NULL
        ORDER BY b.erstellt DESC""")
    rows = cur.fetchall()
    cur.close(); db.close()

    def g(row, k, i): return row[k] if hasattr(row, 'keys') else row[i]

    def rueckkehr_vorbei(rk) -> bool:
        if isinstance(rk, str):
            try: rk = date.fromisoformat(rk[:10])
            except Exception: return False
        return bool(rk) and rk < date.today()

    # Buchungen ohne (vollständige) Rechnung/Quittung – erst nach der Rückkehr ein Problem
    luecken_je_beleg = {}
    for code in {g(r,"reise_code",1) for r in rows
                 if g(r,"reise_code",1) and deckung_mod.ist_buchung(g(r,"belegart",10)) and rueckkehr_vorbei(g(r,"rueckkehr",11))}:
        try:
            for l in deckung_mod.luecken(deckung_mod.belege_der_reise(code)):
                luecken_je_beleg[l["buchung_id"]] = l
        except Exception:
            pass

    ergebnis = []
    for r in rows:
        probleme = []
        waehrung = g(r,"waehrung",4) or "EUR"
        betrag_brutto = g(r,"betrag_brutto",3)
        betrag_eur_final = g(r,"betrag_eur_final",6)
        geprueft = bool(g(r,"geprueft",7))
        dms_versendet = g(r,"dms_versendet_am",8)
        pflicht_ok = g(r,"pflichtfelder_ok",9)
        belegart = g(r,"belegart",10) or ""
        rueckkehr = g(r,"rueckkehr",11)

        # nur Bar-Belege in Fremdwährung; bei Kreditkarte liefert die VISA-Abrechnung den Euro-Betrag (eigene Aufgabe)
        if (g(r,"zahlungsart",12) or "") == "Bar" and waehrung != "EUR" \
                and betrag_eur_final is None and betrag_brutto is not None:
            probleme.append("💶 Betrag final offen")
        if belegart in PRUEF_BELEGARTEN:
            rueckkehr_d = rueckkehr
            if isinstance(rueckkehr_d, str):
                try: rueckkehr_d = date.fromisoformat(rueckkehr_d[:10])
                except Exception: rueckkehr_d = None
            if not geprueft and rueckkehr_d and rueckkehr_d < date.today():
                probleme.append("✅ Nicht geprüft")
        if pflicht_ok is False or pflicht_ok == 0:
            probleme.append("⚠ Pflichtfelder fehlen")
        l_b = luecken_je_beleg.get(g(r,"id",0))
        if l_b:
            probleme.append(f"🧾 Rechnung/Quittung fehlt noch ({l_b['fehlt']:.2f} {l_b['waehrung']})"
                            if l_b["fehlt"] else "🧾 Rechnung/Quittung fehlt noch")

        if probleme:
            ergebnis.append({
                "id": g(r,"id",0), "reise_code": g(r,"reise_code",1) or "–",
                "anbieter": g(r,"anbieter",2) or "–", "betrag": betrag_brutto,
                "waehrung": waehrung, "belegdatum": g(r,"belegdatum",5),
                "probleme": probleme,
            })
    return ergebnis


def todo_reisen_laden() -> list:
    """Reisen, die zurück, aber noch nicht final abgerechnet sind (für /todo)."""
    db = get_db(); cur = db.cursor()
    P = ph()
    today = date.today().isoformat()
    cur.execute(f"""SELECT DISTINCT r.code, r.titel, r.rueckkehr FROM reisen r
        WHERE r.rueckkehr < {P} AND COALESCE(r.status,'aktiv') = 'aktiv' AND r.abgeschlossen_am IS NULL AND EXISTS (
            SELECT 1 FROM belege b WHERE b.reise_code = r.code
            AND b.belegart IN {PRUEF_SQL}
            AND (b.geprueft = {'FALSE' if is_postgres() else '0'} OR b.dms_versendet_am IS NULL)
        ) ORDER BY r.rueckkehr DESC""", (today,))
    rows = cur.fetchall()
    cur.close(); db.close()
    return rows



# ── Dashboard + Mitarbeiter ───────────────────────────────────────────────────
@app.get("/todo", response_class=HTMLResponse)
def todo_seite(request: Request):
    """Zentrale ToDo-Seite für Organisatoren: jeder betroffene Beleg als eigene
    Zeile mit allen zutreffenden Problemen, direkt anklickbar."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren haben Zugriff auf die ToDo-Liste.</div>'), status_code=403)
    try:
        belege = todo_belege_laden()
        reisen = todo_reisen_laden()

        def get(r, k, i): return r[k] if hasattr(r, 'keys') else r[i]

        beleg_zeilen = ""
        for b in belege:
            bet_s = f"{float(b['betrag']):.2f} {b['waehrung']}" if b['betrag'] else "–"
            probleme_html = " ".join(
                f'<span style="font-size:11px;background:var(--bg);color:var(--muted);'
                f'padding:2px 8px;border-radius:10px;white-space:nowrap">{p}</span>'
                for p in b["probleme"])
            beleg_zeilen += f"""<tr>
                <td><a href="/beleg/{b['id']}" style="color:var(--blue);font-weight:600;
                    text-decoration:none">#{b['id']}</a></td>
                <td style="font-family:monospace;font-size:12px;color:var(--blue)">{b['reise_code']}</td>
                <td>{b['anbieter']}</td>
                <td style="text-align:right;font-family:monospace">{bet_s}</td>
                <td>{fmt_date(b['belegdatum'])}</td>
                <td><div style="display:flex;gap:4px;flex-wrap:wrap">{probleme_html}</div></td>
            </tr>"""

        vs_zeilen = ""
        for v in _vorschuss_todo_laden():
            vs_zeilen += (f'<tr><td><a href="/reise/{v["reise_code"]}/vorschuss" style="color:var(--blue);font-weight:600;'
                          f'text-decoration:none">{v["reise_code"]}</a></td><td>{v["titel"]}</td>'
                          f'<td>{"<br>".join(v["punkte"])}</td>'
                          f'<td><a href="/reise/{v["reise_code"]}/vorschuss" class="btn btn-secondary btn-sm">Öffnen</a></td></tr>')

        reisen_zeilen = ""
        for r in reisen:
            code = get(r,"code",0); titel = get(r,"titel",1); rueckkehr = get(r,"rueckkehr",2)
            reisen_zeilen += f"""<tr>
                <td><a href="/reise/{code}/abschluss" style="color:var(--blue);font-weight:600;
                    text-decoration:none">{code}</a></td>
                <td>{titel}</td>
                <td>{fmt_date(rueckkehr)}</td>
                <td style="font-size:12px">{habel_reise_status_html(code)}</td>
                <td style="white-space:nowrap">
                  <a href="/reise/{code}/abschluss" class="btn btn-secondary btn-sm">Abschluss ansehen</a>
                  <a href="/reise/{code}/habel" class="btn btn-secondary btn-sm">📤 Habel</a></td>
            </tr>"""

        try:
            n_kk = kk_ausland_offen_anzahl()
        except Exception:
            n_kk = 0
        kk_banner = (f'<div class="alert alert-warn" style="margin-bottom:20px">🌍 <b>{n_kk} Kreditkarten-Beleg{"e" if n_kk != 1 else ""} '
                     f'aus dem Ausland</b> {"warten" if n_kk != 1 else "wartet"} auf den Abgleich mit der VISA-Abrechnung. '
                     '<a href="/einstellungen/kreditkarten/ausland" style="font-weight:600">Liste öffnen →</a></div>') if n_kk else ""

        try:
            a1_liste = mod_a1.a1_todos()
        except Exception:
            a1_liste = []
        a1_zeilen = ""
        for t in a1_liste:
            a1_zeilen += (f'<tr><td><a href="/reise/{t["reise_code"]}#a1" style="color:var(--blue);font-weight:600;'
                          f'text-decoration:none">{t["reise_code"]}</a></td><td>{_bw_e(t["titel"])}</td>'
                          f'<td>{fmt_date(t["abreise"])}</td><td>{mod_a1.laender_text(t["laender"])}</td>'
                          f'<td>{_bw_e(mod_a1.todo_text(t))}</td>'
                          f'<td><a href="/reise/{t["reise_code"]}#a1" class="btn btn-secondary btn-sm">A1 verwalten</a></td></tr>')

        try:
            visum_offen = mod_visum.offene_vorschlaege()
        except Exception:
            visum_offen = []
        visum_zeilen = "".join(
            f'<tr><td><a href="/beleg/{t["id"]}#visum" style="color:var(--blue);font-weight:600;text-decoration:none">#{t["id"]}</a></td>'
            f'<td>{_bw_e(t["reise_code"] or "–")}</td><td>{_bw_e(mod_visum.todo_text(t))}</td><td>{_bw_e(t["anbieter"] or "–")}</td>'
            f'<td><a href="/beleg/{t["id"]}#visum" class="btn btn-secondary btn-sm">Vorschlag prüfen</a></td></tr>'
            for t in visum_offen)
        visum_card = (
            f'<div class="card" style="margin-bottom:20px"><div class="card-header"><span class="card-title">'
            f'🛂 Visum-Vorschläge – ins Visa-Profil übernehmen ({len(visum_offen)})</span></div><div class="table-wrap"><table>'
            f'<thead><tr><th>Beleg</th><th>Reise</th><th>Visum</th><th>Anbieter</th><th></th></tr></thead>'
            f'<tbody>{visum_zeilen}</tbody></table></div></div>') if visum_offen else ""

        abw_zeilen = ""
        for t in abw.offene_aufgaben():
            abw_zeilen += (f'<tr><td><a href="/reise/{t["code"]}/abwicklung" style="color:var(--blue);font-weight:600;'
                           f'text-decoration:none">{t["code"]}</a></td><td>{_bw_e(t["titel"])}</td>'
                           f'<td>{"verschoben" if t["status"] == "verschoben" else "storniert"}</td>'
                           f'<td>{t["offen"]} offen{(", Erstattung erwartet " + abw.euro(t["erstattung_summe"])) if t["erstattung"] else ""}</td>'
                           f'<td><a href="/reise/{t["code"]}/abwicklung" class="btn btn-secondary btn-sm">Abwicklung</a></td></tr>')
        abw_card = (
            '<div class="card" style="margin-bottom:20px"><div class="card-header"><span class="card-title">'
            '🚫 Abgesagte / verschobene Reisen – Abwicklung offen</span></div><div class="table-wrap"><table>'
            '<thead><tr><th>Reise</th><th>Titel</th><th>Status</th><th>Offen</th><th></th></tr></thead>'
            f'<tbody>{abw_zeilen}</tbody></table></div></div>') if abw_zeilen else ""

        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px">
          <h1 class="page-title" style="margin:0">📋 Offene Aufgaben</h1>
          <a href="/" class="btn btn-secondary">← Dashboard</a>
        </div>
        {kk_banner}
        {abw_card}

        <div class="card" style="margin-bottom:20px">
          <div class="card-header"><span class="card-title">🛂 A1-Bescheinigung – Reisen in Europa ({len(a1_liste)})</span></div>
          <div class="table-wrap">
            <table>
              <thead><tr><th>Reise</th><th>Titel</th><th>Abreise</th><th>Länder</th><th>Offen</th><th></th></tr></thead>
              <tbody>
                {a1_zeilen or '<tr><td colspan="6" class="empty-state">Keine offenen A1-Bescheinigungen 🎉</td></tr>'}
              </tbody>
            </table>
          </div>
        </div>
        {visum_card}

        <div class="card" style="margin-bottom:20px">
          <div class="card-header"><span class="card-title">Belege mit offenen Punkten ({len(belege)})</span></div>
          <div class="table-wrap">
            <table>
              <thead><tr>
                <th>Beleg</th><th>Reise</th><th>Anbieter</th><th style="text-align:right">Betrag</th>
                <th>Datum</th><th>Probleme</th>
              </tr></thead>
              <tbody>
                {beleg_zeilen or '<tr><td colspan="6" class="empty-state">Keine offenen Belege 🎉</td></tr>'}
              </tbody>
            </table>
          </div>
        </div>

        <div class="card" style="margin-bottom:20px">
          <div class="card-header"><span class="card-title">💵 Reisevorschuss / Bargeld-Konto – offene Punkte</span></div>
          <div class="table-wrap">
            <table>
              <thead><tr><th>Reise</th><th>Titel</th><th>Offen</th><th></th></tr></thead>
              <tbody>
                {vs_zeilen or '<tr><td colspan="4" class="empty-state">Keine offenen Punkte 🎉</td></tr>'}
              </tbody>
            </table>
          </div>
        </div>

        <div class="card">
          <div class="card-header"><span class="card-title">Reisen abgeschlossen, aber noch nicht final abgerechnet ({len(reisen)})</span></div>
          <div class="table-wrap">
            <table>
              <thead><tr><th>Reise</th><th>Titel</th><th>Rückkehr</th><th>Übergabe an Habel</th><th></th></tr></thead>
              <tbody>
                {reisen_zeilen or '<tr><td colspan="5" class="empty-state">Keine offenen Reisen 🎉</td></tr>'}
              </tbody>
            </table>
          </div>
        </div>"""
        return HTMLResponse(shell("Offene Aufgaben", content, "start"))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:800]}</pre>'))


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        today = date.today()

        # Mitarbeiter
        cur.execute("SELECT COUNT(*) FROM mitarbeiter WHERE aktiv = TRUE"
                    if is_postgres()
                    else "SELECT COUNT(*) FROM mitarbeiter WHERE aktiv = 1")
        ma_count = cur.fetchone()[0]

        # Alle Reisen mit Mitarbeitern
        if is_postgres():
            cur.execute("""SELECT r.code, r.titel, r.abreise, r.rueckkehr,
                STRING_AGG(rm.kuerzel, ', ' ORDER BY rm.kuerzel) as ma
                FROM reisen r
                LEFT JOIN reise_mitarbeiter rm ON rm.reise_code = r.code
                WHERE COALESCE(r.status,'aktiv') = 'aktiv'
                GROUP BY r.code, r.titel, r.abreise, r.rueckkehr
                ORDER BY r.abreise DESC""")
        else:
            cur.execute("""SELECT r.code, r.titel, r.abreise, r.rueckkehr,
                GROUP_CONCAT(rm.kuerzel, ', ') as ma
                FROM reisen r
                LEFT JOIN reise_mitarbeiter rm ON rm.reise_code = r.code
                WHERE COALESCE(r.status,'aktiv') = 'aktiv'
                GROUP BY r.code, r.titel, r.abreise, r.rueckkehr
                ORDER BY r.abreise DESC""")
        alle_reisen = cur.fetchall()

        # Unzugeordnete Belege
        try:
            cur.execute("SELECT COUNT(*) FROM belege WHERE reise_code IS NULL")
            unzugeordnet = cur.fetchone()[0]
        except: unzugeordnet = 0
        cur.close(); db.close()

        def to_date(v):
            if isinstance(v, date): return v
            try: return date.fromisoformat(str(v)[:10])
            except: return None

        def get(r,k,i): return r[k] if hasattr(r,'keys') else r[i]

        # In 3 Gruppen aufteilen
        aktiv = []; geplant = []; abgeschlossen = []
        for r in alle_reisen:
            ab = to_date(get(r,"abreise",2))
            zu = to_date(get(r,"rueckkehr",3))
            if not ab or not zu:
                geplant.append(r)
            elif today < ab:
                geplant.append(r)
            elif today <= zu:
                aktiv.append(r)
            else:
                abgeschlossen.append(r)

        # Geplante Reisen: die nächste zuerst, die am weitesten entfernte zuletzt
        # (alle_reisen kommt insgesamt DESC sortiert, für "geplant" wollen wir ASC)
        geplant.sort(key=lambda r: to_date(get(r,"abreise",2)) or date.max)

        def reise_zeile(r, typ=""):
            code=get(r,"code",0); titel=get(r,"titel",1)
            ab=to_date(get(r,"abreise",2)); zu=to_date(get(r,"rueckkehr",3))
            ma=get(r,"ma",4) or "–"
            tage = (zu-ab).days+1 if ab and zu else "?"
            if typ=="aktiv":
                badge = '<span class="badge badge-green">● Aktiv</span>'
                link_extra = f'<a href="/reise/{code}" style="font-size:11px;color:var(--muted);margin-left:8px">Details</a>'
            elif typ=="geplant":
                delta = (ab-today).days if ab else 0
                badge = f'<span class="badge badge-blue">in {delta} Tagen</span>'
                link_extra = f'<a href="/reise/{code}" style="font-size:11px;color:var(--muted);margin-left:8px">Details</a>'
            else:
                badge = '<span class="badge badge-gray">Abgeschlossen</span>'
                link_extra = f'<a href="/reise/{code}/abschluss" style="font-size:11px;color:var(--muted);margin-left:8px">Abschluss</a>'
            return f"""<tr>
                <td><a href="/reise/{code}" class="td-mono"
                    style="color:var(--blue);font-weight:600">{code}</a>{link_extra}</td>
                <td style="font-weight:500">
                  <a href="/reise/{code}" style="color:inherit;text-decoration:none">{titel}</a>
                </td>
                <td>{fmt_date(ab)}</td>
                <td>{fmt_date(zu)}</td>
                <td style="color:var(--muted)">{ma}</td>
                <td style="text-align:center;color:var(--muted)">{tage}</td>
                <td>{badge}</td>
            </tr>"""

        def sektion(titel_s, emoji, rows, typ, limit=None):
            if not rows:
                return f"""<div class="card" style="margin-bottom:16px">
                  <div class="card-header">
                    <span class="card-title">{emoji} {titel_s} (0)</span>
                    <a href="/reisen/neu" class="btn btn-primary btn-sm">+ Neue Reise</a>
                  </div>
                  <div class="empty-state"><p>Keine {titel_s.lower()}</p></div>
                </div>"""
            anzeige = rows[:limit] if limit else rows
            mehr = len(rows) - len(anzeige)
            zeilen = "".join(reise_zeile(r, typ) for r in anzeige)
            mehr_link = (f'<tr><td colspan="7" style="text-align:center;padding:10px;'
                         f'font-size:12px;color:var(--muted)">'
                         f'<a href="/reisen" style="color:var(--blue)">'
                         f'+ {mehr} weitere anzeigen →</a></td></tr>') if mehr else ""
            return f"""<div class="sektion-header">
              <span class="sektion-titel">{emoji} {titel_s}</span>
              <span class="sektion-count">{len(rows)}</span>
              <div style="margin-left:auto;display:flex;gap:8px">
                {'<a href="/maps" class="btn btn-secondary btn-sm">🗺 Maps</a>' if typ == "aktiv" else ''}
                <a href="/reisen/neu" class="btn btn-primary btn-sm">+ Neue Reise</a>
              </div>
            </div>
            <div class="card" style="margin-bottom:16px">
              <div class="table-wrap"><table>
                <thead><tr>
                  <th>Code</th><th>Titel</th><th>Abreise</th>
                  <th>Rückkehr</th><th>Mitarbeiter</th><th style="text-align:center">Tage</th>
                  <th>Status</th>
                </tr></thead>
                <tbody>{zeilen}{mehr_link}</tbody>
              </table></div>
            </div>"""

        # Weitere Alarme prüfen
        try:
            cur2 = db.cursor() if not db.closed else get_db().cursor()
        except:
            db2 = get_db(); cur2 = db2.cursor()
        
        alarme = []
        if unzugeordnet > 0:
            alarme.append({
                "url": "/unzugeordnet",
                "text": f'⚠ {unzugeordnet} Beleg{"e" if unzugeordnet!=1 else ""} ohne Reisezuordnung',
                "sub": "Jetzt zuordnen →"
            })
        try:
            cur2.execute(
                f"SELECT id FROM belege WHERE pflichtfelder_ok = FALSE AND {rab.sql_beleg_reise_offen()} ORDER BY erstellt DESC"
                if is_postgres() else
                f"SELECT id FROM belege WHERE pflichtfelder_ok = 0 AND {rab.sql_beleg_reise_offen()} ORDER BY erstellt DESC")
            fehler_ids = [row[0] for row in cur2.fetchall()]
            n_fehler = len(fehler_ids)
            if n_fehler > 0:
                alarme.append({
                    "url": f"/beleg/{fehler_ids[0]}" if n_fehler == 1 else "/belege",
                    "text": f'⚠ {n_fehler} Beleg{"e" if n_fehler!=1 else ""} mit fehlenden Pflichtfeldern',
                    "sub": "Beleg öffnen →" if n_fehler == 1 else "Zur Belegliste →"
                })
        except: pass
        try:
            cur2.execute(
                f"""SELECT id FROM belege
                   WHERE waehrung != 'EUR' AND (kurs_eur IS NULL OR kurs_eur = 0)
                   AND betrag_brutto IS NOT NULL AND betrag_eur_final IS NULL
                   AND COALESCE(zahlungsart,'') != 'DurchKunde'
                   AND COALESCE(belegart,'') NOT IN {EIGENBELEG_SQL}
                   AND {rab.sql_beleg_reise_offen()}
                   ORDER BY erstellt DESC""")
            kurs_ids = [row[0] for row in cur2.fetchall()]
            n_kurs = len(kurs_ids)
            if n_kurs > 0:
                alarme.append({
                    "url": f"/beleg/{kurs_ids[0]}" if n_kurs == 1 else "/belege",
                    "text": f'💱 {n_kurs} Auslandsbeleg{"e" if n_kurs!=1 else ""} ohne Wechselkurs',
                    "sub": "Kurs nachtragen →"
                })
        except: pass
        try:
            for a in offene_alerts_fuer_dashboard():
                if rab.beleg_in_abgeschlossener_reise(a["beleg_id"]):
                    continue
                icon = "✈" if a["typ"] == "Flug" else "🚆"
                verspaetung_txt = f' · +{a["verspaetung"]} Min' if a.get("verspaetung") else ""
                alarme.append({
                    "url": f"/beleg/{a['beleg_id']}",
                    "text": f'{icon} {a["typ"]} {a["nummer"]} ({a["von"]}→{a["nach"]}): {a["status"]}{verspaetung_txt}',
                    "sub": "Beleg öffnen →",
                    "reset_url": f"/beleg/{a['beleg_id']}/flugstatus/zuruecksetzen",
                    "umbuchen_url": f"/beleg/{a['beleg_id']}/segment/{a['segment_index']}/umbuchen"
                })
        except: pass
        try: cur2.close()
        except: pass

        warn_ok = False
        if alarme:
            warn_items = "".join(
                f'<div style="display:flex;align-items:center;'
                f'justify-content:space-between;padding:10px 16px;'
                f'border-bottom:1px solid #fecaca">'
                f'<a href="{a["url"]}" style="text-decoration:none;color:#991b1b;font-weight:600;flex:1">{a["text"]}</a>'
                f'<span style="display:flex;align-items:center;gap:10px">'
                + (f'<a href="{a["umbuchen_url"]}" style="font-size:11px;color:#7c3aed;text-decoration:none">✏ Umgebucht</a>' if a.get("umbuchen_url") else "")
                + (f'<a href="{a["reset_url"]}" onclick="return confirm(\'Diesen (ggf. veralteten) Status verwerfen und beim nächsten Checkpoint neu prüfen?\')" '
                   f'style="font-size:11px;color:#94a3b8;text-decoration:none">↺ Zurücksetzen</a>' if a.get("reset_url") else "")
                + f'<a href="{a["url"]}" style="font-size:12px;color:#ef4444;text-decoration:none">{a["sub"]}</a>'
                f'</span></div>'
                for a in alarme)
            warn_html = (
                f'<div style="background:#fef2f2;border:1px solid #fca5a5;'
                f'border-radius:var(--radius);margin-bottom:20px;overflow:hidden">'
                f'<div style="padding:8px 16px;background:#fecaca;font-size:11px;'
                f'font-weight:700;color:#991b1b;text-transform:uppercase;letter-spacing:.05em">'
                f'🔔 Aktionen erforderlich ({len(alarme)})</div>'
                f'{warn_items}</div>')
        else:
            warn_ok = True
            warn_html = (
                f'<div style="background:var(--green-l);border:1px solid #6ee7b7;'
                f'border-radius:var(--radius);padding:10px 16px;margin-bottom:20px;'
                f'font-size:13px;color:#065f46;font-weight:500">'
                f'✅ Alles in Ordnung – keine offenen Aktionen</div>')

        # ToDo-Liste – nur für Organisatoren: konsolidierter Überblick über alles,
        # was bis zur finalen Abrechnung noch offen ist (nicht auf den einzelnen
        # Mitarbeiter gefiltert)
        visa_html = _visa_dashboard_html(request)
        todo_html = ""
        todo_items = []
        if ist_organisator(request):
            todo_items = todo_liste_laden()
            PRIO_FARBEN = {
                "danger": ("#991b1b", "#ef4444"),
                "warn": ("#92400e", "#d97706"),
                "info": ("#334155", "#64748b"),
            }
            if todo_items:
                zeilen = ""
                for t in todo_items:
                    fg, sub_fg = PRIO_FARBEN.get(t["prio"], PRIO_FARBEN["info"])
                    zeilen += (
                        f'<a href="{t["url"]}" style="display:flex;align-items:center;gap:10px;'
                        f'padding:10px 16px;text-decoration:none;color:{fg};'
                        f'border-bottom:1px solid var(--border)">'
                        f'<span style="font-size:16px">{t["icon"]}</span>'
                        f'<span style="flex:1;font-weight:600;font-size:13px">{t["text"]}</span>'
                        f'<span style="font-size:12px;color:{sub_fg}">{t["sub"]}</span>'
                        f'</a>')
                todo_html = (
                    f'<div style="background:var(--white);border:1px solid var(--border);'
                    f'border-radius:var(--radius);margin-bottom:20px;overflow:hidden">'
                    f'<div style="padding:8px 16px;background:var(--bg);font-size:11px;'
                    f'font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.05em">'
                    f'📋 Offene Aufgaben (Organisator) ({len(todo_items)})</div>'
                    f'{zeilen}</div>')
            else:
                todo_html = (
                    f'<div style="background:var(--green-l);border:1px solid #6ee7b7;'
                    f'border-radius:var(--radius);padding:10px 16px;margin-bottom:20px;'
                    f'font-size:13px;color:#065f46;font-weight:500">'
                    f'✅ Keine offenen Aufgaben – alles final abgerechnet</div>')

        # Der grüne Haken „Alles in Ordnung“ passt nicht, solange Aufgaben oder Visa-Hinweise offen sind
        if warn_ok and (todo_items or visa_html):
            warn_html = ""

        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;
                    margin-bottom:20px">
          <h1 class="page-title" style="margin:0">Dashboard</h1>
          <div style="display:flex;gap:8px">
            <a href="/mails-abrufen" class="btn btn-success">📬 Mails abrufen</a>
            <a href="/beleg/upload" class="btn btn-secondary">📎 Beleg hochladen</a>
            <a href="/einstellungen/alerts" class="btn btn-secondary">✈ Alert-Einstellungen</a>
            <a href="/einstellungen/backups" class="btn btn-secondary">💾 Backups</a>
          </div>
        </div>

        {reisen_suchbox_html()}
        {visa_html}
        {todo_html}
        {warn_html}

        <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin-bottom:28px">
          <div class="stat-card" style="border-top:3px solid var(--green)">
            <div class="stat-num" style="color:var(--green)">{len(aktiv)}</div>
            <div class="stat-label">🟢 Aktive Reisen</div>
          </div>
          <div class="stat-card" style="border-top:3px solid var(--blue)">
            <div class="stat-num" style="color:var(--blue)">{len(geplant)}</div>
            <div class="stat-label">📋 In Planung</div>
          </div>
          <div class="stat-card" style="border-top:3px solid var(--border-strong)">
            <div class="stat-num" style="color:var(--muted)">{len(abgeschlossen)}</div>
            <div class="stat-label">✓ Abgeschlossen</div>
          </div>
          <div class="stat-card" style="border-top:3px solid #8b5cf6">
            <div class="stat-num" style="color:#5b21b6">{ma_count}</div>
            <div class="stat-label">👤 Mitarbeiter</div>
          </div>
        </div>

        {sektion("Aktuelle Reisen", "🟢", aktiv, "aktiv")}
        {sektion("In Planung", "📋", geplant, "geplant")}
        {sektion("Abgeschlossen", "✓", abgeschlossen, "abgeschlossen", limit=5)}
        """
        return HTMLResponse(shell("Dashboard", content, "start"))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler", f"""
        <div class="alert alert-warn">
            <b>Datenbank nicht initialisiert?</b><br>
            Bitte <a href="/init">/init aufrufen</a> um Tabellen anzulegen.<br>
            Fehler: {e}
        </div>
        <pre style="font-size:11px;color:var(--muted)">{traceback.format_exc()[:500]}</pre>
        """))


def _datum_parsen(wert):
    """Parst DD.MM.YYYY oder YYYY-MM-DD zu date, sonst None."""
    if not wert: return None
    try: return datetime.strptime(str(wert).strip(), "%d.%m.%Y").date()
    except Exception:
        try: return date.fromisoformat(str(wert)[:10])
        except Exception: return None


def _segment_endet_am_hotel(s: dict, hotel_koord, hotel_land) -> bool:
    """v3.64: Darf die Ankunft dieses Flug-/Bahnsegments die Ankunftszeit eines Hotels nach hinten schieben?
    Nur, wenn es am Hotelort ankommt (Koordinaten bis ca. 100 km). Fehlen Koordinaten, entscheidet das Land;
    fehlt auch das, bleibt es beim bisherigen Verhalten (nicht raten)."""
    if hotel_koord and s.get("nach_koord"):
        return ort_passt(hotel_koord, s["nach_koord"])
    land_seg = (IATA_TO_LAND.get(s.get("nach_iata")) if s.get("nach_iata") else None) \
        or STADT_ZU_LAND.get((s.get("nach_ort") or "").strip().lower())
    land_hotel = str(hotel_land or "").strip().upper()
    if land_seg and len(land_hotel) == 2:
        return str(land_seg).upper()[:2] == land_hotel
    return True


def aktuelle_position_ermitteln(reise_code: str, db, debug: bool = False):
    """
    Ermittelt den TATSÄCHLICHEN aktuellen Aufenthaltsort/-status für die
    Kartenanzeige – bewusst GETRENNT von der steuerlichen VMA-Länderzuordnung
    (vma_tage.land_code), die am Abreisetag absichtlich den ABFLUGort zeigt
    (rechtlich korrekt für die Verpflegungspauschale), nicht den tatsächlichen
    aktuellen Ort.

    Nutzt die Flughafen-/Bahnhof-Koordinaten, die die KI beim Analysieren des
    Belegs direkt mitliefert (von_lat/von_lon/nach_lat/nach_lon je Segment –
    aus ihrem eigenen Wissen abgeleitet, keine lokale Nachschlagetabelle nötig).

    Gibt eines von zwei Ergebnistypen zurück:
    - {"status": "unterwegs", "von_iata":.., "nach_iata":.., "von_koord":(lat,lon),
       "nach_koord":(lat,lon), "fortschritt": 0..1, "transport_typ":.., "label":..}
      wenn JETZT zwischen Abflug- und Ankunftszeit eines Segments liegt.
    - {"status": "am_ort", "lat":.., "lon":.., "land":.., "ort_name":..}
      für den zuletzt erreichten Ort (Segment-Koordinaten bevorzugt, sonst
      Länder-Zentroid als Rückfall für alte Belege ohne Koordinatenfelder).
    - None, wenn gar nichts ermittelbar ist.

    Mit debug=True wird zusätzlich (result, diagnose_liste) zurückgegeben –
    ein Eintrag pro Segment mit Rohdaten und Grund für Aufnahme/Ausschluss,
    um genau nachvollziehen zu können, welches Segment warum als "aktuell" galt.
    """
    from mod_flugalert import jetzt_lokal
    from mod_geo import koordinaten_fuer_land
    from mod_zeit import segment_zeit_zu_utc
    P = ph()
    cur = db.cursor()
    jetzt = datetime.now(timezone.utc)
    diag = [] if debug else None

    def _ret(ergebnis):
        return (ergebnis, diag) if debug else ergebnis

    def _koord(s, praefix):
        lat, lon = s.get(f"{praefix}_lat"), s.get(f"{praefix}_lon")
        try:
            return (float(lat), float(lon)) if lat is not None and lon is not None else None
        except (TypeError, ValueError):
            return None

    # Bekannte Live-Verspätungen laden (aus den Flug-/Bahn-Alert-Checks) –
    # ohne das würde die Karte bei einer Verspätung fälschlich denken, ein
    # Zug/Flug sei schon angekommen, obwohl er laut Realität noch unterwegs ist
    # (die planmäßige Ankunftszeit allein reicht dafür nicht mehr).
    verspaetungen = {}  # (beleg_id, segment_index) -> Minuten
    cur.execute(f"""SELECT b.id, fs.segment_index, fs.verspaetung_minuten
            FROM flug_status fs JOIN belege b ON b.id = fs.beleg_id
            WHERE b.reise_code={P} AND fs.verspaetung_minuten IS NOT NULL""", (reise_code,))
    for row in cur.fetchall():
        bid_v = row[0] if isinstance(row, tuple) else row["id"]
        idx_v = row[1] if isinstance(row, tuple) else row["segment_index"]
        min_v = row[2] if isinstance(row, tuple) else row["verspaetung_minuten"]
        if min_v:
            verspaetungen[(bid_v, idx_v)] = min_v

    # Alle Flug-/Bahnsegmente mit geparsten Ab-/Ankunftszeitpunkten sammeln
    cur.execute(f"""SELECT id, ki_json, transportart FROM belege
        WHERE reise_code={P} AND transportart IN ('Flug','Bahn')""", (reise_code,))
    segmente = []
    for row in cur.fetchall():
        bid_diag = row[0] if isinstance(row, tuple) else row["id"]
        ki_str = row[1] if isinstance(row, tuple) else row["ki_json"]
        typ = row[2] if isinstance(row, tuple) else row["transportart"]
        if not ki_str: continue
        try:
            segs = json.loads(ki_str).get("segmente") or []
        except Exception:
            continue
        for idx_diag, s in enumerate(segs):
            s = segment_korrigiert(s)       # Offsets aus den Flughafen-Koordinaten (echte Zeitzone, Sommer-/Winterzeit)
            d_ab = _datum_parsen(s.get("abreise_datum"))
            d_an = _datum_parsen(s.get("ankunft_datum"))
            if debug:
                eintrag = {"beleg_id": bid_diag, "segment_index": idx_diag,
                           "von_ort": s.get("von_ort"), "nach_ort": s.get("nach_ort"),
                           "abreise_datum_roh": s.get("abreise_datum"), "abreise_zeit_roh": s.get("abreise_zeit"),
                           "ankunft_datum_roh": s.get("ankunft_datum"), "ankunft_zeit_roh": s.get("ankunft_zeit"),
                           "von_lat": s.get("von_lat"), "von_lon": s.get("von_lon"),
                           "nach_lat": s.get("nach_lat"), "nach_lon": s.get("nach_lon")}
            if not d_ab or not d_an:
                if debug:
                    eintrag["status"] = f"ÜBERSPRUNGEN – Datum nicht parsbar (abreise_datum={s.get('abreise_datum')!r}, ankunft_datum={s.get('ankunft_datum')!r})"
                    diag.append(eintrag)
                continue
            ab_zeit_roh = s.get("abreise_zeit")
            if not ab_zeit_roh:
                # WICHTIG: Fehlt die Abreisezeit komplett (z.B. bei einem
                # zweiten, unvollständigeren Beleg-Dokument desselben Flugs
                # ohne Uhrzeitangabe), NIEMALS Mitternacht raten – das würde
                # einen Flug, der tatsächlich erst später am Tag stattfindet,
                # fälschlich als "schon mitten in der Nacht abgeflogen und
                # längst angekommen" erscheinen lassen. Ohne echte Zeit ist
                # das Segment für die Positionsbestimmung wertlos -> überspringen,
                # ein anderes (hoffentlich vollständigeres) Segment/Beleg für
                # dieselbe Strecke liefert die echte Position stattdessen.
                if debug:
                    eintrag["status"] = "ÜBERSPRUNGEN – keine Abreisezeit vorhanden, keine Schätzung (verhindert Fehlpositionierung)"
                    diag.append(eintrag)
                continue
            ab_zeit = ab_zeit_roh
            an_zeit_roh = s.get("ankunft_zeit")
            dt_ab = segment_zeit_zu_utc(d_ab, ab_zeit, s.get("abreise_utc_offset"))
            if dt_ab is None:
                if debug:
                    eintrag["status"] = f"ÜBERSPRUNGEN – Abreisezeit nicht parsbar (abreise_zeit={ab_zeit!r})"
                    diag.append(eintrag)
                continue
            dt_an = segment_zeit_zu_utc(d_an, an_zeit_roh, s.get("ankunft_utc_offset")) if an_zeit_roh else None
            if dt_an is None or dt_an <= dt_ab:
                # Ankunftszeit fehlt oder wurde als "00:00" fehlinterpretiert
                # (läge dann VOR dem Abflug!) -> sichere Schätzung: Abflug + 2h,
                # statt fälschlich Mitternacht anzunehmen (das hätte die ganze
                # zeitliche Reihenfolge der Segmente durcheinandergebracht).
                dt_an = dt_ab + timedelta(hours=2)
                if debug:
                    eintrag["ankunft_geschaetzt"] = True

            # Bekannte Live-Verspätung einrechnen: sonst würde die Karte bei
            # einem verspäteten Zug/Flug fälschlich "schon angekommen" zeigen,
            # sobald nur die PLANMÄSSIGE Ankunftszeit verstrichen ist.
            verspaetung_min = verspaetungen.get((bid_diag, idx_diag))
            if verspaetung_min:
                dt_an = dt_an + timedelta(minutes=verspaetung_min)
                if debug:
                    eintrag["verspaetung_beruecksichtigt_min"] = verspaetung_min

            typ_segment = typ
            kombi_text = f'{s.get("transport_name","")} {s.get("hinweis","")}'.lower()
            if any(k in kombi_text for k in ("bahn", "train", "zug", "sncf", "ice", "tgv", "railjet")):
                typ_segment = "Bahn"
            if debug:
                eintrag["dt_ab"] = dt_ab.isoformat(); eintrag["dt_an"] = dt_an.isoformat()
                eintrag["typ_erkannt"] = typ_segment
                eintrag["status"] = "übernommen"
                diag.append(eintrag)
            segmente.append({
                "typ": typ_segment, "dt_ab": dt_ab, "dt_an": dt_an,
                "dt_ab_anzeige": f"{d_ab.strftime('%d.%m.') if d_ab else ''} {ab_zeit}".strip(),
                "dt_an_anzeige": f"{d_an.strftime('%d.%m.') if d_an else ''} {an_zeit_roh}".strip() if an_zeit_roh else "",
                "von_iata": s.get("von_iata"), "nach_iata": s.get("nach_iata"),
                "von_ort": s.get("von_ort"), "nach_ort": s.get("nach_ort"),
                "von_koord": _koord(s, "von"), "nach_koord": _koord(s, "nach"),
                "transport_nummer": s.get("transport_nummer") or "",
            })

    # 1. UNTERWEGS? – ein Segment, dessen Ab-/Ankunftszeit JETZT einschließt
    for s in segmente:
        if s["dt_ab"] <= jetzt <= s["dt_an"] and s["von_koord"] and s["nach_koord"]:
            dauer = (s["dt_an"] - s["dt_ab"]).total_seconds()
            fortschritt = ((jetzt - s["dt_ab"]).total_seconds() / dauer) if dauer > 0 else 0.5
            fortschritt = max(0.0, min(1.0, fortschritt))

            # Nächste Anschluss-Etappe ab dem Zielort dieses Segments (falls
            # vorhanden) – z.B. der Anschlusszug nach der aktuellen Fahrt.
            naechste_etappe = None
            kommende = [k for k in segmente if k["dt_ab"] >= s["dt_an"] and k is not s
                        and k["von_koord"] and k["nach_koord"]]
            if kommende:
                kommende.sort(key=lambda k: k["dt_ab"])
                k = kommende[0]
                detail = f'{k["von_iata"] or k["von_ort"] or "?"}-{k["nach_iata"] or k["nach_ort"] or "?"}'
                naechste_etappe = {"typ": k["typ"], "detail": detail, "datum": k["dt_ab"],
                                    "zeit_lokal": k["dt_ab_anzeige"]}

            cur.close()
            return _ret({
                "status": "unterwegs",
                "von_iata": s["von_iata"], "nach_iata": s["nach_iata"],
                "von_koord": s["von_koord"], "nach_koord": s["nach_koord"],
                "von_name": s["von_ort"] or s["von_iata"], "nach_name": s["nach_ort"] or s["nach_iata"],
                "fortschritt": fortschritt, "transport_typ": s["typ"],
                "dt_ab_anzeige": s["dt_ab_anzeige"], "dt_an_anzeige": s["dt_an_anzeige"],
                "dt_ab": s["dt_ab"], "dt_an": s["dt_an"], "naechste_etappe": naechste_etappe,
                "label": f'{s["transport_nummer"]} {s["von_iata"] or s["von_ort"]} → {s["nach_iata"] or s["nach_ort"]}'.strip(),
            })

    # 2. AM ORT: zeitlich jüngstes bereits erreichtes Ziel (Segment-Ankunft oder Hotel-Check-in)
    kandidaten = []  # (datetime, koord_oder_None, land_code, ort_name, typ, detail, zeit_lokal)
    for s in segmente:
        if s["dt_an"] > jetzt: continue
        land = IATA_TO_LAND.get(s["nach_iata"]) if s["nach_iata"] else None
        if not land:
            land = STADT_ZU_LAND.get((s["nach_ort"] or "").strip().lower())
        if land or s["nach_koord"]:
            detail = f'{s["von_iata"] or s["von_ort"] or "?"}-{s["nach_iata"] or s["nach_ort"] or "?"}'
            kandidaten.append((s["dt_an"], s["nach_koord"], land, s["nach_ort"] or s["nach_iata"],
                                s["typ"], detail, s["dt_an_anzeige"]))

    cur.execute(f"""SELECT land_beleg, hotel_checkin_datum, hotel_checkin_zeit, hotel_name,
        hotel_lat, hotel_lon, hotel_adresse, hotel_checkout_datum, hotel_checkout_zeit
        FROM belege WHERE reise_code={P} AND transportart='Hotel'""", (reise_code,))
    for row in cur.fetchall():
        g = lambda k,i: row[k] if hasattr(row,'keys') else row[i]
        land = g("land_beleg",0)
        d = _datum_parsen(g("hotel_checkin_datum",1))
        ci_zeit, _ci_ang = hotel_zeit(g("hotel_checkin_zeit",2), HOTEL_CHECKIN_STANDARD)
        hotel_name = g("hotel_name",3)
        hotel_lat = g("hotel_lat",4); hotel_lon = g("hotel_lon",5)
        hotel_adresse = g("hotel_adresse",6)
        d_checkout = _datum_parsen(g("hotel_checkout_datum",7))
        co_zeit, _co_ang = hotel_zeit(g("hotel_checkout_zeit",8), HOTEL_CHECKOUT_STANDARD)
        hotel_koord = (float(hotel_lat), float(hotel_lon)) if hotel_lat is not None and hotel_lon is not None else None
        if not land or not d: continue
        # Hotels haben kein UTC-Offset-Feld im Schema -> Die Hotelzeit gilt als Ortszeit des
        # Hotellands (v3.60, mit Sommer-/Winterzeit); ist das Land unbekannt, bleibt der
        # frühere Rückfall auf MESZ, damit der Vergleich mit den UTC-bewussten Flug-/Bahnzeiten
        # trotzdem konsistent bleibt.
        dt = hotel_zeit_zu_utc(d, ci_zeit, land, hotel_lat, hotel_lon)
        if dt is None: continue
        dt_checkout = hotel_zeit_zu_utc(d_checkout, co_zeit, land, hotel_lat, hotel_lon) if d_checkout else None

        # WICHTIG (allgemeingültig, nicht nur "am selben Tag"): Die
        # Check-in-Uhrzeit ist oft nur ein GENERISCHER Standardwert (z.B.
        # "15:00"), unabhängig davon, wann der Reisende tatsächlich ankommt.
        # Flug/Bahn/Termin sind IMMER die präziseren Quellen und sollen das
        # Hotel als Positionsangabe überstimmen, solange sie zeitlich in den
        # Aufenthalt (Checkin bis Checkout) fallen und später als die
        # pauschale Check-in-Zeit sind – nicht nur an genau diesem Kalendertag,
        # sondern über den GESAMTEN Aufenthalt hinweg (z.B. auch bei einer
        # Zwischenlandung am Folgetag durch Zeitzonen-Verschiebung).
        # v3.64: Nur Ankünfte AM HOTELORT zählen. Ein Flug, der morgens vor dem Check-out (Standard 10:00)
        # woandershin landet – oder abends nach dem Check-in (Standard 16:00) vom Hotelort wegfliegt –
        # darf das Hotel nicht als "aktuellen Ort" festhalten.
        fenster_ende = dt_checkout or (dt + timedelta(hours=24))
        spaeteste_ankunft_im_aufenthalt = max(
            (s["dt_an"] for s in segmente
             if dt < s["dt_an"] <= fenster_ende and _segment_endet_am_hotel(s, hotel_koord, land)),
            default=None)
        if spaeteste_ankunft_im_aufenthalt:
            dt = spaeteste_ankunft_im_aufenthalt

        if dt > jetzt: continue
        zeit_lokal = f"{d.strftime('%d.%m.')} {ci_zeit}"
        # "detail" zeigt jetzt die Adresse statt den Hotelnamen zu wiederholen
        # (Name steht im Popup bereits als "Aktuell in: ..."/Ortsname)
        detail_txt = hotel_adresse or hotel_name or "–"
        # WICHTIG: hotel_koord statt None übergeben, sonst fällt die spätere
        # Positionsermittlung auf einen groben Länder-Mittelpunkt zurück (z.B.
        # Rom als Standard für "Italien", selbst wenn das Hotel in Turin liegt).
        kandidaten.append((dt, hotel_koord, land, hotel_name, "Hotel", detail_txt, zeit_lokal))

    # Termine (Kundenbesuche, Taxifahrten, Messebesuche etc.) – genau wie
    # Hotels, aber mit geokodierten Koordinaten statt Flughafen-/Bahnhofsdaten.
    cur.execute(f"""SELECT datum, uhrzeit_von, titel, typ, lat, lon, land_code, ort
        FROM termine WHERE reise_code={P} AND lat IS NOT NULL""", (reise_code,))
    for row in cur.fetchall():
        g = lambda k,i: row[k] if hasattr(row,'keys') else row[i]
        d = _datum_parsen(g("datum",0))
        t_zeit = g("uhrzeit_von",1) or "09:00"
        titel_t = g("titel",2) or "Termin"
        typ_t = g("typ",3) or "termin"
        t_lat = g("lat",4); t_lon = g("lon",5)
        t_land = (g("land_code",6) or "").upper() or None
        t_ort = g("ort",7)
        if not d or not t_land: continue
        # Die Termin-Uhrzeit ist Ortszeit des Termin-Landes (nicht deutsche Zeit): mit Zone und Sommer-/Winterzeit umrechnen
        dt = hotel_zeit_zu_utc(d, t_zeit, t_land, t_lat, t_lon)
        if dt is None or dt > jetzt: continue
        zeit_lokal = f"{d.strftime('%d.%m.')} {t_zeit}"
        kandidaten.append((dt, (float(t_lat), float(t_lon)), t_land, titel_t,
                            "Termin", t_ort or titel_t, zeit_lokal))
    cur.close()

    # Start-Ort ab Mitternacht (lokal) des ersten Reisetags als Kandidat
    # ergänzen: Vor dem allerersten Ereignis der Reise (z.B. morgens vor der
    # Abfahrt) soll die Karte den Reisenden am ABFAHRTSORT zeigen, nicht "ohne
    # Position" – er ist ja real dort, auch wenn er noch nicht losgefahren
    # ist. Nutzt bewusst dieselbe "letzter Kandidat <= jetzt gewinnt"-Logik
    # wie alle anderen Kandidaten: sobald ein echtes Ereignis eintritt (Zug
    # fährt ab), übernimmt das automatisch, ohne Sonderfall-Code.
    if segmente:
        erstes_segment = min(segmente, key=lambda s: s["dt_ab"])
        if erstes_segment["von_koord"]:
            dt_start = erstes_segment["dt_ab"].replace(hour=0, minute=0, second=0, microsecond=0)
            if dt_start <= jetzt:
                start_land = (IATA_TO_LAND.get(erstes_segment["von_iata"])
                              if erstes_segment["von_iata"] else None) or "DE"
                start_ort = erstes_segment["von_ort"] or erstes_segment["von_iata"] or "Start"
                kandidaten.append((dt_start, erstes_segment["von_koord"], start_land, start_ort,
                                    "Start", start_ort, "00:00"))

    if kandidaten:
        kandidaten.sort(key=lambda x: x[0])
        dt, koord, land, ort_name, letzter_typ, letztes_detail, letzte_zeit_lokal = kandidaten[-1]

        # "Zuletzt": direkt aus dem gewonnenen Kandidaten (deckt jetzt auch den
        # Fall ab, dass der aktuelle Ort per Hotel-Check-in erreicht wurde,
        # nicht nur per Flug/Bahn – das fehlte vorher komplett).
        herkunft = {"typ": letzter_typ, "detail": letztes_detail, "datum": dt, "zeit_lokal": letzte_zeit_lokal}

        # "Als nächstes": frühestes künftiges Ereignis – Flug-/Bahnabreise ODER
        # ein noch bevorstehender Hotel-Check-in, je nachdem was zuerst kommt.
        kommende_kandidaten = []
        for s in segmente:
            if s["dt_ab"] > jetzt and s["von_koord"] and s["nach_koord"]:
                detail = f'{s["von_iata"] or s["von_ort"] or "?"}-{s["nach_iata"] or s["nach_ort"] or "?"}'
                kommende_kandidaten.append((s["dt_ab"], s["typ"], detail, s["dt_ab_anzeige"]))
        cur2 = db.cursor()
        cur2.execute(f"""SELECT hotel_checkin_datum, hotel_checkin_zeit, hotel_name, hotel_adresse,
            hotel_checkout_datum, hotel_checkout_zeit, land_beleg, hotel_lat, hotel_lon
            FROM belege WHERE reise_code={P} AND transportart='Hotel'""", (reise_code,))
        for row in cur2.fetchall():
            g = lambda k,i: row[k] if hasattr(row,'keys') else row[i]
            d = _datum_parsen(g("hotel_checkin_datum",0))
            ci_zeit, _ci_ang = hotel_zeit(g("hotel_checkin_zeit",1), HOTEL_CHECKIN_STANDARD)
            hotel_name = g("hotel_name",2)
            hotel_adresse = g("hotel_adresse",3)
            d_checkout = _datum_parsen(g("hotel_checkout_datum",4))
            co_zeit, _co_ang = hotel_zeit(g("hotel_checkout_zeit",5), HOTEL_CHECKOUT_STANDARD)
            hotel_land = g("land_beleg",6)
            try:
                h_lat, h_lon = g("hotel_lat",7), g("hotel_lon",8)
                hotel_koord2 = (float(h_lat), float(h_lon)) if h_lat is not None and h_lon is not None else None
            except (TypeError, ValueError):
                hotel_koord2 = None
            if not d: continue
            dt_hotel = hotel_zeit_zu_utc(d, ci_zeit, hotel_land, h_lat, h_lon)
            if dt_hotel is None: continue
            # WICHTIG – dieselbe Korrektur wie bei "Last" (herkunft): die
            # Check-in-Zeit ist oft nur ein genereller Standardwert. Gibt es
            # an diesem Reisetag noch eine SPÄTERE Flug-/Bahn-Ankunft (z.B.
            # erst Zwischenstopp, dann Weiterflug zum Hotel-Ort), kann der
            # Reisende unmöglich vorher schon einchecken – sonst würde "Next:"
            # fälschlich das Hotel VOR dem eigentlich nächsten Flug zeigen.
            dt_checkout = hotel_zeit_zu_utc(d_checkout, co_zeit, hotel_land, h_lat, h_lon) if d_checkout else None
            fenster_ende = dt_checkout or (dt_hotel + timedelta(hours=24))
            spaeteste_ankunft = max(
                (s["dt_an"] for s in segmente
                 if dt_hotel < s["dt_an"] <= fenster_ende and _segment_endet_am_hotel(s, hotel_koord2, hotel_land)),
                default=None)
            if spaeteste_ankunft:
                dt_hotel = spaeteste_ankunft
            if dt_hotel > jetzt:
                kommende_kandidaten.append((dt_hotel, "Hotel", hotel_adresse or hotel_name or "–",
                                             f"{d.strftime('%d.%m.')} {ci_zeit}"))
        cur2.close()

        cur3 = db.cursor()
        cur3.execute(f"""SELECT datum, uhrzeit_von, titel, typ, land_code, lat, lon
            FROM termine WHERE reise_code={P} AND lat IS NOT NULL""", (reise_code,))
        for row in cur3.fetchall():
            g = lambda k,i: row[k] if hasattr(row,'keys') else row[i]
            d = _datum_parsen(g("datum",0))
            t_zeit = g("uhrzeit_von",1) or "09:00"
            titel_t = g("titel",2) or "Termin"
            t_land_n = (g("land_code",4) or "").upper() or "DE"
            if not d: continue
            dt_t = hotel_zeit_zu_utc(d, t_zeit, t_land_n, g("lat",5), g("lon",6))       # Ortszeit des Termin-Ortes
            if dt_t and dt_t > jetzt:
                kommende_kandidaten.append((dt_t, "Termin", titel_t, f"{d.strftime('%d.%m.')} {t_zeit}"))
        cur3.close()

        naechste_etappe = None
        if kommende_kandidaten:
            kommende_kandidaten.sort(key=lambda x: x[0])
            naechste_etappe = {"typ": kommende_kandidaten[0][1], "detail": kommende_kandidaten[0][2],
                                "datum": kommende_kandidaten[0][0], "zeit_lokal": kommende_kandidaten[0][3]}

        if koord:
            return _ret({"status": "am_ort", "lat": koord[0], "lon": koord[1],
                    "land": land, "ort_name": ort_name,
                    "herkunft": herkunft, "naechste_etappe": naechste_etappe})
        land_koord = koordinaten_fuer_land(land)
        if land_koord:
            return _ret({"status": "am_ort", "lat": land_koord[0], "lon": land_koord[1],
                    "land": land, "ort_name": ort_name or land,
                    "herkunft": herkunft, "naechste_etappe": naechste_etappe})

    # 3. Rückfall: heutiger VMA-Tag (steuerliche Zuordnung, nicht immer = aktueller Ort)
    # WICHTIG: Nur nutzen, wenn schon MINDESTENS EIN echtes Ereignis (Flug/
    # Bahn/Hotel/Termin) der Reise tatsächlich stattgefunden hat (kandidaten
    # nicht leer). Ist "kandidaten" komplett leer, ist die Reise aus Sicht der
    # Karte noch gar nicht "losgegangen" (z.B. der Reisetag hat begonnen, aber
    # der erste Zug/Flug ist noch gar nicht abgefahren) – dann das steuerliche
    # Zielland des Tages als "aktuellen Ort" anzuzeigen wäre falsch: der
    # Reisende ist ja noch am Ausgangsort, nicht im Zielland. Ohne echtes
    # Ereignis lieber gar keine Position zeigen, als eine falsche zu raten.
    if not kandidaten:
        return _ret(None)

    heute_s = date.today().isoformat()
    cur = db.cursor()
    cur.execute(f"SELECT land_code, land_name FROM vma_tage WHERE reise_code={P} AND datum={P}",
                (reise_code, heute_s))
    row = cur.fetchone()
    cur.close()
    if row:
        land = row[0] if isinstance(row, tuple) else row["land_code"]
        lname = row[1] if isinstance(row, tuple) else row["land_name"]
        land_koord = koordinaten_fuer_land(land)
        if land_koord:
            return _ret({"status": "am_ort", "lat": land_koord[0], "lon": land_koord[1],
                    "land": land, "ort_name": lname})
    return _ret(None)


@app.get("/maps", response_class=HTMLResponse)
def dashboard_maps(debug: str = ""):
    """Zeigt auf einer zoombaren Weltkarte, wo sich Reisende bei aktiven Reisen
    gerade tatsächlich aufhalten (Land-Ebene, aus dem letzten erfolgten Flug/Hotel –
    NICHT aus der steuerlichen VMA-Zuordnung, die am Abreisetag absichtlich anders ist).
    Mit ?debug=1 wird zusätzlich eine Diagnose-Karte pro Segment angezeigt."""
    debug_an = debug in ("1", "true", "ja")
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        today = date.today()

        if is_postgres():
            cur.execute("""SELECT r.code, r.titel, r.abreise, r.rueckkehr,
                STRING_AGG(DISTINCT m.klarname, ', ' ORDER BY m.klarname) as ma,
                STRING_AGG(DISTINCT m.kuerzel, ', ' ORDER BY m.kuerzel) as kuerzel
                FROM reisen r
                LEFT JOIN reise_mitarbeiter rm ON rm.reise_code = r.code
                LEFT JOIN mitarbeiter m ON m.kuerzel = rm.kuerzel
                WHERE r.abreise <= %s AND r.rueckkehr >= %s AND COALESCE(r.status,'aktiv') = 'aktiv'
                GROUP BY r.code, r.titel, r.abreise, r.rueckkehr""", (today.isoformat(), today.isoformat()))
        else:
            cur.execute("""SELECT r.code, r.titel, r.abreise, r.rueckkehr,
                GROUP_CONCAT(DISTINCT m.klarname) as ma,
                GROUP_CONCAT(DISTINCT m.kuerzel) as kuerzel
                FROM reisen r
                LEFT JOIN reise_mitarbeiter rm ON rm.reise_code = r.code
                LEFT JOIN mitarbeiter m ON m.kuerzel = rm.kuerzel
                WHERE r.abreise <= ? AND r.rueckkehr >= ? AND COALESCE(r.status,'aktiv') = 'aktiv'
                GROUP BY r.code, r.titel, r.abreise, r.rueckkehr""", (today.isoformat(), today.isoformat()))
        aktive_reisen = cur.fetchall()

        def get(r,k,i): return r[k] if hasattr(r,'keys') else r[i]

        marker = []
        strecken = []
        ohne_position = []
        alle_diagnosen = []
        for r in aktive_reisen:
            code = get(r,"code",0); titel = get(r,"titel",1); ma = get(r,"ma",4) or "–"
            kuerzel = get(r,"kuerzel",5) or "?"
            if debug_an:
                pos, seg_diag = aktuelle_position_ermitteln(code, db, debug=True)
                alle_diagnosen.append({"code": code, "titel": titel,
                                        "jetzt_lokal": None, "segmente": seg_diag,
                                        "ergebnis": pos})
            else:
                pos = aktuelle_position_ermitteln(code, db)
            if not pos:
                ohne_position.append({"code": code, "titel": titel, "ma": ma})
            elif pos["status"] == "unterwegs":
                from zoneinfo import ZoneInfo
                BERLIN = ZoneInfo("Europe/Berlin")
                TYP_ICON = {"Flug": "✈", "Bahn": "🚆", "Hotel": "🏨", "Termin": "🤝"}
                icon = TYP_ICON.get(pos["transport_typ"], "✈")

                def zeit_txt(zeit_lokal, dt):
                    zeit_lokal = zeit_lokal or "?"
                    zeit_de = dt.astimezone(BERLIN).strftime("%d.%m. %H:%M") if dt else "?"
                    return (f"{zeit_lokal} Ortszeit / {zeit_de} DE-Zeit"
                            if zeit_lokal != zeit_de else f"{zeit_lokal} Uhr")

                next_txt = ""
                naechste = pos.get("naechste_etappe")
                if naechste:
                    n_icon = TYP_ICON.get(naechste["typ"], "📍")
                    n_zeit = zeit_txt(naechste.get("zeit_lokal"), naechste.get("datum"))
                    next_txt = f'Next: {n_icon} {naechste["typ"]} · {naechste["detail"]} · {n_zeit}'

                strecken.append({
                    "von": pos["von_koord"], "nach": pos["nach_koord"],
                    "von_iata": pos["von_iata"], "nach_iata": pos["nach_iata"],
                    "von_name": pos["von_name"], "nach_name": pos["nach_name"],
                    "fortschritt": pos["fortschritt"], "icon": icon, "kuerzel": kuerzel,
                    "code": code, "titel": titel, "ma": ma, "label": pos["label"],
                    "ab_zeit": zeit_txt(pos.get("dt_ab_anzeige"), pos.get("dt_ab")),
                    "an_zeit": zeit_txt(pos.get("dt_an_anzeige"), pos.get("dt_an")),
                    "next_txt": next_txt,
                })
            else:
                from zoneinfo import ZoneInfo
                BERLIN = ZoneInfo("Europe/Berlin")
                TYP_ICON = {"Flug": "✈", "Bahn": "🚆", "Hotel": "🏨", "Termin": "🤝"}

                def format_zeile(praefix, info):
                    icon = TYP_ICON.get(info["typ"], "📍")
                    zeit_lokal = info.get("zeit_lokal") or "?"
                    zeit_de = info["datum"].astimezone(BERLIN).strftime("%d.%m. %H:%M") if info.get("datum") else "?"
                    zeit_txt = (f"{zeit_lokal} Ortszeit / {zeit_de} DE-Zeit"
                                if zeit_lokal != zeit_de else f"{zeit_lokal} Uhr")
                    return f'{praefix}: {icon} {info["typ"]} · {info["detail"]} · {zeit_txt}'

                popup_zusatz = []
                herkunft = pos.get("herkunft")
                if herkunft:
                    popup_zusatz.append(format_zeile("Last", herkunft))
                naechste = pos.get("naechste_etappe")
                if naechste:
                    popup_zusatz.append(format_zeile("Next", naechste))
                marker.append({
                    "lat": pos["lat"], "lon": pos["lon"], "code": code, "titel": titel,
                    "ma": ma, "land": pos.get("ort_name") or pos.get("land"), "kuerzel": kuerzel,
                    "zusatz": popup_zusatz,
                })
        cur.close(); db.close()

        from mod_flugalert import jetzt_lokal as _jetzt_lokal_fuer_debug
        jetzt_anzeige = _jetzt_lokal_fuer_debug().isoformat()

        debug_html = ""
        if debug_an:
            karten = ""
            for d in alle_diagnosen:
                seg_zeilen = ""
                for s in d["segmente"]:
                    farbe = "#059669" if s["status"] == "übernommen" else "#dc2626"
                    seg_zeilen += f"""<div style="padding:6px 0;border-bottom:1px solid var(--border);font-size:11px">
                        <b>Beleg #{s['beleg_id']} · Segment {s['segment_index']}</b>: {s.get('von_ort')} → {s.get('nach_ort')}<br>
                        Abreise roh: {s.get('abreise_datum_roh')!r} {s.get('abreise_zeit_roh')!r} ·
                        Ankunft roh: {s.get('ankunft_datum_roh')!r} {s.get('ankunft_zeit_roh')!r}<br>
                        {'Geparst: ' + s.get('dt_ab','?') + ' → ' + s.get('dt_an','?') + '<br>' if 'dt_ab' in s else ''}
                        Koordinaten: von=({s.get('von_lat')},{s.get('von_lon')}) nach=({s.get('nach_lat')},{s.get('nach_lon')})<br>
                        <span style="color:{farbe};font-weight:600">→ {s['status']}</span>
                    </div>"""
                ergebnis_txt = json.dumps(d["ergebnis"], ensure_ascii=False, default=str, indent=2) if d["ergebnis"] else "None"
                karten += f"""<div class="card" style="margin-bottom:12px">
                  <div class="card-header"><span class="card-title">{d['code']} – {d['titel']}</span></div>
                  <div class="card-body">
                    {seg_zeilen or '<div style="font-size:12px;color:var(--muted)">Keine Flug-/Bahnsegmente gefunden</div>'}
                    <pre style="font-size:11px;background:var(--bg);padding:8px;border-radius:6px;margin-top:8px;white-space:pre-wrap">Endergebnis: {ergebnis_txt}</pre>
                  </div>
                </div>"""
            debug_html = f"""<div class="alert alert-warn" style="margin-bottom:12px">
              🔍 Debug-Modus aktiv – aktuelle Zeit lokal: {jetzt_anzeige}</div>{karten}"""

        marker_js = json.dumps(marker, ensure_ascii=False)
        strecken_js = json.dumps(strecken, ensure_ascii=False)
        ohne_html = "".join(
            f'<li><a href="/reise/{o["code"]}">{o["code"]} – {o["titel"]}</a> ({o["ma"]}) – '
            f'noch kein Ort ermittelbar (Belege/VMA prüfen)</li>' for o in ohne_position)

        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px">
          <h1 class="page-title" style="margin:0">🗺 Reisende auf der Karte</h1>
          <a href="/" class="btn btn-secondary">← Dashboard</a>
        </div>
        <p style="font-size:13px;color:var(--muted);margin-bottom:12px">
          Zeigt, wo sich zugeordnete Mitarbeiter bei aktuell laufenden Reisen befinden –
          am Boden (letzter erreichter Ort) oder unterwegs (gestrichelte Linie zwischen
          Start- und Zielflughafen/-bahnhof, Position anteilig zur verstrichenen Reisezeit
          geschätzt). Kein Live-GPS, sondern aus Belegdaten abgeleitet.
          {'' if debug_an else '<a href="/maps?debug=1" style="color:var(--blue)">🔍 Diagnose anzeigen</a>'}</p>
        {debug_html}
        <div id="reise-map" style="height:70vh;border-radius:var(--radius,10px);
                                    border:1px solid var(--border);overflow:hidden"></div>
        {'<div class="alert alert-warn" style="margin-top:12px"><b>Ohne Standort:</b><ul style="margin:6px 0 0 18px">' + ohne_html + '</ul></div>' if ohne_html else ''}

        <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
        <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
        <script>
        const marker = {marker_js};
        const strecken = {strecken_js};
        const map = L.map('reise-map').setView([20, 10], 2);
        L.tileLayer('https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{
            attribution: '&copy; OpenStreetMap-Mitwirkende',
            maxZoom: 18
        }}).addTo(map);
        function personIcon(kuerzel) {{
            return L.divIcon({{
                html: '<div style="position:relative;width:36px;height:46px">' +
                      // Klassische Pin-Form: Kreis mit spitzem unteren Ende
                      // (per CSS-Trick: eine Ecke des Kreises bleibt eckig,
                      // dann um 45° gedreht -> zeigt nach unten auf den Ort)
                      '<div style="position:absolute;top:0;left:1px;width:34px;height:34px;' +
                      'background:linear-gradient(135deg,#3b82f6,#1e40af);' +
                      'border-radius:50% 50% 50% 0;transform:rotate(-45deg);' +
                      'border:2.5px solid #fff;box-shadow:0 3px 8px rgba(0,0,0,.4)">' +
                      '<div style="transform:rotate(45deg);width:100%;height:100%;' +
                      'display:flex;align-items:center;justify-content:center">' +
                      '<span style="color:#fff;font-weight:800;font-size:12px;letter-spacing:.3px;' +
                      'text-shadow:0 1px 2px rgba(0,0,0,.35);font-family:system-ui,sans-serif">' +
                      kuerzel + '</span></div></div>' +
                      // Kleiner heller Punkt in der Spitze, wirkt wie eine
                      // Glanz-/Fokus-Markierung auf der eigentlichen Position
                      '<div style="position:absolute;bottom:2px;left:50%;transform:translateX(-50%);' +
                      'width:6px;height:6px;background:#fff;border-radius:50%;' +
                      'box-shadow:0 0 0 2px rgba(59,130,246,.5)"></div>' +
                      '</div>',
                className: '', iconSize: [36,46], iconAnchor: [18,44]
            }});
        }}
        const flughafenIcon = L.divIcon({{
            html: '<div style="background:white;border:2px solid #64748b;border-radius:50%;width:9px;height:9px"></div>',
            className: '', iconSize: [9,9], iconAnchor: [4,4]
        }});
        const bounds = [];

        // Großkreis-Interpolation (Slerp auf der Kugel) – die Erde ist keine
        // Scheibe, daher folgt die kürzeste Flugstrecke zwischen zwei Punkten
        // einer gekrümmten Linie, keiner Geraden auf der flachen Karte.
        function greatCirclePoint(lat1, lon1, lat2, lon2, f) {{
            const toRad = d => d * Math.PI / 180, toDeg = r => r * 180 / Math.PI;
            const p1 = toRad(lat1), l1 = toRad(lon1), p2 = toRad(lat2), l2 = toRad(lon2);
            const delta = Math.acos(Math.min(1, Math.max(-1,
                Math.sin(p1)*Math.sin(p2) + Math.cos(p1)*Math.cos(p2)*Math.cos(l2-l1))));
            if (delta < 1e-9) return [lat1, lon1];
            const A = Math.sin((1-f)*delta) / Math.sin(delta);
            const B = Math.sin(f*delta) / Math.sin(delta);
            const x = A*Math.cos(p1)*Math.cos(l1) + B*Math.cos(p2)*Math.cos(l2);
            const y = A*Math.cos(p1)*Math.sin(l1) + B*Math.cos(p2)*Math.sin(l2);
            const z = A*Math.sin(p1) + B*Math.sin(p2);
            return [toDeg(Math.atan2(z, Math.sqrt(x*x+y*y))), toDeg(Math.atan2(y, x))];
        }}
        function greatCirclePath(von, nach, teile) {{
            teile = teile || 64;
            const pts = [];
            for (let i = 0; i <= teile; i++) {{
                pts.push(greatCirclePoint(von[0], von[1], nach[0], nach[1], i/teile));
            }}
            return pts;
        }}

        // --- Personen-Marker (am Ort UND unterwegs) einheitlich verwalten ---
        // Überlappende Pins werden in BILDSCHIRM-PIXELN auseinandergezogen
        // (nicht in Grad) und bei jeder Zoomstufe neu berechnet. Ein fester
        // Versatz in Grad ist bei weit herausgezoomter Karte unsichtbar klein
        // (Pins verdecken sich dann trotzdem), bei starkem Zoom dagegen
        // unnötig groß. Gilt auch für Kollegen auf demselben Flug/Zug, die
        // an exakt derselben Stelle der Strecke unterwegs sind.
        const personen = [];

        marker.forEach(m => {{
            const mk = L.marker([m.lat, m.lon], {{icon: personIcon(m.kuerzel)}}).addTo(map);
            let popup = '<b>' + m.code + '</b> – ' + m.titel + '<br>👤 ' + m.ma + '<br>📍 Aktuell in: ' + m.land;
            (m.zusatz || []).forEach(z => {{ popup += '<br><span style="font-size:12px;color:#64748b">' + z + '</span>'; }});
            mk.bindPopup(popup);
            personen.push({{lat: m.lat, lon: m.lon, mk: mk}});
            bounds.push([m.lat, m.lon]);
        }});

        strecken.forEach(s => {{
            L.polyline(greatCirclePath(s.von, s.nach), {{
                color: '#2563eb', weight: 2, dashArray: '6, 8', opacity: 0.8
            }}).addTo(map);
            L.marker(s.von, {{icon: flughafenIcon}}).addTo(map)
                .bindPopup('<b>' + s.von_iata + '</b> – ' + s.von_name);
            L.marker(s.nach, {{icon: flughafenIcon}}).addTo(map)
                .bindPopup('<b>' + s.nach_iata + '</b> – ' + s.nach_name);
            // Aktuelle Position anteilig ENTLANG DES GROSSKREISES interpolieren
            // (nicht linear – das würde bei langen Strecken sichtbar von der
            // gezeichneten gekrümmten Linie abweichen)
            const [lat, lon] = greatCirclePoint(s.von[0], s.von[1], s.nach[0], s.nach[1], s.fortschritt);
            const mk = L.marker([lat, lon], {{icon: personIcon(s.kuerzel)}}).addTo(map).bindPopup(
                '<b>' + s.code + '</b> – ' + s.titel + '<br>' +
                '👤 ' + s.ma + '<br>' + s.icon + ' ' + s.label + ' (unterwegs, ' +
                Math.round(s.fortschritt*100) + '%)<br>' +
                '<span style="font-size:12px;color:#64748b">Ab: ' + s.ab_zeit + '<br>An: ' + s.an_zeit +
                (s.next_txt ? '<br>' + s.next_txt : '') + '</span>'
            );
            personen.push({{lat: lat, lon: lon, mk: mk}});
            bounds.push(s.von, s.nach);
        }});

        const versatzLinien = L.layerGroup().addTo(map);
        function personenVerteilen() {{
            versatzLinien.clearLayers();
            const SCHWELLE = 40;  // Pixel: näher als das gilt als "überlappend"
            const gruppen = [];
            personen.forEach(p => {{
                p.pt = map.latLngToContainerPoint([p.lat, p.lon]);
                const g = gruppen.find(grp => grp.some(q => Math.hypot(q.pt.x - p.pt.x, q.pt.y - p.pt.y) < SCHWELLE));
                if (g) g.push(p); else gruppen.push([p]);
            }});
            gruppen.forEach(g => {{
                if (g.length === 1) {{ g[0].mk.setLatLng([g[0].lat, g[0].lon]); return; }}
                const cx = g.reduce((a, p) => a + p.pt.x, 0) / g.length;
                const cy = g.reduce((a, p) => a + p.pt.y, 0) / g.length;
                // Radius so wählen, dass benachbarte Pins (36px breit) sich
                // nicht berühren – wächst automatisch mit der Gruppengröße.
                const R = Math.max(24, 22 / Math.sin(Math.PI / g.length));
                g.forEach((p, i) => {{
                    const w = (2 * Math.PI * i) / g.length;
                    const ll = map.containerPointToLatLng([cx + R * Math.cos(w), cy + R * Math.sin(w)]);
                    p.mk.setLatLng(ll);
                    L.polyline([[p.lat, p.lon], [ll.lat, ll.lng]], {{
                        color: '#94a3b8', weight: 1, dashArray: '2, 3', opacity: 0.7
                    }}).addTo(versatzLinien);
                }});
            }});
        }}
        map.on('zoomend', personenVerteilen);

        if (bounds.length > 0) {{ map.fitBounds(bounds, {{padding: [40,40], maxZoom: 6}}); }}
        if (personen.length > 0) {{ personenVerteilen(); }}
        </script>
        """
        return HTMLResponse(shell("Karte – Reisende", content, "start"))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'))


# ── Mitarbeiter ────────────────────────────────────────────────────────────────
@app.get("/mitarbeiter", response_class=HTMLResponse)
def mitarbeiter_liste():
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("""SELECT m.kuerzel, m.klarname, m.email, m.email2, m.email3, m.rolle, m.aktiv,
                       COUNT(rm.reise_code) as reise_count, m.ist_reisender, m.ist_organisator, m.kalender_mail
                       FROM mitarbeiter m
                       LEFT JOIN reise_mitarbeiter rm ON rm.kuerzel = m.kuerzel
                       GROUP BY m.kuerzel, m.klarname, m.email, m.email2, m.email3, m.rolle, m.aktiv,
                                m.ist_reisender, m.ist_organisator, m.kalender_mail
                       ORDER BY m.klarname""")
        rows = cur.fetchall()
        cur.close(); db.close()

        def get(r, key, idx):
            return r[key] if hasattr(r, 'keys') else r[idx]

        zeilen = ""
        for r in rows:
            kuerzel = get(r,"kuerzel",0)
            klarname = get(r,"klarname",1)
            email_liste = [get(r,"email",2), get(r,"email2",3), get(r,"email3",4)]
            email   = "<br>".join(e for e in email_liste if e) or "–"
            aktiv   = get(r,"aktiv",6)
            rcnt    = get(r,"reise_count",7)
            is_reisend = bool(get(r,"ist_reisender",8))
            is_org = bool(get(r,"ist_organisator",9))
            aktiv_badge = ('<span class="badge badge-green">Aktiv</span>' if aktiv
                           else '<span class="badge badge-gray">Inaktiv</span>')
            rolle_badges = []
            if is_reisend: rolle_badges.append('<span class="badge badge-blue">✈ Reisender</span>')
            if is_org: rolle_badges.append('<span class="badge badge-purple">📋 Organisator</span>')
            if get(r,"kalender_mail",10): rolle_badges.append('<span class="badge badge-gray">📅 Outlook</span>')
            rolle_badge = " ".join(rolle_badges) or '<span class="badge badge-gray">–</span>'
            zeilen += f"""<tr>
                <td class="td-mono" style="font-weight:700">{kuerzel}</td>
                <td style="font-weight:500">{klarname}</td>
                <td style="font-size:12px;color:var(--muted)">{email}</td>
                <td>{rolle_badge}</td>
                <td>{aktiv_badge}</td>
                <td style="color:var(--muted)">{rcnt}</td>
                <td>
                  <a href="/mitarbeiter/{kuerzel}/bearbeiten"
                     class="btn btn-secondary btn-sm">✏ Bearbeiten</a>
                </td>
            </tr>"""

        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:20px">
          <h1 class="page-title" style="margin:0">Mitarbeiter</h1>
          <a href="/mitarbeiter/neu" class="btn btn-primary">+ Neu anlegen</a>
        </div>
        <div class="card">
          <div class="table-wrap">
            <table>
              <thead><tr>
                <th>Kürzel</th><th>Name</th><th>E-Mail</th><th>Rolle</th>
                <th>Status</th><th>Reisen</th><th></th>
              </tr></thead>
              <tbody>
                {zeilen or '<tr><td colspan="5"><div class="empty-state">Noch keine Mitarbeiter – <a href="/mitarbeiter/neu">Jetzt anlegen</a></div></td></tr>'}
              </tbody>
            </table>
          </div>
        </div>"""
        return HTMLResponse(shell("Mitarbeiter", content, "mitarbeiter"))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/mitarbeiter/neu", response_class=HTMLResponse)
def mitarbeiter_neu_form():
    content = """
    <h1 class="page-title">Mitarbeiter anlegen</h1>
    <div class="card" style="max-width:480px">
      <div class="card-body">
        <form method="post" action="/mitarbeiter/neu">
          <div class="form-grid form-grid-2">
            <div class="form-group">
              <label>Kürzel <span class="required">*</span></label>
              <input type="text" name="kuerzel" maxlength="5" required
                     placeholder="z.B. RD" style="text-transform:uppercase"
                     autofocus>
              <div class="form-hint">2–5 Buchstaben, eindeutig</div>
            </div>
            <div class="form-group">
              <label>Klarname <span class="required">*</span></label>
              <input type="text" name="klarname" required
                     placeholder="z.B. Ralf Diesslin">
            </div>
            <div class="form-group">
              <label>E-Mail-Adresse 1</label>
              <input type="email" name="email"
                     placeholder="rdiesslin@herrhammer.de">
              <div class="form-hint">Für automatische Beleg-Erkennung</div>
            </div>
            <div class="form-group">
              <label>E-Mail-Adresse 2</label>
              <input type="email" name="email2" placeholder="optional">
            </div>
            <div class="form-group">
              <label>E-Mail-Adresse 3</label>
              <input type="email" name="email3" placeholder="optional">
            </div>
            <div class="form-group full">
              <label style="display:flex;align-items:center;gap:8px;cursor:pointer">
                <input type="checkbox" name="kalender_mail" value="1" style="width:auto;margin:0">
                📅 Reisetermine als Outlook-Einladung senden
              </label>
              <div class="form-hint">Für jeden Flug, Zug, jedes Hotel und manuell angelegten Termin geht eine Kalender-Einladung an E-Mail-Adresse 1 (Zeiten, Nummer, Sitz, Terminal/Gleis, Hotel mit Adresse für die Karten-App). Änderungen und Stornierungen werden automatisch nachgeführt.</div>
            </div>
            <div class="form-group full">
              <label>Rolle <span class="required">*</span></label>
              <div style="display:flex;gap:16px;margin-top:4px">
                <label style="display:inline-flex;align-items:center;gap:6px;font-weight:400">
                  <input type="checkbox" name="ist_reisender" value="1" checked style="width:auto"> ✈ Reisender
                </label>
                <label style="display:inline-flex;align-items:center;gap:6px;font-weight:400">
                  <input type="checkbox" name="ist_organisator" value="1" style="width:auto"> 📋 Organisator
                </label>
              </div>
              <div class="form-hint">Reisender = fährt selbst · Organisator = bucht für andere und darf Beleg-Daten nachtragen. Beides gleichzeitig möglich.</div>
            </div>
            <div class="form-group full">
              <label>Kreditkartentyp</label>
              <select name="kreditkarten_typ">
                <option value="privat" selected>💳 Privatkreditkarte</option>
                <option value="firma">🏢 Firmenkreditkarte</option>
              </select>
              <div class="form-hint">Standard: Privatkreditkarte (die meisten zahlen mit eigener Karte). Wird bei "Kreditkarte" als Bezahlart automatisch als "Privatkreditkarte-{Kürzel}" bzw. "Firmenkreditkarte-{Kürzel}" hinterlegt.</div>
            </div>
            <div class="form-group full">
              <label>Auslandseinsatzentgelt der Karte (%)</label>
              <input type="number" step="0.01" name="kreditkarten_auslandsentgelt_prozent" class="inp" value="1.5">
              <div class="form-hint">Gebühr, die die Bank bei Fremdwährungs-Zahlungen berechnet (steht auf der Kartenabrechnung, oft 1-2%). Wird bei Belegen in Fremdwährung automatisch berechnet und zum Gesamtbetrag addiert. 0 eintragen, falls die Karte keine Auslandsgebühr hat.</div>
            </div>
          </div>
          <div class="form-actions">
            <button type="submit" class="btn btn-primary">Anlegen</button>
            <a href="/mitarbeiter" class="btn btn-secondary">Abbrechen</a>
          </div>
        </form>
      </div>
    </div>"""
    return HTMLResponse(shell("Mitarbeiter anlegen", content, "mitarbeiter"))

@app.post("/mitarbeiter/neu")
async def mitarbeiter_neu(request: Request):
    form = await request.form()
    kuerzel = (form.get("kuerzel") or "").strip().upper()
    klarname = (form.get("klarname") or "").strip()
    email   = (form.get("email") or "").strip() or None
    email2  = (form.get("email2") or "").strip() or None
    email3  = (form.get("email3") or "").strip() or None
    ist_reisender = bool(form.get("ist_reisender"))
    ist_organisator = bool(form.get("ist_organisator"))
    kalender_mail = bool(form.get("kalender_mail"))
    kreditkarten_typ = (form.get("kreditkarten_typ") or "privat").strip()
    try:
        kreditkarten_auslandsentgelt_prozent = float(form.get("kreditkarten_auslandsentgelt_prozent") or 1.5)
    except ValueError:
        kreditkarten_auslandsentgelt_prozent = 1.5
    if not kuerzel or not klarname:
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Kürzel und Name sind Pflichtfelder.</div>'
            '<a href="/mitarbeiter/neu" class="btn btn-secondary">Zurück</a>'))
    if not re.match(r'^[A-Z]{1,5}$', kuerzel):
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Kürzel: nur Buchstaben, 1–5 Zeichen.</div>'
            '<a href="/mitarbeiter/neu" class="btn btn-secondary">Zurück</a>'))
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        rolle_txt = "beides" if (ist_reisender and ist_organisator) else ("organisator" if ist_organisator else "reisender")
        cur.execute(f"""INSERT INTO mitarbeiter
            (kuerzel, klarname, email, email2, email3, rolle, ist_reisender, ist_organisator, kreditkarten_typ,
             kreditkarten_auslandsentgelt_prozent, kalender_mail)
            VALUES ({P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P})""",
                    (kuerzel, klarname, email, email2, email3, rolle_txt, ist_reisender, ist_organisator,
                     kreditkarten_typ, kreditkarten_auslandsentgelt_prozent, kalender_mail))
        db.commit(); cur.close(); db.close()
        return RedirectResponse("/mitarbeiter", status_code=303)
    except Exception as e:
        err = str(e)
        if "unique" in err.lower() or "duplicate" in err.lower():
            msg = f'Kürzel "{kuerzel}" existiert bereits.'
        else:
            msg = err
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{msg}</div>'
            '<a href="/mitarbeiter/neu" class="btn btn-secondary">Zurück</a>'))

@app.get("/mitarbeiter/{kuerzel}/bearbeiten", response_class=HTMLResponse)
def mitarbeiter_bearbeiten_form(kuerzel: str, request: Request):
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"SELECT kuerzel, klarname, email, rolle, aktiv, email2, email3, ist_reisender, ist_organisator, kreditkarten_typ, kreditkarten_auslandsentgelt_prozent, kalender_mail FROM mitarbeiter WHERE kuerzel={P}",
                    (kuerzel.upper(),))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r:
            return HTMLResponse(shell("Fehler",
                '<div class="alert alert-err">Mitarbeiter nicht gefunden.</div>'))
        k = r[0] if isinstance(r, tuple) else r["kuerzel"]
        n = r[1] if isinstance(r, tuple) else r["klarname"]
        em = (r[2] if isinstance(r, tuple) else r["email"]) or ""
        a = r[4] if isinstance(r, tuple) else r["aktiv"]
        em2 = (r[5] if isinstance(r, tuple) else r["email2"]) or ""
        em3 = (r[6] if isinstance(r, tuple) else r["email3"]) or ""
        is_reisend = bool(r[7] if isinstance(r, tuple) else r["ist_reisender"])
        is_org = bool(r[8] if isinstance(r, tuple) else r["ist_organisator"])
        kk_typ = (r[9] if isinstance(r, tuple) else r["kreditkarten_typ"]) or "privat"
        kk_prozent = r[10] if isinstance(r, tuple) else r["kreditkarten_auslandsentgelt_prozent"]
        if kk_prozent is None: kk_prozent = 1.5
        kal_mail = bool(r[11] if isinstance(r, tuple) else r["kalender_mail"])
        aktiv_check = "checked" if a else ""
        visa_karte = _visa_karte_html(k, request)
        content = f"""
        <h1 class="page-title">Mitarbeiter bearbeiten</h1>
        <div class="card" style="max-width:480px">
          <div class="card-body">
            <form method="post" action="/mitarbeiter/{k}/bearbeiten">
              <div class="form-grid">
                <div class="form-group">
                  <label>Kürzel</label>
                  <input type="text" value="{k}" disabled
                         style="background:#f8fafc;color:var(--muted)">
                </div>
                <div class="form-group">
                  <label>Klarname <span class="required">*</span></label>
                  <input type="text" name="klarname" value="{n}" required autofocus>
                </div>
                <div class="form-group">
                  <label>E-Mail-Adresse 1</label>
                  <input type="email" name="email" value="{em}"
                         placeholder="rdiesslin@herrhammer.de">
                </div>
                <div class="form-group">
                  <label>E-Mail-Adresse 2</label>
                  <input type="email" name="email2" value="{em2}" placeholder="optional">
                </div>
                <div class="form-group">
                  <label>E-Mail-Adresse 3</label>
                  <input type="email" name="email3" value="{em3}" placeholder="optional">
                </div>
                <div class="form-group full">
                  <label style="display:flex;align-items:center;gap:8px;cursor:pointer">
                    <input type="checkbox" name="kalender_mail" value="1" {"checked" if kal_mail else ""}
                           style="width:auto;margin:0">
                    📅 Reisetermine als Outlook-Einladung senden
                  </label>
                  <div class="form-hint">Für jeden Flug, Zug, jedes Hotel und manuell angelegten Termin geht eine Kalender-Einladung an E-Mail-Adresse 1 (Zeiten, Nummer, Sitz, Terminal/Gleis, Hotel mit Adresse für die Karten-App). Änderungen und Stornierungen werden automatisch nachgeführt.</div>
                </div>
                <div class="form-group full">
                  <label>Rolle</label>
                  <div style="display:flex;gap:16px;margin-top:4px">
                    <label style="display:inline-flex;align-items:center;gap:6px;font-weight:400">
                      <input type="checkbox" name="ist_reisender" value="1" {"checked" if is_reisend else ""} style="width:auto"> ✈ Reisender
                    </label>
                    <label style="display:inline-flex;align-items:center;gap:6px;font-weight:400">
                      <input type="checkbox" name="ist_organisator" value="1" {"checked" if is_org else ""} style="width:auto"> 📋 Organisator
                    </label>
                  </div>
                  <div class="form-hint">Organisator darf KI-Beleg-Daten nachtragen/korrigieren.</div>
                </div>
                <div class="form-group full">
                  <label>Kreditkartentyp</label>
                  <select name="kreditkarten_typ">
                    <option value="privat"{" selected" if kk_typ=="privat" else ""}>💳 Privatkreditkarte</option>
                    <option value="firma"{" selected" if kk_typ=="firma" else ""}>🏢 Firmenkreditkarte</option>
                  </select>
                  <div class="form-hint">Wird bei Belegen mit Bezahlart "Kreditkarte" automatisch als "Privatkreditkarte-{k}" bzw. "Firmenkreditkarte-{k}" angeboten.</div>
                </div>
                <div class="form-group full">
                  <label>Auslandseinsatzentgelt der Karte (%)</label>
                  <input type="number" step="0.01" name="kreditkarten_auslandsentgelt_prozent" class="inp" value="{kk_prozent}">
                  <div class="form-hint">Gebühr, die die Bank bei Fremdwährungs-Zahlungen berechnet (steht auf der Kartenabrechnung, oft 1-2%). Wird bei Belegen in Fremdwährung automatisch berechnet und zum Gesamtbetrag addiert. 0 eintragen, falls die Karte keine Auslandsgebühr hat.</div>
                </div>
                <div class="form-group full">
                  <label style="display:flex;align-items:center;gap:8px;cursor:pointer">
                    <input type="checkbox" name="aktiv" value="1" {aktiv_check}
                           style="width:auto;margin:0">
                    Mitarbeiter aktiv
                  </label>
                </div>
              </div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern</button>
                <a href="/mitarbeiter" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>
        {visa_karte}
        <div class="card" style="max-width:480px;margin-top:16px">
          <div class="card-header"><span class="card-title">✏ Kürzel ändern</span></div>
          <div class="card-body">
            <p style="font-size:12px;color:var(--muted);margin-bottom:12px">
              Ändert das Kürzel überall (Reisen, Portal-Zugänge, Login) – die
              bisherige Historie bleibt erhalten. Aktive Portal-Links mit dem
              alten Kürzel werden ungültig, neue müssten neu verschickt werden.</p>
            <form method="post" action="/mitarbeiter/{k}/kuerzel-aendern"
                  onsubmit="return confirm('Kürzel {k} wirklich ändern? Dies kann nicht rückgängig gemacht werden.')">
              <div class="form-group">
                <label>Neues Kürzel</label>
                <input type="text" id="neues-kuerzel" name="neues_kuerzel" required
                       maxlength="5" style="text-transform:uppercase" placeholder="z.B. RDI">
              </div>
              <button type="submit" class="btn btn-secondary" style="width:100%">Kürzel ändern</button>
            </form>
          </div>
        </div>

        <div class="card" style="max-width:480px;margin-top:16px">
          <div class="card-header"><span class="card-title">🔒 Login-Passwort</span></div>
          <div class="card-body">
            <p style="font-size:12px;color:var(--muted);margin-bottom:12px">
              Setzt ein neues Passwort für den Login dieses Mitarbeiters (überschreibt ein
              eventuell vorhandenes Passwort).</p>
            <form method="post" action="/mitarbeiter/{k}/passwort">
              <div class="form-group">
                <label>Neues Passwort</label>
                <input type="password" name="passwort" required minlength="8">
              </div>
              <div class="form-group">
                <label>Wiederholen</label>
                <input type="password" name="passwort2" required minlength="8">
              </div>
              <button type="submit" class="btn btn-primary" style="width:100%">Passwort setzen</button>
            </form>
          </div>
        </div>"""
        return HTMLResponse(shell(f"MA {k} bearbeiten", content, "mitarbeiter"))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/mitarbeiter/{kuerzel}/kuerzel-aendern")
async def mitarbeiter_kuerzel_aendern(kuerzel: str, request: Request):
    """
    Benennt ein Mitarbeiter-Kürzel sicher um: legt einen neuen Mitarbeiter-
    Datensatz mit allen bisherigen Daten an, verschiebt alle Verweise
    (Reisen, Portal-Zugänge, Reisetage) auf das neue Kürzel und löscht den
    alten Datensatz. Läuft in einer Transaktion – entweder ganz oder gar nicht.
    """
    alt = kuerzel.strip().upper()
    form = await request.form()
    neu = (form.get("neues_kuerzel") or "").strip().upper()

    if not re.match(r'^[A-Z]{1,5}$', neu):
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Neues Kürzel: nur Buchstaben, 1–5 Zeichen.</div>'
            f'<a href="/mitarbeiter/{alt}/bearbeiten" class="btn btn-secondary">Zurück</a>'))
    if neu == alt:
        return RedirectResponse(f"/mitarbeiter/{alt}/bearbeiten", status_code=303)

    try:
        mod_visa.tabelle_sichern()          # Tabelle muss existieren, bevor das Kürzel dort umgestellt wird
        P = ph()
        db = get_db(); cur = db.cursor()

        cur.execute(f"SELECT kuerzel FROM mitarbeiter WHERE kuerzel={P}", (neu,))
        if cur.fetchone():
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler",
                f'<div class="alert alert-err">Kürzel {neu} ist bereits vergeben.</div>'
                f'<a href="/mitarbeiter/{alt}/bearbeiten" class="btn btn-secondary">Zurück</a>'))

        cur.execute(f"""SELECT klarname, email, email2, email3, rolle, aktiv, passwort_hash,
                               ist_reisender, ist_organisator, kreditkarten_typ,
                               kreditkarten_auslandsentgelt_prozent, kalender_mail
                        FROM mitarbeiter WHERE kuerzel={P}""", (alt,))
        r = cur.fetchone()
        if not r:
            cur.close(); db.close()
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Mitarbeiter nicht gefunden.</div>'))
        g = lambda k,i: r[k] if hasattr(r,'keys') else r[i]

        cur.execute(f"""INSERT INTO mitarbeiter
            (kuerzel, klarname, email, email2, email3, rolle, aktiv, passwort_hash,
             ist_reisender, ist_organisator, kreditkarten_typ, kreditkarten_auslandsentgelt_prozent, kalender_mail)
            VALUES ({P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P})""",
            (neu, g("klarname",0), g("email",1), g("email2",2), g("email3",3),
             g("rolle",4), g("aktiv",5), g("passwort_hash",6), g("ist_reisender",7),
             g("ist_organisator",8), g("kreditkarten_typ",9), g("kreditkarten_auslandsentgelt_prozent",10),
             g("kalender_mail",11)))

        cur.execute(f"UPDATE reise_mitarbeiter SET kuerzel={P} WHERE kuerzel={P}", (neu, alt))
        cur.execute(f"UPDATE reise_zugang SET kuerzel={P} WHERE kuerzel={P}", (neu, alt))
        cur.execute(f"UPDATE reisetage_person SET kuerzel={P} WHERE kuerzel={P}", (neu, alt))
        cur.execute(f"UPDATE kalender_versand SET kuerzel={P} WHERE kuerzel={P}", (neu, alt))
        cur.execute(f"UPDATE visa SET kuerzel={P} WHERE kuerzel={P}", (neu, alt))
        cur.execute(f"DELETE FROM mitarbeiter WHERE kuerzel={P}", (alt,))

        db.commit(); cur.close(); db.close()

        # Falls der aktuell eingeloggte Nutzer selbst umbenannt wurde, Session nachziehen
        if request.session.get("kuerzel") == alt:
            request.session["kuerzel"] = neu

        return RedirectResponse(f"/mitarbeiter/{neu}/bearbeiten", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/mitarbeiter/{kuerzel}/passwort")
async def mitarbeiter_passwort_setzen(kuerzel: str, request: Request):
    form = await request.form()
    pw1 = form.get("passwort") or ""; pw2 = form.get("passwort2") or ""
    if len(pw1) < 8 or pw1 != pw2:
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Passwörter stimmen nicht überein oder sind zu kurz (min. 8 Zeichen).</div>'
            f'<a href="/mitarbeiter/{kuerzel}/bearbeiten" class="btn btn-secondary">Zurück</a>'))
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"UPDATE mitarbeiter SET passwort_hash={P} WHERE kuerzel={P}",
                    (passwort_hashen(pw1), kuerzel.upper()))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/mitarbeiter/{kuerzel}/bearbeiten", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/mitarbeiter/{kuerzel}/bearbeiten")
async def mitarbeiter_bearbeiten(kuerzel: str, request: Request):
    form = await request.form()
    klarname = (form.get("klarname") or "").strip()
    email    = (form.get("email") or "").strip() or None
    email2   = (form.get("email2") or "").strip() or None
    email3   = (form.get("email3") or "").strip() or None
    ist_reisender = bool(form.get("ist_reisender"))
    ist_organisator = bool(form.get("ist_organisator"))
    kalender_mail = bool(form.get("kalender_mail"))
    kreditkarten_typ = (form.get("kreditkarten_typ") or "privat").strip()
    try:
        kreditkarten_auslandsentgelt_prozent = float(form.get("kreditkarten_auslandsentgelt_prozent") or 1.5)
    except ValueError:
        kreditkarten_auslandsentgelt_prozent = 1.5
    aktiv    = bool(form.get("aktiv"))
    if not klarname:
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Name darf nicht leer sein.</div>'))
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        aktiv_val = True if is_postgres() else 1
        inaktiv_val = False if is_postgres() else 0
        rolle_txt = "beides" if (ist_reisender and ist_organisator) else ("organisator" if ist_organisator else "reisender")
        cur.execute(f"""UPDATE mitarbeiter SET klarname={P}, email={P}, email2={P}, email3={P},
                        rolle={P}, ist_reisender={P}, ist_organisator={P}, kreditkarten_typ={P},
                        kreditkarten_auslandsentgelt_prozent={P}, kalender_mail={P},
                        aktiv={P} WHERE kuerzel={P}""",
                    (klarname, email, email2, email3, rolle_txt, ist_reisender, ist_organisator,
                     kreditkarten_typ, kreditkarten_auslandsentgelt_prozent, kalender_mail,
                     aktiv_val if aktiv else inaktiv_val, kuerzel.upper()))
        db.commit(); cur.close(); db.close()
        return RedirectResponse("/mitarbeiter", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

# ── Reisen ─────────────────────────────────────────────────────────────────────

# ── Reisen + Länder + VMA-Tabelle ─────────────────────────────────────────────
def _datum_iso_oder_leer(v) -> str:
    """Datum als JJJJ-MM-TT, sonst leer (ungültige Eingaben werden ignoriert)."""
    try:
        return date.fromisoformat((v or "").strip()[:10]).isoformat()
    except ValueError:
        return ""


def reisen_suchbox_html(mitarbeiter: str = "", von: str = "", bis: str = "", treffer=None) -> str:
    """Suchfeld für Reisen: Mitarbeiter und/oder Zeitraum (GET auf /reisen). v3.84"""
    from html import escape as e
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("SELECT kuerzel, klarname FROM mitarbeiter ORDER BY klarname")
        ma = [((x["kuerzel"], x["klarname"]) if hasattr(x, "keys") else (x[0], x[1])) for x in cur.fetchall()]
        cur.close(); db.close()
    except Exception:
        ma = []
    opts = '<option value="">Alle Mitarbeiter</option>' + "".join(
        f'<option value="{e(k)}"{" selected" if k == mitarbeiter else ""}>{e(n or k)} ({e(k)})</option>' for k, n in ma)
    info = ""
    if treffer is not None:
        info = (f'<span style="font-size:13px;color:var(--muted)">{treffer} Reise{"" if treffer == 1 else "n"} gefunden · '
                f'<a href="/reisen">zurücksetzen</a></span>')
    return f"""<form method="get" action="/reisen" class="card" style="margin-bottom:16px">
      <div class="card-body" style="display:flex;gap:12px;align-items:flex-end;flex-wrap:wrap">
        <div><label style="font-size:12px;color:var(--muted);display:block">Mitarbeiter</label>
          <select name="mitarbeiter" style="padding:6px 8px;border:1px solid var(--border);border-radius:6px;background:white">{opts}</select></div>
        <div><label style="font-size:12px;color:var(--muted);display:block">Reisezeitraum von</label>
          <input type="date" name="von" value="{e(von)}" style="padding:6px 8px;border:1px solid var(--border);border-radius:6px"></div>
        <div><label style="font-size:12px;color:var(--muted);display:block">bis</label>
          <input type="date" name="bis" value="{e(bis)}" style="padding:6px 8px;border:1px solid var(--border);border-radius:6px"></div>
        <button type="submit" class="btn btn-primary">🔍 Reisen suchen</button>
        {info}
      </div></form>"""


@app.get("/reisen", response_class=HTMLResponse)
def reisen_liste(mitarbeiter: str = "", von: str = "", bis: str = ""):
    try:
        db = get_db(); cur = db.cursor()
        today = date.today()
        # v3.84: Suche nach Mitarbeiter und/oder Zeitraum (Reisen, die den Zeitraum berühren)
        mitarbeiter = (mitarbeiter or "").strip()
        von, bis = _datum_iso_oder_leer(von), _datum_iso_oder_leer(bis)
        P = ph()
        bedingungen, werte = [], []
        if mitarbeiter:
            bedingungen.append(f"r.code IN (SELECT reise_code FROM reise_mitarbeiter WHERE kuerzel = {P})")
            werte.append(mitarbeiter)
        if von:
            bedingungen.append(f"r.rueckkehr >= {P}"); werte.append(von)
        if bis:
            bedingungen.append(f"r.abreise <= {P}"); werte.append(bis)
        where_sql = ("WHERE " + " AND ".join(bedingungen)) if bedingungen else ""
        if is_postgres():
            cur.execute("""SELECT r.code, r.titel, r.abreise, r.rueckkehr,
                           STRING_AGG(rm.kuerzel, ', ' ORDER BY rm.kuerzel) as ma,
                           COUNT(DISTINCT rl.id) as laender_count,
                           r.status, r.nachfolger_code, r.abgeschlossen_am
                           FROM reisen r
                           LEFT JOIN reise_mitarbeiter rm ON rm.reise_code = r.code
                           LEFT JOIN reise_laender rl ON rl.reise_code = r.code
                           """ + where_sql + """
                           GROUP BY r.code, r.titel, r.abreise, r.rueckkehr, r.status, r.nachfolger_code, r.abgeschlossen_am
                           ORDER BY r.abreise DESC""", werte)
        else:
            cur.execute("""SELECT r.code, r.titel, r.abreise, r.rueckkehr,
                           GROUP_CONCAT(rm.kuerzel, ', ') as ma,
                           COUNT(DISTINCT rl.id) as laender_count,
                           r.status, r.nachfolger_code, r.abgeschlossen_am
                           FROM reisen r
                           LEFT JOIN reise_mitarbeiter rm ON rm.reise_code = r.code
                           LEFT JOIN reise_laender rl ON rl.reise_code = r.code
                           """ + where_sql + """
                           GROUP BY r.code, r.titel, r.abreise, r.rueckkehr, r.status, r.nachfolger_code, r.abgeschlossen_am
                           ORDER BY r.abreise DESC""", werte)
        rows = cur.fetchall()
        cur.close(); db.close()

        def get(r,k,i): return r[k] if hasattr(r,'keys') else r[i]

        def status(ab, zu):
            if isinstance(ab, str): ab = date.fromisoformat(ab)
            if isinstance(zu, str): zu = date.fromisoformat(zu)
            if today < ab: return f'<span class="badge badge-blue">Geplant</span>'
            elif today <= zu: return '<span class="badge badge-green">● Aktiv</span>'
            else: return '<span class="badge badge-gray">Abgeschlossen</span>'

        zeilen = ""
        for r in rows:
            code = get(r,"code",0); titel = get(r,"titel",1)
            ab = get(r,"abreise",2); zu = get(r,"rueckkehr",3)
            ma = get(r,"ma",4); lc = get(r,"laender_count",5)
            r_status = get(r,"status",6) or "aktiv"; r_folge = get(r,"nachfolger_code",7)
            r_zu = get(r,"abgeschlossen_am",8)
            vma_ok = "✓" if lc and lc > 0 else '<span style="color:var(--amber)">–</span>'
            if r_status == "verschoben":
                status_zelle = ('<span class="badge badge-gray">Verschoben</span>' +
                                (f' <a href="/reise/{r_folge}" style="font-size:12px">→ {r_folge}</a>' if r_folge else ""))
            elif r_status == "storniert":
                status_zelle = '<span class="badge badge-gray">Storniert</span>'
            else:
                status_zelle = status(ab,zu)
            if r_zu:
                status_zelle = '<span class="badge badge-gray">🔒 Abgeschlossen</span>'
            zeilen += f"""<tr>
                <td style="white-space:nowrap">{status_zelle}</td>
                <td class="td-mono" style="font-weight:700">
                  <a href="/reise/{code}" style="color:var(--blue)">{code}</a></td>
                <td style="font-weight:500">
                  <a href="/reise/{code}" style="color:inherit;text-decoration:none">{titel}</a></td>
                <td>{fmt_date(ab)}</td><td>{fmt_date(zu)}</td>
                <td style="color:var(--muted)">{ma or "–"}</td>
                <td style="text-align:center">{vma_ok}</td>
                <td>
                  <a href="/reise/{code}" class="btn btn-secondary btn-sm">Detail</a>
                </td>
            </tr>"""

        gefiltert = bool(mitarbeiter or von or bis)
        leer_text = ('Keine Reisen gefunden – <a href="/reisen">Suche zurücksetzen</a>' if gefiltert
                     else 'Keine Reisen – <a href="/reisen/neu">Erste Reise anlegen</a>')
        content = f"""
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:20px">
          <h1 class="page-title" style="margin:0">Reisen</h1>
          <a href="/reisen/neu" class="btn btn-primary">+ Neue Reise</a>
        </div>
        {reisen_suchbox_html(mitarbeiter, von, bis, len(rows) if gefiltert else None)}
        <div class="card">
          <div class="table-wrap"><table>
            <thead><tr>
              <th>Status</th><th>Code</th><th>Titel</th><th>Abreise</th><th>Rückkehr</th>
              <th>Mitarbeiter</th><th>VMA</th><th></th>
            </tr></thead>
            <tbody>
              {zeilen or f'<tr><td colspan="8"><div class="empty-state">{leer_text}</div></td></tr>'}
            </tbody>
          </table></div>
        </div>"""
        return HTMLResponse(shell("Reisen", content, "reisen"))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/reisen/naechster-code")
def reisen_naechster_code(abreise: str = ""):
    """JSON: nächster freier Reisecode für das Jahr des übergebenen Abreisedatums."""
    try:
        db = get_db(); cur = db.cursor()
        code = next_reise_code(cur, abreise or None)
        cur.close(); db.close()
        return JSONResponse({"code": code})
    except Exception as e:
        return JSONResponse({"code": None, "fehler": str(e)})

@app.get("/reisen/neu", response_class=HTMLResponse)
def reise_neu_form():
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("SELECT kuerzel, klarname FROM mitarbeiter WHERE aktiv = TRUE"
                    if is_postgres()
                    else "SELECT kuerzel, klarname FROM mitarbeiter WHERE aktiv = 1"
                    " ORDER BY klarname")
        ma_rows = cur.fetchall()
        cur.close(); db.close()
    except: ma_rows = []

    def get(r,k,i): return r[k] if hasattr(r,'keys') else r[i]

    ma_opts = "".join(
        f'<option value="{get(r,"kuerzel",0)}">'
        f'{get(r,"kuerzel",0)} – {get(r,"klarname",1)}</option>'
        for r in ma_rows)

    land_opts = mod_laender.land_optionen_vma_html()

    # Vorschau-Code
    try:
        db = get_db(); cur = db.cursor()
        code_vorschau = next_reise_code(cur)
        cur.close(); db.close()
    except: code_vorschau = "–"

    content = f"""
    <h1 class="page-title">Neue Reise anlegen</h1>
    <div class="card" style="max-width:800px">
      <div class="card-body">
        <form method="post" action="/reisen/neu">

          <div style="background:var(--blue-l);border:1px solid #bfdbfe;border-radius:var(--radius);
                      padding:12px 16px;margin-bottom:20px;display:flex;align-items:center;gap:12px">
            <span id="code-vorschau" style="font-size:22px;font-family:monospace;font-weight:700;color:var(--blue)">{code_vorschau}</span>
            <span style="font-size:12px;color:#3b82f6">Reisecode (wird automatisch vergeben)</span>
          </div>

          <div class="form-grid form-grid-2">
            <div class="form-group full">
              <label>Titel / Beschreibung <span class="required">*</span></label>
              <input type="text" name="titel" required autofocus
                     placeholder="z.B. ECMA Lyon oder Costa Rica Kundenbesuch">
            </div>
            <div class="form-group">
              <label>Abreise <span class="required">*</span></label>
              <input type="date" name="abreise" required
                     onchange="updateRueckkehr(this.value); updateCodeVorschau(this.value)">
            </div>
            <div class="form-group">
              <label>Rückkehr <span class="required">*</span></label>
              <input type="date" name="rueckkehr" required id="inp-rueckkehr">
            </div>
            <div class="form-group full">
              <label>Mitarbeiter <span class="required">*</span></label>
              <select name="mitarbeiter" multiple required size="4"
                      style="height:auto">
                {ma_opts or '<option disabled>Erst Mitarbeiter anlegen</option>'}
              </select>
              <div class="form-hint">Mehrfachauswahl: Strg+Klick (Windows) oder Cmd+Klick (Mac)</div>
            </div>
            <div class="form-group full">
              <label>Notiz (optional)</label>
              <textarea name="notiz" rows="2"
                        placeholder="z.B. Kundenprojekt, Messe, internes Meeting"></textarea>
            </div>
          </div>

          <hr style="border:none;border-top:1px solid var(--border);margin:24px 0">

          <h2 style="font-size:15px;font-weight:600;margin-bottom:16px">
            🌍 Länder & VMA-Sätze
          </h2>
          <div class="alert alert-warn" style="margin-bottom:16px">
            Die Länder-Timeline wird für die automatische VMA-Berechnung genutzt.
            Trage alle Länder mit den jeweiligen Aufenthalts-Zeiträumen ein.
          </div>

          <div id="laender-container">
            <div class="laender-zeile" style="display:grid;grid-template-columns:1fr 1fr 1fr auto;
                 gap:8px;margin-bottom:8px;align-items:end">
              <div class="form-group" style="margin:0">
                <label>Land</label>
                <select name="land_code[]" onchange="updateVMA(this)">
                  {land_opts}
                </select>
              </div>
              <div class="form-group" style="margin:0">
                <label>Von (Datum)</label>
                <input type="date" name="land_von[]">
              </div>
              <div class="form-group" style="margin:0">
                <label>Bis (Datum)</label>
                <input type="date" name="land_bis[]">
              </div>
              <div style="padding-bottom:1px">
                <button type="button" onclick="removeLand(this)"
                        class="btn btn-secondary btn-sm">✕</button>
              </div>
            </div>
          </div>

          <button type="button" onclick="addLand()" class="btn btn-secondary btn-sm"
                  style="margin-bottom:20px">+ Land hinzufügen</button>

          <div class="form-actions">
            <button type="submit" class="btn btn-primary">Reise anlegen</button>
            <a href="/reisen" class="btn btn-secondary">Abbrechen</a>
          </div>

        </form>
      </div>
    </div>

    <script>
    const VMA = {json.dumps(saetze_alle())};
    const LAND_OPTS = `{land_opts}`;

    function updateRueckkehr(v) {{
        if (!v) return;
        const r = document.getElementById('inp-rueckkehr');
        if (r && !r.value) {{
            const d = new Date(v);
            d.setDate(d.getDate() + 3);
            r.value = d.toISOString().split('T')[0];
        }}
    }}

    async function updateCodeVorschau(abreise) {{
        if (!abreise) return;
        try {{
            const res = await fetch('/reisen/naechster-code?abreise=' + abreise);
            const data = await res.json();
            const el = document.getElementById('code-vorschau');
            if (el && data.code) el.textContent = data.code;
        }} catch (e) {{}}
    }}

    function updateVMA(sel) {{
        const code = sel.value;
        const info = VMA[code];
        if (info) {{
            const row = sel.closest('.laender-zeile');
            let hint = row.querySelector('.vma-hint');
            if (!hint) {{
                hint = document.createElement('div');
                hint.className = 'vma-hint';
                hint.style.cssText = 'grid-column:1/-1;font-size:11px;color:#059669;margin-top:-4px;margin-bottom:4px';
                row.after(hint);
            }}
            hint.textContent = info.name + ': ' + info.voll + ' EUR/Tag (voll) · ' + info.halb + ' EUR/Tag (halber Satz)';
        }} else {{
            const row = sel.closest('.laender-zeile');
            let hint = row.querySelector('.vma-hint');
            if (!hint) {{
                hint = document.createElement('div');
                hint.className = 'vma-hint';
                hint.style.cssText = 'grid-column:1/-1;font-size:11px;color:#b45309;margin-top:-4px;margin-bottom:4px';
                row.after(hint);
            }}
            hint.textContent = sel.value ? 'Für dieses Land ist noch kein VMA-Satz hinterlegt – bitte unter „VMA-Sätze“ importieren.' : '';
        }}
    }}

    function addLand() {{
        const container = document.getElementById('laender-container');
        const div = document.createElement('div');
        div.className = 'laender-zeile';
        div.style.cssText = 'display:grid;grid-template-columns:1fr 1fr 1fr auto;gap:8px;margin-bottom:8px;align-items:end';
        div.innerHTML = `
          <div class="form-group" style="margin:0">
            <label>Land</label>
            <select name="land_code[]" onchange="updateVMA(this)">${{LAND_OPTS}}</select>
          </div>
          <div class="form-group" style="margin:0">
            <label>Von (Datum)</label>
            <input type="date" name="land_von[]">
          </div>
          <div class="form-group" style="margin:0">
            <label>Bis (Datum)</label>
            <input type="date" name="land_bis[]">
          </div>
          <div style="padding-bottom:1px">
            <button type="button" onclick="removeLand(this)" class="btn btn-secondary btn-sm">✕</button>
          </div>`;
        container.appendChild(div);
    }}

    function removeLand(btn) {{
        const row = btn.closest('.laender-zeile');
        const hint = row.nextElementSibling;
        if (hint && hint.classList.contains('vma-hint')) hint.remove();
        row.remove();
    }}

    // Erste Zeile: VMA-Info anzeigen
    document.querySelectorAll('select[name="land_code[]"]').forEach(updateVMA);
    </script>
    """
    return HTMLResponse(shell("Neue Reise", content, "reisen"))

@app.post("/reisen/neu")
async def reise_neu(request: Request):
    form = await request.form()
    titel = (form.get("titel") or "").strip()
    abreise = (form.get("abreise") or "").strip()
    rueckkehr = (form.get("rueckkehr") or "").strip()
    notiz = (form.get("notiz") or "").strip()
    mitarbeiter = form.getlist("mitarbeiter")
    land_codes = form.getlist("land_code[]")
    land_vons = form.getlist("land_von[]")
    land_bis_list = form.getlist("land_bis[]")

    if not all([titel, abreise, rueckkehr, mitarbeiter]):
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Titel, Zeitraum und mindestens ein Mitarbeiter sind Pflicht.</div>'
            '<a href="/reisen/neu" class="btn btn-secondary">Zurück</a>'))
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        code = next_reise_code(cur, abreise)

        cur.execute(
            f"INSERT INTO reisen (code,titel,abreise,rueckkehr,notiz) VALUES ({P},{P},{P},{P},{P})",
            (code, titel, abreise, rueckkehr, notiz or None))

        for ma in mitarbeiter:
            cur.execute(f"INSERT INTO reise_mitarbeiter (reise_code,kuerzel) VALUES ({P},{P})",
                        (code, ma))

        # Länder
        for i, lcode in enumerate(land_codes):
            if not lcode: continue
            lvon = land_vons[i] if i < len(land_vons) else ""
            lbis = land_bis_list[i] if i < len(land_bis_list) else ""
            if not lvon or not lbis: continue
            info_l = vma_fuer_land_erweitert(cur, lcode, None)      # importierter Satz, sonst fester Ersatzwert
            lname, vvoll, vhalb = info_l["land_name"], info_l["voll"], info_l["halb"]
            cur.execute(
                f"INSERT INTO reise_laender (reise_code,datum_von,datum_bis,land_code,land_name,vma_voll,vma_halb) "
                f"VALUES ({P},{P},{P},{P},{P},{P},{P})",
                (code, lvon, lbis, lcode, lname, vvoll, vhalb))

        db.commit(); cur.close(); db.close()
        vma_auto_aktualisieren(code)      # Tage sofort anlegen, damit Termine gleich eingetragen werden können
        return RedirectResponse(f"/reise/{code}", status_code=303)
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:400]}</pre>'
            '<a href="/reisen/neu" class="btn btn-secondary">Zurück</a>'))

# ── Reise absagen / verschieben (v3.56) ─────────────────────────────────────────────────────────────────
def _nur_organisator(request: Request):
    if ist_organisator(request):
        return None
    return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)


@app.get("/reise/{code}/absage", response_class=HTMLResponse)
def reise_absage_formular(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    v = abw.vorschau(code.upper())
    if not v:
        return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    if v["status"] != "aktiv":
        return RedirectResponse(f"/reise/{v['code']}/abwicklung", status_code=303)
    return HTMLResponse(shell(f"Absagen {v['code']}", abw.absage_formular_html(v), "reisen"))


@app.post("/reise/{code}/absage", response_class=HTMLResponse)
async def reise_absage_ausfuehren(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    form = await request.form()
    w = {k: (form.get(k) or "").strip() for k in ("art", "grund", "neue_abreise", "neue_rueckkehr", "zusatz")}
    w["info_mail"] = bool(form.get("info_mail"))
    w["bestaetigt"] = bool(form.get("bestaetigt"))
    try:
        erg = abw.absagen(code.upper(), w["art"], w["grund"], w["neue_abreise"], w["neue_rueckkehr"],
                          w["info_mail"], w["zusatz"], w["bestaetigt"])
    except Exception as ex:
        import traceback
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{ex}</div>'
                                  f'<pre style="font-size:11px">{traceback.format_exc()[:600]}</pre>', "reisen"))
    v = abw.vorschau(code.upper())
    if not v:
        return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    if erg.get("fehler"):
        return HTMLResponse(shell(f"Absagen {v['code']}", abw.absage_formular_html(v, erg["fehler"], w), "reisen"))
    if erg.get("rueckfrage"):
        return HTMLResponse(shell(f"Absagen {v['code']}", abw.absage_formular_html(
            v, "Die Reise hat schon begonnen – bitte unten bestätigen.", w), "reisen"))
    teile = []
    if erg.get("neu"):
        teile.append(f"Neue Reise {erg['neu']['code']} angelegt ({erg['neu']['termine']} Termin(e) übernommen).")
    if erg.get("outlook"):
        teile.append("Outlook: " + erg["outlook"] + ".")
    if erg.get("mail"):
        teile.append("Info-Mail: " + erg["mail"] + ".")
    return _abwicklung_seite(v["code"], " ".join(teile))


def _abwicklung_seite(code: str, meldung: str = "") -> HTMLResponse:
    db = get_db()
    try:
        inhalt = abw.abwicklung_html(db, code.upper(), meldung)
    finally:
        db.close()
    if inhalt is None:
        return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
    return HTMLResponse(shell(f"Abwicklung {code.upper()}", inhalt, "reisen"))


@app.get("/reise/{code}/abwicklung", response_class=HTMLResponse)
def reise_abwicklung_seite(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    return _abwicklung_seite(code)


@app.post("/reise/{code}/abwicklung/speichern", response_class=HTMLResponse)
async def reise_abwicklung_speichern(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    form = await request.form()
    fehler = abw.speichern(code, (form.get("schluessel") or "").strip(), (form.get("status") or "").strip(),
                           form.get("betrag"), form.get("frist") or "", form.get("notiz") or "")
    if fehler:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{fehler}</div>'
                                  f'<a href="/reise/{code.upper()}/abwicklung" class="btn btn-secondary">Zurück</a>', "reisen"))
    return RedirectResponse(f"/reise/{code.upper()}/abwicklung", status_code=303)


@app.post("/reise/{code}/abwicklung/neu", response_class=HTMLResponse)
async def reise_abwicklung_neu(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    form = await request.form()
    fehler = abw.frei_anlegen(code, form.get("titel") or "")
    if fehler:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{fehler}</div>'
                                  f'<a href="/reise/{code.upper()}/abwicklung" class="btn btn-secondary">Zurück</a>', "reisen"))
    return RedirectResponse(f"/reise/{code.upper()}/abwicklung", status_code=303)


@app.post("/reise/{code}/abwicklung/loeschen", response_class=HTMLResponse)
async def reise_abwicklung_loeschen(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    form = await request.form()
    abw.frei_loeschen(code, (form.get("schluessel") or "").strip())
    return RedirectResponse(f"/reise/{code.upper()}/abwicklung", status_code=303)


@app.post("/reise/{code}/reaktivieren", response_class=HTMLResponse)
def reise_reaktivieren(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    try:
        erg = abw.reaktivieren(code.upper())
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{ex}</div>', "reisen"))
    if erg.get("fehler"):
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{erg["fehler"]}</div>'
                                  f'<a href="/reise/{code.upper()}" class="btn btn-secondary">Zurück</a>', "reisen"))
    return RedirectResponse(f"/reise/{code.upper()}", status_code=303)


# ── Reise Detail ───────────────────────────────────────────────────────────────
# ── Überschneidende Flug-/Zug-Segmente (Dubletten über mehrere Belege) ───────
def _seg_kurz(s: dict) -> str:
    nr = s.get("transport_nummer") or s.get("transport_name") or "Segment"
    zeit = f'{s.get("abreise_zeit") or "?"}–{s.get("ankunft_zeit") or "?"}'
    von = s.get("von_ort") or s.get("von_iata") or "?"
    nach = s.get("nach_ort") or s.get("nach_iata") or "?"
    return f'{nr} · {von} → {nach} · {s.get("abreise_datum") or "?"} {zeit}'


def _gleiche_strecke(sa: dict, sb: dict) -> bool:
    def gleich(p):
        ia, ib = (sa.get(f"{p}_iata") or "").strip().upper(), (sb.get(f"{p}_iata") or "").strip().upper()
        if ia and ib:
            return ia == ib
        oa = re.sub(r"[^a-z0-9]", "", str(sa.get(f"{p}_ort") or "").lower())
        ob = re.sub(r"[^a-z0-9]", "", str(sb.get(f"{p}_ort") or "").lower())
        if not oa or not ob:
            return False
        return oa == ob or (len(oa) >= 4 and len(ob) >= 4 and (oa in ob or ob in oa))
    return gleich("von") and gleich("nach")


def _seg_unterschiede(sa: dict, sb: dict) -> list:
    out = []
    for feld, label in _SEG_FELDER:
        va, vb = sa.get(feld), sb.get(feld)
        la, lb = (va is None or str(va).strip() == ""), (vb is None or str(vb).strip() == "")
        if la and lb:
            continue
        if la or lb:
            out.append({"label": label, "a": "" if la else str(va), "b": "" if lb else str(vb), "art": "ergaenzt"})
        elif not _wert_gleich(feld, va, vb):
            out.append({"label": label, "a": str(va), "b": str(vb), "art": "abweichend"})
    return out


def _segment_ueberschneidungen(reise_code: str) -> list:
    """
    Findet Flug-/Bahn-Segmente VERSCHIEDENER Belege einer Reise, die offenbar
    dieselbe Fahrt beschreiben oder zeitlich übereinanderliegen – typisch, wenn
    eine geänderte Buchung als zweiter Beleg ankommt und die Erkennung auf
    Beleg-Ebene (Buchungscode/Anbieter/Betrag) nicht gegriffen hat.
    Bewusst NICHT geprüft: Hotels (Check-in/-out dürfen sich überschneiden).
    Segmente verschiedener Reisender gelten nicht als Überschneidung.
    """
    from mod_zeit import segment_zeit_zu_utc
    P = ph()
    try:
        db = get_db(); cur = db.cursor()
        cur.execute(f"""SELECT id, transportart, anbieter, buchungscode, reisender, ki_json
                        FROM belege WHERE reise_code={P} AND transportart IN ('Flug','Bahn')
                        AND aenderung_status IS NULL ORDER BY id""", (reise_code,))
        rows = cur.fetchall(); cur.close(); db.close()
    except Exception:
        return []
    segs = []
    for r in rows:
        g = lambda k, i: r[k] if hasattr(r, 'keys') else r[i]
        try:
            ki = json.loads(g("ki_json", 5) or "{}")
        except Exception:
            continue
        for idx, s in enumerate(ki.get("segmente") or []):
            s = segment_korrigiert(s)
            d = _datum_parsen(s.get("abreise_datum"))
            if not d:
                continue
            d_an = _datum_parsen(s.get("ankunft_datum")) or d
            dt_ab = segment_zeit_zu_utc(d, s.get("abreise_zeit"), s.get("abreise_utc_offset"))
            dt_an = (segment_zeit_zu_utc(d_an, s.get("ankunft_zeit"), s.get("ankunft_utc_offset"))
                     if s.get("ankunft_zeit") else None)
            if dt_ab and dt_an and dt_an <= dt_ab:
                dt_an = dt_an + timedelta(days=1)   # Nachtflug/-zug
            segs.append({"beleg": g("id", 0), "idx": idx, "typ": g("transportart", 1),
                         "anbieter": g("anbieter", 2) or "", "code": g("buchungscode", 3) or "",
                         "reisender": g("reisender", 4) or ki.get("reisender") or "",
                         "seg": s, "datum": d, "dt_ab": dt_ab, "dt_an": dt_an,
                         "nr": re.sub(r"\s+", "", str(s.get("transport_nummer") or "")).upper()})
    paare = []
    for i in range(len(segs)):
        for j in range(i + 1, len(segs)):
            a, b = segs[i], segs[j]
            if a["beleg"] == b["beleg"] or a["typ"] != b["typ"]:
                continue
            if a["seg"].get("beide_behalten") and b["seg"].get("beide_behalten"):
                continue
            if not _gleicher_reisender(a["reisender"], b["reisender"]):
                continue
            grund = None
            if a["datum"] == b["datum"]:
                if a["nr"] and a["nr"] == b["nr"]:
                    grund = "gleiche Nummer am gleichen Tag"
                elif _gleiche_strecke(a["seg"], b["seg"]):
                    grund = "gleiche Strecke am gleichen Tag"
            if not grund and a["dt_ab"] and a["dt_an"] and b["dt_ab"] and b["dt_an"]:
                minuten = (min(a["dt_an"], b["dt_an"]) - max(a["dt_ab"], b["dt_ab"])).total_seconds() / 60
                if minuten > 15:
                    grund = "Zeiten überlappen"
            if not grund:
                continue
            diffs = _seg_unterschiede(a["seg"], b["seg"])
            paare.append({"a": a, "b": b, "grund": grund, "diffs": diffs,
                          "identisch": not any(d["art"] == "abweichend" for d in diffs)})
    return paare


def _ueberschneidungs_banner_fuer_reise(rcode: str) -> str:
    n = len(_segment_ueberschneidungen(rcode))
    if not n:
        return ""
    return ('<div class="alert" style="background:#fef2f2;border:2px solid #f87171;color:#991b1b;'
            'padding:12px 16px;border-radius:8px;margin-bottom:16px">'
            f'⚠ <b>{n} überschneidende Flug-/Zug-Segmente</b> – vermutlich eine Buchung doppelt (z.B. nach '
            'einer Änderung). Reiseplan, Karte und VMA zeigen bis zur Klärung beide. '
            f'<a href="/reise/{rcode}/ueberschneidungen" style="color:#991b1b;font-weight:700">Jetzt klären →</a></div>')


@app.post("/reise/{code}/vorbereitung/ausblenden")
async def reise_vorbereitung_ausblenden(code: str, request: Request):
    """Blendet einen oder alle angezeigten Vorbereitungs-Hinweise (Hotelnächte, Transporte) aus (v3.63)."""
    if (nein := _nur_organisator(request)):
        return nein
    form = await request.form()
    keys = []
    if form.get("schluessel"):
        keys.append(str(form.get("schluessel")))
    if form.get("alle"):
        keys += str(form.get("alle")).split(",")
    vorb.ausblenden(code.upper(), keys, (form.get("grund") or "").strip(), request.session.get("kuerzel") or "")
    return RedirectResponse(f"/reise/{code.upper()}", status_code=303)


@app.post("/reise/{code}/vorbereitung/einblenden")
async def reise_vorbereitung_einblenden(code: str, request: Request):
    if (nein := _nur_organisator(request)):
        return nein
    form = await request.form()
    k = str(form.get("schluessel") or "").strip()
    if k:
        vorb.einblenden(code.upper(), k)
    return RedirectResponse(f"/reise/{code.upper()}", status_code=303)


@app.get("/reise/{code}/ueberschneidungen", response_class=HTMLResponse)
def reise_ueberschneidungen(code: str):
    from html import escape as e
    rcode = code.upper()
    paare = _segment_ueberschneidungen(rcode)

    def seite(x, titel):
        kopf = (f'<a href="/beleg/{x["beleg"]}">Beleg #{x["beleg"]}</a> · {e(x["anbieter"])}'
                + (f' · Code {e(x["code"])}' if x["code"] else "")
                + (f' · 👤 {e(x["reisender"])}' if x["reisender"] else ""))
        return (f'<div style="flex:1;min-width:240px;padding:8px 10px;background:#f8fafc;border-radius:8px">'
                f'<div style="font-size:11px;color:#64748b;font-weight:700">{titel}</div>'
                f'<div style="font-size:12px;margin:2px 0 6px 0">{kopf}</div>'
                f'<div style="font-size:13px;font-weight:600">{e(_seg_kurz(x["seg"]))}</div></div>')

    karten = ""
    for k, p in enumerate(paare):
        a, b = p["a"], p["b"]
        chips = ""
        for d in p["diffs"]:
            if d["art"] == "abweichend":
                chips += (f'<span style="display:inline-block;margin:2px 6px 2px 0;padding:2px 8px;border-radius:10px;'
                          f'background:#fef3c7;font-size:12px">{e(d["label"])}: <s>{e(d["a"])}</s> → <b>{e(d["b"])}</b></span>')
            else:
                chips += (f'<span style="display:inline-block;margin:2px 6px 2px 0;padding:2px 8px;border-radius:10px;'
                          f'background:#e2e8f0;font-size:12px">{e(d["label"])} ergänzt: {e(d["a"] or d["b"])}</span>')
        badge = ('<span style="background:#dcfce7;color:#166534;padding:2px 8px;border-radius:10px;font-size:12px">'
                 'identisch</span>' if p["identisch"] else
                 '<span style="background:#fef3c7;color:#92400e;padding:2px 8px;border-radius:10px;font-size:12px">'
                 'weicht ab</span>')
        # Vorauswahl: identisch -> älteres Dokument (A) behalten; abweichend ->
        # neueres Dokument (B), weil es meist die Änderung ist (änderbar!).
        chk_a, chk_b = (" checked", "") if p["identisch"] else ("", " checked")
        karten += (
            '<div class="card" style="margin-bottom:12px"><div class="card-body">'
            f'<div style="margin-bottom:8px"><b>{"✈ Flug" if a["typ"] == "Flug" else "🚆 Zug"}</b> {badge} '
            f'<span style="font-size:12px;color:#64748b">({e(p["grund"])})</span></div>'
            f'<div style="display:flex;gap:10px;flex-wrap:wrap">{seite(a, "A")}{seite(b, "B")}</div>'
            f'<div style="margin-top:6px">{chips}</div>'
            f'<div style="margin-top:8px;font-size:13px">'
            f'<label><input type="radio" name="p{k}" value="a"{chk_a}> A behalten (B ausblenden)</label> &nbsp; '
            f'<label><input type="radio" name="p{k}" value="b"{chk_b}> B behalten (A ausblenden)</label> &nbsp; '
            f'<label><input type="radio" name="p{k}" value="beide"> beide behalten (z.B. zwei Reisende)</label></div>'
            f'<input type="hidden" name="p{k}_a" value="{a["beleg"]}:{a["idx"]}">'
            f'<input type="hidden" name="p{k}_b" value="{b["beleg"]}:{b["idx"]}">'
            '</div></div>')

    # Belege, die nach früheren Bereinigungen keine aktiven Segmente mehr haben
    hinweis = ""
    try:
        P = ph(); db = get_db(); cur = db.cursor()
        cur.execute(f"""SELECT id, anbieter, betrag_brutto, ki_json FROM belege
                        WHERE reise_code={P} AND transportart IN ('Flug','Bahn')
                        AND aenderung_status IS NULL ORDER BY id""", (rcode,))
        leer = []
        for r in cur.fetchall():
            try:
                kj = json.loads((r[3] if isinstance(r, tuple) else r["ki_json"]) or "{}")
            except Exception:
                continue
            if kj.get("segmente_verworfen") and not kj.get("segmente"):
                leer.append((r[0] if isinstance(r, tuple) else r["id"],
                             (r[1] if isinstance(r, tuple) else r["anbieter"]) or "",
                             (r[2] if isinstance(r, tuple) else r["betrag_brutto"])))
        cur.close(); db.close()
        if leer:
            zeilen = ", ".join(f'<a href="/beleg/{i}">#{i}</a> ({e(a)}'
                               + (f", {float(b):.2f} EUR" if b else "") + ")" for i, a, b in leer)
            hinweis = ('<div class="alert" style="background:#fffbeb;border:1px solid #fcd34d;color:#92400e;'
                       'padding:12px 16px;border-radius:8px;margin-bottom:16px">'
                       f'ℹ Diese Belege haben nach der Bereinigung <b>keine aktiven Segmente</b> mehr: {zeilen}. '
                       'Ihr Betrag zählt weiterhin in den Kosten – ist der Beleg eine reine Dublette, '
                       'bitte löschen oder den Betrag prüfen.</div>')
    except Exception:
        pass

    if paare:
        inhalt = (f'<p style="font-size:13px;color:var(--muted)">Diese Segmente stammen aus <b>verschiedenen Belegen</b> '
                  'und liegen übereinander. Wähle je Zeile, welche Version gilt. Das ausgeblendete Segment wird '
                  'nicht gelöscht, sondern am Beleg als "verworfen" aufbewahrt. Hotels sind von der Prüfung ausgenommen.</p>'
                  f'<form method="post" action="/reise/{rcode}/ueberschneidungen/anwenden">'
                  f'<input type="hidden" name="anzahl" value="{len(paare)}">{karten}'
                  '<button type="submit" class="btn btn-primary">✅ Auswahl übernehmen</button></form>')
    else:
        inhalt = '<div class="alert alert-ok">Keine überschneidenden Flug-/Zug-Segmente gefunden. ✔</div>'
    content = (f'<h1 class="page-title">Überschneidungen – {rcode}</h1>'
               f'<a href="/reise/{rcode}" class="btn btn-secondary" style="margin-bottom:16px">← Reise</a>'
               f'{hinweis}{inhalt}')
    return HTMLResponse(shell(f"Überschneidungen – {rcode}", content, "reisen"))


@app.post("/reise/{code}/ueberschneidungen/anwenden")
async def reise_ueberschneidungen_anwenden(code: str, request: Request):
    rcode = code.upper()
    form = await request.form()
    try:
        anzahl = int(form.get("anzahl") or 0)
    except ValueError:
        anzahl = 0
    entfernen, behalten = {}, {}     # beleg_id -> {idx: grund} bzw. {idx, ...}
    try:
        for k in range(anzahl):
            wahl = form.get(f"p{k}")
            ra, rb = form.get(f"p{k}_a") or "", form.get(f"p{k}_b") or ""
            if not wahl or ":" not in ra or ":" not in rb:
                continue
            ba, ia = (int(x) for x in ra.split(":", 1))
            bb, ib = (int(x) for x in rb.split(":", 1))
            if wahl == "a":
                entfernen.setdefault(bb, {})[ib] = f"Überschneidung mit Beleg #{ba} (dort behalten)"
            elif wahl == "b":
                entfernen.setdefault(ba, {})[ia] = f"Überschneidung mit Beleg #{bb} (dort behalten)"
            elif wahl == "beide":
                behalten.setdefault(ba, set()).add(ia)
                behalten.setdefault(bb, set()).add(ib)
        P = ph(); db = get_db(); cur = db.cursor()
        for bid in set(entfernen) | set(behalten):
            cur.execute(f"SELECT ki_json FROM belege WHERE id={P} AND reise_code={P}", (bid, rcode))
            r = cur.fetchone()
            if not r:
                continue
            ki = json.loads((r[0] if isinstance(r, tuple) else r["ki_json"]) or "{}")
            segs = ki.get("segmente") or []
            for idx in behalten.get(bid, set()):
                if idx < len(segs) and idx not in entfernen.get(bid, {}):
                    segs[idx]["beide_behalten"] = True
            verworfen = list(ki.get("segmente_verworfen") or [])
            for idx in sorted(entfernen.get(bid, {}), reverse=True):
                if idx < len(segs):
                    s = segs.pop(idx)
                    s["_grund"] = entfernen[bid][idx]
                    verworfen.append(s)
            ki["segmente"] = segs
            if verworfen:
                ki["segmente_verworfen"] = verworfen
            cur.execute(f"UPDATE belege SET ki_json={P} WHERE id={P}", (json.dumps(ki, ensure_ascii=False), bid))
            if segs:
                _event_daten_in_db_aktualisieren(cur, bid, ki)
            # Segment-Indizes haben sich verschoben -> alter Status passt nicht mehr
            cur.execute(f"DELETE FROM flug_status WHERE beleg_id={P}", (bid,))
        db.commit(); cur.close(); db.close()
        db2 = get_db()
        try:
            vma_tage_generieren(rcode, db2)
        finally:
            db2.close()
        return RedirectResponse(f"/reise/{rcode}/ueberschneidungen", status_code=303)
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:500]}</pre>'))


def _aenderungs_banner_fuer_reise(rcode: str) -> str:
    """Auffälliger Hinweis oben auf der Reise, solange Änderungs-Belege (z.B. neue
    Flugzeiten, Ersatzzug) noch nicht geklärt sind – die Reise zeigt bis dahin
    bewusst die bisherigen Werte."""
    try:
        P = ph(); db = get_db(); cur = db.cursor()
        cur.execute(f"""SELECT id, aenderung_zu_beleg_id FROM belege
                        WHERE reise_code={P} AND aenderung_status='offen' ORDER BY id""", (rcode,))
        rows = [((r[0], r[1]) if isinstance(r, tuple) else (r["id"], r["aenderung_zu_beleg_id"]))
                for r in cur.fetchall()]
        cur.close(); db.close()
    except Exception:
        return ""
    if not rows:
        return ""
    links = " · ".join(f'<a href="/beleg/{i}" style="color:#9a3412;font-weight:700">Beleg #{i}</a> (zu #{z})'
                       for i, z in rows)
    n = len(rows)
    return ('<div class="alert" style="background:#fff7ed;border:2px solid #fb923c;color:#9a3412;'
            'padding:12px 16px;border-radius:8px;margin-bottom:16px">'
            f'⚠ <b>{n} Änderung{"en" if n != 1 else ""} warten auf Klärung</b> – die Reise zeigt bis dahin die '
            f'bisherigen Daten. Bitte Unterschiede prüfen und die richtigen Werte wählen: {links}</div>')


@app.get("/reise/{code}", response_class=HTMLResponse)
def reise_detail(code: str, request: Request):
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"SELECT code,titel,abreise,rueckkehr,notiz FROM reisen WHERE code={P}",
                    (code.upper(),))
        r = cur.fetchone()
        if not r:
            cur.close(); db.close()
            return HTMLResponse(shell("Nicht gefunden",
                '<div class="alert alert-err">Reise nicht gefunden.</div>'))

        def get(row, k, i): return row[k] if hasattr(row,'keys') else row[i]
        rcode = get(r,"code",0); titel = get(r,"titel",1)
        ab = get(r,"abreise",2); zu = get(r,"rueckkehr",3); notiz = get(r,"notiz",4)

        # Mitarbeiter
        cur.execute(f"""SELECT m.kuerzel, m.klarname FROM mitarbeiter m
                        JOIN reise_mitarbeiter rm ON rm.kuerzel = m.kuerzel
                        WHERE rm.reise_code = {P} ORDER BY m.klarname""", (rcode,))
        ma_rows = cur.fetchall()

        # Länder / VMA
        cur.execute(f"""SELECT id, datum_von, datum_bis, land_code, land_name,
                        vma_voll, vma_halb FROM reise_laender
                        WHERE reise_code = {P} ORDER BY datum_von""", (rcode,))
        land_rows = cur.fetchall()

        # VMA je Tag
        cur.execute(f"""SELECT id, datum, land_code, land_name, ist_halber_satz,
                        fruehstueck, mittagessen, abendessen, vma_netto, vma_satz_voll, vma_satz_halb,
                        trennungspauschale, trennungspauschale_quelle, tatsaechliche_uhrzeit, quelle, satz_hinweis
                        FROM vma_tage WHERE reise_code = {P} ORDER BY datum""", (rcode,))
        vma_tage_rows = cur.fetchall()
        if not vma_tage_rows and vma_auto_aktualisieren(rcode):
            # Reise ohne VMA-Tage (z. B. vor dieser Funktion angelegt): einmal automatisch berechnen
            cur.execute(f"""SELECT id, datum, land_code, land_name, ist_halber_satz,
                        fruehstueck, mittagessen, abendessen, vma_netto, vma_satz_voll, vma_satz_halb,
                        trennungspauschale, trennungspauschale_quelle, tatsaechliche_uhrzeit, quelle, satz_hinweis
                        FROM vma_tage WHERE reise_code = {P} ORDER BY datum""", (rcode,))
            vma_tage_rows = cur.fetchall()

        # Belege für den Tagesverlauf
        cur.execute(f"""SELECT id, transportart, transportart_freitext, anbieter,
                        betrag_brutto, waehrung, belegdatum, hotel_checkin_zeit, ki_json,
                        event_datum_von, event_datum_bis, hotel_checkin_datum,
                        hotel_checkout_datum, hotel_checkout_zeit, event_zeit,
                        belegart, beleg_gruppe_id, betrag_eur, betrag_eur_final, nebenkosten_eur,
                        kreditkarte_auslandsentgelt_eur, zahlungsart, hotel_lat, hotel_lon
                        FROM belege WHERE reise_code = {P} AND (belegart IS NULL OR belegart <> 'A1Bescheinigung')
                        ORDER BY belegdatum""", (rcode,))
        beleg_rows_tag = cur.fetchall()

        # Manuelle Termine für den Tagesverlauf
        cur.execute(f"""SELECT id, datum, uhrzeit_von, uhrzeit_bis, titel, typ, ort, ansprechpartner, telefon
                        FROM termine WHERE reise_code = {P} ORDER BY datum, uhrzeit_von""", (rcode,))
        termin_rows = cur.fetchall()
        # Angaben der Reisenden aus dem Portal (Zeiten, Notizen, Kilometer) – werden im Tagesverlauf mit angezeigt
        try:
            cur.execute(f"""SELECT kuerzel, datum, reise_beginn, reise_ende, arbeit_beginn, arbeit_ende, notiz,
                            reise_pause_min, arbeit_pause_min
                            FROM reisetage_person WHERE reise_code = {P} ORDER BY kuerzel, datum""", (rcode,))
            portal_zeilen = cur.fetchall()
            cur.execute(f"""SELECT kuerzel, kennzeichen, km FROM kilometer_fahrten
                            WHERE reise_code = {P} ORDER BY kuerzel, id""", (rcode,))
            km_zeilen = cur.fetchall()
        except Exception:
            portal_zeilen, km_zeilen = [], []
        cur.close(); db.close()

        portal_je_tag: dict = {}
        for pz in portal_zeilen:
            pd_ = get(pz, "datum", 1)
            pd_ = pd_ if not isinstance(pd_, str) else date.fromisoformat(pd_[:10])
            portal_je_tag.setdefault(pd_, []).append(pz)
        km_je_person: dict = {}
        for kz_ in km_zeilen:
            km_je_person.setdefault(get(kz_, "kuerzel", 0), []).append(kz_)
        km_html = " · ".join(
            f"<b>{_bw_e(kz)}</b> {sum(float(get(x, 'km', 2) or 0) for x in zl):.0f} km "
            f"({_bw_e(', '.join(sorted({str(get(x, 'kennzeichen', 1)) for x in zl})))})"
            for kz, zl in km_je_person.items())

        today = date.today()
        ab_d = date.fromisoformat(str(ab)[:10]) if ab else None
        zu_d = date.fromisoformat(str(zu)[:10]) if zu else None

        if not ab_d: status_html = '<span class="badge badge-gray">Kein Datum</span>'
        elif today < ab_d:
            tage = (ab_d - today).days
            status_html = f'<span class="badge badge-blue">In {tage} Tag{"en" if tage!=1 else ""}</span>'
        elif zu_d and today <= zu_d:
            status_html = '<span class="badge badge-green">● Aktiv</span>'
        else:
            status_html = '<span class="badge badge-gray">Abgeschlossen</span>'

        # Länder – kompakte Zeile statt großer Tabelle (VMA je Tag steht unten beim Tagesverlauf)
        laender_kompakt = " · ".join(
            f'{get(lr,"land_code",3)} {get(lr,"land_name",4)} '
            f'({fmt_date(get(lr,"datum_von",1))}–{fmt_date(get(lr,"datum_bis",2))}) '
            f'<a href="/reise/{rcode}/land/{get(lr,"id",0)}/bearbeiten" style="color:var(--muted)">✏</a>'
            for lr in land_rows)

        ma_html = " ".join(
            f'<span class="badge badge-green">{get(m,"kuerzel",0)} – {get(m,"klarname",1)}</span>'
            for m in ma_rows) or "–"

        # Reisenden-Zugänge (Portal-Links) für die Karte vorbereiten
        zugaenge_rows = ""
        reisende_liste = reisende_der_reise(rcode)
        bestehende_zugaenge = zugaenge_der_reise(rcode)
        if reisende_liste:
            for ma in reisende_liste:
                mk = ma[0] if isinstance(ma, tuple) else ma["kuerzel"]
                mn = ma[1] if isinstance(ma, tuple) else ma["klarname"]
                me = ma[2] if isinstance(ma, tuple) else ma["email"]
                info_z = bestehende_zugaenge.get(mk)
                if info_z:
                    link_txt = portal_link(info_z["token"], _basis_aus_anfrage(request))
                    status_txt = (f'✓ gesendet am {fmt_date(info_z["email_gesendet_am"])}'
                                   if info_z.get("email_gesendet_am") else "Link erstellt, noch nicht gesendet")
                    link_html = (f'<div style="font-size:11px;color:var(--muted);word-break:break-all">'
                                 f'<a href="{link_txt}" style="color:inherit">{link_txt}</a></div>')
                else:
                    status_txt = "Noch kein Zugang erstellt"
                    link_html = ""
                zugaenge_rows += f"""<div style="display:flex;justify-content:space-between;align-items:center;
                    gap:10px;padding:8px 0;border-bottom:1px solid var(--border)">
                    <div><b>{mk}</b> – {mn}<div style="font-size:11px;color:var(--muted)">{status_txt}</div>{link_html}</div>
                    <form method="post" action="/reise/{rcode}/zugang/{mk}/senden">
                      <button type="submit" class="btn btn-secondary btn-sm"{' disabled' if not me else ''}>
                        📧 {'Erneut senden' if info_z and info_z.get('email_gesendet_am') else 'Link senden'}
                      </button>
                    </form>
                </div>"""
            zugaenge_html = f"""<div class="card" style="margin-top:16px">
              <div class="card-header"><span class="card-title">🔗 Reisenden-Zugänge (Portal)</span></div>
              <div class="card-body">
                <p style="font-size:12px;color:var(--muted);margin-bottom:8px">
                  Jeder Reisende bekommt einen persönlichen Link zum Eintragen von
                  Verpflegung und Reise-/Arbeitszeiten. Automatischer Versand {PORTAL_TAGE_VORHER}
                  Tage vor Abreise (falls Cron eingerichtet ist; nicht bei Bestandsreisen), oder hier manuell.</p>
                {zugaenge_rows}
              </div>
            </div>"""
        else:
            zugaenge_html = ""

        # Belege und Termine nach Datum gruppieren
        TERMIN_ICON = {
            "termin": "🤝", "fahrt": "🚕", "mietwagen": "🚗",
            "hotel": "🏨", "kundenbesuch": "🏢", "montage": "🔧", "sonstiges": "📌",
        }
        BADGE_DETAIL = {
            "Flug": ("✈", "#dbeafe", "#1e40af"), "Hotel": ("🏨", "#dcfce7", "#166534"),
            "Mietwagen": ("🚗", "#ede9fe", "#5b21b6"), "Taxi": ("🚕", "#fef3c7", "#92400e"),
            "Bahn": ("🚆", "#e0e7ff", "#3730a3"), "Tanken": ("⛽", "#fee2e2", "#991b1b"),
            "Bewirtung": ("🍽", "#fff7ed", "#9a3412"), "Visum": ("🛂", "#fef9c3", "#854d0e"),
            "Sonstiges": ("📄", "#f1f5f9", "#475569"),
        }

        def zeit_aus_beleg(b):
            zeit = get(b, "hotel_checkin_zeit", 7)
            if zeit: return zeit
            ki_str = get(b, "ki_json", 8) or ""
            try:
                segs = json.loads(ki_str).get("segmente") or []
                if segs: return segs[0].get("abreise_zeit", "") or ""
            except: pass
            return ""

        def to_d(v):
            if not v: return None
            if isinstance(v, str): return date.fromisoformat(v[:10])
            return v

        def to_d_ddmmyyyy(v):
            if not v: return None
            try: return datetime.strptime(str(v).strip(), "%d.%m.%Y").date()
            except: return None

        # Events aus Belegen aufbauen: pro Flug-/Bahn-Segment eine eigene Zeile,
        # Mietwagen/Hotel als Abholen+Abgeben bzw. Check-in+Check-out, sonst eine
        # Zeile mit Uhrzeit aus event_zeit (z.B. Tankbeleg, Mautbeleg). Kosten
        # werden pro Beleg nur EINMAL vergeben (beim ersten Auftreten).
        events_by_date: dict = {}

        def add_event(d, zeit, titel_txt, sub_txt, bid, bet_s, bg, fg):
            if not d: return
            events_by_date.setdefault(d, []).append(
                (zeit or "99:99", "beleg", bid, titel_txt, sub_txt, bet_s, bg, fg))

        # Gruppen-ID → vorhandene Belegarten in der Gruppe, um verknüpfte
        # Buchungsbestätigungen im Zeitstrahl zu unterdrücken (sonst doppelte
        # Events + doppelt gezählte Kosten)
        gruppen_arten_tag = {}
        for b in beleg_rows_tag:
            gid = get(b,"beleg_gruppe_id",16)
            if gid:
                gruppen_arten_tag.setdefault(gid, set()).add(get(b,"belegart",15) or "")

        # Gruppen-ID → hat diese Gruppe eine Buchungsbestätigung MIT echten
        # Reisesegmenten (Flug/Bahn/Mietwagen-Ticket)? Wenn ja, ist DIESE der
        # maßgebliche Beleg (die Segmentdaten stecken sonst nirgendwo anders),
        # und eine verknüpfte Rechnung/Quittung in derselben Gruppe gilt dann
        # als redundantes Duplikat (z.B. durch mehrfaches Nachsenden entstanden)
        # – nicht umgekehrt wie bisher, das war nur bei Hotels korrekt (dort IST
        # die Buchungsbestätigung meist wirklich nur ein Duplikat der Rechnung).
        gruppen_mit_segment_buchung = set()
        for b in beleg_rows_tag:
            gid = get(b,"beleg_gruppe_id",16)
            if not gid: continue
            typ_g = get(b,"transportart",1) or ""
            if (get(b,"belegart",15) or "") == "Buchungsbestaetigung" and typ_g in ("Flug","Bahn","Mietwagen") \
                    and segmente_aus_ki_json(get(b,"ki_json",8)):
                gruppen_mit_segment_buchung.add(gid)

        def beleg_unterdruecken(belegart_x, gruppe_x, hat_segmente_x):
            if not gruppe_x: return False
            if gruppe_x in gruppen_mit_segment_buchung:
                # Diese Gruppe hat eine segmenthaltige Buchungsbestätigung ->
                # die ist maßgeblich, alles andere in der Gruppe (Rechnung/
                # Quittung-Duplikate) wird unterdrückt – außer sie selbst.
                return not hat_segmente_x
            # Kein Segment-Ticket in der Gruppe -> altes Verhalten (Hotel-Fall):
            # Buchungsbestätigung wird unterdrückt, wenn eine Rechnung/Quittung
            # in derselben Gruppe existiert.
            return (belegart_x == "Buchungsbestaetigung"
                    and bool(gruppen_arten_tag.get(gruppe_x, set()) & {"Rechnung", "Quittung"}))

        # Kosten: gleiche Regeln wie im Abschluss (mod_belegdeckung) – eine durch Rechnungen vollständig
        # belegte Buchung zählt nicht mit, eine nur teilweise belegte nur mit ihrem offenen Rest.
        beleg_anzahl_gesamt = 0
        for b in beleg_rows_tag:
            belegart_k = get(b,"belegart",15) or ""
            gruppe_k = get(b,"beleg_gruppe_id",16)
            typ_k = get(b,"transportart",1) or ""
            hat_segmente_k = (typ_k in ("Flug","Bahn","Mietwagen")
                               and bool(segmente_aus_ki_json(get(b,"ki_json",8))))
            if beleg_unterdruecken(belegart_k, gruppe_k, hat_segmente_k):
                continue
            beleg_anzahl_gesamt += 1
        _kat_tag = deckung_mod.kategorisieren([
            {"id": get(b,"id",0), "belegart": get(b,"belegart",15), "beleg_gruppe_id": get(b,"beleg_gruppe_id",16),
             "betrag_brutto": get(b,"betrag_brutto",4), "waehrung": get(b,"waehrung",5),
             "betrag_eur": get(b,"betrag_eur",17), "betrag_eur_final": get(b,"betrag_eur_final",18),
             "nebenkosten_eur": get(b,"nebenkosten_eur",19),
             "kreditkarte_auslandsentgelt_eur": get(b,"kreditkarte_auslandsentgelt_eur",20),
             "zahlungsart": get(b,"zahlungsart",21)}
            for b in beleg_rows_tag])
        _zaehlen_tag = set(_kat_tag["final"]) | set(_kat_tag["vorlaeufig"])
        _kunde_tag = set(_kat_tag["durch_kunde"])       # Bezahlart „Durch Kunde“: zählt nie
        beleg_kosten_gesamt = sum(
            beleg_eur_mit_anteil(get(b,"betrag_brutto",4), get(b,"waehrung",5), get(b,"betrag_eur",17),
                                 get(b,"betrag_eur_final",18), get(b,"nebenkosten_eur",19),
                                 get(b,"kreditkarte_auslandsentgelt_eur",20), _kat_tag["anteile"].get(get(b,"id",0)))
            for b in beleg_rows_tag if get(b,"id",0) in _zaehlen_tag
        ) + sum(((r["fehlt_eur"] or 0.0) + r["gebuehr_eur"]) for r in _kat_tag["rest"])

        # Euro-Wert je Beleg für die Tagessummen: nur, was auch in der Gesamtsumme zählt (gleiche Regeln wie Abschluss).
        _eur_tag = {}
        for b in beleg_rows_tag:
            _bid = get(b,"id",0)
            if _bid in _zaehlen_tag:
                _eur_tag[_bid] = beleg_eur_mit_anteil(
                    get(b,"betrag_brutto",4), get(b,"waehrung",5), get(b,"betrag_eur",17),
                    get(b,"betrag_eur_final",18), get(b,"nebenkosten_eur",19),
                    get(b,"kreditkarte_auslandsentgelt_eur",20), _kat_tag["anteile"].get(_bid))
        try:
            _db_t = get_db()
            try:
                _teil_tag = bw.teilbetraege_der_reise(_db_t, rcode)     # Hauptbeleg-ID -> Bewirtung mit Teilbetrag
            finally:
                _db_t.close()
        except Exception:
            _teil_tag = {}
        _hinweis_tag = {}       # Beleg-ID -> Hinweis, warum der Betrag nicht (voll) zählt
        _ohne_kurs_tag = set()  # Fremdwährung ohne Euro-Wert
        for _bid in _kat_tag["nachweis"]:
            _hinweis_tag[_bid] = "Zahlungsnachweis – zählt nicht extra"
        for _bid in _kunde_tag:
            _hinweis_tag[_bid] = "durch Kunde direkt bezahlt – zählt nicht in der Summe"
        for r in _kat_tag["rest"]:
            if r["buchung_ids"]:
                _rest_eur = (r["fehlt_eur"] or 0.0) + r["gebuehr_eur"]
                _eur_tag[r["buchung_ids"][0]] = _rest_eur
                _hinweis_tag[r["buchung_ids"][0]] = "Buchung – nur der offene Rest zählt (%.2f EUR)" % _rest_eur
        for b in beleg_rows_tag:
            _bid = get(b,"id",0)
            if (_bid not in _eur_tag and _bid not in _hinweis_tag
                    and deckung_mod.ist_buchung(get(b,"belegart",15)) and float(get(b,"betrag_brutto",4) or 0) > 0):
                _hinweis_tag[_bid] = "Buchung – zählt nicht, die Rechnungen/Quittungen zählen"

        def betrag_anzeige(b):
            """Betrag im Tagesverlauf: Fremdwährung führend, Euro-Wert daneben (≈ geschätzt, = laut Abrechnung)."""
            betrag_x = get(b,"betrag_brutto",4)
            if not betrag_x:
                return None
            wk = get(b,"waehrung",5) or "EUR"
            text = f"{float(betrag_x):.2f} {wk}"
            if wk == "EUR" or get(b,"id",0) in _kunde_tag:
                return text
            bid_x = get(b,"id",0)
            eigen_final = get(b,"betrag_eur_final",18); eigen_eur = get(b,"betrag_eur",17)
            anteil = _kat_tag["anteile"].get(bid_x)
            if eigen_final is None and eigen_eur is None and not anteil:
                _ohne_kurs_tag.add(bid_x)
                return text + " (Kurs fehlt)"
            eur_x = _eur_tag[bid_x] if (bid_x in _eur_tag and bid_x not in _hinweis_tag) \
                else float(eigen_final if eigen_final is not None else eigen_eur)
            zeichen = "=" if (eigen_final is not None or anteil) else "≈"
            return f"{text} ({zeichen} {eur_x:.2f} EUR)"

        # v3.64: Flug-/Bahn-/Mietwagen-Fahrten dieser Reise – damit die angenommenen Hotel-Standardzeiten
        # (Check-out 10:00 / Check-in 16:00) nicht hinter einem Flug am Hotelort landen, der früher geht bzw. später landet.
        def _koord_ki(s, pr):
            try:
                return (float(s.get(f"{pr}_lat")), float(s.get(f"{pr}_lon")))
            except (TypeError, ValueError):
                return None
        fahrten_tag = []
        for b in beleg_rows_tag:
            t_f = get(b,"transportart",1)
            if t_f in ("Flug", "Bahn", "Mietwagen"):
                for s in segmente_aus_ki_json(get(b,"ki_json",8)):
                    d1 = to_d_ddmmyyyy(s.get("abreise_datum"))
                    fahrten_tag.append((t_f.lower(), d1, str(s.get("abreise_zeit") or ""),
                                        to_d_ddmmyyyy(s.get("ankunft_datum")) or d1, str(s.get("ankunft_zeit") or ""),
                                        _koord_ki(s, "von"), _koord_ki(s, "nach")))

        visum_bids = set()          # Einreisegenehmigungen (oft Wochen vor der Reise): eigene Überschrift statt Warnung
        for b in beleg_rows_tag:
            bid = get(b,"id",0); typ = get(b,"transportart",1) or "Sonstiges"
            if typ == "Visum":
                visum_bids.add(bid)
            belegart_b = get(b,"belegart",15) or ""
            gruppe_b = get(b,"beleg_gruppe_id",16)
            hat_segmente_b = typ in ("Flug","Bahn","Mietwagen") and bool(segmente_aus_ki_json(get(b,"ki_json",8)))
            if beleg_unterdruecken(belegart_b, gruppe_b, hat_segmente_b):
                continue  # redundantes Duplikat innerhalb der Gruppe

            freitext = get(b,"transportart_freitext",2) or ""
            anbieter = get(b,"anbieter",3) or "–"
            betrag = get(b,"betrag_brutto",4); waehrung = get(b,"waehrung",5) or "EUR"
            icon, bg, fg = BADGE_DETAIL.get(typ, BADGE_DETAIL["Sonstiges"])
            bet_s = betrag_anzeige(b)
            kosten_vergeben = False

            segs = []
            if typ in ("Flug", "Bahn"):
                segs = segmente_aus_ki_json(get(b,"ki_json",8))

            if segs:
                for s in segs:
                    d_ab = to_d_ddmmyyyy(s.get("abreise_datum")) or \
                        to_d(get(b,"event_datum_von",9)) or to_d(get(b,"belegdatum",6))
                    d_an = to_d_ddmmyyyy(s.get("ankunft_datum")) or d_ab
                    zeit = s.get("abreise_zeit","") or ""
                    an_zeit = s.get("ankunft_zeit","") or ""
                    von = s.get("von_ort") or s.get("von_iata") or "?"
                    nach = s.get("nach_ort") or s.get("nach_iata") or "?"
                    tname = s.get("transport_name","") or ""
                    tnum = s.get("transport_nummer","") or ""
                    ab_term = s.get("abreise_terminal") or ""
                    an_term = s.get("ankunft_terminal") or ""
                    hinweis = s.get("hinweis") or ""
                    titel_txt = f"{icon} {tname} {tnum} · {von} → {nach}".replace("  "," ").strip()

                    sub_parts = [f"Ab {zeit}" + (f" {ab_term}" if ab_term else "")]
                    an_txt = f"An {an_zeit}" + (f" {an_term}" if an_term else "")
                    if d_an and d_an != d_ab: an_txt += f" ({d_an.day:02d}.{d_an.month:02d}.)"
                    sub_parts.append(an_txt)
                    if hinweis: sub_parts.append(hinweis)
                    sub_txt = " · ".join(p for p in sub_parts if p.strip() not in ("Ab", "An"))

                    zeile_bet = bet_s if not kosten_vergeben else None
                    if zeile_bet: kosten_vergeben = True
                    add_event(d_ab, zeit, titel_txt, sub_txt, bid, zeile_bet, bg, fg)
            elif typ == "Hotel":
                ci_d = to_d(get(b,"hotel_checkin_datum",11)) or to_d(get(b,"event_datum_von",9))
                co_d = to_d(get(b,"hotel_checkout_datum",12)) or to_d(get(b,"event_datum_bis",10))
                # v3.60: Standardzeiten, wenn der Beleg keine nennt (Anzeige "ab 16:00" / "bis 10:00")
                ci_z, ci_ang = hotel_zeit(get(b,"hotel_checkin_zeit",7), HOTEL_CHECKIN_STANDARD)
                co_z, co_ang = hotel_zeit(get(b,"hotel_checkout_zeit",13), HOTEL_CHECKOUT_STANDARD)
                try:
                    h_koord = (float(get(b,"hotel_lat",22)), float(get(b,"hotel_lon",23)))
                except (TypeError, ValueError):
                    h_koord = None
                _sz, _anz = _hotelzeit_abgleichen("ci", ci_d, ci_z, ci_ang, h_koord, fahrten_tag)
                ci_z = _anz or (("ab " if ci_ang else "") + ci_z)
                _sz, _anz = _hotelzeit_abgleichen("co", co_d, co_z, co_ang, h_koord, fahrten_tag)
                co_z = _anz or (("bis " if co_ang else "") + co_z)
                add_event(ci_d, ci_z, f"{icon} Hotel einchecken · {anbieter}",
                          f"{fmt_date(ci_d)}" if ci_d else "", bid, bet_s, bg, fg)
                if bet_s: kosten_vergeben = True
                if co_d and co_d != ci_d:
                    add_event(co_d, co_z, f"{icon} Hotel auschecken · {anbieter}",
                              f"{fmt_date(co_d)}" if co_d else "", bid, None, bg, fg)
            elif typ == "Mietwagen":
                ab_d = to_d(get(b,"event_datum_von",9)) or to_d(get(b,"belegdatum",6))
                bis_d = to_d(get(b,"event_datum_bis",10))
                zeit = zeit_aus_beleg(b)
                add_event(ab_d, zeit, f"{icon} Mietwagen abholen · {anbieter}",
                          f"{fmt_date(ab_d)}" if ab_d else "", bid, bet_s, bg, fg)
                if bet_s: kosten_vergeben = True
                if bis_d and bis_d != ab_d:
                    add_event(bis_d, "", f"{icon} Mietwagen abgeben · {anbieter}",
                              f"{fmt_date(bis_d)}" if bis_d else "", bid, None, bg, fg)
            else:
                d = (to_d(get(b,"belegdatum",6)) or to_d(get(b,"event_datum_von",9))) if typ == "Visum" \
                    else (to_d(get(b,"event_datum_von",9)) or to_d(get(b,"belegdatum",6)))
                zeit = get(b,"event_zeit",14) or ""
                titel_txt = f"{icon} {typ}" + (f" – {freitext}" if freitext else "") + f" · {anbieter}"
                add_event(d, zeit, titel_txt, f"{fmt_date(d)}" if d else "", bid, bet_s, bg, fg)

        termine_je_tag: dict = {}
        for t in termin_rows:
            td = get(t, "datum", 1)
            if isinstance(td, str): td = date.fromisoformat(td[:10])
            termine_je_tag.setdefault(td, []).append(t)

        def tagesablauf_html(tag_datum, rcode):
            eintraege = list(events_by_date.get(tag_datum, []))
            tages_summe = sum(_eur_tag.get(e[2], 0.0) for e in eintraege if e[1] == "beleg" and e[5])
            n_ohne_kurs = sum(1 for e in eintraege if e[1] == "beleg" and e[5] and e[2] in _ohne_kurs_tag and e[2] in _eur_tag)
            for t in termine_je_tag.get(tag_datum, []):
                tid = get(t,"id",0); von = get(t,"uhrzeit_von",2) or ""; bis = get(t,"uhrzeit_bis",3) or ""
                titel_t = get(t,"titel",4); typ_t = get(t,"typ",5) or "termin"
                ort_t = get(t,"ort",6) or ""; ansprech_t = get(t,"ansprechpartner",7) or ""; tel_t = get(t,"telefon",8) or ""
                icon = TERMIN_ICON.get(typ_t, "📌")
                zeit_txt = f"{von}–{bis}" if von and bis else (von or "")
                sub_parts = [p for p in (ort_t,
                             f"👤 {ansprech_t}" if ansprech_t else "",
                             f"📞 {tel_t}" if tel_t else "") if p]
                sub_t = " · ".join(sub_parts)
                eintraege.append((von or "99:99", "termin", tid, f"{icon} {titel_t}", sub_t, zeit_txt, None, None))

            def _sortzeit(z):
                m = re.search(r"(\d{1,2}):(\d{2})", str(z or ""))
                if not m: return "99:99"
                minuten = int(m.group(1)) * 60 + int(m.group(2))
                if str(z).strip().lower().startswith("vor "):   # v3.64: "vor 07:00" (Check-out) sortiert VOR der Abreise
                    minuten = max(minuten - 1, 0)
                return "%02d:%02d" % (minuten // 60, minuten % 60)
            eintraege.sort(key=lambda x: _sortzeit(x[0]))
            if not eintraege:
                return '<div style="padding:12px 16px;font-size:12px;color:var(--muted);font-style:italic">Keine Termine oder Belege an diesem Tag.</div>'

            rows = ""
            for zeit, art, eid, titel_txt, sub_txt, rechts, bg, fg in eintraege:
                zeit_disp = "" if zeit == "99:99" else zeit
                if art == "beleg":
                    rechts_html = (f'<span style="background:{bg};color:{fg};padding:2px 8px;'
                                    f'border-radius:12px;font-size:11px;font-weight:500">{rechts}</span>'
                                    if rechts else '<span style="font-size:11px;color:var(--muted);font-style:italic">kein Betrag</span>')
                    link = f'<a href="/beleg/{eid}" style="font-size:11px;color:#2563eb;text-decoration:none">Detail</a>'
                else:
                    rechts_html = f'<span style="font-size:11px;color:#7c3aed">✎ manuell · {rechts}</span>' if rechts else '<span style="font-size:11px;color:#7c3aed">✎ manuell</span>'
                    link = (f'<a href="/reise/{rcode}/termin/{eid}/bearbeiten" style="font-size:11px;color:var(--muted);text-decoration:none">✎</a> '
                            f'<a href="/reise/{rcode}/termin/{eid}/loeschen" style="font-size:11px;color:var(--muted);text-decoration:none" '
                            f'onclick="return confirm(\'Termin löschen?\')">🗑</a>')
                sub_html = f'<div style="font-size:11px;color:var(--muted);margin-top:1px">{sub_txt}</div>' if sub_txt else ""
                if art == "beleg" and eid in _hinweis_tag:
                    sub_html += f'<div style="font-size:11px;color:#b45309;margin-top:1px">ⓘ {_hinweis_tag[eid]}</div>'
                if art == "beleg" and eid in _teil_tag:
                    _tt = _teil_tag[eid]
                    sub_html += (f'<div style="font-size:11px;color:#7c3aed;margin-top:1px">🍽 davon Bewirtung '
                                 f'{_tt["teilbetrag"]:.2f} {_tt["waehrung"]} ({_tt["nummer"]})</div>')
                rows += f"""<div style="display:flex;gap:12px;padding:8px 16px;border-bottom:1px solid var(--border);align-items:flex-start">
                    <div style="width:58px;flex-shrink:0;font-size:12px;color:var(--muted);font-weight:600;padding-top:1px">{zeit_disp}</div>
                    <div style="flex:1;font-size:13px">{titel_txt}{sub_html}</div>
                    <div style="text-align:right;white-space:nowrap;display:flex;gap:8px;align-items:center">{rechts_html}{link}</div>
                </div>"""
            if tages_summe > 0 or n_ohne_kurs:
                kurs_txt = (f' <span style="color:#b45309;font-weight:400">· ohne {n_ohne_kurs} Beleg(e) ohne Kurs</span>'
                            if n_ohne_kurs else "")
                rows += (f'<div style="display:flex;justify-content:flex-end;padding:8px 16px;'
                          f'background:var(--bg)"><span style="font-size:12px;font-weight:600;'
                          f'color:var(--text)">Summe Belege: {tages_summe:.2f} EUR{kurs_txt}</span></div>')
            return rows

        wochentage = ["Mo","Di","Mi","Do","Fr","Sa","So"]
        vma_tage_summe = 0.0
        trennung_summe = 0.0
        tage_blocks = ""
        standard_tage = []      # Tage, für die kein Land erkannt wurde (Deutschland als Rückfall)

        def cb(rcode, vid, name, checked, label, abzug_pct):
            ch = "checked" if checked else ""
            return (f'<label style="display:inline-flex;align-items:center;gap:4px;'
                    f'cursor:pointer;font-size:12px;color:var(--muted);margin-right:10px">'
                    f'<input type="checkbox" name="{name}" value="1" {ch} '
                    f'onchange="this.form.submit()" style="width:auto;margin:0">'
                    f'{label} <span style="color:#c81e1e;font-size:10px">-{abzug_pct}%</span>'
                    f'</label>')

        def trenn_select(rcode, vid, aktuell):
            opts = ""
            for wert, label in ((0.0, "0 EUR – keine"), (40.0, "40 EUR – halb"), (80.0, "80 EUR – voll")):
                sel = " selected" if abs((aktuell or 0) - wert) < 0.01 else ""
                opts += f'<option value="{wert:.0f}"{sel}>{label}</option>'
            return (f'<form method="post" action="/reise/{rcode}/vma/{vid}/trennungspauschale" '
                    f'style="display:inline-flex;align-items:center;gap:4px;margin-left:10px">'
                    f'<span style="font-size:11px;color:var(--muted)">Trennungspauschale:</span>'
                    f'<select name="trennungspauschale" onchange="this.form.submit()" '
                    f'style="font-size:11px;padding:2px 4px;border:1px solid var(--border);border-radius:4px">'
                    f'{opts}</select></form>')

        for i, vt in enumerate(vma_tage_rows):
            vid = get(vt,"id",0)
            vd = get(vt,"datum",1)
            if isinstance(vd, str): vd = date.fromisoformat(vd[:10])
            lcode_t = get(vt,"land_code",2) or "DE"
            lname_t = get(vt,"land_name",3) or "Deutschland"
            ist_halb = bool(get(vt,"ist_halber_satz",4))
            frueh = bool(get(vt,"fruehstueck",5))
            mittag = bool(get(vt,"mittagessen",6))
            abend = bool(get(vt,"abendessen",7))
            netto = float(get(vt,"vma_netto",8) or 0)
            trennung = float(get(vt,"trennungspauschale",11) or 0)
            tatsaechliche_zeit = get(vt,"tatsaechliche_uhrzeit",13) or ""
            quelle_t = get(vt,"quelle",14) or ""
            satz_voll_t = get(vt,"vma_satz_voll",9)
            satz_halb_t = get(vt,"vma_satz_halb",10)
            # Bei „manuell“ den gespeicherten Satz mitschicken, damit ein Häkchen bei Frühstück/Mittag/Abend
            # den von Hand gesetzten Satz nicht wieder durch die Automatik ersetzt
            satz_fest_html = (f'<input type="hidden" name="voll_manuell" value="{float(satz_voll_t):.2f}">'
                              f'<input type="hidden" name="halb_manuell" value="{float(satz_halb_t):.2f}">'
                              if quelle_t == "manuell" and satz_voll_t is not None and satz_halb_t is not None else "")
            satz_txt = ""
            satz_platzhalter_voll = satz_platzhalter_halb = "z.B. 28.00"
            if satz_voll_t is not None and satz_halb_t is not None:
                satz_txt = f" · Satz {float(satz_voll_t):.2f} / ½ {float(satz_halb_t):.2f} EUR"
                satz_platzhalter_voll = f"aktuell {float(satz_voll_t):.2f}"
                satz_platzhalter_halb = f"aktuell {float(satz_halb_t):.2f}"
            vma_tage_summe += netto
            trennung_summe += trennung

            ist_erster_tag = (i == 0)
            ist_letzter_tag_schleife = (i == len(vma_tage_rows) - 1)

            wt = wochentage[vd.weekday()] if vd else "–"
            datum_txt = f"{wt} {vd.day:02d}.{vd.month:02d}.{vd.year}" if vd else "–"
            halb_badge = ('<span style="font-size:10px;background:#fef3c7;color:#92400e;'
                           'padding:1px 7px;border-radius:10px">½ Satz</span>') if ist_halb else ""
            trenn_badge = (f'<div style="font-size:12px;color:#7c3aed;font-weight:600;margin-top:2px">'
                            f'+ {trennung:.2f} EUR Trennungspauschale</div>') if trennung else ""

            tatsaechliche_zeit_html = ""
            if ist_erster_tag or ist_letzter_tag_schleife:
                label = "Reiseantritt (tatsächlich)" if ist_erster_tag else "Reiseende (tatsächlich)"
                hinweis = ("z.B. schon losgefahren, bevor der Flug startet" if ist_erster_tag
                           else "z.B. noch Heimfahrt nach der Ankunft")
                tatsaechliche_zeit_html = (
                    f'<form method="post" action="/reise/{rcode}/vma/{vid}/tatsaechliche-zeit" '
                    f'style="display:inline-flex;align-items:center;gap:6px;margin-left:10px">'
                    f'<span style="font-size:11px;color:var(--muted)">{label}:</span>'
                    f'<input type="time" name="tatsaechliche_uhrzeit" value="{tatsaechliche_zeit}" '
                    f'onchange="this.form.submit()" title="{hinweis}" '
                    f'style="font-size:11px;padding:2px 6px;border:1px solid var(--border);border-radius:4px">'
                    f'</form>')

            satz_hinweis_t = get(vt,"satz_hinweis",15) or ""
            satz_hinweis_html = ""
            if satz_hinweis_t:
                satz_hinweis_html = (
                    f'<div style="font-size:11px;color:#1d4ed8;margin-top:3px">🔔 {satz_hinweis_t} '
                    f'<form method="post" action="/reise/{rcode}/vma/{vid}/hinweis-ok" style="display:inline">'
                    f'<button type="submit" style="font-size:11px;color:#1d4ed8;background:none;border:1px solid #bfdbfe;'
                    f'border-radius:6px;padding:1px 8px;cursor:pointer;margin-left:6px">OK</button></form></div>')

            kein_land_html = ""
            if quelle_t == "Standard":
                standard_tage.append(vd)
                kein_land_html = ('<div style="font-size:11px;color:#b45309;margin-top:2px">ⓘ Land nicht erkannt '
                                  '(kein Flug, Hotel oder Land-Eintrag für diesen Tag) – es gilt Deutschland. '
                                  'Land bei Bedarf unten unter „Land oder Satz manuell ändern“ wählen.</div>')

            reset_html = ""
            if quelle_t == "manuell":
                bestaetigung = ("Diesen Tag von \u2018manuell\u2019 zur\u00fcck auf \u2018automatisch\u2019 setzen? "
                                 "Land/S\u00e4tze werden beim n\u00e4chsten VMA neu berechnen wieder automatisch ermittelt.")
                reset_html = (
                    f'<form method="post" action="/reise/{rcode}/vma/{vid}/zuruecksetzen" style="display:inline"'
                    f' onsubmit="return confirm(\'{bestaetigung}\')">'
                    f'<button type="submit" style="font-size:11px;color:#94a3b8;background:none;border:none;'
                    f'text-decoration:underline;cursor:pointer;padding:4px 6px" '
                    f'title="Manuell-Markierung entfernen, damit die automatische Erkennung wieder greift">↺ Auto</button>'
                    f'</form>')

            portal_html = ""
            for pz in portal_je_tag.get(vd, []):
                teile = []
                zr = " – ".join(x for x in (get(pz, "reise_beginn", 2), get(pz, "reise_ende", 3)) if x)
                za = " – ".join(x for x in (get(pz, "arbeit_beginn", 4), get(pz, "arbeit_ende", 5)) if x)
                if zr: teile.append("Reise " + _bw_e(zr))
                if za: teile.append("Arbeit " + _bw_e(za))
                for _pf, _pn, _pi in (("reise_pause_min", "Pause Reise", 7), ("arbeit_pause_min", "Pause Arbeit", 8)):
                    try:
                        _pv = get(pz, _pf, _pi)
                    except (KeyError, IndexError):
                        _pv = None
                    if _pv: teile.append(f"{_pn} {int(_pv)} Min.")
                if get(pz, "notiz", 6): teile.append("„" + _bw_e(get(pz, "notiz", 6)) + "“")
                if teile:
                    portal_html += (f'<div style="font-size:11px;color:var(--muted);margin-top:6px">'
                                    f'📱 Portal · <b>{_bw_e(get(pz, "kuerzel", 0))}</b>: {" · ".join(teile)}</div>')

            tage_blocks += f"""<div style="border-bottom:1px solid var(--border)">
              <div style="padding:12px 16px;background:var(--bg)">
                <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap">
                  <div>
                    <div style="font-weight:700;color:var(--text);font-size:14px">{datum_txt} {halb_badge}</div>
                    <div style="font-size:11px;color:var(--muted);margin-top:2px">🌍 {lname_t} ({lcode_t}){satz_txt}</div>
                    {kein_land_html}
                    {satz_hinweis_html}
                  </div>
                  <div style="text-align:right">
                    <div style="font-size:16px;font-weight:700;color:var(--green)">{netto:.2f} EUR VMA netto</div>
                    {trenn_badge}
                  </div>
                  <a href="/reise/{rcode}/termin/neu?datum={vd.isoformat() if vd else ''}"
                     style="font-size:11px;color:#2563eb;text-decoration:none;border:0.5px solid #bfdbfe;
                            border-radius:6px;padding:4px 10px">+ Termin</a>
                  {reset_html}
                </div>
                <form method="post" action="/reise/{rcode}/vma/{vid}/speichern" style="margin-top:8px;display:inline-block">
                  <input type="hidden" name="land_code" value="{lcode_t}">
                  <input type="hidden" name="ist_halber_satz" value="{'1' if ist_halb else ''}">
                  {satz_fest_html}
                  {cb(rcode, vid, "fruehstueck", frueh, "Frühstück", 20)}
                  {cb(rcode, vid, "mittagessen", mittag, "Mittag", 40)}
                  {cb(rcode, vid, "abendessen", abend, "Abend", 40)}
                </form>
                <details style="margin-top:6px;font-size:11px" ontoggle="landFuellen(this)">
                  <summary style="cursor:pointer;color:#94a3b8">Land oder Satz manuell ändern (falls die Automatik hier mal daneben liegt)</summary>
                  <form method="post" action="/reise/{rcode}/vma/{vid}/speichern" style="margin-top:6px;display:flex;gap:6px;align-items:center;flex-wrap:wrap">
                    <input type="hidden" name="ist_halber_satz" value="{'1' if ist_halb else ''}">
                    <input type="hidden" name="fruehstueck" value="{'1' if frueh else ''}">
                    <input type="hidden" name="mittagessen" value="{'1' if mittag else ''}">
                    <input type="hidden" name="abendessen" value="{'1' if abend else ''}">
                    <label>Land: <select name="land_code" style="max-width:230px"><option value="{lcode_t}" selected>{_bw_e(lname_t)} ({lcode_t})</option></select></label>
                    <label>Voller Satz: <input type="number" step="0.01" name="voll_manuell" placeholder="{satz_platzhalter_voll}" style="width:110px"></label>
                    <label>Halber Satz: <input type="number" step="0.01" name="halb_manuell" placeholder="{satz_platzhalter_halb}" style="width:110px"></label>
                    <button type="submit" class="btn btn-secondary btn-sm">Übernehmen</button>
                    <div style="flex-basis:100%;color:var(--muted)">Nur das Land gewählt: Es gilt der Länder-Satz des neuen Landes. Eigener Satz (z. B. für eine Stadt): voller und halber Satz beide ausfüllen.</div>
                  </form>
                </details>
                {trenn_select(rcode, vid, trennung) if vd and vd.weekday() in (5,6) else ""}
                {tatsaechliche_zeit_html}
                {portal_html}
              </div>
              {tagesablauf_html(vd, rcode)}
            </div>"""

        if vma_tage_rows:
            # Länderliste nur einmal als Vorlage; sie wird beim Aufklappen des Tages in die Auswahl gefüllt
            tage_blocks = (
                '<template id="land-vorlage">' + mod_laender.land_optionen_vma_html() + '</template>'
                '<script>function landFuellen(d){'
                'var s=d.querySelector("select[name=land_code]");'
                'if(!d.open||!s||s.options.length>1)return;'
                'var w=s.value,t=s.options[0].text;'
                's.innerHTML=document.getElementById("land-vorlage").innerHTML;'
                'var ok=false;for(var i=0;i<s.options.length;i++){if(s.options[i].value===w){ok=true;break;}}'
                'if(!ok){var o=document.createElement("option");o.value=w;o.text=t;s.insertBefore(o,s.firstChild);}'
                's.value=w;}</script>') + tage_blocks

        if standard_tage:
            tage_blocks = (f'<div style="padding:10px 16px;font-size:12px;color:#92400e;background:#fffbeb;'
                           f'border-bottom:1px solid var(--border)">ⓘ Für {len(standard_tage)} Tag(e) wurde kein Land erkannt, '
                           f'es gilt der Deutschland-Satz. Die VMA-Berechnung braucht <b>keine Termine</b>: Sie nutzt Abreise und '
                           f'Rückkehr, Flug- und Hotelbelege und die Länder-Einträge. Bei einer Auslandsreise bitte den '
                           f'Hotel- oder Flugbeleg hochladen oder oben <b>🌍 + Land</b> eintragen; die Tage werden '
                           f'dann automatisch neu berechnet.</div>') + tage_blocks

        # Belege mit Datum außerhalb des berechneten Reisezeitraums – sonst verschwinden sie
        tage_im_bereich = {get(vt,"datum",1) if not isinstance(get(vt,"datum",1), str)
                            else date.fromisoformat(get(vt,"datum",1)[:10]) for vt in vma_tage_rows}
        ausserhalb_tage = sorted(d for d in events_by_date.keys() if d not in tage_im_bereich)
        if ausserhalb_tage:
            nur_visum = all(e[1] != "beleg" or e[2] in visum_bids
                            for d in ausserhalb_tage for e in events_by_date.get(d, []))
            if nur_visum:
                tage_blocks += ('<div style="padding:10px 16px;font-size:12px;color:var(--muted);'
                                 'background:var(--bg)">🛂 Einreisegenehmigungen vor oder nach der Reise '
                                 '(die Kosten zählen zur Reise)</div>')
            else:
                tage_blocks += ('<div style="padding:10px 16px;font-size:12px;color:#b45309;'
                                 'font-style:italic;background:#fffbeb">⚠ Belege außerhalb des '
                                 'Reisezeitraums (Datum passt nicht zur Reisedauer)</div>')
            for d in ausserhalb_tage:
                wt = wochentage[d.weekday()]
                datum_txt = f"{wt} {d.day:02d}.{d.month:02d}.{d.year}"
                tage_blocks += f"""<div style="border-bottom:1px solid var(--border)">
                  <div style="padding:10px 16px;background:var(--bg)">
                    <div style="font-weight:700;color:var(--text);font-size:14px">{datum_txt}</div>
                  </div>
                  {tagesablauf_html(d, rcode)}
                </div>"""

        abw_knopf = (f'<a href="/reise/{rcode}/abwicklung" class="btn btn-secondary">📋 Abwicklung</a>'
                     if abw.status_von(rcode) != "aktiv" else
                     f'<a href="/reise/{rcode}/absage" class="btn btn-secondary">🚫 Absagen / verschieben</a>')
        vorbereitung_html = vorb.banner_html(rcode) if ist_organisator(request) else ""
        content = f"""
        {rab.reise_banner_html(rcode, ist_organisator(request))}
        {abw.banner_html(rcode)}{abw.vorgaenger_html(rcode)}
        {_aenderungs_banner_fuer_reise(rcode)}
        {_ueberschneidungs_banner_fuer_reise(rcode)}
        {vorbereitung_html}
        {_zusatz_karte_fuer_reise(rcode) if ist_organisator(request) else ""}
        {_erk_karte_fuer_reise(rcode, request) if ist_organisator(request) else ""}
        {unterschr.karte_fuer_reise(rcode, request) if ist_organisator(request) else ""}
        <div style="display:flex;align-items:flex-start;gap:16px;margin-bottom:20px;flex-wrap:wrap">
          <div style="flex:1">
            <div style="font-family:monospace;font-size:13px;color:var(--muted);margin-bottom:4px">{rcode}</div>
            <h1 class="page-title" style="margin:0">{titel}</h1>
            <div style="margin-top:8px;display:flex;gap:8px;align-items:center;flex-wrap:wrap">
              {status_html}
              <span style="color:var(--muted);font-size:13px">
                📅 {fmt_date(ab)} – {fmt_date(zu)}
              </span>
              <span style="color:var(--muted);font-size:13px">👤 {ma_html}</span>
            </div>
            {f'<div style="margin-top:8px;font-size:13px;color:var(--muted)">{notiz}</div>' if notiz else ''}
          </div>
          <div style="display:flex;gap:8px;flex-wrap:wrap">
            <a href="/reise/{rcode}/abschluss" class="btn btn-primary">🧾 Abschluss</a>
            <a href="/reise/{rcode}/habel" class="btn btn-secondary">📤 An Habel</a>
            <a href="/reise/{rcode}/vorschuss" class="btn btn-secondary">💵 Vorschuss</a>
            <a href="/reise/{rcode}/reiseplan" class="btn btn-secondary">🗺 Reiseplan</a>
            <a href="/reise/{rcode}/kalender" class="btn btn-secondary">📅 Outlook</a>
            <a href="/reise/{rcode}/vma-generieren" class="btn btn-secondary">🔄 VMA neu berechnen</a>
            <a href="/reise/{rcode}/bearbeiten" class="btn btn-secondary">✏ Bearbeiten</a>
            <a href="/reise/{rcode}/land/neu" class="btn btn-secondary">🌍 + Land</a>
            {abw_knopf}
            {rab.reise_knopf_html(rcode, ist_organisator(request))}
          </div>
        </div>

        <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:16px">
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:22px;font-weight:600;color:var(--green)">{(vma_tage_summe + trennung_summe):.2f} €</div>
            <div style="font-size:12px;color:var(--muted)">VMA + Trennungspauschale</div>
          </div></div>
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:22px;font-weight:600">{beleg_kosten_gesamt:.2f} €</div>
            <div style="font-size:12px;color:var(--muted)">Kosten aus Belegen</div>
          </div></div>
          <div class="card"><div class="card-body" style="text-align:center">
            <div style="font-size:22px;font-weight:600">{beleg_anzahl_gesamt}</div>
            <div style="font-size:12px;color:var(--muted)">Belege</div>
          </div></div>
        </div>

        {'<div style="font-size:12px;color:var(--muted);margin-bottom:16px">🌍 ' + laender_kompakt + '</div>' if laender_kompakt else ''}
        {'<div style="font-size:12px;color:var(--muted);margin-bottom:16px">🚗 Kilometer (aus dem Portal): ' + km_html + '</div>' if km_html else ''}

        <div class="card">
          <div class="card-header">
            <span class="card-title">📅 Tagesverlauf & VMA</span>
            <form method="post" action="/reise/{rcode}/vma-alle-zuruecksetzen" style="margin-left:auto"
                  onsubmit="return confirm('Alle Tage dieser Reise von manuell zurück auf automatisch setzen und neu berechnen?')">
              <button type="submit" title="Entfernt bei allen Tagen die Manuell-Markierung und berechnet Land und Sätze neu"
                      style="font-size:12px;color:var(--muted);background:none;border:none;text-decoration:underline;cursor:pointer">↺ Alle Tage auf Auto</button>
            </form>
          </div>
          {('<div style="padding:12px 16px;background:#fef3c7;color:#92400e;font-size:12px;border-bottom:1px solid var(--border)">⚠ Für diese Reise wurde die VMA noch nicht berechnet – solange fehlen die Tages-Köpfe und Belege werden fälschlich als "außerhalb des Reisezeitraums" angezeigt. <a href="/reise/' + rcode + '/vma-generieren" style="color:#92400e;font-weight:600">🔄 Jetzt VMA berechnen</a></div>' if not vma_tage_rows else '') + (tage_blocks if tage_blocks else '<div class="card-body"><div class="empty-state"><b>Noch keine VMA-Tage berechnet</b><p>Die Tage werden normalerweise automatisch angelegt. Termine sind dafür nicht nötig – bitte einmal berechnen.</p><a href="/reise/' + rcode + '/vma-generieren" class="btn btn-primary" style="margin-top:12px">🔄 VMA berechnen</a></div></div>')}
          {'<div style="padding:12px 16px;display:flex;justify-content:flex-end;gap:24px;background:var(--bg)"><span style="font-size:13px;color:var(--muted)">VMA gesamt: <b style="color:var(--green)">' + f"{vma_tage_summe:.2f}" + ' EUR</b></span>' + (f'<span style="font-size:13px;color:var(--muted)">Trennungspauschale: <b style="color:#7c3aed">{trennung_summe:.2f} EUR</b></span>' if trennung_summe else '') + f'<span style="font-size:13px;font-weight:700">Gesamt: {vma_tage_summe + trennung_summe:.2f} EUR</span></div>' if vma_tage_rows else ''}
        </div>

        {habel_einzel_karte_html(rcode)}

        {a1_karte_html(rcode, request)}

        {zugaenge_html}

        <div style="margin-top:12px">
          <a href="/reisen" class="btn btn-secondary">← Zurück</a>
        </div>"""
        return HTMLResponse(shell(f"Reise {rcode}", content, "reisen"))
    except Exception as e:
        import traceback
        return HTMLResponse(shell("Fehler",
            f'<div class="alert alert-err">{e}</div>'
            f'<pre style="font-size:11px">{traceback.format_exc()[:400]}</pre>'))

@app.get("/reise/{code}/bearbeiten", response_class=HTMLResponse)
def reise_bearbeiten_form(code: str):
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(f"SELECT code,titel,abreise,rueckkehr,notiz FROM reisen WHERE code={P}",
                    (code.upper(),))
        r = cur.fetchone()
        if not r:
            return HTMLResponse(shell("Fehler",'<div class="alert alert-err">Nicht gefunden.</div>'))
        def get(row,k,i): return row[k] if hasattr(row,'keys') else row[i]
        rcode = get(r,"code",0); titel = get(r,"titel",1)
        ab = get(r,"abreise",2); zu = get(r,"rueckkehr",3); notiz = get(r,"notiz",4)

        cur.execute("SELECT kuerzel, klarname FROM mitarbeiter WHERE aktiv = TRUE"
                    if is_postgres()
                    else "SELECT kuerzel, klarname FROM mitarbeiter WHERE aktiv = 1"
                    " ORDER BY klarname")
        all_ma = cur.fetchall()
        cur.execute(f"SELECT kuerzel FROM reise_mitarbeiter WHERE reise_code={P}", (rcode,))
        assigned = {get(x,"kuerzel",0) for x in cur.fetchall()}
        cur.close(); db.close()

        ma_opts = "".join(
            f'<option value="{get(m,"kuerzel",0)}"'
            f'{" selected" if get(m,"kuerzel",0) in assigned else ""}>'
            f'{get(m,"kuerzel",0)} – {get(m,"klarname",1)}</option>'
            for m in all_ma)

        ab_s = str(ab)[:10] if ab else ""; zu_s = str(zu)[:10] if zu else ""
        content = f"""
        <h1 class="page-title">Reise {rcode} bearbeiten</h1>
        <div class="card" style="max-width:600px">
          <div class="card-body">
            <form method="post" action="/reise/{rcode}/bearbeiten">
              <div class="form-grid form-grid-2">
                <div class="form-group full">
                  <label>Titel <span class="required">*</span></label>
                  <input type="text" name="titel" value="{titel}" required>
                </div>
                <div class="form-group">
                  <label>Abreise <span class="required">*</span></label>
                  <input type="date" name="abreise" value="{ab_s}" required>
                </div>
                <div class="form-group">
                  <label>Rückkehr <span class="required">*</span></label>
                  <input type="date" name="rueckkehr" value="{zu_s}" required>
                </div>
                <div class="form-group full">
                  <label>Mitarbeiter</label>
                  <select name="mitarbeiter" multiple size="4">{ma_opts}</select>
                  <div class="form-hint">Strg+Klick für Mehrfachauswahl</div>
                </div>
                <div class="form-group full">
                  <label>Notiz</label>
                  <textarea name="notiz" rows="2">{notiz or ''}</textarea>
                </div>
              </div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern</button>
                <a href="/reise/{rcode}" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>"""
        return HTMLResponse(shell(f"Reise {rcode} bearbeiten", content, "reisen"))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/reise/{code}/bearbeiten")
async def reise_bearbeiten(code: str, request: Request):
    form = await request.form()
    titel = (form.get("titel") or "").strip()
    abreise = (form.get("abreise") or "").strip()
    rueckkehr = (form.get("rueckkehr") or "").strip()
    notiz = (form.get("notiz") or "").strip()
    mitarbeiter = form.getlist("mitarbeiter")
    rcode = code.upper()
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(
            f"UPDATE reisen SET titel={P},abreise={P},rueckkehr={P},notiz={P} WHERE code={P}",
            (titel, abreise, rueckkehr, notiz or None, rcode))
        cur.execute(f"DELETE FROM reise_mitarbeiter WHERE reise_code={P}", (rcode,))
        for ma in mitarbeiter:
            cur.execute(f"INSERT INTO reise_mitarbeiter (reise_code,kuerzel) VALUES ({P},{P})",
                        (rcode, ma))
        db.commit(); cur.close(); db.close()
        vma_auto_aktualisieren(rcode)     # neue Reisedaten: Tage anpassen
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

# ── Land hinzufügen ────────────────────────────────────────────────────────────
@app.get("/reise/{code}/land/neu", response_class=HTMLResponse)
def land_neu_form(code: str):
    rcode = code.upper()
    land_opts = mod_laender.land_optionen_vma_html()
    content = f"""
    <h1 class="page-title">Land hinzufügen – {rcode}</h1>
    <div class="card" style="max-width:500px">
      <div class="card-body">
        <form method="post" action="/reise/{rcode}/land/neu">
          <div class="form-grid form-grid-2">
            <div class="form-group full">
              <label>Land <span class="required">*</span></label>
              <select name="land_code" id="land_code" required onchange="ladeVMA(this.value)">
                {land_opts}
              </select>
            </div>
            <div class="form-group full">
              <label>Ort / Region</label>
              <select name="ort" id="ort_select" onchange="zeigeSatz()">
                <option value="">Standard (ganzes Land)</option>
              </select>
              <div id="vma-info" class="form-hint" style="color:var(--green)"></div>
            </div>
            <div class="form-group">
              <label>Von (Datum) <span class="required">*</span></label>
              <input type="date" name="datum_von" required>
            </div>
            <div class="form-group">
              <label>Bis (Datum) <span class="required">*</span></label>
              <input type="date" name="datum_bis" required>
            </div>
          </div>
          <div class="form-actions">
            <button type="submit" class="btn btn-primary">Hinzufügen</button>
            <a href="/reise/{rcode}" class="btn btn-secondary">Abbrechen</a>
          </div>
        </form>
      </div>
    </div>
    <script>
    let aktuelleInfo = null;
    async function ladeVMA(code) {{
        const res = await fetch('/vma-saetze/info/' + code);
        const data = await res.json();
        aktuelleInfo = data;
        const sel = document.getElementById('ort_select');
        sel.innerHTML = '<option value="">Standard (ganzes Land)</option>';
        (data.staedte || []).forEach(s => {{
            const opt = document.createElement('option');
            opt.value = s.ort;
            opt.textContent = s.ort + ' (' + s.voll.toFixed(2) + ' EUR / ' + s.halb.toFixed(2) + ' EUR)';
            sel.appendChild(opt);
        }});
        zeigeSatz();
    }}
    function zeigeSatz() {{
        const el = document.getElementById('vma-info');
        const ort = document.getElementById('ort_select').value;
        if (!aktuelleInfo) {{ el.textContent = ''; return; }}
        if (ort) {{
            const s = (aktuelleInfo.staedte || []).find(x => x.ort === ort);
            if (s) el.textContent = s.name + ': ' + s.voll.toFixed(2) + ' EUR/Tag · ' + s.halb.toFixed(2) + ' EUR halber Satz';
        }} else if (aktuelleInfo.standard) {{
            const s = aktuelleInfo.standard;
            el.textContent = s.land_name + ' (' + s.quelle + '): ' + s.voll.toFixed(2) + ' EUR/Tag · ' + s.halb.toFixed(2) + ' EUR halber Satz';
        }}
    }}
    ladeVMA(document.getElementById('land_code').value);
    </script>"""
    return HTMLResponse(shell(f"Land – {rcode}", content, "reisen"))

@app.post("/reise/{code}/land/neu")
async def land_neu(code: str, request: Request):
    rcode = code.upper()
    form = await request.form()
    land_code = (form.get("land_code") or "").strip().upper()
    ort = (form.get("ort") or "").strip() or None
    datum_von = (form.get("datum_von") or "").strip()
    datum_bis = (form.get("datum_bis") or "").strip()
    if not all([land_code, datum_von, datum_bis]):
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Alle Felder sind Pflicht.</div>'
            f'<a href="/reise/{rcode}/land/neu" class="btn btn-secondary">Zurück</a>'))
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        info = vma_fuer_land_erweitert(cur, land_code, ort)
        land_name = info["land_name"]
        vvoll, vhalb = info["voll"], info["halb"]
        cur.execute(
            f"INSERT INTO reise_laender (reise_code,datum_von,datum_bis,land_code,land_name,vma_voll,vma_halb,ort) "
            f"VALUES ({P},{P},{P},{P},{P},{P},{P},{P})",
            (rcode, datum_von, datum_bis, land_code, land_name, vvoll, vhalb, ort))
        db.commit(); cur.close(); db.close()
        vma_auto_aktualisieren(rcode)
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/reise/{code}/land/{lid}/bearbeiten", response_class=HTMLResponse)
def land_bearbeiten_form(code: str, lid: int):
    rcode = code.upper()
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        cur.execute(
            f"SELECT id,datum_von,datum_bis,land_code,vma_voll,vma_halb FROM reise_laender WHERE id={P}",
            (lid,))
        r = cur.fetchone()
        cur.close(); db.close()
        if not r: return HTMLResponse(shell("Fehler",'<div class="alert alert-err">Nicht gefunden.</div>'))
        def get(row,k,i): return row[k] if hasattr(row,'keys') else row[i]
        dvon = str(get(r,"datum_von",1))[:10]; dbis = str(get(r,"datum_bis",2))[:10]
        lcode = get(r,"land_code",3)
        vvoll = get(r,"vma_voll",4) or 0; vhalb = get(r,"vma_halb",5) or 0

        land_opts = mod_laender.land_optionen_vma_html(lcode)

        content = f"""
        <h1 class="page-title">Land bearbeiten – {rcode}</h1>
        <div class="card" style="max-width:500px">
          <div class="card-body">
            <form method="post" action="/reise/{rcode}/land/{lid}/bearbeiten">
              <div class="form-grid form-grid-2">
                <div class="form-group full">
                  <label>Land</label>
                  <select name="land_code" onchange="showVMA(this.value)">{land_opts}</select>
                </div>
                <div class="form-group">
                  <label>Von</label>
                  <input type="date" name="datum_von" value="{dvon}" required>
                </div>
                <div class="form-group">
                  <label>Bis</label>
                  <input type="date" name="datum_bis" value="{dbis}" required>
                </div>
                <div class="form-group">
                  <label>VMA Voll (EUR/Tag)</label>
                  <input type="number" step="0.01" name="vma_voll" value="{vvoll}">
                </div>
                <div class="form-group">
                  <label>VMA Halb (EUR/Tag)</label>
                  <input type="number" step="0.01" name="vma_halb" value="{vhalb}">
                </div>
              </div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern</button>
                <a href="/reise/{rcode}/land/{lid}/loeschen"
                   onclick="return confirm('Land löschen?')"
                   class="btn btn-danger">Löschen</a>
                <a href="/reise/{rcode}" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>
        <script>
        const VMA = {json.dumps(saetze_alle())};
        function showVMA(code) {{
            const info = VMA[code];
            if (info) {{
                document.querySelector('input[name="vma_voll"]').value = info.voll;
                document.querySelector('input[name="vma_halb"]').value = info.halb;
            }}
        }}
        </script>"""
        return HTMLResponse(shell(f"Land bearbeiten", content, "reisen"))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/reise/{code}/land/{lid}/bearbeiten")
async def land_bearbeiten(code: str, lid: int, request: Request):
    rcode = code.upper()
    form = await request.form()
    lcode = (form.get("land_code") or "").strip().upper()
    dvon = (form.get("datum_von") or "").strip()
    dbis = (form.get("datum_bis") or "").strip()
    vvoll = float(form.get("vma_voll") or 0)
    vhalb = float(form.get("vma_halb") or 0)
    lname = VMA_SAETZE.get(lcode, {}).get("name") or mod_laender.land_name(lcode) or lcode
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(
            f"UPDATE reise_laender SET land_code={P},land_name={P},datum_von={P},"
            f"datum_bis={P},vma_voll={P},vma_halb={P} WHERE id={P}",
            (lcode, lname, dvon, dbis, vvoll, vhalb, lid))
        db.commit(); cur.close(); db.close()
        vma_auto_aktualisieren(rcode)
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/reise/{code}/land/{lid}/loeschen")
def land_loeschen(code: str, lid: int):
    rcode = code.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"DELETE FROM reise_laender WHERE id={P}", (lid,))
        db.commit(); cur.close(); db.close()
        vma_auto_aktualisieren(rcode)
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

# ── Manuelle Termine ────────────────────────────────────────────────────────────
TERMIN_ICON_MAP = {
    "termin": "🤝", "fahrt": "🚕", "mietwagen": "🚗",
    "hotel": "🏨", "kundenbesuch": "🏢", "montage": "🔧", "sonstiges": "📌",
}
TERMIN_TYPEN = [
    ("termin", "🤝 Termin"), ("kundenbesuch", "🏢 Kundenbesuch"), ("montage", "🔧 Montage"),
    ("fahrt", "🚕 Fahrt/Taxi"), ("mietwagen", "🚗 Mietwagen"), ("hotel", "🏨 Hotel"), ("sonstiges", "📌 Sonstiges"),
]
MONTAGE_STANDARD_VON = "07:00"
MONTAGE_STANDARD_BIS = "16:00"
MONTAGE_MAX_TAGE = 60


def montage_tage_berechnen(erster: date, letzter: date, std_von: str, std_bis: str,
                           an_von: str | None = None, an_bis: str | None = None,
                           ab_von: str | None = None, ab_bis: str | None = None) -> list:
    """Ein Eintrag je Tag von erster bis letzter: [(Datum, von, bis), ...].
    Standardzeiten gelten an allen Tagen; am ersten Tag (Anreise) und letzten Tag (Abreise) gelten die
    eigenen Zeiten, falls eingetragen (je Feld einzeln, ein leeres Feld nimmt die Standardzeit).
    Bei nur einem Tag gelten die Standardzeiten."""
    n = (letzter - erster).days + 1
    erg = []
    for i in range(n):
        tag = erster + timedelta(days=i)
        von, bis = std_von, std_bis
        if n > 1 and i == 0:
            von, bis = (an_von or std_von), (an_bis or std_bis)
        elif n > 1 and i == n - 1:
            von, bis = (ab_von or std_von), (ab_bis or std_bis)
        erg.append((tag, von, bis))
    return erg


MONTAGE_BLOCK_HTML = """
            <div class="form-group full" id="montage_block" style="display:none">
              <div style="border:1px solid var(--border);border-radius:8px;padding:10px 12px;background:var(--bg)">
                <b style="font-size:13px">🔧 Montage über mehrere Tage</b>
                <p style="font-size:12px;color:var(--muted);margin:4px 0 8px">Vom <b>Datum</b> bis zum Tag unten entsteht eine Terminserie
                  mit den Uhrzeiten oben (Standard 07:00–16:00). In Outlook kommt dafür <b>eine einzige Einladung</b> an. Am Anreise- und am Abreisetag
                  gelten die eigenen Zeiten, falls eingetragen. Nur ein Tag: Feld leer lassen.</p>
                <div class="form-grid form-grid-2">
                  <div class="form-group full">
                    <label>Montage bis (letzter Tag)</label>
                    <input type="date" name="datum_bis">
                  </div>
                  <div class="form-group">
                    <label>Anreisetag von</label>
                    <input type="time" name="anreise_von">
                  </div>
                  <div class="form-group">
                    <label>Anreisetag bis</label>
                    <input type="time" name="anreise_bis">
                  </div>
                  <div class="form-group">
                    <label>Abreisetag von</label>
                    <input type="time" name="abreise_von">
                  </div>
                  <div class="form-group">
                    <label>Abreisetag bis</label>
                    <input type="time" name="abreise_bis">
                  </div>
                </div>
              </div>
            </div>
            <script>
              (function () {
                var sel = document.querySelector('select[name=typ]');
                var blk = document.getElementById('montage_block');
                var von = document.querySelector('input[name=uhrzeit_von]');
                var bis = document.querySelector('input[name=uhrzeit_bis]');
                function umschalten() {
                  var m = sel.value === 'montage';
                  blk.style.display = m ? 'block' : 'none';
                  if (m) { if (!von.value) von.value = '07:00'; if (!bis.value) bis.value = '16:00'; }
                }
                sel.addEventListener('change', umschalten);
                umschalten();
              })();
            </script>
"""

def _weitere_reisen_kandidaten(rcode: str) -> list:
    """Andere Reisen, die sich zeitlich mit der Reise rcode überlagern (z.B. Kollegen, die zur selben
    Zeit unterwegs sind). Liefert [{"code", "titel", "ab", "zu", "reisende": [(Kürzel, Klarname), ...]}]."""
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        g = lambda r, k, i: r[k] if hasattr(r, "keys") else r[i]
        cur.execute(f"SELECT abreise, rueckkehr FROM reisen WHERE code={P}", (rcode,))
        r0 = cur.fetchone()
        if not r0:
            cur.close(); db.close(); return []
        ab0 = _datum_parsen(g(r0, "abreise", 0)); zu0 = _datum_parsen(g(r0, "rueckkehr", 1))
        if not ab0 or not zu0:
            cur.close(); db.close(); return []
        cur.execute(f"SELECT code, titel, abreise, rueckkehr FROM reisen WHERE code<>{P} ORDER BY abreise, code", (rcode,))
        kand = []
        for r in cur.fetchall():
            ab = _datum_parsen(g(r, "abreise", 2)); zu = _datum_parsen(g(r, "rueckkehr", 3))
            if ab and zu and ab <= zu0 and zu >= ab0:
                kand.append({"code": g(r, "code", 0), "titel": g(r, "titel", 1) or "", "ab": ab, "zu": zu, "reisende": []})
        if kand:
            codes = [k["code"] for k in kand]
            cur.execute(f"SELECT rm.reise_code, m.kuerzel, m.klarname FROM reise_mitarbeiter rm "
                        f"JOIN mitarbeiter m ON m.kuerzel=rm.kuerzel "
                        f"WHERE rm.reise_code IN ({','.join([P] * len(codes))}) ORDER BY m.klarname", tuple(codes))
            je_reise = {}
            for r in cur.fetchall():
                je_reise.setdefault(g(r, "reise_code", 0), []).append((g(r, "kuerzel", 1), g(r, "klarname", 2)))
            for k in kand:
                k["reisende"] = je_reise.get(k["code"], [])
        cur.close(); db.close()
        return kand
    except Exception:
        return []


_WEITERE_REISEN_JS = """
            <script>
              (function () {
                var d1 = document.querySelector('input[name=datum]');
                var d2 = document.querySelector('input[name=datum_bis]');
                var typ = document.querySelector('select[name=typ]');
                var zeilen = document.querySelectorAll('.weitere-zeile');
                var leer = document.getElementById('weitere_leer');
                function filtern() {
                  var a = d1.value, b = a;
                  if (typ.value === 'montage' && d2 && d2.value && d2.value >= a) b = d2.value;
                  var sichtbar = 0;
                  zeilen.forEach(function (z) {
                    var cb = z.querySelector('input'), hint = z.querySelector('.weitere-hinweis');
                    var zab = z.getAttribute('data-ab'), zzu = z.getAttribute('data-zu');
                    var ueberlappt = !a || (zab <= b && zzu >= a);
                    var ganz = !a || (zab <= a && zzu >= b);
                    z.style.display = ueberlappt ? '' : 'none';
                    cb.disabled = !ganz;
                    if (!ganz) cb.checked = false;
                    hint.style.display = (ueberlappt && !ganz) ? '' : 'none';
                    if (ueberlappt) sichtbar++;
                  });
                  leer.style.display = sichtbar ? 'none' : '';
                }
                [d1, d2, typ].forEach(function (el) {
                  if (el) { el.addEventListener('change', filtern); el.addEventListener('input', filtern); }
                });
                filtern();
              })();
            </script>"""


def _weitere_reisen_block_html(rcode: str) -> str:
    """Auswahl „Auch für andere Reisen anlegen“ im Termin-Formular (leer, wenn sich keine Reise überlagert)."""
    kand = _weitere_reisen_kandidaten(rcode)
    if not kand:
        return ""
    zeilen = ""
    for k in kand:
        wer = ", ".join(_bw_e(kn) for _, kn in k["reisende"]) or "–"
        zeilen += (
            f'<div class="weitere-zeile" data-ab="{k["ab"].isoformat()}" data-zu="{k["zu"].isoformat()}" style="margin:4px 0">'
            f'<label style="display:flex;gap:8px;align-items:flex-start;font-weight:normal">'
            f'<input type="checkbox" name="weitere_reisen" value="{_bw_e(k["code"])}" style="margin-top:3px">'
            f'<span><b>{_bw_e(k["code"])}</b> {_bw_e(k["titel"])}<br>'
            f'<span style="font-size:12px;color:var(--muted)">👤 {wer} · {fmt_date(k["ab"])} – {fmt_date(k["zu"])}</span>'
            f'<span class="weitere-hinweis" style="display:none;font-size:12px;color:#b45309"><br>'
            f'Der Zeitraum liegt nicht komplett in dieser Reise.</span></span></label></div>')
    return (
        '<div class="form-group full">'
        '<label>👥 Auch für andere Reisen anlegen</label>'
        '<p style="font-size:12px;color:var(--muted);margin:2px 0 6px">Nur Reisen, die sich mit dem Datum überlagern. '
        'Der Termin wird für jede gewählte Reise einzeln angelegt; deren Reisende bekommen ihre eigene Outlook-Einladung. '
        'Spätere Änderungen gelten nur für die jeweilige Reise.</p>'
        f'{zeilen}'
        '<div id="weitere_leer" style="display:none;font-size:12px;color:var(--muted)">'
        'Keine andere Reise überlagert sich mit diesem Datum.</div>'
        '</div>' + _WEITERE_REISEN_JS)


def _weitere_reisen_pruefen(rcode: str, codes: list, von: date, bis: date) -> tuple:
    """Prüft die zusätzlich gewählten Reisen: Sie müssen existieren und den ganzen Zeitraum von..bis abdecken.
    Gibt (Liste gültiger Reise-Codes ohne rcode, Liste Fehlertexte) zurück."""
    ok, fehler, gesehen = [], [], {rcode}
    if not codes:
        return ok, fehler
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        g = lambda r, k, i: r[k] if hasattr(r, "keys") else r[i]
        for c in codes:
            c = (c or "").strip().upper()
            if not c or c in gesehen:
                continue
            gesehen.add(c)
            cur.execute(f"SELECT abreise, rueckkehr FROM reisen WHERE code={P}", (c,))
            r = cur.fetchone()
            if not r:
                fehler.append(f"Reise {c} wurde nicht gefunden.")
                continue
            ab = _datum_parsen(g(r, "abreise", 0)); zu = _datum_parsen(g(r, "rueckkehr", 1))
            if not ab or not zu or not von or not bis or von < ab or bis > zu:
                fehler.append(f"Reise {c}: Der Termin liegt nicht komplett im Reisezeitraum "
                              f"({fmt_date(ab) if ab else '?'} – {fmt_date(zu) if zu else '?'}).")
                continue
            ok.append(c)
        cur.close(); db.close()
    except Exception as e:
        fehler.append(f"Weitere Reisen konnten nicht geprüft werden: {e}")
    return ok, fehler


@app.get("/reise/{code}/termin/neu", response_class=HTMLResponse)
def termin_neu_form(code: str, datum: str = "", zurueck: str = ""):
    rcode = code.upper()
    weitere_block = _weitere_reisen_block_html(rcode)
    typ_opts = "".join(f'<option value="{v}">{l}</option>' for v, l in TERMIN_TYPEN)
    ziel = f"/reise/{rcode}/reiseplan" if zurueck == "reiseplan" else f"/reise/{rcode}"

    # Ort/Adresse-Feld: Mit Google Places Autocomplete (Firmenname -> korrekte
    # Adresse live vorgeschlagen), falls ein API-Key hinterlegt ist – sonst
    # ganz normales Freitextfeld als Rückfall, nichts bricht dadurch.
    if GOOGLE_PLACES_API_KEY:
        ort_feld = f"""
            <div id="ort_autocomplete_container"></div>
            <input type="text" id="ort_fallback" placeholder="z.B. Firmenname oder Musterstraße 1, 12345 Musterstadt"
                   style="display:none">
            <input type="hidden" name="ort" id="ort_hidden">
            <input type="hidden" name="lat" id="google_lat">
            <input type="hidden" name="lon" id="google_lon">
            <input type="hidden" name="land_code" id="google_land">
            <script>
              (g=>{{var h,a,k,p="The Google Maps JavaScript API",c="google",l="importLibrary",q="__ib__",m=document,b=window;b=b[c]||(b[c]={{}});var d=b.maps||(b.maps={{}}),r=new Set,e=new URLSearchParams,u=()=>h||(h=new Promise(async(f,n)=>{{await (a=m.createElement("script"));e.set("libraries",[...r]+"");for(k in g)e.set(k.replace(/[A-Z]/g,t=>"_"+t[0].toLowerCase()),g[k]);e.set("callback",c+".maps."+q);a.src="https://maps."+c+"apis.com/maps/api/js?"+e;d[q]=f;a.onerror=()=>h=n(Error(p+" could not load."));a.nonce=m.querySelector("script[nonce]")?.nonce||"";m.head.append(a)}}));d[l]?console.warn(p+" only loads once. Ignoring:",g):d[l]=(f,...n)=>r.add(f)&&u().then(()=>d[l](f,...n))}})({{key:"{GOOGLE_PLACES_API_KEY}",v:"weekly"}});

              (async () => {{
                try {{
                  const {{ PlaceAutocompleteElement }} = await google.maps.importLibrary("places");
                  const pac = new PlaceAutocompleteElement({{}});
                  document.getElementById('ort_autocomplete_container').appendChild(pac);
                  pac.addEventListener('gmp-select', async (ev) => {{
                    const place = ev.placePrediction.toPlace();
                    await place.fetchFields({{fields: ['formattedAddress','location','addressComponents']}});
                    document.getElementById('ort_hidden').value = place.formattedAddress || '';
                    if (place.location) {{
                      document.getElementById('google_lat').value = place.location.lat();
                      document.getElementById('google_lon').value = place.location.lng();
                    }}
                    let land = '';
                    (place.addressComponents || []).forEach(comp => {{
                      if (comp.types.includes('country')) land = comp.shortText;
                    }});
                    document.getElementById('google_land').value = land;
                  }});
                }} catch (e) {{
                  console.warn('Google Places Autocomplete nicht verfügbar, Freitext-Eingabe:', e);
                  const fb = document.getElementById('ort_fallback');
                  fb.style.display = 'block';
                  fb.addEventListener('input', function() {{
                    document.getElementById('ort_hidden').value = this.value;
                  }});
                }}
              }})();
            </script>"""
    else:
        ort_feld = '<input type="text" name="ort" placeholder="z.B. Musterstraße 1, 12345 Musterstadt">'

    content = f"""
    <h1 class="page-title">Termin hinzufügen – {rcode}</h1>
    <div class="card" style="max-width:500px">
      <div class="card-body">
        <form method="post" action="/reise/{rcode}/termin/neu?zurueck={zurueck}">
          <div class="form-grid form-grid-2">
            <div class="form-group full">
              <label>Titel <span class="required">*</span></label>
              <input type="text" name="titel" required placeholder="z.B. Kundenbesuch bei Müller GmbH">
            </div>
            <div class="form-group">
              <label>Typ</label>
              <select name="typ">{typ_opts}</select>
            </div>
            <div class="form-group">
              <label>Datum <span class="required">*</span></label>
              <input type="date" name="datum" value="{datum}" required>
            </div>
            <div class="form-group">
              <label>Uhrzeit von</label>
              <input type="time" name="uhrzeit_von">
            </div>
            <div class="form-group">
              <label>Uhrzeit bis</label>
              <input type="time" name="uhrzeit_bis">
            </div>
            {MONTAGE_BLOCK_HTML}
            <div class="form-group full">
              <label>Ort / Adresse</label>
              {ort_feld}
            </div>
            <div class="form-group">
              <label>Ansprechpartner</label>
              <input type="text" name="ansprechpartner" placeholder="z.B. Frau Schmidt">
            </div>
            <div class="form-group">
              <label>Telefon</label>
              <input type="tel" name="telefon" placeholder="z.B. 0171 1234567">
            </div>
            <div class="form-group full">
              <label>Notiz</label>
              <input type="text" name="notiz" placeholder="optional">
            </div>
            {weitere_block}
          </div>
          <div class="form-actions">
            <button type="submit" class="btn btn-primary">Hinzufügen</button>
            <a href="{ziel}" class="btn btn-secondary">Abbrechen</a>
          </div>
        </form>
      </div>
    </div>"""
    return HTMLResponse(shell(f"Termin – {rcode}", content, "reisen"))

@app.post("/reise/{code}/termin/neu")
async def termin_neu(code: str, request: Request, zurueck: str = ""):
    rcode = code.upper()
    form = await request.form()
    titel = (form.get("titel") or "").strip()
    typ = (form.get("typ") or "termin").strip()
    datum = (form.get("datum") or "").strip()
    von = (form.get("uhrzeit_von") or "").strip() or None
    bis = (form.get("uhrzeit_bis") or "").strip() or None
    ort = (form.get("ort") or "").strip() or None
    ansprechpartner = (form.get("ansprechpartner") or "").strip() or None
    telefon = (form.get("telefon") or "").strip() or None
    notiz = (form.get("notiz") or "").strip() or None
    # Bei Nutzung des Google-Places-Autocompletes liefert das Formular die
    # Koordinaten direkt mit (per JS-Hiddenfeld) – dann lohnt sich keine
    # zusätzliche Nominatim-Abfrage mehr, Google hat schon das Genauere.
    google_lat = (form.get("lat") or "").strip()
    google_lon = (form.get("lon") or "").strip()
    google_land = (form.get("land_code") or "").strip()
    ziel = f"/reise/{rcode}/reiseplan" if zurueck == "reiseplan" else f"/reise/{rcode}"
    zurueck_link = f'<a href="/reise/{rcode}/termin/neu?datum={datum}&zurueck={zurueck}" class="btn btn-secondary">Zurück</a>'
    if not titel or not datum:
        return HTMLResponse(shell("Fehler",
            '<div class="alert alert-err">Titel und Datum sind Pflicht.</div>'
            f'<a href="/reise/{rcode}/termin/neu?zurueck={zurueck}" class="btn btn-secondary">Zurück</a>'))

    # Montage über mehrere Tage: ein Termin je Tag (Standard 07:00–16:00, eigene Zeiten für An-/Abreisetag)
    tage_liste = [(None, von, bis)]
    if typ == "montage":
        std_von = von or MONTAGE_STANDARD_VON
        std_bis = bis or MONTAGE_STANDARD_BIS
        t_erster = _datum_parsen(datum)
        t_letzter = _datum_parsen(form.get("datum_bis")) or t_erster
        zeiten = {k: (form.get(k) or "").strip() or None for k in ("anreise_von", "anreise_bis", "abreise_von", "abreise_bis")}
        fehler_m = []
        if not t_erster:
            fehler_m.append("Das Datum ist ungültig.")
        elif t_letzter < t_erster:
            fehler_m.append("„Montage bis“ liegt vor dem ersten Tag.")
        elif (t_letzter - t_erster).days + 1 > MONTAGE_MAX_TAGE:
            fehler_m.append(f"Eine Montage kann höchstens {MONTAGE_MAX_TAGE} Tage umfassen.")
        if not fehler_m:
            for name_z, (zv, zb) in {"Standard": (std_von, std_bis),
                                     "Anreisetag": (zeiten["anreise_von"], zeiten["anreise_bis"]),
                                     "Abreisetag": (zeiten["abreise_von"], zeiten["abreise_bis"])}.items():
                if zv and zb and zb <= zv:
                    fehler_m.append(f"{name_z}: „bis“ muss nach „von“ liegen.")
        if not fehler_m and t_letzter > t_erster:
            try:
                dbm = get_db(); curm = dbm.cursor()
                curm.execute(f"SELECT abreise, rueckkehr FROM reisen WHERE code={ph()}", (rcode,))
                rm = curm.fetchone(); curm.close(); dbm.close()
                if rm:
                    r_ab = _datum_parsen(rm[0] if isinstance(rm, tuple) else rm["abreise"])
                    r_zu = _datum_parsen(rm[1] if isinstance(rm, tuple) else rm["rueckkehr"])
                    if r_ab and r_zu and (t_erster < r_ab or t_letzter > r_zu):
                        fehler_m.append(f"Die Montage liegt nicht im Reisezeitraum ({fmt_date(r_ab)} – {fmt_date(r_zu)}). "
                                        f"Bitte den Zeitraum ändern oder zuerst die Reisedaten anpassen.")
            except Exception:
                pass
        if fehler_m:
            return HTMLResponse(shell("Montage",
                '<div class="alert alert-err">' + "<br>".join(fehler_m) + '</div>' + zurueck_link), status_code=400)
        tage_liste = montage_tage_berechnen(t_erster, t_letzter, std_von, std_bis,
                                            zeiten["anreise_von"], zeiten["anreise_bis"],
                                            zeiten["abreise_von"], zeiten["abreise_bis"])

    # Weitere Reisen (z.B. Kollegen zur selben Zeit unterwegs): derselbe Termin wird je Reise einzeln angelegt.
    ziel_reisen = [rcode]
    weitere_codes = [c for c in form.getlist("weitere_reisen") if (c or "").strip()]
    if weitere_codes:
        if typ == "montage":
            w_von, w_bis = t_erster, t_letzter
        else:
            w_von = w_bis = _datum_parsen(datum)
        w_ok, w_fehler = _weitere_reisen_pruefen(rcode, weitere_codes, w_von, w_bis)
        if w_fehler:
            return HTMLResponse(shell("Termin",
                '<div class="alert alert-err">' + "<br>".join(_bw_e(x) for x in w_fehler) + '</div>' + zurueck_link),
                status_code=400)
        ziel_reisen += w_ok
    try:
        if google_lat and google_lon:
            lat, lon, land_code = float(google_lat), float(google_lon), (google_land.upper() or None)
        else:
            # Rückfall: kein Google-Treffer (JS nicht geladen, Freitext
            # manuell eingegeben) – Adresse per Nominatim geokodieren.
            # Schlägt auch das fehl, wird der Termin trotzdem ganz normal
            # ohne Koordinaten gespeichert.
            geo = adresse_geokodieren(ort) if ort else None
            lat, lon, land_code = geo if geo else (None, None, None)

        P = ph()
        db = get_db(); cur = db.cursor()
        # Mehrtägige Montage = eine Terminserie: alle Tage tragen dieselbe Serien-ID,
        # Outlook bekommt dafür eine einzige Einladung (siehe mod_kalender).
        # Bei mehreren Reisen bekommt jede Reise ihre eigene Serien-ID (eigene Einladung je Reise).
        for ziel_code in ziel_reisen:
            serie_id = uuid.uuid4().hex[:12] if (typ == "montage" and len(tage_liste) > 1) else None
            for tag_t, von_t, bis_t in tage_liste:
                cur.execute(
                    f"INSERT INTO termine (reise_code,datum,uhrzeit_von,uhrzeit_bis,titel,typ,ort,"
                    f"ansprechpartner,telefon,notiz,lat,lon,land_code,serie_id) "
                    f"VALUES ({P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P},{P})",
                    (ziel_code, tag_t.isoformat() if tag_t else datum, von_t, bis_t, titel, typ, ort,
                     ansprechpartner, telefon, notiz, lat, lon, land_code, serie_id))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(ziel, status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/reise/{code}/termin/{tid}/bearbeiten", response_class=HTMLResponse)
def termin_bearbeiten_form(code: str, tid: int):
    rcode = code.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT id,datum,uhrzeit_von,uhrzeit_bis,titel,typ,notiz,ort,ansprechpartner,telefon,serie_id "
                    f"FROM termine WHERE id={P}", (tid,))
        r = cur.fetchone()
        serie_anzahl = 0
        if r and (r["serie_id"] if hasattr(r, "keys") else r[10]):
            cur.execute(f"SELECT COUNT(*) AS n FROM termine WHERE serie_id={P}", (r["serie_id"] if hasattr(r, "keys") else r[10],))
            rz = cur.fetchone()
            serie_anzahl = int((rz["n"] if hasattr(rz, "keys") else rz[0]) or 0)
        cur.close(); db.close()
        if not r:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Termin nicht gefunden.</div>'))
        g = lambda k, i: r[k] if hasattr(r, "keys") else r[i]
        datum_v = str(g("datum",1))[:10]; von_v = g("uhrzeit_von",2) or ""; bis_v = g("uhrzeit_bis",3) or ""
        titel_v = g("titel",4); typ_v = g("typ",5) or "termin"; notiz_v = g("notiz",6) or ""
        ort_v = g("ort",7) or ""; ansprechpartner_v = g("ansprechpartner",8) or ""; telefon_v = g("telefon",9) or ""
        typ_opts = "".join(
            f'<option value="{v}"{" selected" if v==typ_v else ""}>{l}</option>' for v, l in TERMIN_TYPEN)
        serie_hinweis = (f'<div class="alert alert-info" style="margin-bottom:12px">🔧 Dieser Tag gehört zu einer Montage-Serie '
                         f'({serie_anzahl} Tage). Änderungen gelten nur für diesen Tag; in Outlook kommt eine Aktualisierung der Serie.</div>'
                         if serie_anzahl > 1 else "")
        content = f"""
        <h1 class="page-title">Termin bearbeiten – {rcode}</h1>
        <div class="card" style="max-width:500px">
          <div class="card-body">
            {serie_hinweis}
            <form method="post" action="/reise/{rcode}/termin/{tid}/bearbeiten">
              <div class="form-grid form-grid-2">
                <div class="form-group full">
                  <label>Titel <span class="required">*</span></label>
                  <input type="text" name="titel" value="{titel_v}" required>
                </div>
                <div class="form-group">
                  <label>Typ</label>
                  <select name="typ">{typ_opts}</select>
                </div>
                <div class="form-group">
                  <label>Datum <span class="required">*</span></label>
                  <input type="date" name="datum" value="{datum_v}" required>
                </div>
                <div class="form-group">
                  <label>Uhrzeit von</label>
                  <input type="time" name="uhrzeit_von" value="{von_v}">
                </div>
                <div class="form-group">
                  <label>Uhrzeit bis</label>
                  <input type="time" name="uhrzeit_bis" value="{bis_v}">
                </div>
                <div class="form-group full">
                  <label>Ort / Adresse</label>
                  <input type="text" name="ort" value="{ort_v}">
                </div>
                <div class="form-group">
                  <label>Ansprechpartner</label>
                  <input type="text" name="ansprechpartner" value="{ansprechpartner_v}">
                </div>
                <div class="form-group">
                  <label>Telefon</label>
                  <input type="tel" name="telefon" value="{telefon_v}">
                </div>
                <div class="form-group full">
                  <label>Notiz</label>
                  <input type="text" name="notiz" value="{notiz_v}">
                </div>
              </div>
              <div class="form-actions">
                <button type="submit" class="btn btn-primary">Speichern</button>
                <a href="/reise/{rcode}" class="btn btn-secondary">Abbrechen</a>
              </div>
            </form>
          </div>
        </div>"""
        return HTMLResponse(shell(f"Termin – {rcode}", content, "reisen"))
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.post("/reise/{code}/termin/{tid}/bearbeiten")
async def termin_bearbeiten(code: str, tid: int, request: Request):
    rcode = code.upper()
    form = await request.form()
    titel = (form.get("titel") or "").strip()
    typ = (form.get("typ") or "termin").strip()
    datum = (form.get("datum") or "").strip()
    von = (form.get("uhrzeit_von") or "").strip() or None
    bis = (form.get("uhrzeit_bis") or "").strip() or None
    ort = (form.get("ort") or "").strip() or None
    ansprechpartner = (form.get("ansprechpartner") or "").strip() or None
    telefon = (form.get("telefon") or "").strip() or None
    notiz = (form.get("notiz") or "").strip() or None
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(
            f"UPDATE termine SET titel={P},typ={P},datum={P},uhrzeit_von={P},uhrzeit_bis={P},"
            f"ort={P},ansprechpartner={P},telefon={P},notiz={P} WHERE id={P}",
            (titel, typ, datum, von, bis, ort, ansprechpartner, telefon, notiz, tid))
        if typ != "montage":      # kein Montage-Tag mehr: aus der Terminserie lösen (wird ein Einzeltermin)
            cur.execute(f"UPDATE termine SET serie_id=NULL WHERE id={P}", (tid,))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))

@app.get("/reise/{code}/termin/{tid}/loeschen")
def termin_loeschen(code: str, tid: int):
    rcode = code.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"DELETE FROM termine WHERE id={P}", (tid,))
        db.commit(); cur.close(); db.close()
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

# ── VMA-Tabelle Übersicht ──────────────────────────────────────────────────────
@app.post("/vma-saetze/import")
def vma_saetze_import():
    result = importiere_aktuelle_saetze()
    if result.get("fehler"):
        msg = f"fehler={result['fehler']}"
    else:
        msg = f"ok=1&laender={result['laender']}&staedte={result['staedte']}&ab={result.get('gueltig_ab','')}"
    return RedirectResponse(f"/vma?{msg}", status_code=303)

@app.get("/vma-saetze/info/{land_code}")
def vma_saetze_info(land_code: str):
    """JSON: Standard-Satz + Städte-Sonderfälle für ein Land (für das Land-Formular)."""
    try:
        db = get_db(); cur = db.cursor()
        P = ph()
        standard = vma_fuer_land_erweitert(cur, land_code, None)
        cur.execute(f"SELECT ort, land_name, vma_voll, vma_halb FROM vma_saetze "
                    f"WHERE land_code={P} AND ort IS NOT NULL ORDER BY ort", (land_code.upper(),))
        rows = cur.fetchall()
        cur.close(); db.close()
        staedte = [{"ort": (r[0] if isinstance(r, tuple) else r["ort"]),
                    "name": (r[1] if isinstance(r, tuple) else r["land_name"]),
                    "voll": float(r[2] if isinstance(r, tuple) else r["vma_voll"]),
                    "halb": float(r[3] if isinstance(r, tuple) else r["vma_halb"])} for r in rows]
        return JSONResponse({"standard": standard, "staedte": staedte})
    except Exception as e:
        return JSONResponse({"standard": None, "staedte": [], "fehler": str(e)})

@app.get("/vma", response_class=HTMLResponse)
def vma_uebersicht(ok: str = "", fehler: str = "", laender: str = "", staedte: str = "", ab: str = ""):
    try:
        db = get_db(); cur = db.cursor()
        cur.execute("""SELECT land_code, ort, land_name, vma_voll, vma_halb, gueltig_ab, aktualisiert
                       FROM vma_saetze ORDER BY land_name, ort""")
        rows = cur.fetchall()
        cur.close(); db.close()
    except Exception:
        rows = []

    def g(r, key, idx):
        return r[key] if hasattr(r, "keys") else r[idx]

    importiert_am = None
    laender_map: dict[str, dict] = {}
    for r in rows:
        lc = g(r,"land_code",0); ort = g(r,"ort",1); ln = g(r,"land_name",2)
        voll = float(g(r,"vma_voll",3)); halb = float(g(r,"vma_halb",4))
        importiert_am = g(r,"aktualisiert",6) or importiert_am
        eintrag = laender_map.setdefault(lc, {"name": None, "voll": None, "halb": None, "staedte": []})
        if ort:
            eintrag["staedte"].append({"name": ln, "voll": voll, "halb": halb})
        else:
            eintrag["name"] = ln; eintrag["voll"] = voll; eintrag["halb"] = halb

    zeilen = ""
    if laender_map:
        # Importierte Sätze aus der DB anzeigen
        for lc, info in sorted(laender_map.items(), key=lambda x: x[1]["name"] or x[0]):
            if info["voll"] is None:
                continue
            zeilen += f"""<tr>
                <td class="td-mono">{lc}</td>
                <td>🌍 {info["name"]}</td>
                <td style="text-align:right;font-weight:600">{info["voll"]:.2f} EUR</td>
                <td style="text-align:right">{info["halb"]:.2f} EUR</td>
            </tr>"""
            for st in sorted(info["staedte"], key=lambda s: s["name"]):
                zeilen += f"""<tr style="background:#fafbfe">
                    <td class="td-mono" style="color:var(--muted)">↳</td>
                    <td style="padding-left:24px">📍 {st["name"]}</td>
                    <td style="text-align:right;font-weight:600">{st["voll"]:.2f} EUR</td>
                    <td style="text-align:right">{st["halb"]:.2f} EUR</td>
                </tr>"""
    else:
        # Fallback: fest hinterlegte Sätze im Code
        for code, info in sorted(VMA_SAETZE.items(), key=lambda x: x[1]["name"]):
            zeilen += f"""<tr>
                <td class="td-mono">{code}</td>
                <td>🌍 {info["name"]}</td>
                <td style="text-align:right;font-weight:600">{info["voll"]:.2f} EUR</td>
                <td style="text-align:right">{info["halb"]:.2f} EUR</td>
            </tr>"""

    banner = ""
    if ok:
        banner = (f'<div class="alert alert-ok" style="margin-bottom:16px">'
                  f'✓ Import erfolgreich: {laender} Länder, {staedte} Städte-Sonderfälle '
                  f'(gültig ab {ab}).</div>')
    elif fehler:
        banner = f'<div class="alert alert-err" style="margin-bottom:16px">Import fehlgeschlagen: {fehler}</div>'
    elif not laender_map:
        banner = ('<div class="alert alert-warn" style="margin-bottom:20px">'
                   'Es wurden noch keine aktuellen Sätze importiert – unten stehen die im Code '
                   'hinterlegten Werte (Stand 1.1.2026, ohne Städte-Sonderfälle).</div>')

    try:
        _st = vma_import_status()
        _ok, _vs = _st.get("ok"), _st.get("versuch")
        stand_zeile = ('<p style="color:var(--muted);font-size:13px;margin:0 0 12px">Die App holt die amtlichen Sätze '
                       'automatisch: einmal im Monat und sofort nach dem Jahreswechsel (die Sätze ändern sich amtlich '
                       'einmal im Jahr zum 1.1.). '
                       + (f'Letzter automatischer Abruf: {_ok.astimezone().strftime("%d.%m.%Y %H:%M")} Uhr.' if _ok else
                          'Noch kein automatischer Abruf protokolliert.')
                       + (f' Letzter Versuch: {_vs.astimezone().strftime("%d.%m.%Y %H:%M")} Uhr.' if _vs and _vs != _ok else '')
                       + '</p>')
    except Exception:
        stand_zeile = ""
    content = f"""
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px">
      <h1 class="page-title" style="margin:0">VMA-Tagessätze</h1>
      <form method="post" action="/vma-saetze/import">
        <button type="submit" class="btn btn-primary">🔄 Aktuelle Sätze importieren</button>
      </form>
    </div>
    {banner}
    {stand_zeile}
    <div class="card">
      <div class="table-wrap">
        <table>
          <thead><tr>
            <th>ISO</th><th>Land / Ort</th>
            <th style="text-align:right">Voller Satz/Tag</th>
            <th style="text-align:right">An-/Abreisetag</th>
          </tr></thead>
          <tbody>{zeilen}</tbody>
        </table>
      </div>
    </div>
    <div class="alert alert-ok" style="margin-top:16px">
      <b>Regel:</b> Erster und letzter Reisetag → Satz für An-/Abreisetag (amtlich festgelegt, im Ausland nicht
      die Hälfte des Tagessatzes; in Deutschland 14 €). Volle Tage dazwischen → voller Satz.
      Bei Aufenthalt in mehreren Ländern gilt der Satz des Landes, in dem der Reisende
      um 24:00 Uhr Ortszeit war. Städte-Sonderfälle (z.B. Los Angeles) werden beim
      "Land hinzufügen" in der Reise automatisch zur Auswahl angeboten, sobald importiert.
      Quelle: <a href="https://github.com/david-loe/pauschbetrag-api" target="_blank" style="color:var(--muted)">pauschbetrag-api</a> (offizielle BMF-Daten).
    </div>"""
    return HTMLResponse(shell("VMA-Sätze", content, "vma"))


def _zeiten_zeile(z) -> dict:
    """Eine Zeile aus reisetage_person (Reihenfolge: kuerzel, datum, 4 Zeiten, 4 Zonen, land_code,
    Pause Reisezeit, Pause Arbeitszeit) als Dict. Fehlende Spalten ergeben None."""
    namen = ("kuerzel", "datum", "reise_beginn", "reise_ende", "arbeit_beginn", "arbeit_ende",
             "reise_beginn_zone", "reise_ende_zone", "arbeit_beginn_zone", "arbeit_ende_zone", "land_code",
             "reise_pause_min", "arbeit_pause_min")
    erg = {}
    for i, n in enumerate(namen):
        try:
            erg[n] = z[n] if hasattr(z, "keys") else z[i]
        except (KeyError, IndexError):
            erg[n] = None
    return erg


# ── Reisenden-Portal (Selbstbedienung, ohne Login, per Token) ─────────────────
def portal_shell(titel: str, content: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="de"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{titel}</title><style>{CSS}</style></head>
<body>
<main style="max-width:640px;margin:24px auto;padding:0 12px">
  <div style="text-align:center;margin-bottom:20px">
    <img src="/static/logo3.png" alt="Herrhammer" style="height:36px">
  </div>
  {content}
</main>
</body></html>"""


# Sammel-Speichern im Portal: Hinweis bei ungespeicherten Änderungen, Kilometer-Zeilen
PORTAL_SAMMEL_JS = """<script>
(function () {
  var f = document.getElementById('portalform');
  if (!f) { return; }
  var dirty = false;
  var st = document.getElementById('savestate');
  function merken() {
    if (dirty) { return; }
    dirty = true;
    st.textContent = '⚠ Ungespeicherte Änderungen – unten speichern';
    st.style.color = '#b45309';
    st.style.fontWeight = '600';
  }
  f.addEventListener('input', merken);
  f.addEventListener('change', merken);
  f.addEventListener('submit', function () {
    dirty = false;
    var b = document.getElementById('savebtn');
    b.disabled = true;
    b.textContent = 'Speichert …';
  });
  window.addEventListener('beforeunload', function (e) {
    if (dirty) { e.preventDefault(); e.returnValue = ''; }
  });
  var box = document.getElementById('kmneu');
  function pflicht() {
    var rows = box.querySelectorAll('.kmneu-row');
    for (var i = 0; i < rows.length; i++) {
      var ins = rows[i].querySelectorAll('input');
      var any = ins[0].value.trim() !== '' || ins[1].value.trim() !== '';
      ins[0].required = any;
      ins[1].required = any;
    }
  }
  box.addEventListener('input', pflicht);
  document.getElementById('kmplus').addEventListener('click', function () {
    var rows = box.querySelectorAll('.kmneu-row');
    var neu = rows[0].cloneNode(true);
    var ins = neu.querySelectorAll('input');
    ins[0].value = ''; ins[1].value = '';
    ins[0].required = false; ins[1].required = false;
    box.appendChild(neu);
    ins[0].focus();
  });
})();
</script>"""


def _portal_banner(request: Request) -> str:
    """Hinweis nach dem Speichern (?gespeichert=1&f=Fehlercodes). Nur geprüfte Codes werden angezeigt."""
    qp = request.query_params
    if not qp.get("gespeichert"):
        return ""
    meldungen = []
    for c in qp.getlist("f")[:20]:
        m = re.fullmatch(r"([tskp])(\d{1,8})", c or "")
        if not m:
            continue
        art, zahl = m.group(1), m.group(2)
        if art in ("t", "s", "p") and len(zahl) == 8:
            d = f"{zahl[6:8]}.{zahl[4:6]}.{zahl[0:4]}"
            if art == "p":
                meldungen.append(f"Reisetag {d}: Eine Pause war keine ganze Zahl von 0 bis 600 Minuten – dieser Tag wurde nicht gespeichert.")
            elif art == "t":
                meldungen.append(f"Reisetag {d}: Eine Uhrzeit war nicht lesbar – dieser Tag wurde nicht gespeichert.")
            else:
                meldungen.append(f"Reisetag {d}: Konnte nicht gespeichert werden. Bitte noch einmal versuchen.")
        elif art == "k" and zahl == "0":
            meldungen.append("Kilometer konnten nicht gespeichert werden. Bitte noch einmal versuchen.")
        elif art == "k":
            meldungen.append(f"Fahrt {zahl}: Kennzeichen oder Kilometer fehlte bzw. war ungültig – nicht gespeichert.")
    if meldungen:
        liste = "".join(f"<li>{_bw_e(x)}</li>" for x in meldungen)
        return ('<div class="alert alert-warn" style="margin-bottom:16px;font-size:13px">'
                '<b>Der Rest wurde gespeichert. Bitte prüfen:</b>'
                f'<ul style="margin:6px 0 0 18px;padding:0">{liste}</ul></div>')
    return ('<div class="alert alert-ok" style="margin-bottom:16px;font-size:13px">'
            '✓ Alles gespeichert. Danke!</div>')


@app.get("/portal/{token}", response_class=HTMLResponse)
def portal_ansicht(token: str, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig",
            '<div class="card"><div class="card-body">'
            '<p>Dieser Link ist ungültig oder abgelaufen. Bitte wende dich an dein Büro.</p>'
            '</div></div>'), status_code=404)

    tage_sicherstellen(info["reise_code"], info["kuerzel"])
    tage = tage_laden(info["reise_code"], info["kuerzel"])
    banner = _portal_banner(request)

    wochentage = ["Mo","Di","Mi","Do","Fr","Sa","So"]
    g = lambda r, k, i: r[k] if hasattr(r, "keys") else r[i]

    zeilen = ""
    for t in tage:
        tid = g(t,"id",0); vd = g(t,"datum",1)
        if isinstance(vd, str): vd = date.fromisoformat(vd[:10])
        lname = g(t,"land_name",3) or "Deutschland"; lcode = g(t,"land_code",2) or "DE"
        ist_halb = bool(g(t,"ist_halber_satz",6))
        frueh = bool(g(t,"fruehstueck",7)); mittag = bool(g(t,"mittagessen",8)); abend = bool(g(t,"abendessen",9))
        reise_beginn = g(t,"reise_beginn",11) or ""; reise_ende = g(t,"reise_ende",12) or ""
        arbeit_beginn = g(t,"arbeit_beginn",13) or ""; arbeit_ende = g(t,"arbeit_ende",14) or ""
        notiz = g(t,"notiz",15) or ""
        pause_r = g(t,"reise_pause_min",20); pause_a = g(t,"arbeit_pause_min",21)
        pause_r = "" if pause_r in (None, "") else int(pause_r)
        pause_a = "" if pause_a in (None, "") else int(pause_a)

        wt = wochentage[vd.weekday()]
        halb_txt = ' <span style="font-size:10px;background:#fef3c7;color:#92400e;padding:1px 7px;border-radius:10px">½ Satz</span>' if ist_halb else ""

        def cb(name, checked, label):
            ch = "checked" if checked else ""
            return (f'<label style="display:inline-flex;align-items:center;gap:4px;font-size:13px;'
                    f'margin-right:14px;cursor:pointer"><input type="checkbox" name="{name}" value="1" '
                    f'{ch} style="width:auto"> {label}</label>')

        notiz_e = _bw_e(notiz)
        zone_rb = g(t,"reise_beginn_zone",16); zone_re = g(t,"reise_ende_zone",17)
        zone_ab = g(t,"arbeit_beginn_zone",18); zone_ae = g(t,"arbeit_ende_zone",19)

        def zeit_zeile(feld, label, wert, zone, _tid=tid, _lc=lcode, _ln=lname):
            # Uhrzeit + Zeitzone (Standard: Ortszeit des Tageslandes)
            return (f'<div class="form-group" style="margin-bottom:10px"><label style="font-size:12px">{label}</label>'
                    f'<div style="display:flex;gap:6px">'
                    f'<input type="time" name="{feld}_{_tid}" value="{wert}" style="flex:0 0 118px;min-width:0">'
                    f'<select name="zone_{feld}_{_tid}" title="Zeitzone dieser Uhrzeit" style="flex:1;min-width:0">'
                    f'{zeitzone.optionen_html(zone, _lc, _ln)}</select></div></div>')
        zeilen += f"""<div class="card" style="margin-bottom:12px">
          <div class="card-body">
            <div style="margin-bottom:10px">
              <b>{wt} {vd.day:02d}.{vd.month:02d}.{vd.year}</b>{halb_txt}
              <div style="font-size:12px;color:var(--muted)">🌍 {lname} ({lcode})</div>
            </div>
            <input type="hidden" name="tag_{tid}" value="1">
            <div style="margin-bottom:10px">{cb("fruehstueck_" + str(tid),frueh,"🍳 Frühstück")}{cb("mittagessen_" + str(tid),mittag,"🍽 Mittagessen")}{cb("abendessen_" + str(tid),abend,"🌙 Abendessen")}</div>
            {zeit_zeile("reise_beginn", "Reisebeginn (Uhrzeit)", reise_beginn, zone_rb)}
            {zeit_zeile("reise_ende", "Reiseende (Uhrzeit)", reise_ende, zone_re)}
            {zeit_zeile("arbeit_beginn", "Arbeitsbeginn", arbeit_beginn, zone_ab)}
            {zeit_zeile("arbeit_ende", "Arbeitsende", arbeit_ende, zone_ae)}
            <div style="display:flex;gap:10px;margin-bottom:10px">
              <div class="form-group" style="margin:0;flex:1"><label style="font-size:12px">⏸ Pause Reisezeit (Min.)</label>
                <input type="number" inputmode="numeric" min="0" max="600" step="5" name="pause_reise_{tid}" value="{pause_r}" placeholder="–"></div>
              <div class="form-group" style="margin:0;flex:1"><label style="font-size:12px">⏸ Pause Arbeitszeit (Min.)</label>
                <input type="number" inputmode="numeric" min="0" max="600" step="5" name="pause_arbeit_{tid}" value="{pause_a}" placeholder="–"></div>
            </div>
            <div class="form-group"><label style="font-size:12px">Notiz (optional)</label>
              <input type="text" name="notiz_{tid}" value="{notiz_e}" placeholder="z.B. Verspätung, Besonderheiten"></div>
          </div>
        </div>"""

    cur_km = get_db(); ccur = cur_km.cursor(); Pk = ph()
    ccur.execute(f"""SELECT id, datum, kennzeichen, km FROM kilometer_fahrten
        WHERE reise_code={Pk} AND kuerzel={Pk} ORDER BY datum""",
        (info["reise_code"], info["kuerzel"]))
    km_rows = ccur.fetchall(); ccur.close(); cur_km.close()
    km_zeilen = ""
    for k in km_rows:
        kid = g(k, "id", 0); kenn = _bw_e(g(k, "kennzeichen", 2)); kmw = float(g(k, "km", 3) or 0)
        km_zeilen += (
            '<label class="kmrow" style="display:flex;justify-content:space-between;align-items:center;'
            'padding:6px 0;border-bottom:1px solid var(--border);font-size:13px;cursor:pointer">'
            f'<span>{kenn} · {kmw:.0f} km</span>'
            '<span style="font-size:12px;color:#ef4444;white-space:nowrap">'
            f'<input type="checkbox" name="km_loeschen" value="{kid}" style="width:auto" '
            "onchange=\"this.closest('.kmrow').style.opacity=this.checked?0.4:1\"> 🗑 löschen</span></label>")
    km_html = f"""<div class="card" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">🚗 Gefahrene Kilometer (Firmen-/Privat-Pkw)</span></div>
      <div class="card-body">
        <p style="font-size:12px;color:var(--muted);margin:0 0 10px 0">
          Nur eintragen, wenn du mit einem Firmen- oder deinem privaten Pkw gefahren bist
          (bei Mietwagen steht das schon auf der Mietwagenrechnung, hier nicht nötig).
          Gespeichert wird erst unten mit „Alle Änderungen speichern“.</p>
        {km_zeilen}
        <div id="kmneu">
          <div class="kmneu-row" style="display:flex;gap:6px;flex-wrap:wrap;align-items:end;margin-top:10px">
            <div class="form-group" style="margin:0"><label style="font-size:12px">Kennzeichen</label>
              <input type="text" name="km_kennzeichen_neu" maxlength="30" placeholder="z.B. WÜ-AB 123" style="width:130px"></div>
            <div class="form-group" style="margin:0"><label style="font-size:12px">Kilometer</label>
              <input type="number" step="1" min="1" max="99999" name="km_km_neu" placeholder="z.B. 85" style="width:90px"></div>
          </div>
        </div>
        <button type="button" id="kmplus" class="btn btn-secondary" style="margin-top:8px">+ Weitere Fahrt</button>
      </div>
    </div>"""

    bewirtung_html = _bw_portal_karte(token, info)
    erk_html = _erk_portal_karte(token, info)
    vorschuss_html = _vs_portal_karte(token, info)
    unterlagen_html = _portal_unterlagen_karte(token, info)
    ab_txt = fmt_date(info["abreise"]); zu_txt = fmt_date(info["rueckkehr"])
    content = f"""
    <div class="card" style="margin-bottom:16px">
      <div class="card-body">
        <h1 class="page-title" style="margin:0 0 4px 0">Hallo {info['klarname']} 👋</h1>
        <p style="font-size:13px;color:var(--muted);margin:0">
          Reise <b>{info['reise_code']}</b> – {info['titel']}<br>
          📅 {ab_txt} – {zu_txt}
        </p>
        <p style="font-size:13px;margin-top:10px">
          Bitte trage für jeden Reisetag ein, welche Mahlzeiten gestellt wurden und
          deine tatsächlichen Reise-/Arbeitszeiten ein. Die Uhrzeiten gelten als <b>Ortszeit</b> des
          jeweiligen Landes – nur wenn du eine Zeit in einer anderen Zeitzone angibst (z. B. deutsche Zeit),
          wähle sie im Menü neben der Uhrzeit. <b>Zum Schluss einmal unten auf
          „Alle Änderungen speichern“ tippen</b> – das gilt für alle Tage und die Kilometer
          zusammen. Du kannst die Angaben jederzeit über diesen Link wieder ändern.</p>
        <p style="font-size:13px;margin-top:6px">
          <b>Pausen:</b> Die gesetzliche Mindestpause (über 6 Stunden 30 Minuten, über 9 Stunden 45 Minuten)
          wird automatisch abgezogen – dazu musst du nichts eintragen. Hast du <b>länger</b> Pause gemacht,
          trage die Minuten bei „Pause“ ein.</p>
        <a href="/portal/{token}/beleg-hochladen" class="btn btn-primary"
           style="width:100%;display:block;text-align:center;margin-top:12px">📎 Beleg hochladen</a>
        <a href="/portal/{token}/anleitung" class="btn btn-secondary"
           style="width:100%;display:block;text-align:center;margin-top:8px">📖 Anleitung</a>
      </div>
    </div>
    {banner}
    {erk_html}
    {unterlagen_html}
    <form method="post" action="/portal/{token}/speichern" id="portalform">
    {km_html}
    {bewirtung_html}
    {vorschuss_html}
    {zeilen}
    <div id="savebar" style="position:sticky;bottom:0;z-index:20;background:var(--white);
         border-top:1px solid var(--border-strong);padding:10px 0 12px;margin-top:8px">
      <div id="savestate" style="font-size:12px;text-align:center;color:var(--muted);margin-bottom:6px">
        Noch keine Änderungen</div>
      <button type="submit" id="savebtn" class="btn btn-primary" style="width:100%">💾 Alle Änderungen speichern</button>
    </div>
    </form>
    {PORTAL_SAMMEL_JS}
    """
    return HTMLResponse(portal_shell(f"Reise {info['reise_code']} – {info['klarname']}", content))


def _portal_a1_person(info: dict) -> tuple:
    """(A1 nötig?, Länder-Liste, Eintrag dieses Reisenden oder None) – ein Fehler hier darf das Portal nie verhindern."""
    try:
        st = mod_a1.a1_status(info["reise_code"], reisende_der_reise(info["reise_code"]))
        person = next((x for x in st["personen"] if x["kuerzel"] == info["kuerzel"]), None)
        return bool(st["noetig"]), st["laender"], person
    except Exception as ex:
        print(f"[Portal] A1-Status nicht ermittelt: {ex}")
        return False, [], None


def _portal_unterlagen_karte(token: str, info: dict) -> str:
    """Karte „Reiseunterlagen“ im Portal: die Reise-PDFs aus den Einstellungen (z. B. Krankenversicherung – alle für
    alle Mitarbeiter plus die persönlichen dieses Reisenden) und bei Europa-Reisen seine A1-Bescheinigung."""
    zeilen = ""
    try:                                   # Reiseplan als PDF: wird bei jedem Öffnen frisch erzeugt (v3.59)
        if abw.status_von(info["reise_code"]) == "aktiv":
            plan = reiseplan_daten_laden(info["reise_code"])
            if plan and plan.get("tage"):
                zeilen += (f'<a href="/portal/{token}/reiseplan" target="_blank" class="btn btn-primary" '
                           f'style="width:100%;display:block;text-align:center;margin-bottom:4px">🗺 Reiseplan (PDF)</a>'
                           f'<div style="font-size:12px;color:var(--muted);margin:0 0 10px">Flüge, Bahn, Hotels und Termine. '
                           f'Wird bei jedem Öffnen neu erstellt und ist daher immer aktuell.</div>')
    except Exception as ex:
        print(f"[Portal] Reiseplan-Link nicht erzeugt: {ex}")
    try:
        for d in mod_reisepdf.liste(nur_aktive=True):
            if d["kuerzel"] and d["kuerzel"] != info["kuerzel"]:
                continue
            symbol = "🏥" if "versicher" in (d["titel"] or "").lower() else "📄"
            zeilen += (f'<a href="/portal/{token}/unterlagen/{d["id"]}" target="_blank" class="btn btn-secondary" '
                       f'style="width:100%;display:block;text-align:center;margin-bottom:8px">{symbol} {_bw_e(d["titel"])}</a>')
    except Exception as ex:
        print(f"[Portal] Reise-PDFs nicht geladen: {ex}")
    noetig, laender, person = _portal_a1_person(info)
    if noetig and person:
        land_txt = mod_a1.laender_text(laender)
        if person["beleg"]:
            hinweis = (f'<div style="font-size:12px;color:#92400e;margin:-4px 0 8px">⚠ {_bw_e(person["hinweis"])}</div>'
                       if person["status"] == "pruefen" and person["hinweis"] else "")
            zeilen += (f'<a href="/portal/{token}/a1" target="_blank" class="btn btn-secondary" '
                       f'style="width:100%;display:block;text-align:center;margin-bottom:8px">🇪🇺 A1-Bescheinigung ({land_txt})</a>'
                       + hinweis)
        elif person["status"] == "befreit":
            zeilen += (f'<div style="font-size:12px;color:var(--muted);margin-bottom:8px">🇪🇺 A1-Bescheinigung ({land_txt}): '
                       f'nicht nötig – {_bw_e(person["hinweis"])}</div>')
        else:
            zeilen += (f'<div style="font-size:13px;background:#fef3c7;color:#92400e;border-radius:8px;padding:10px 12px;'
                       f'margin-bottom:8px">🇪🇺 Für diese Europa-Reise ({land_txt}) brauchst du eine <b>A1-Bescheinigung</b>, '
                       f'sie liegt noch nicht vor. Bitte oben über „Beleg hochladen“ schicken – sie wird automatisch erkannt '
                       f'und erscheint hier, sobald sie dir zugeordnet ist.</div>')
    try:
        for v in mod_visa.fuer_reise(info["reise_code"], info["kuerzel"]):
            if not v["hat_datei"]:
                continue
            gueltig = f'gültig bis {mod_visa.datum_text(v["bis"])}'
            zeilen += (f'<a href="/portal/{token}/visum/{v["id"]}" target="_blank" class="btn btn-secondary" '
                       f'style="width:100%;display:block;text-align:center;margin-bottom:8px">🛂 Visum {_bw_e(v["land_name"])} ({gueltig})</a>')
            if not v["ganze_reise"]:
                zeilen += (f'<div style="font-size:12px;color:#92400e;margin:-4px 0 8px">⚠ Dieses Visum gilt '
                           f'{mod_visa.datum_text(v["von"])} – {mod_visa.datum_text(v["bis"])}, die Reise dauert länger.</div>')
    except Exception as ex:
        print(f"[Portal] Visa nicht geladen: {ex}")
    if not zeilen:
        return ""
    return f"""<div class="card" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">📄 Reiseunterlagen</span></div>
      <div class="card-body">
        <p style="font-size:12px;color:var(--muted);margin:0 0 10px 0">Zum Ansehen, Speichern oder Vorzeigen unterwegs.</p>
        {zeilen}
      </div>
    </div>"""


def _datei_antwort(daten_b: bytes, name: str):
    """Datei inline ausliefern; PDF/Bild wird an den Anfangsbytes erkannt, sonst als Download."""
    from fastapi.responses import Response
    if daten_b[:4] == b"%PDF":
        typ, endung = "application/pdf", ".pdf"
    elif daten_b[:3] == b"\xff\xd8\xff":
        typ, endung = "image/jpeg", ".jpg"
    elif daten_b[:8] == b"\x89PNG\r\n\x1a\n":
        typ, endung = "image/png", ".png"
    else:
        typ, endung = "application/octet-stream", ""
    sauber = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("_") or "Dokument"
    return Response(content=daten_b, media_type=typ,
                    headers={"Content-Disposition": f'inline; filename="{sauber}{endung}"',
                             "Cache-Control": "private, no-store"})


@app.get("/portal/{token}/unterlagen/{pid}")
def portal_unterlage(token: str, pid: int):
    """Ein Reise-PDF (z. B. Krankenversicherung) für den Reisenden dieses Links – nur wenn es für ihn gilt."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    d = mod_reisepdf.holen(pid)
    if not d or not d["aktiv"] or (d["kuerzel"] and d["kuerzel"] != info["kuerzel"]):
        return HTMLResponse(portal_shell("Nicht gefunden", '<p>Dieses Dokument gehört nicht zu deinem Link.</p>'), status_code=404)
    try:
        daten_b = mod_reisepdf.pdf_bytes(pid)
    except Exception as ex:
        print(f"[Portal] Reise-PDF {pid} nicht ladbar: {ex}")
        daten_b = None
    if not daten_b:
        return HTMLResponse(portal_shell("Nicht verfügbar", '<p>Das Dokument kann gerade nicht geladen werden. Bitte später noch einmal versuchen.</p>'),
                            status_code=503)
    return _datei_antwort(daten_b, d["titel"] or f"Dokument_{pid}")


@app.get("/portal/dokument/{qr_token}")
def portal_dokument_per_qr(qr_token: str):
    """Dauerhafter Link hinter dem QR-Code am Ende der Reisemappe (z. B. Weltpolice). Ohne Anmeldung erreichbar; die
    Kennung ist lang und nicht erratbar. Gilt nur für Dokumente „für alle Mitarbeiter“, die als QR-Code freigegeben und aktiv
    sind – pausieren oder entfernen sperrt den Link."""
    d = mod_reisepdf.holen_per_qr(qr_token)
    if not d:
        return HTMLResponse(portal_shell("Nicht gefunden", '<p>Dieses Dokument ist nicht (mehr) verfügbar. Bitte beim Reisebüro nachfragen.</p>'),
                            status_code=404)
    try:
        daten_b = mod_reisepdf.pdf_bytes(d["id"])
    except Exception as ex:
        print(f"[Portal] QR-Dokument {d['id']} nicht ladbar: {ex}")
        daten_b = None
    if not daten_b:
        return HTMLResponse(portal_shell("Nicht verfügbar", '<p>Das Dokument kann gerade nicht geladen werden. Bitte später noch einmal versuchen.</p>'),
                            status_code=503)
    return _datei_antwort(daten_b, d["titel"] or "Dokument")


@app.get("/portal/{token}/reiseplan")
def portal_reiseplan_pdf(token: str):
    """Reiseplan der Reise als PDF (mit Buchungscodes, ohne Anlagen). Wird bei jedem Aufruf frisch erzeugt, damit der
    Reisende immer den aktuellen Stand sieht. Abgesagte oder verschobene Reisen haben keinen Reiseplan mehr."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    rcode = info["reise_code"]
    if abw.status_von(rcode) != "aktiv":
        return HTMLResponse(portal_shell("Reise nicht mehr aktuell",
            '<p>Diese Reise wurde verschoben oder abgesagt. Einen neuen Reiseplan gibt es mit der neuen Reise.</p>'), status_code=404)
    try:
        daten = reiseplan_daten_laden(rcode)
        if not daten or not daten.get("tage"):
            return HTMLResponse(portal_shell("Noch kein Reiseplan",
                '<p>Für diese Reise liegen noch keine Flüge, Hotels oder Termine vor.</p>'), status_code=404)
        pdf_bytes = _reiseplan_pdf_bauen(rcode, daten, False)
    except Exception as ex:
        print(f"[Portal] Reiseplan nicht erzeugt: {ex}")
        return HTMLResponse(portal_shell("Nicht verfügbar",
            '<p>Der Reiseplan kann gerade nicht erstellt werden. Bitte später noch einmal versuchen.</p>'), status_code=503)
    from fastapi.responses import Response
    return Response(content=pdf_bytes, media_type="application/pdf",
                    headers={"Content-Disposition": f'inline; filename="Reiseplan_{re.sub(r"[^A-Za-z0-9-]", "", rcode)}.pdf"',
                             "Cache-Control": "private, no-store"})


@app.get("/portal/{token}/a1")
def portal_a1_datei(token: str):
    """Die A1-Bescheinigung des Reisenden dieses Links (nur seine eigene, nur bei Europa-Reisen)."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    noetig, _laender, person = _portal_a1_person(info)
    if not (noetig and person and person["beleg"]):
        return HTMLResponse(portal_shell("Nicht gefunden", '<p>Für dich liegt noch keine A1-Bescheinigung vor.</p>'), status_code=404)
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT s3_original FROM belege WHERE id={P} AND reise_code={P}", (person["beleg"]["id"], info["reise_code"]))
        r = cur.fetchone(); cur.close(); db.close()
        key = (r["s3_original"] if hasattr(r, "keys") else r[0]) if r else None
        daten_b = s3_download(key) if key else None
    except Exception as ex:
        print(f"[Portal] A1 nicht ladbar: {ex}")
        daten_b = None
    if not daten_b:
        return HTMLResponse(portal_shell("Nicht verfügbar", '<p>Die A1-Bescheinigung kann gerade nicht geladen werden. Bitte später noch einmal versuchen.</p>'),
                            status_code=503)
    return _datei_antwort(daten_b, f"A1-Bescheinigung_{info['kuerzel']}")


@app.get("/portal/{token}/visum/{vid}")
def portal_visum(token: str, vid: int):
    """Die Visum-Kopie des Reisenden dieses Links – nur sein eigenes Visum, nur für ein Land dieser Reise."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    try:
        passend = [v for v in mod_visa.fuer_reise(info["reise_code"], info["kuerzel"]) if v["id"] == vid and v["hat_datei"]]
    except Exception as ex:
        print(f"[Portal] Visum {vid} nicht geprüft: {ex}")
        passend = []
    if not passend:
        return HTMLResponse(portal_shell("Nicht gefunden", '<p>Dieses Visum gehört nicht zu deiner Reise.</p>'), status_code=404)
    try:
        daten_b = mod_visa.pdf_bytes(vid)
    except Exception as ex:
        print(f"[Portal] Visum {vid} nicht ladbar: {ex}")
        daten_b = None
    if not daten_b:
        return HTMLResponse(portal_shell("Nicht verfügbar", '<p>Das Visum kann gerade nicht geladen werden. Bitte später noch einmal versuchen.</p>'),
                            status_code=503)
    return _datei_antwort(daten_b, f"Visum_{passend[0]['land_name']}_{info['kuerzel']}")


@app.post("/portal/{token}/speichern")
async def portal_alles_speichern(token: str, request: Request):
    """Speichert alle Angaben der Portal-Startseite auf einmal (Tage + Kilometer)."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    form = await request.form()
    try:
        erg = portal_aenderungen_speichern(info, form)
    except Exception as e:
        print(f"[Portal] Sammel-Speichern fehlgeschlagen: {e}")
        return HTMLResponse(portal_shell("Fehler beim Speichern",
            '<div class="card"><div class="card-body"><p>Deine Eingaben konnten leider nicht gespeichert werden. '
            'Bitte versuch es gleich nochmal – klappt es weiterhin nicht, '
            'bitte kurz beim Organisator melden.</p>'
            f'<a href="/portal/{token}" class="btn btn-secondary">Zurück</a></div></div>'), status_code=500)
    ziel = f"/portal/{token}?gespeichert=1" + "".join(f"&f={c}" for c in erg["fehler"])
    return RedirectResponse(ziel, status_code=303)


@app.post("/portal/{token}/tag/{tag_id}")
async def portal_tag_speichern(token: str, tag_id: int, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    if tag_id not in [(t["id"] if hasattr(t, "keys") else t[0]) for t in tage_laden(info["reise_code"], info["kuerzel"])]:
        return HTMLResponse(portal_shell("Nicht gefunden", '<p>Dieser Tag gehört nicht zu deinem Link.</p>'), status_code=404)
    form = await request.form()
    try:
        tag_speichern(
            tag_id,
            bool(form.get("fruehstueck")), bool(form.get("mittagessen")), bool(form.get("abendessen")),
            (form.get("reise_beginn") or "").strip(), (form.get("reise_ende") or "").strip(),
            (form.get("arbeit_beginn") or "").strip(), (form.get("arbeit_ende") or "").strip(),
            (form.get("notiz") or "").strip(),
            pausen=((pause_normalisieren(form.get("pause_reise"))[0], pause_normalisieren(form.get("pause_arbeit"))[0])
                    if ("pause_reise" in form or "pause_arbeit" in form) else None),
        )
    except Exception as e:
        # Ein Reisender soll bei einem Server-Fehler nie einen nackten
        # 502/500 sehen, sondern eine verständliche Meldung – ein Absturz
        # hier darf außerdem nicht dazu führen, dass die Eingabe kommentarlos
        # verloren geht, ohne dass jemand davon erfährt.
        return HTMLResponse(portal_shell("Fehler beim Speichern",
            '<p>Deine Eingabe konnte leider nicht gespeichert werden. '
            'Bitte versuch es gleich nochmal – klappt es weiterhin nicht, '
            'bitte kurz beim Organisator melden.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{e}</p>'
            f'<a href="/portal/{token}" class="btn btn-secondary">Zurück</a>'), status_code=500)
    return RedirectResponse(f"/portal/{token}", status_code=303)


@app.post("/portal/{token}/kilometer/neu")
async def portal_kilometer_hinzufuegen(token: str, request: Request):
    """Trägt eine Fahrt mit Firmen-/Privat-Pkw ein (Kennzeichen, km) – kein
    Datum nötig, das ist für diese Angabe nicht relevant. Nur bei Mietwagen
    nicht nötig, da steht die Info schon auf der Mietwagenrechnung."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    form = await request.form()
    kennzeichen = (form.get("kennzeichen") or "").strip()
    km = (form.get("km") or "").strip()
    if not (kennzeichen and km):
        return RedirectResponse(f"/portal/{token}", status_code=303)
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        # datum-Spalte ist NOT NULL, wird dem Reisenden aber nicht mehr
        # angezeigt/abgefragt -> heutiges Datum als unsichtbarer Platzhalter.
        cur.execute(f"""INSERT INTO kilometer_fahrten (reise_code, kuerzel, datum, kennzeichen, km)
                        VALUES ({P},{P},{P},{P},{P})""",
                    (info["reise_code"], info["kuerzel"], date.today().isoformat(), kennzeichen, float(km)))
        db.commit(); cur.close(); db.close()
    except Exception:
        pass  # kein harter Fehler bei einem Zusatzfeld – Reisender soll einfach weitermachen können
    return RedirectResponse(f"/portal/{token}", status_code=303)


@app.get("/portal/{token}/kilometer/{kid}/loeschen")
def portal_kilometer_loeschen(token: str, kid: int):
    """Löscht einen Kilometer-Eintrag – nur, wenn er tatsächlich zu DIESEM
    Token (Reise+Person) gehört, damit über einen fremden Link nicht die
    Einträge einer anderen Person gelöscht werden können."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"""DELETE FROM kilometer_fahrten
                        WHERE id={P} AND reise_code={P} AND kuerzel={P}""",
                    (kid, info["reise_code"], info["kuerzel"]))
        db.commit(); cur.close(); db.close()
    except Exception:
        pass
    return RedirectResponse(f"/portal/{token}", status_code=303)


@app.get("/portal/{token}/beleg-hochladen", response_class=HTMLResponse)
def portal_beleg_form(token: str):
    """Formular, über das der Reisende selbst Belege zu seiner Reise
    hochladen kann – landet automatisch als ungeprüfter Beleg im
    Organisator-Dashboard, muss nicht mehr per Mail weitergeleitet werden."""
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    content = f"""
    <div class="card">
      <div class="card-body">
        <h1 class="page-title" style="margin:0 0 4px 0">📎 Beleg hochladen</h1>
        <p style="font-size:13px;color:var(--muted);margin:0 0 16px 0">
          Für Reise <b>{info['reise_code']}</b> – {info['titel']}. Der Beleg wird automatisch
          ausgewertet und erscheint danach beim Organisator zur Prüfung.</p>
        <form method="post" action="/portal/{token}/beleg-hochladen" enctype="multipart/form-data">
          <input type="file" name="datei" accept=".pdf,.jpg,.jpeg,.png,.tif,.tiff,.heic,.webp" required
                 style="display:block;margin-bottom:12px">
          <button type="submit" class="btn btn-primary" style="width:100%">Hochladen</button>
        </form>
        <a href="/portal/{token}" class="btn btn-secondary" style="width:100%;margin-top:10px;text-align:center;display:block">← Zurück</a>
      </div>
    </div>"""
    return HTMLResponse(portal_shell("Beleg hochladen", content))


@app.post("/portal/{token}/beleg-hochladen")
async def portal_beleg_upload(token: str, datei: UploadFile = File(...)):
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    try:
        datei_bytes = await datei.read()
        ct = datei.content_type or "application/octet-stream"
        # WICHTIG: reise_code kommt aus dem Token, NICHT aus einem Formularfeld
        # -> der Reisende kann so ausschließlich Belege zu SEINER EIGENEN
        # Reise hochladen, keine Möglichkeit, versehentlich oder absichtlich
        # eine andere reise_code einzuschleusen.
        result = await beleg_verarbeiten(datei_bytes, datei.filename or "upload", info["reise_code"], ct)
        if result.get("duplikat"):
            meldung = "Dieser Beleg wurde bereits hochgeladen (Duplikat erkannt), kein neuer Eintrag nötig."
        else:
            meldung = "Danke! Der Beleg wurde hochgeladen und wartet jetzt auf die Prüfung durch den Organisator."
        content = f"""<div class="card"><div class="card-body">
          <div class="alert alert-ok" style="margin-bottom:16px">{meldung}</div>
          <a href="/portal/{token}/beleg-hochladen" class="btn btn-secondary" style="width:100%;display:block;text-align:center;margin-bottom:8px">Weiteren Beleg hochladen</a>
          <a href="/portal/{token}" class="btn btn-primary" style="width:100%;display:block;text-align:center">← Zurück zur Übersicht</a>
        </div></div>"""
        return HTMLResponse(portal_shell("Beleg hochgeladen", content))
    except Exception as e:
        return HTMLResponse(portal_shell("Fehler beim Hochladen",
            '<div class="card"><div class="card-body">'
            '<p>Der Beleg konnte leider nicht verarbeitet werden. Bitte versuch es nochmal '
            'oder melde dich beim Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{e}</p>'
            f'<a href="/portal/{token}/beleg-hochladen" class="btn btn-secondary">Zurück</a>'
            '</div></div>'), status_code=500)


@app.get("/cron/portal-mails")
def cron_portal_mails_route(key: str = ""):
    if not CRON_SECRET or key != CRON_SECRET:
        return JSONResponse({"fehler": "Ungültiger oder fehlender Schlüssel"}, status_code=403)
    result = cron_portal_mails()
    return JSONResponse(result)


@app.get("/cron/mails")
async def cron_mails_route(key: str = ""):
    """Holt neue Belege aus dem Reisekosten-Postfach (gedacht für einen Aufruf alle 5 Minuten).
    Gleiche Verarbeitung wie der Knopf „Mails abrufen“. Bei Fehlern (z. B. IMAP nicht erreichbar)
    antwortet die Adresse mit HTTP 500, damit der Cron-Dienst es meldet."""
    if not CRON_SECRET or key != CRON_SECRET:
        return JSONResponse({"fehler": "Ungültiger oder fehlender Schlüssel"}, status_code=403)
    try:
        result = await _mail_abruf_ausfuehren()
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)
    if result is None:
        return JSONResponse({"status": "läuft noch", "hinweis": "Der vorige Abruf ist noch nicht fertig."})
    if "fehler" in result and "importiert" not in result:
        return JSONResponse(result, status_code=500)
    return JSONResponse(result)


@app.get("/cron/flug-alerts")
def cron_flug_alerts_route(key: str = ""):
    """
    Für einen externen Cron-Pinger gedacht, der diese URL regelmäßig aufruft
    (idealerweise minütlich – die Funktion selbst entscheidet anhand der
    Konfiguration, welche Segmente gerade wirklich geprüft werden müssen).
    """
    if not CRON_SECRET or key != CRON_SECRET:
        return JSONResponse({"fehler": "Ungültiger oder fehlender Schlüssel"}, status_code=403)
    result = cron_flug_alerts()
    try:   # Outlook-Einladungen im selben Takt abgleichen (keine zusätzliche Cron-Einrichtung nötig)
        result["kalender"] = kal.kalender_abgleich()
    except Exception as e:
        result["kalender"] = {"fehler": str(e)}
    try:   # v3.76: Zusatzbelege zur Verpflegung anfordern bzw. erinnern (nur für Reisen, die in den Einstellungen stehen)
        zb_erg = zb.lauf()
        if zb_erg.get("gesendet") or zb_erg.get("fehler"):
            result["zusatzbeleg"] = zb_erg
    except Exception as e:
        result["zusatzbeleg"] = {"fehler": str(e)}
    try:   # v3.82: Aufforderung zur Abrechnung (Erklärung des Reisenden) nach Reiseende bzw. Erinnerung
        erkl_erg = erkl.lauf()
        if erkl_erg.get("gesendet") or erkl_erg.get("fehler"):
            result["erklaerung"] = erkl_erg
    except Exception as e:
        result["erklaerung"] = {"fehler": str(e)}
    try:   # v3.68: amtliche VMA-Sätze automatisch holen (monatlich / nach Jahreswechsel; sonst nur eine kleine Prüfung)
        vma_erg = vma_auto_import()
        if vma_erg.get("importiert") or vma_erg.get("fehler"):
            result["vma_sätze"] = vma_erg
    except Exception as e:
        result["vma_sätze"] = {"fehler": str(e)}
    return JSONResponse(result)


@app.get("/cron/kalender")
def cron_kalender_route(key: str = ""):
    """Outlook-Einladungen abgleichen (läuft ohnehin im Flug-Alert-Cron mit; hier auch einzeln aufrufbar)."""
    if not CRON_SECRET or key != CRON_SECRET:
        return JSONResponse({"fehler": "Ungültiger oder fehlender Schlüssel"}, status_code=403)
    try:
        return JSONResponse(kal.kalender_abgleich())
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


def _kalender_seite(rcode: str, ergebnis: dict | None = None) -> str:
    from html import escape as e
    ue = kal.kalender_uebersicht(rcode)
    if not ue:
        return shell("Fehler", '<div class="alert alert-err">Reise nicht gefunden.</div>', "reisen")
    reise = ue["reise"]
    tn = ""
    for t in ue["teilnehmer"]:
        if t["haken"]:
            st = '<span class="badge badge-green">✔ aktiv</span>'
        elif not t["email"]:
            st = '<span class="badge badge-gray">keine E-Mail im Profil</span>'
        else:
            st = '<span class="badge badge-gray">nicht aktiviert</span>'
        tn += ('<tr><td>%s</td><td style="font-size:12px;color:var(--muted)">%s</td><td>%s</td>'
               '<td><a href="/mitarbeiter/%s/bearbeiten" style="font-size:12px">Profil</a></td></tr>'
               % (e(t["klarname"]), e(t["email"] or "–"), st, e(t["kuerzel"])))
    zl = ""
    for z in ue["zeilen"]:
        fehler = ('<div style="color:#b91c1c;font-size:11px">⚠ %s</div>' % e(z["fehler"])) if z["fehler"] else ""
        zl += ('<tr><td>%s</td><td>%s<div style="font-size:11px;color:var(--muted)">%s</div></td>'
               '<td>%s%s</td><td style="font-size:12px;color:var(--muted)">%s</td></tr>'
               % (e(z["name"]), e(z["titel"]), e(z["start"]), e(z["status"]), fehler, e(z["gesendet_am"] or "–")))
    banner = ""
    if ergebnis is not None:
        teile = ["Neu gesendet: %d" % ergebnis["gesendet"], "Aktualisiert: %d" % ergebnis["aktualisiert"],
                 "Abgesagt: %d" % ergebnis["abgesagt"]]
        if ergebnis.get("still"):
            teile.append("Ohne Mail nachgeführt (keine inhaltliche Änderung): %d" % ergebnis["still"])
        klasse = "alert-ok" if not ergebnis["fehler"] else "alert-err"
        fehl = "".join("<div>⚠ %s</div>" % e(f) for f in ergebnis["fehler"])
        banner = '<div class="alert %s" style="margin-bottom:16px">%s%s</div>' % (klasse, " · ".join(teile), fehl)
    probleme = "".join("<div>• %s</div>" % e(p) for p in ue["probleme"])
    probleme = ('<div class="alert alert-warn" style="margin-bottom:16px"><b>Nicht berücksichtigt:</b>%s</div>' % probleme) if probleme else ""
    content = (
        '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px">'
        '<div><h1 class="page-title" style="margin:0">📅 Outlook-Einladungen %s</h1>'
        '<div style="color:var(--muted);font-size:13px">%s</div></div>'
        '<a href="/reise/%s/reiseplan" class="btn btn-secondary">← Reiseplan</a></div>'
        '%s%s'
        '<div class="card" style="margin-bottom:16px"><div class="card-header"><span class="card-title">Teilnehmer</span></div>'
        '<div class="table-wrap"><table><thead><tr><th>Name</th><th>E-Mail</th><th>Kalender-Einladungen</th><th></th></tr></thead>'
        '<tbody>%s</tbody></table></div></div>'
        '<div class="card"><div class="card-header"><span class="card-title">Termine</span>'
        '<form method="post" action="/reise/%s/kalender/senden" style="margin:0">'
        '<button type="submit" class="btn btn-primary btn-sm">Jetzt senden / aktualisieren</button></form></div>'
        '<div class="table-wrap"><table><thead><tr><th>Reisender</th><th>Termin</th><th>Status</th><th>Zuletzt gesendet</th></tr></thead>'
        '<tbody>%s</tbody></table></div></div>'
        '<p style="font-size:12px;color:var(--muted);margin-top:12px">Neue und geänderte Termine gehen automatisch '
        'ca. 2–4 Minuten nach der letzten Änderung raus; „Jetzt senden“ erledigt es sofort. Entfallene Flüge/Züge/Hotels/Termine '
        'werden in Outlook abgesagt. Eingeladen wird an E-Mail-Adresse 1 des Profils.</p>'
        % (e(reise["code"]), e(reise["titel"]), e(reise["code"]), banner, probleme, tn, e(reise["code"]),
           zl or '<tr><td colspan="4"><div class="empty-state">Keine Termine – oder bei niemandem ist die Einladung aktiviert.</div></td></tr>'))
    return shell("Outlook-Einladungen %s" % rcode, content, "reisen")


@app.get("/reise/{code}/kalender", response_class=HTMLResponse)
def reise_kalender_anzeigen(code: str, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    return HTMLResponse(_kalender_seite(code.upper()))


@app.post("/reise/{code}/kalender/senden", response_class=HTMLResponse)
def reise_kalender_senden(code: str, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    try:
        erg = kal.kalender_abgleich(code.upper(), sofort=True)
    except Exception as ex:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">%s</div>' % ex, "reisen"))
    return HTMLResponse(_kalender_seite(code.upper(), erg))


def _mail_diagnose_seite(ergebnis: dict | None = None) -> str:
    from html import escape as e
    inhalt = ""
    if ergebnis:
        icon = {"ok": "✔", "fehler": "✖", "warn": "⚠", "info": "ℹ"}
        farbe = {"ok": "#166534", "fehler": "#b91c1c", "warn": "#92400e", "info": "var(--muted)"}
        zeilen = "".join('<tr><td style="color:%s;width:28px;font-weight:700">%s</td><td>%s</td></tr>'
                         % (farbe[st], icon[st], e(tx)) for st, tx in ergebnis["zeilen"])
        fazit = "".join("<div>%s</div>" % e(t) for t in ergebnis["fazit"])
        inhalt = ('<div class="card" style="margin-bottom:16px"><div class="table-wrap"><table><tbody>%s</tbody></table></div></div>'
                  '%s' % (zeilen, ('<div class="alert alert-info"><b>Ergebnis:</b> %s</div>' % fazit) if fazit else ""))
    content = (
        '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px">'
        '<h1 class="page-title" style="margin:0">🔧 Mail-Diagnose</h1>'
        '<a href="/einstellungen" class="btn btn-secondary">← Einstellungen</a></div>'
        '<p style="font-size:13px;color:var(--muted)">Prüft den Mail-Postausgang Schritt für Schritt. Es wird keine Mail gesendet, '
        'die Prüfung dauert bis zu einer Minute.</p>'
        '<form method="post" action="/einstellungen/mail-diagnose" style="margin-bottom:16px">'
        '<button type="submit" class="btn btn-primary">Diagnose starten</button></form>%s' % inhalt)
    return shell("Mail-Diagnose", content, "einstellungen")


@app.get("/einstellungen/mail-diagnose", response_class=HTMLResponse)
def mail_diagnose_anzeigen(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    return HTMLResponse(_mail_diagnose_seite())


@app.post("/einstellungen/mail-diagnose", response_class=HTMLResponse)
def mail_diagnose_starten(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    try:
        erg = smtp_diagnose()
    except Exception as ex:
        erg = {"zeilen": [("fehler", "Diagnose abgebrochen: %s" % ex)], "fazit": []}
    return HTMLResponse(_mail_diagnose_seite(erg))


def _nur_organisator_seite():
    return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)


@app.get("/einstellungen/reisen-abschliessen", response_class=HTMLResponse)
def reisen_abschliessen_anzeigen(request: Request, behalten: str = rab.STANDARD_BEHALTEN):
    """Sammel-Abschluss alter Reisen mit Vorschau (v3.86). Löscht nichts."""
    if not ist_organisator(request):
        return _nur_organisator_seite()
    return HTMLResponse(shell("Reisen abschließen", rab.seite_html(behalten), "einstellungen"))


@app.post("/einstellungen/reisen-abschliessen", response_class=HTMLResponse)
async def reisen_abschliessen_ausfuehren(request: Request):
    if not ist_organisator(request):
        return _nur_organisator_seite()
    form = await request.form()
    behalten_text = (form.get("behalten") or "").strip()
    codes = [str(c) for c in form.getlist("codes")]
    try:
        erg = rab.abschliessen(codes, set(rab.codes_aus_text(behalten_text)))
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{ex}</div>', "einstellungen"))
    meldung = "%d Reise%s abgeschlossen: %s." % (erg["n"], "" if erg["n"] == 1 else "n", ", ".join(erg["codes"]) or "–")
    if erg["abgelehnt"]:
        meldung += " Nicht abgeschlossen (nicht erlaubt oder schon zu): %s." % ", ".join(erg["abgelehnt"])
    from html import escape as _he
    return HTMLResponse(shell("Reisen abschließen", rab.seite_html(behalten_text, _he(meldung)), "einstellungen"))


@app.post("/reise/{code}/abschliessen")
def reise_abschliessen(code: str, request: Request):
    if not ist_organisator(request):
        return _nur_organisator_seite()
    rab.einzeln_abschliessen(code.upper())
    return RedirectResponse(f"/reise/{code.upper()}", status_code=303)


@app.post("/reise/{code}/wieder-oeffnen")
def reise_wieder_oeffnen(code: str, request: Request):
    if not ist_organisator(request):
        return _nur_organisator_seite()
    rab.wieder_oeffnen(code.upper())
    return RedirectResponse(f"/reise/{code.upper()}", status_code=303)


@app.get("/einstellungen/kalender-antworten", response_class=HTMLResponse)
def kalender_antworten_anzeigen(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    sperre = lambda bid: _bewirtung_sperre(bid) or _vorschuss_sperre(bid)
    return HTMLResponse(shell("Kalender-Antworten aufräumen", mod_aufraeumen.seite_html(sperre), "einstellungen"))


@app.post("/einstellungen/kalender-antworten", response_class=HTMLResponse)
async def kalender_antworten_loeschen(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    form = await request.form()
    sperre = lambda bid: _bewirtung_sperre(bid) or _vorschuss_sperre(bid)
    try:
        erg = mod_aufraeumen.loeschen(form.getlist("ids"), sperre)
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{ex}</div>', "einstellungen"))
    return HTMLResponse(shell("Kalender-Antworten aufräumen", mod_aufraeumen.seite_html(sperre, erg), "einstellungen"))


# ── Dokumentation (Handbuch) ──────────────────────────────────────────────────
# Inhalt und Prüfungen stehen in mod_doku.py (einzige Quelle). Organisatoren sehen alle Teile,
# andere Angemeldete und das Portal nur Teil A (Reisende).
def _doku_kontext() -> dict:
    try:
        from zoneinfo import ZoneInfo
        jetzt = datetime.now(ZoneInfo("Europe/Berlin"))
    except Exception:
        jetzt = datetime.now()
    return mod_doku.kontext_bauen(APP_VERSION, VERSIONEN, jetzt.strftime("%d.%m.%Y %H:%M"))


def _doku_pdf_antwort(teile: str):
    from fastapi.responses import Response
    t = mod_doku.teile_normalisieren(teile)
    daten = mod_doku.pdf_erzeugen(t, _doku_kontext(), live=(t != "A"))
    name = ("Reisekosten-Anleitung-Reisende" if t == "A" else "Reisekosten-Handbuch") + "_v%s.pdf" % APP_VERSION
    return Response(content=daten, media_type="application/pdf",
                    headers={"Content-Disposition": 'attachment; filename="%s"' % name})


@app.get("/einstellungen/dokumentation", response_class=HTMLResponse)
def dokumentation_seite(request: Request):
    org = ist_organisator(request)
    teile = "ABC" if org else "A"
    hinweis = ""
    if org:
        if mod_doku.DOKU_GEPRUEFT_FUER != APP_VERSION:
            hinweis += ('<div class="alert alert-warn" style="margin-bottom:12px">Das Handbuch wurde zuletzt für Version %s geprüft, '
                        'die App hat Version %s. Es kann Änderungen enthalten, die noch nicht beschrieben sind.</div>'
                        % (mod_doku.DOKU_GEPRUEFT_FUER, APP_VERSION))
        fehlt = mod_doku.fehlende_pflicht_einstellungen()
        if fehlt:
            hinweis += ('<div class="alert alert-warn" style="margin-bottom:12px">Fehlende Pflicht-Einstellungen: <b>%s</b> '
                        '(siehe Kapitel C2).</div>' % ", ".join(fehlt))
        if SESSION_SECRET_HERKUNFT not in ("eingetragen", "datenbank"):
            hinweis += ('<div class="alert alert-warn" style="margin-bottom:12px"><b>Anmeldeschlüssel:</b> Die Datenbank war beim Start nicht '
                        'erreichbar, deshalb nutzt die Anmeldung vorübergehend einen Ersatzschlüssel. Nach dem nächsten Neustart mit '
                        'erreichbarer Datenbank ist das behoben (alle müssen sich dann einmal neu anmelden).</div>')
    knoepfe = ('<a href="/einstellungen/dokumentation/pdf" class="btn btn-primary">📄 PDF herunterladen</a>')
    if org:
        knoepfe += (' <a href="/einstellungen/dokumentation/pdf?teil=A" class="btn btn-secondary">'
                    '📄 Nur Reisenden-Anleitung (PDF)</a>'
                    ' <a href="/einstellungen" class="btn btn-secondary">← Einstellungen</a>')
    content = ('<div class="nodruck" style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:12px">'
               '<h1 class="page-title" style="margin:0">📖 Dokumentation</h1>%s</div>%s%s'
               % (knoepfe, hinweis, mod_doku.html_inhalt(teile, _doku_kontext(), live=org)))
    return HTMLResponse(shell("Dokumentation", content, "einstellungen"))


@app.get("/einstellungen/dokumentation/pdf")
def dokumentation_pdf(request: Request, teil: str = ""):
    teile = mod_doku.teile_normalisieren(teil or "ABC") if ist_organisator(request) else "A"
    return _doku_pdf_antwort(teile)


@app.get("/portal/{token}/anleitung", response_class=HTMLResponse)
def portal_anleitung(token: str):
    info = zugang_aus_token(token)
    if not info:
        return HTMLResponse(portal_shell("Link ungültig",
            '<div class="card"><div class="card-body">'
            '<p>Dieser Link ist ungültig oder abgelaufen. Bitte wende dich an dein Büro.</p>'
            '</div></div>'), status_code=404)
    content = ('<div class="nodruck" style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px">'
               '<a href="/portal/%s" class="btn btn-secondary">← Zurück</a>'
               '<a href="/portal/%s/anleitung/pdf" class="btn btn-primary">📄 PDF</a></div>%s'
               % (token, token, mod_doku.html_inhalt("A", _doku_kontext(), live=False)))
    return HTMLResponse(portal_shell("Anleitung", content))


@app.get("/portal/{token}/anleitung/pdf")
def portal_anleitung_pdf(token: str):
    if not zugang_aus_token(token):
        return HTMLResponse(portal_shell("Link ungültig", '<p>Ungültiger Link.</p>'), status_code=404)
    return _doku_pdf_antwort("A")


@app.get("/cron/backup")
def cron_backup_route(key: str = ""):
    """
    Für einen externen Cron-Pinger gedacht, der diese URL EINMAL TÄGLICH
    aufruft (z.B. nachts). Sichert alle Datenbank-Tabellen komprimiert zu S3 –
    notwendig, weil der kostenlose Render-Tarif keine eigenen automatischen
    Backups anbietet. Behält automatisch nur die letzten 30 Sicherungen.
    """
    if not CRON_SECRET or key != CRON_SECRET:
        return JSONResponse({"fehler": "Ungültiger oder fehlender Schlüssel"}, status_code=403)
    from mod_backup import backup_erstellen
    try:
        result = backup_erstellen()
        return JSONResponse(result)
    except Exception as e:
        return JSONResponse({"fehler": str(e)}, status_code=500)


# ── Bewirtungsbeleg (Eigenbeleg mit elektronischer Bestätigung) ───────────────
# Reisende füllen den Beleg über ihren Portal-Link aus (Anlass, Teilnehmer, Betrag),
# ordnen ihn immer einem Originalbeleg zu (auch ein selbst erstellter Eigenbeleg ist als
# Original möglich) und bestätigen die Richtigkeit elektronisch. Danach ist er gesperrt; Änderungen
# nur als neue Version. Fachlogik steht in mod_bewirtung.py.

_BW_WAEHRUNGEN = list(vs.WAEHRUNGEN)      # eine gemeinsame Liste (mod_vorschuss.py)

_BW_CSS = """<style>
.bw-tn-row{display:grid;grid-template-columns:1fr 1fr;gap:6px;margin-bottom:6px}
.bw-box{border:1px solid var(--border);border-radius:8px;padding:10px;margin-top:8px;background:#fafbfc}
.bw-opt{display:block;padding:8px 0;font-size:14px;font-weight:400;cursor:pointer;line-height:1.4}
.bw-opt input{width:auto;margin-right:8px}
.bw-sig{border:1px dashed #94a3b8;border-radius:8px;background:#fff;width:100%;touch-action:none;display:block}
.bw-dl{display:grid;grid-template-columns:150px 1fr;gap:4px 12px;font-size:13px;margin:0}
.bw-dl dt{color:var(--muted)}
.bw-dl dd{margin:0}
</style>"""

_BW_FORM_JS = """<script>
(function(){
  var form=document.getElementById('bwform'); if(!form) return;
  function umschalten(){
    var r=form.querySelector('input[name=quelle]:checked'); var q=r?r.value:'';
    ['beleg','upload'].forEach(function(k){
      var el=document.getElementById('bwq_'+k); if(el) el.style.display=(k===q)?'block':'none';
    });
  }
  function wert(id){var f=document.getElementById(id); return f?(f.value||''):'';}
  function datum_de(v){var p=v.split('-'); return p.length===3?p[2]+'.'+p[1]+'.'+p[0]:'';}
  function vorschau(){
    var el=document.getElementById('bw_vorschau'); if(!el) return;
    var t=[datum_de(wert('bw_datum')), wert('bw_ort'), wert('bw_betrag')?(wert('bw_betrag')+' '+wert('bw_waehrung')):''].filter(function(x){return x;});
    el.textContent=t.length?t.join(' · '):'Wird aus dem Beleg übernommen.';
  }
  ['bw_datum','bw_ort','bw_betrag','bw_waehrung'].forEach(function(id){
    var f=document.getElementById(id); if(f){f.addEventListener('input',vorschau); f.addEventListener('change',vorschau);}
  });
  form.querySelectorAll('input[name=quelle]').forEach(function(r){r.addEventListener('change',umschalten);});
  umschalten(); vorschau();
  var sel=document.getElementById('bw_hauptbeleg');
  if(sel){ sel.addEventListener('change',function(){
    var o=sel.options[sel.selectedIndex]; if(!o||!o.value) return;
    function fill(id,v){var f=document.getElementById(id); if(f && v) f.value=v;}
    fill('bw_datum',o.dataset.datum); fill('bw_ort',o.dataset.ort); fill('bw_betrag',o.dataset.betrag);
    var w=document.getElementById('bw_waehrung'); var cur=o.dataset.waehrung;
    if(w && cur){
      var da=false; for(var i=0;i<w.options.length;i++){ if(w.options[i].value===cur){da=true;break;} }
      if(!da){ var op=document.createElement('option'); op.value=cur; op.textContent=cur; w.insertBefore(op,w.firstChild); }
      w.value=cur;
    }
    vorschau();
  }); }
  var add=document.getElementById('bw_tn_add');
  if(add){ add.addEventListener('click',function(){
    var box=document.getElementById('bw_tn'); var n=box.children.length+1;
    var art=form.getAttribute('data-art')||'gaeste';
    var row=document.createElement('div'); row.className='bw-tn-row';
    row.innerHTML='<input type="text" name="tn_name" placeholder="'+(art==='kollegen'?'Vor- und Nachname des Kollegen':'Vor- und Nachname des Gastes')+'" maxlength="120">'
      +'<input type="text" name="tn_firma" placeholder="'+(art==='gaeste'?'Firma (Pflicht)':'Abteilung (optional)')+'" maxlength="120">';
    box.appendChild(row);
  }); }
})();
</script>"""

_BW_SIG_JS = """<script>
(function(){
  var c=document.getElementById('bw_sig'); if(!c) return;
  var ctx=c.getContext('2d'); var zeichnet=false, hat=false;
  ctx.lineWidth=2.4; ctx.lineCap='round'; ctx.lineJoin='round'; ctx.strokeStyle='#0f172a';
  function pos(ev){var r=c.getBoundingClientRect();
    return {x:(ev.clientX-r.left)*(c.width/r.width), y:(ev.clientY-r.top)*(c.height/r.height)};}
  c.addEventListener('pointerdown',function(ev){
    ev.preventDefault(); zeichnet=true; var p=pos(ev); ctx.beginPath(); ctx.moveTo(p.x,p.y);
    try{c.setPointerCapture(ev.pointerId);}catch(e){}
  });
  c.addEventListener('pointermove',function(ev){
    if(!zeichnet) return; ev.preventDefault(); var p=pos(ev); ctx.lineTo(p.x,p.y); ctx.stroke(); hat=true;
  });
  function ende(){zeichnet=false;}
  c.addEventListener('pointerup',ende); c.addEventListener('pointercancel',ende); c.addEventListener('pointerleave',ende);
  document.getElementById('bw_sig_clear').addEventListener('click',function(){
    ctx.clearRect(0,0,c.width,c.height); hat=false; document.getElementById('bw_sig_data').value='';
  });
  document.getElementById('bw_best_form').addEventListener('submit',function(ev){
    if(!hat && c.getAttribute('data-pflicht')==='1'){
      ev.preventDefault();
      var m=document.getElementById('bw_sig_fehler'); if(m){m.style.display='block';}
      c.scrollIntoView({behavior:'smooth',block:'center'});
      return;
    }
    if(hat){document.getElementById('bw_sig_data').value=c.toDataURL('image/png');}
  });
})();
</script>"""


def _bw_e(x) -> str:
    from html import escape
    return escape("" if x is None else str(x), quote=True)


def _bw_client_ip(request: Request) -> str:
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else ""


def _bw_betrag_txt(x, w="EUR") -> str:
    return bw.betrag_text(x, w)


def _bw_status_badge(d: dict) -> str:
    if d["status"] == "bestaetigt":
        farbe, text = "#dcfce7:#166534", "✓ bestätigt"
    elif d["status"] == "ersetzt":
        farbe, text = "#e2e8f0:#475569", "ersetzt"
    else:
        farbe, text = "#fef3c7:#92400e", "Entwurf"
    bg, fg = farbe.split(":")
    return (f'<span style="font-size:11px;background:{bg};color:{fg};padding:2px 8px;'
            f'border-radius:10px;white-space:nowrap">{text}</span>')


def _bw_ungueltig():
    return HTMLResponse(portal_shell("Link ungültig",
        '<div class="card"><div class="card-body"><p>Dieser Link ist ungültig oder abgelaufen. '
        'Bitte wende dich an dein Büro.</p></div></div>'), status_code=404)


def _bw_nicht_gefunden(token: str):
    return HTMLResponse(portal_shell("Nicht gefunden",
        '<div class="card"><div class="card-body"><p>Dieser Bewirtungsbeleg wurde nicht gefunden.</p>'
        f'<a href="/portal/{token}" class="btn btn-secondary">← Zurück</a></div></div>'), status_code=404)


def _bw_eigene(db, info: dict, bid: int):
    """Bewirtung laden – nur wenn sie zu Reise UND Person des Tokens gehört."""
    d = bw.laden(db, bid)
    if not d or d["reise_code"] != info["reise_code"] or d["kuerzel"] != info["kuerzel"]:
        return None
    return d


def _bw_portal_karte(token: str, info: dict) -> str:
    """Karte auf der Portal-Startseite: eigene Bewirtungsbelege + Button zum Anlegen."""
    zeilen = ""
    try:
        db = get_db()
        try:
            liste = bw.liste_fuer(db, info["reise_code"], info["kuerzel"])
        finally:
            db.close()
    except Exception:
        return ""          # Tabelle fehlt noch (vor /init) -> Karte einfach nicht anzeigen
    for d in liste:
        ziel = (f"/portal/{token}/bewirtung/{d['id']}/bearbeiten" if d["status"] == "entwurf"
                else f"/portal/{token}/bewirtung/{d['id']}")
        v = f" · Version {d['version']}" if d["version"] > 1 else ""
        zeilen += (f'<a href="{ziel}" style="display:flex;justify-content:space-between;align-items:center;'
                   f'gap:8px;padding:8px 0;border-bottom:1px solid var(--border);font-size:13px;'
                   f'color:inherit;text-decoration:none"><span><b>{_bw_e(d["nummer"])}</b>{v}<br>'
                   f'<span style="color:var(--muted);font-size:12px">{bw.datum_de(d["datum"])} · '
                   f'{_bw_e(d["ort"] or "–")}</span></span>{_bw_status_badge(d)}</a>')
    zusatz_hinweis = ""
    try:
        _db = get_db()
        try:
            _offen = zb.offene_fuer_person(_db, info["reise_code"], info["kuerzel"])
        finally:
            _db.close()
        if _offen:
            zusatz_hinweis = (f'<a href="/portal/{token}/zusatz" class="alert alert-warn" style="display:block;margin:0 0 10px 0;'
                              f'text-decoration:none;font-size:13px"><b>⚠ {len(_offen)} Zusatzbeleg{"e" if len(_offen) != 1 else ""} '
                              f'zur Verpflegung offen</b> – wer war dabei, warum, Unterschrift. Jetzt ausfüllen →</a>')
    except Exception:
        pass
    return f"""<div class="card" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">🍽 Bewirtungsbelege</span></div>
      <div class="card-body">
        {zusatz_hinweis}
        <p style="font-size:12px;color:var(--muted);margin:0 0 10px 0">
          Zu Restaurant- und Verpflegungsbelegen brauchen wir einen unterschriebenen Zusatzbeleg (wer war dabei,
          warum). Wenn dafür eine Mail mit Link kam, bitte darüber ausfüllen. Gäste eingeladen? Dann kannst du hier
          auch selbst einen Bewirtungsbeleg anlegen. Die Rechnung bzw. der Kassenbon bleibt der Originalbeleg.</p>
        {zeilen}
        <a href="/portal/{token}/bewirtung/neu" class="btn btn-secondary"
           style="width:100%;display:block;text-align:center;margin-top:10px">+ Bewirtungsbeleg erstellen</a>
      </div>
    </div>"""


def _bw_form_seite(token: str, info: dict, d: dict, fehler: list, bid: int | None,
                   quelle: str, belege: list, warnung: str = "") -> str:
    """Formular (neu/bearbeiten). `d` enthält die Werte, die angezeigt werden sollen."""
    opts = '<option value="">– Beleg wählen –</option>'
    for b in belege:
        sel = " selected" if str(b["id"]) == str(d.get("hauptbeleg_id") or "") else ""
        label = (f'#{b["id"]} · {b["anbieter"] or "–"} · {bw.datum_de(b["datum"])} · '
                 f'{_bw_betrag_txt(b["betrag"], b["waehrung"])}')
        betrag_attr = "" if b["betrag"] is None else f'{b["betrag"]:.2f}'.replace(".", ",")
        opts += (f'<option value="{b["id"]}"{sel} data-datum="{_bw_e(b["datum"] or "")}" '
                 f'data-ort="{_bw_e(b["anbieter"] or "")}" data-betrag="{betrag_attr}" '
                 f'data-waehrung="{_bw_e(b["waehrung"])}">{_bw_e(label)}</option>')

    waehr = list(_BW_WAEHRUNGEN)
    if d.get("waehrung") and d["waehrung"] not in waehr:
        waehr.insert(0, d["waehrung"])
    waehr_opts = "".join(f'<option value="{w}"{" selected" if w == (d.get("waehrung") or "EUR") else ""}>{w}</option>'
                         for w in waehr)

    art = d.get("art") if d.get("art") in bw.ARTEN else "gaeste"
    tn = list(d.get("teilnehmer") or [])
    if not tn:
        tn = [{"name": info["klarname"], "firma": ""}]
    while len(tn) < 2:
        tn.append({"name": "", "firma": ""})
    ph_name = "Vor- und Nachname des Kollegen" if art == "kollegen" else "Vor- und Nachname des Gastes"
    ph_firma = "Firma (Pflicht)" if art == "gaeste" else "Abteilung (optional)"
    tn_html = "".join(
        f'<div class="bw-tn-row"><input type="text" name="tn_name" value="{_bw_e(p.get("name"))}" '
        f'placeholder="{"Dein Name" if i == 1 else ph_name}" maxlength="120">'
        f'<input type="text" name="tn_firma" value="{_bw_e(p.get("firma"))}" '
        f'placeholder="{"Firma (optional)" if i == 1 else ph_firma}" maxlength="120"></div>'
        for i, p in enumerate(tn, start=1))
    if art == "ich":
        anlass_tn_html = (
            '<div style="margin-top:18px;padding:10px;background:#f1f5f9;border-radius:8px;font-size:13px">'
            f'<b>Eigene Verpflegung:</b> Es waren keine weiteren Personen dabei. Teilnehmer: <b>{_bw_e(info["klarname"])}</b>.'
            f'<input type="hidden" name="anlass" value="{_bw_e(bw.ANLASS_EIGEN)}">'
            f'<input type="hidden" name="tn_name" value="{_bw_e(info["klarname"])}">'
            '<input type="hidden" name="tn_firma" value=""></div>')
    else:
        if art == "kollegen":
            tn_hinweis = ("Du bist schon eingetragen. Trage die Kollegen mit Vor- und Nachnamen ein. "
                          "Es dürfen nur Mitarbeiter der Firma dabei gewesen sein (sonst „Mit Gästen“ wählen).")
            anlass_hinweis = "Worum ging es? Beschreibe den dienstlichen Anlass konkret."
        else:
            tn_hinweis = ("Du bist schon eingetragen. Trage jeden Gast mit Vor- und Nachnamen und Firma ein "
                          "(auch die Kollegen, die dabei waren).")
            anlass_hinweis = "Worum ging es und mit wem? „Geschäftsessen“ allein genügt nicht."
        anlass_tn_html = f"""
        <h3 style="font-size:14px;margin:18px 0 4px 0">2. Anlass</h3>
        <p style="font-size:12px;color:var(--muted);margin:0 0 6px 0">{anlass_hinweis}</p>
        <input type="text" name="anlass" list="bw_anlaesse" value="{_bw_e(d.get("anlass"))}" maxlength="300"
               style="width:100%" placeholder="z. B. Projektbesprechung Anlage 3 mit Firma Muster" autocomplete="off">
        <datalist id="bw_anlaesse">
          <option value="Projektbesprechung mit Firma ">
          <option value="Vertragsverhandlung mit Firma ">
          <option value="Technische Abstimmung mit Lieferant ">
          <option value="Teambesprechung Projekt ">
        </datalist>

        <h3 style="font-size:14px;margin:18px 0 4px 0">3. Teilnehmer</h3>
        <p style="font-size:12px;color:var(--muted);margin:0 0 8px 0">{tn_hinweis}</p>
        <div id="bw_tn">{tn_html}</div>
        <button type="button" id="bw_tn_add" class="btn btn-secondary btn-sm">+ Teilnehmer</button>"""
    # Tag/Ort/Betrag kommen aus dem Originalbeleg und bleiben eingeklappt; nur bei Fehlern offen
    daten_offen = any(("Datum" in f or "Ort" in f or "Betrag" in f) for f in fehler)
    daten_offen_attr = " open" if daten_offen else ""

    fehler_html = ""
    if fehler:
        fehler_html = ('<div class="alert alert-err" style="margin-bottom:14px"><b>Bitte prüfen:</b><ul '
                       'style="margin:6px 0 0 18px;padding:0">'
                       + "".join(f"<li>{_bw_e(f)}</li>" for f in fehler) + "</ul></div>")
    warn_html = f'<div class="alert alert-warn" style="margin-bottom:14px">{warnung}</div>' if warnung else ""

    def chk(k):
        return " checked" if quelle == k else ""

    betrag_wert = "" if d.get("betrag") is None else f'{float(d["betrag"]):.2f}'.replace(".", ",")
    teil_wert = "" if d.get("teilbetrag") is None else f'{float(d["teilbetrag"]):.2f}'.replace(".", ",")
    _bn = "Bewirtungsbeleg" if art == "gaeste" else "Zusatzbeleg Verpflegung"
    titel = f"{_bn} bearbeiten" if bid else f"Neuer {_bn}"
    version_hinweis = (f' <span style="font-size:12px;color:var(--muted)">(Korrektur, Version {d["version"]})</span>'
                       if d.get("version", 1) > 1 else "")
    nummer_txt = f' {_bw_e(d["nummer"])}' if d.get("nummer") else ""
    bid_feld = (f'<input type="hidden" name="bid" value="{bid}">' if bid else "") + \
               f'<input type="hidden" name="art" value="{art}">'
    loeschen = ""
    if bid:
        loeschen = (f'<form method="post" action="/portal/{token}/bewirtung/{bid}/loeschen" '
                    f'onsubmit="return confirm(\'Entwurf wirklich löschen?\')" style="margin-top:8px">'
                    f'<button type="submit" class="btn btn-secondary" style="width:100%;color:#b91c1c">'
                    f'🗑 Entwurf löschen</button></form>')

    return f"""{_BW_CSS}
    <div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 4px 0">🍽 {titel}{nummer_txt}{version_hinweis}</h1>
      <p style="font-size:13px;color:var(--muted);margin:0 0 14px 0">
        Reise <b>{_bw_e(info["reise_code"])}</b> – {_bw_e(info["titel"])}</p>
      {fehler_html}{warn_html}
      <form method="post" action="/portal/{token}/bewirtung/speichern" enctype="multipart/form-data" id="bwform" data-art="{art}">
        {bid_feld}
        <h3 style="font-size:14px;margin:0 0 4px 0">1. Originalbeleg der Bewirtung</h3>
        <p style="font-size:12px;color:var(--muted);margin:0 0 6px 0">Jede Bewirtung braucht einen Originalbeleg
          (Rechnung, Kassenbon oder selbst erstellter Eigenbeleg). Betrag, Trinkgeld und Wechselkurs stehen dort.</p>
        <label class="bw-opt"><input type="radio" name="quelle" value="beleg"{chk("beleg")}>
          Zu einem Beleg, der schon hochgeladen ist</label>
        <div id="bwq_beleg" class="bw-box">
          <select name="hauptbeleg_id" id="bw_hauptbeleg" style="width:100%">{opts}</select>
        </div>
        <label class="bw-opt"><input type="radio" name="quelle" value="upload"{chk("upload")}>
          Beleg (Rechnung, Kassenbon oder Eigenbeleg) jetzt hochladen</label>
        <div id="bwq_upload" class="bw-box">
          <input type="file" name="datei" accept=".pdf,.jpg,.jpeg,.png,.tif,.tiff,.heic,.webp">
          <p style="font-size:12px;color:var(--muted);margin:6px 0 0 0">Das Hochladen kann einen Moment dauern.</p>
        </div>

        <div style="margin-top:10px;padding:10px;background:#f1f5f9;border-radius:8px;font-size:13px">
          <b>Aus dem Beleg:</b> <span id="bw_vorschau">Wird aus dem Beleg übernommen.</span>
          <details id="bw_details"{daten_offen_attr} style="margin-top:6px">
            <summary style="cursor:pointer;font-size:12px;color:var(--muted)">Tag, Ort oder Betrag ändern</summary>
            <div class="form-grid form-grid-2" style="margin-top:8px">
              <div class="form-group"><label style="font-size:12px">Tag der Bewirtung</label>
                <input type="date" name="datum" id="bw_datum" value="{_bw_e(d.get("datum"))}"></div>
              <div class="form-group"><label style="font-size:12px">Ort / Restaurant</label>
                <input type="text" name="ort" id="bw_ort" value="{_bw_e(d.get("ort"))}" maxlength="160"
                       placeholder="z. B. Restaurant Adler, Würzburg"></div>
              <div class="form-group"><label style="font-size:12px">Betrag</label>
                <input type="text" inputmode="decimal" name="betrag" id="bw_betrag" value="{betrag_wert}"
                       placeholder="z. B. 86,40"></div>
              <div class="form-group"><label style="font-size:12px">Währung</label>
                <select name="waehrung" id="bw_waehrung">{waehr_opts}</select></div>
            </div>
          </details>
        </div>
        <div class="form-group" style="margin-top:10px">
          <label style="font-size:12px">Davon Bewirtung – nur ausfüllen, wenn die Rechnung mehr als die Bewirtung enthält
            (z. B. Hotelrechnung mit Übernachtung)</label>
          <input type="text" inputmode="decimal" name="teilbetrag" id="bw_teilbetrag" value="{teil_wert}"
                 placeholder="z. B. 70,00 (leer = ganze Rechnung ist Bewirtung)" style="max-width:320px">
        </div>
        <p style="font-size:12px;color:var(--muted);margin:6px 0 0 0">Bei Rechnungen ab 250 € muss auf der Rechnung der Name
          des Bewirtenden (unsere Firma) stehen. Bitte vor dem Bezahlen prüfen lassen.</p>

        {anlass_tn_html}

        <button type="submit" name="aktion" value="weiter" class="btn btn-primary"
                style="width:100%;margin-top:18px">Weiter zur Bestätigung →</button>
        <button type="submit" name="aktion" value="entwurf" class="btn btn-secondary"
                style="width:100%;margin-top:8px">Als Entwurf speichern</button>
      </form>
      {loeschen}
      <a href="/portal/{token}" class="btn btn-secondary"
         style="width:100%;margin-top:8px;text-align:center;display:block">← Zurück zur Übersicht</a>
    </div></div>
    {_BW_FORM_JS}"""


def _bw_form_aus_request(form, info: dict) -> dict:
    """Formularwerte in ein Bewirtungs-Dict übersetzen."""
    quelle = (form.get("quelle") or "beleg")
    if quelle not in ("beleg", "upload"):
        quelle = "beleg"          # alte Seite mit der früheren Option 'Eigenbeleg' -> Originalbeleg wählen
    hb = None
    try:
        hb = int(form.get("hauptbeleg_id") or 0) or None
    except ValueError:
        hb = None
    datum = (form.get("datum") or "").strip()
    try:
        datum = date.fromisoformat(datum).isoformat() if datum else None
    except ValueError:
        datum = None
    waehrung = (form.get("waehrung") or "EUR").strip().upper()[:3] or "EUR"
    art = form.get("art") if form.get("art") in bw.ARTEN else "gaeste"
    teilnehmer = bw.teilnehmer_aus_formular(form.getlist("tn_name"), form.getlist("tn_firma"))
    anlass = (form.get("anlass") or "").strip()
    if art == "ich":                      # eigene Verpflegung: nur der Reisende, fester Text (nicht aus dem Formular)
        teilnehmer = [{"name": info["klarname"], "firma": ""}]
        anlass = bw.ANLASS_EIGEN
    return {
        "reise_code": info["reise_code"], "kuerzel": info["kuerzel"], "art": art,
        "quelle": quelle, "hauptbeleg_id": hb if quelle in ("beleg", "upload") else None,
        "eigenbeleg": False, "eigenbeleg_begruendung": "",
        "datum": datum, "ort": (form.get("ort") or "").strip(),
        "anlass": anlass,
        "teilnehmer": teilnehmer,
        "betrag": bw.zahl_parsen(form.get("betrag")), "trinkgeld": None,
        "waehrung": waehrung,
        "teilbetrag": bw.zahl_parsen(form.get("teilbetrag")),
        # Text eingegeben, aber keine gültige Zahl (z. B. "abc" oder "-5") -> wird bei „Weiter“ als Fehler gemeldet
        "teilbetrag_ungueltig": bool((form.get("teilbetrag") or "").strip()) and bw.zahl_parsen(form.get("teilbetrag")) is None,
    }


# ── Zusatzbelege zur Verpflegung (v3.76) ──────────────────────────────────────────────────────────────────
def _de_datum(d) -> str:
    try:
        return date.fromisoformat(str(d)[:10]).strftime("%d.%m.%Y")
    except Exception:
        return "–"


def _zusatz_eintraege(zusatz_rows, zusatz_info: dict, belege, g, i_id, i_anbieter, i_datum, i_geprueft) -> list:
    """Eigenbelege (Bewirtung/Zusatzbeleg Verpflegung) für die Übersicht: ein Eintrag je Nebenbeleg mit Verweis auf den Originalbeleg."""
    haupt_txt = {g(x, "id", i_id): "%s, %s" % (g(x, "anbieter", i_anbieter) or "–", _de_datum(g(x, "belegdatum", i_datum)))
                 for x in belege}
    out = []
    for r in zusatz_rows:
        zid = g(r, "id", i_id)
        zi = zusatz_info.get(zid) or {}
        out.append({"beleg_id": zid, "geprueft": bool(g(r, "geprueft", i_geprueft)), "bw_id": zi.get("bw_id"),
                    "nummer": zi.get("nummer") or "#%s" % zid, "art": bw.ARTEN.get(zi.get("art"), bw.ARTEN["gaeste"]),
                    "status": zi.get("status") or "bestaetigt", "haupt_id": zi.get("haupt"),
                    "haupt": haupt_txt.get(zi.get("haupt"), "")})
    return out


def _zusatz_abschnitt_html(eintraege: list) -> str:
    """Eigene Überschrift „Zusatzbelege Bewirtung“ im Abschluss: keine Beträge, kein Kurs – der Betrag steht im Originalbeleg."""
    if not eintraege:
        return ""
    zaehl = {}
    for e in eintraege:
        zaehl[e["art"]] = zaehl.get(e["art"], 0) + 1
    zusammen = " · ".join("%d × %s" % (n, a) for a, n in zaehl.items())
    zeilen = ""
    for e in eintraege:
        nr = (f'<a href="/bewirtung/{e["bw_id"]}" style="color:var(--blue);font-weight:600;text-decoration:none">{_bw_e(e["nummer"])}</a>'
              if e["bw_id"] else _bw_e(e["nummer"]))
        haupt = (f'<a href="/beleg/{e["haupt_id"]}" style="color:var(--blue);text-decoration:none">#{e["haupt_id"]}</a> {_bw_e(e["haupt"])}'
                 if e["haupt_id"] else "–")
        gp = ('<span style="color:#059669;font-weight:700" title="Geprüft">✓</span>' if e["geprueft"] else
              '<span style="color:#ef4444;font-weight:700" title="Noch nicht geprüft">✗</span>')
        ers_txt = ' <span style="color:var(--muted);font-size:11px">(ersetzt)</span>' if e["status"] == "ersetzt" else ""
        zeilen += (f'<tr><td>{nr}{ers_txt}</td><td>{_bw_e(e["art"])}</td><td>{haupt}</td><td style="text-align:center">{gp}</td>'
                   f'<td><a href="/beleg/{e["beleg_id"]}" style="color:var(--blue);font-weight:600;text-decoration:none;margin-right:8px">#{e["beleg_id"]}</a>'
                   f'<a href="/beleg/{e["beleg_id"]}/pdf/original" target="_blank" class="btn btn-secondary btn-sm">PDF</a></td></tr>')
    return f"""
        <div class="card" style="margin-top:16px">
          <div class="card-header"><span class="card-title">🍽 Zusatzbelege Bewirtung ({len(eintraege)})</span>
            <span style="font-size:12px;color:#64748b">{_bw_e(zusammen)}</span></div>
          <div style="padding:8px 16px;font-size:12px;color:#64748b">Eigenbelege mit Anwesenden, Anlass und Unterschrift. Sie haben keinen eigenen Betrag und brauchen keinen Kurs; der Betrag steht im Originalbeleg.</div>
          <div class="table-wrap"><table>
            <thead><tr><th>Nummer</th><th>Art</th><th>Originalbeleg</th><th style="text-align:center">Geprüft</th><th>Beleg</th></tr></thead>
            <tbody>{zeilen}</tbody></table></div>
        </div>"""


def _zb_zeit(iso) -> str:
    """'2026-12-02T09:52:00' (UTC) -> '02.12. 10:52' (Ortszeit)."""
    if not iso:
        return "–"
    t = bw.lokal_text(str(iso)[:19] + "Z")
    return t[:11] + t[11:16] if t != "–" else "–"


def _zb_status_text(b: dict) -> str:
    st = b["status"]
    if st == "erledigt":
        return '<span style="color:#166534">✓ unterschrieben</span>'
    if st == "entwurf":
        return '<span style="color:#b45309">begonnen, noch nicht unterschrieben</span>'
    if st == "entfaellt":
        return f'<span style="color:var(--muted)">entfällt{(": " + _bw_e(b["grund"])) if b["grund"] else ""}</span>'
    return '<span style="color:#b91c1c"><b>offen</b></span>'


def _portal_zusatz_liste(token: str, info: dict):
    db = get_db()
    try:
        cfg = zb.einstellungen_laden(db)
        aktiv = zb.ist_aktiv(cfg, info["reise_code"])
        ue = zb.uebersicht(db, info["reise_code"], cfg) if aktiv else {"belege": []}
    finally:
        db.close()
    meine = [b for b in ue["belege"] if any(r["kuerzel"] == info["kuerzel"] for r in b["reisende"])]
    zeilen = ""
    for b in meine:
        if b["status"] in ("offen", "entwurf"):
            knopf = (f'<a href="/portal/{token}/zusatz/{b["id"]}" class="btn btn-primary btn-sm" '
                     f'style="white-space:nowrap">Ausfüllen →</a>')
        elif b["status"] == "erledigt" and b["bewirtung_id"]:
            knopf = f'<a href="/portal/{token}/bewirtung/{b["bewirtung_id"]}" class="btn btn-secondary btn-sm">Ansehen</a>'
        else:
            knopf = ""
        zeilen += (f'<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:10px 0;'
                   f'border-bottom:1px solid var(--border);font-size:13px"><span><b>{_bw_e(b["anbieter"] or "Beleg")}</b><br>'
                   f'<span style="color:var(--muted);font-size:12px">{bw.datum_de(b["datum"])} · '
                   f'{_bw_betrag_txt(b["betrag"], b["waehrung"])}</span><br>{_zb_status_text(b)}</span>{knopf}</div>')
    if not zeilen:
        zeilen = '<p style="font-size:13px;color:var(--muted)">Aktuell ist nichts auszufüllen.</p>'
    return HTMLResponse(portal_shell("Zusatzbelege", f"""<div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 4px 0">🍽 Zusatzbelege zur Verpflegung</h1>
      <p style="font-size:13px;color:var(--muted);margin:0 0 10px 0">Reise <b>{_bw_e(info["reise_code"])}</b> – {_bw_e(info["titel"])}.
        Zu jedem Restaurant- und Verpflegungsbeleg brauchen wir kurz: wer dabei war und warum. Danach unterschreibst du am Bildschirm.</p>
      {zeilen}
      <a href="/portal/{token}" class="btn btn-secondary" style="width:100%;display:block;text-align:center;margin-top:12px">← Zurück zur Übersicht</a>
    </div></div>"""))


@app.get("/portal/{token}/zusatz", response_class=HTMLResponse)
def portal_zusatz_liste(token: str):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    return _portal_zusatz_liste(token, info)


@app.get("/portal/{token}/zusatz/{beleg_id}", response_class=HTMLResponse)
def portal_zusatz_beleg(token: str, beleg_id: int):
    """Zielseite des Links aus der Mail: Wer war dabei? (Gäste / nur Kollegen / nur ich)"""
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        cfg = zb.einstellungen_laden(db)
        ue = zb.uebersicht(db, info["reise_code"], cfg) if zb.ist_aktiv(cfg, info["reise_code"]) else {"belege": []}
    finally:
        db.close()
    b = next((x for x in ue["belege"] if x["id"] == beleg_id), None)
    if not b or not any(r["kuerzel"] == info["kuerzel"] for r in b["reisende"]):
        return HTMLResponse(portal_shell("Zusatzbeleg", '<div class="card"><div class="card-body">'
            '<p>Zu diesem Beleg ist kein Zusatzbeleg von dir nötig.</p>'
            f'<a href="/portal/{token}/zusatz" class="btn btn-secondary">← Zurück</a></div></div>'), status_code=404)
    kopf = (f'<h1 class="page-title" style="margin:0 0 4px 0">🍽 Zusatzbeleg</h1>'
            f'<p style="font-size:13px;color:var(--muted);margin:0 0 12px 0">Reise <b>{_bw_e(info["reise_code"])}</b> – '
            f'{_bw_e(info["titel"])}</p>'
            f'<div style="padding:10px;background:#f1f5f9;border-radius:8px;font-size:13px;margin-bottom:14px">'
            f'<b>{_bw_e(b["anbieter"] or "Beleg")}</b> · {bw.datum_de(b["datum"])} · '
            f'{_bw_betrag_txt(b["betrag"], b["waehrung"])} <span style="color:var(--muted)">(Beleg #{b["id"]})</span></div>')
    if b["status"] == "erledigt":
        inhalt = ('<div class="alert alert-ok">✓ Dieser Zusatzbeleg ist schon unterschrieben.</div>'
                  + (f'<a href="/portal/{token}/bewirtung/{b["bewirtung_id"]}" class="btn btn-secondary" '
                     f'style="width:100%;display:block;text-align:center">Ansehen</a>' if b["bewirtung_id"] else ""))
    elif b["status"] == "entfaellt":
        inhalt = '<div class="alert alert-ok">Für diesen Beleg ist kein Zusatzbeleg nötig.</div>'
    else:
        fortsetzen = ""
        if b["status"] == "entwurf" and b["bewirtung_id"]:
            fortsetzen = (f'<a href="/portal/{token}/bewirtung/{b["bewirtung_id"]}/bearbeiten" class="btn btn-primary" '
                          f'style="width:100%;display:block;text-align:center;margin-bottom:10px">Begonnenen Entwurf fortsetzen →</a>')
        def knopf(art, titel, text):
            return (f'<a href="/portal/{token}/bewirtung/neu?beleg={b["id"]}&art={art}" class="btn btn-secondary" '
                    f'style="width:100%;display:block;text-align:left;margin-bottom:10px;white-space:normal">'
                    f'<b>{titel}</b><br><span style="font-size:12px;color:var(--muted)">{text}</span></a>')
        inhalt = (fortsetzen + '<h3 style="font-size:14px;margin:0 0 8px 0">Wer war dabei?</h3>'
                  + knopf("gaeste", "Mit Gästen", "Kunden, Lieferanten oder andere Personen von außerhalb (mit oder ohne Kollegen)")
                  + knopf("kollegen", "Nur Kollegen", "Nur Mitarbeiter unserer Firma, keine Externen")
                  + knopf("ich", "Nur ich", "Ich habe allein gegessen"))
    return HTMLResponse(portal_shell("Zusatzbeleg", f"""<div class="card"><div class="card-body">{kopf}{inhalt}
      <a href="/portal/{token}/zusatz" class="btn btn-secondary" style="width:100%;display:block;text-align:center;margin-top:6px">← Alle offenen Belege</a>
    </div></div>"""))


def _zusatz_karte_fuer_reise(rcode: str, ok_text: str = "") -> str:
    """Karte auf der Reise-Seite (Organisator): Stand der Zusatzbelege, Knöpfe „Jetzt senden“ und „Entfällt“."""
    try:
        db = get_db()
        try:
            cfg = zb.einstellungen_laden(db)
            if not zb.ist_aktiv(cfg, rcode):
                return ""
            ue = zb.uebersicht(db, rcode, cfg)
        finally:
            db.close()
    except Exception:
        return ""
    echt = zb.echtbetrieb(cfg)
    modus = ('<span style="margin-left:8px;font-size:11px;background:#dcfce7;color:#166534;padding:2px 8px;border-radius:10px">Echtbetrieb</span>' if echt else
             '<span style="margin-left:8px;font-size:11px;background:#fef3c7;color:#92400e;padding:2px 8px;border-radius:10px">'
             'Testbetrieb: Mails gehen an die Test-Adresse</span>')
    zeilen = ""
    for b in ue["belege"]:
        if b["gesendet_am"]:
            mail = f'gesendet {_zb_zeit(b["gesendet_am"])}' + (f' · {b["anzahl"]} Erinnerung{"en" if b["anzahl"] != 1 else ""}' if b["anzahl"] else "")
        elif b["status"] in ("offen", "entwurf"):
            mail = "wird gesendet" if b["geprueft"] else '<span style="color:var(--muted)">wartet auf Beleg-Prüfung</span>'
        else:
            mail = "–"
        if b["status"] in ("offen", "entwurf"):
            aktion = (f'<form method="post" action="/reise/{rcode}/zusatzbeleg/{b["id"]}/entfaellt" '
                      f'style="display:flex;gap:4px"><input type="text" name="grund" placeholder="Grund (z. B. kein Restaurant)" '
                      f'maxlength="200" required style="font-size:12px;width:200px">'
                      f'<button class="btn btn-secondary btn-sm" type="submit">Entfällt</button></form>')
        elif b["status"] == "entfaellt":
            aktion = (f'<form method="post" action="/reise/{rcode}/zusatzbeleg/{b["id"]}/entfaellt">'
                      f'<input type="hidden" name="rueckgaengig" value="1">'
                      f'<button class="btn btn-secondary btn-sm" type="submit">Wieder fordern</button></form>')
        elif b["bewirtung_id"]:
            aktion = f'<a href="/bewirtung/{b["bewirtung_id"]}" class="btn btn-secondary btn-sm">Ansehen</a>'
        else:
            aktion = ""
        namen = ", ".join(_bw_e(r["klarname"]) for r in b["reisende"]) or "–"
        zeilen += (f'<tr><td><a href="/beleg/{b["id"]}">#{b["id"]}</a></td><td>{_bw_e(b["anbieter"] or "–")}</td>'
                   f'<td>{bw.datum_de(b["datum"])}</td><td style="text-align:right">{_bw_betrag_txt(b["betrag"], b["waehrung"])}</td>'
                   f'<td style="font-size:12px">{namen}</td><td style="font-size:12px">{_zb_status_text(b)}</td>'
                   f'<td style="font-size:12px">{mail}</td><td>{aktion}</td></tr>')
    if not zeilen:
        zeilen = '<tr><td colspan="8"><div class="empty-state">Keine Verpflegungs- oder Restaurantbelege bei dieser Reise.</div></td></tr>'
    offen = len(ue["offen"])
    banner = (f'<div class="alert alert-warn" style="margin:0 0 10px 0">{_bw_e(zb.sperrtext(ue["offen"]))} '
              f'Die Übergabe an Habel ist gesperrt, bis alle unterschrieben oder auf „Entfällt“ gesetzt sind.</div>' if offen else
              '<div class="alert alert-ok" style="margin:0 0 10px 0">Alle Zusatzbelege liegen vor.</div>')
    ok_html = f'<div class="alert alert-ok" style="margin:0 0 10px 0">{_bw_e(ok_text)}</div>' if ok_text else ""
    senden = (f'<form method="post" action="/reise/{rcode}/zusatzbeleg/senden" style="margin-top:10px">'
              f'<button class="btn btn-primary" type="submit">✉ Jetzt senden / erinnern</button> '
              f'<span style="font-size:12px;color:var(--muted)">Sonst läuft das automatisch: neue Mails nach der Beleg-Prüfung, '
              f'Erinnerung nach {zb.ERINNERUNG_NACH_TAGEN} Tagen (höchstens {zb.MAX_ERINNERUNGEN}).</span></form>') if offen else ""
    return f"""<div class="card" id="zusatzbeleg" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">🍽 Zusatzbelege Verpflegung{modus}</span>
        <a href="/einstellungen/zusatzbeleg" style="font-size:12px">Einstellungen</a></div>
      <div class="card-body">{ok_html}{banner}
        <div class="table-wrap"><table><thead><tr><th>Beleg</th><th>Anbieter</th><th>Datum</th><th style="text-align:right">Betrag</th>
          <th>Reisende(r)</th><th>Zusatzbeleg</th><th>Mail</th><th></th></tr></thead><tbody>{zeilen}</tbody></table></div>
        {senden}
      </div></div>"""


@app.post("/reise/{code}/zusatzbeleg/senden", response_class=HTMLResponse)
def reise_zusatzbeleg_senden(code: str, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    rcode = code.upper()
    erg = zb.lauf(rcode, sofort=True)
    zeilen = "".join(f"<li>an {_bw_e(m['an'])}: Belege {', '.join('#%s' % i for i in m['belege'])}</li>" for m in erg["mails"])
    fehler = "".join(f"<li>{_bw_e(f)}</li>" for f in erg["fehler"])
    inhalt = (f'<h1 class="page-title">✉ Zusatzbelege {_bw_e(rcode)}</h1>'
              + (f'<div class="alert alert-ok"><b>{erg["gesendet"]} Mail{"s" if erg["gesendet"] != 1 else ""} gesendet.</b>'
                 f'<ul style="margin:6px 0 0 18px">{zeilen}</ul></div>' if erg["gesendet"] else
                 '<div class="alert alert-warn">Es wurde keine Mail gesendet (nichts offen oder Funktion für diese Reise nicht aktiv).</div>')
              + (f'<div class="alert alert-err"><b>Fehler:</b><ul style="margin:6px 0 0 18px">{fehler}</ul></div>' if fehler else "")
              + f'<a href="/reise/{_bw_e(rcode)}#zusatzbeleg" class="btn btn-primary">← Zurück zur Reise</a>')
    return HTMLResponse(shell("Zusatzbelege senden", inhalt, "reisen"), status_code=502 if erg["fehler"] and not erg["gesendet"] else 200)


@app.post("/reise/{code}/zusatzbeleg/{bid}/entfaellt")
async def reise_zusatzbeleg_entfaellt(code: str, bid: int, request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    rcode = code.upper()
    form = await request.form()
    rueck = bool(form.get("rueckgaengig"))
    grund = (form.get("grund") or "").strip()
    if not rueck and not grund:
        return HTMLResponse(shell("Grund fehlt", '<div class="alert alert-err">Bitte einen Grund angeben, warum kein Zusatzbeleg nötig ist.</div>'
                                  f'<a href="/reise/{_bw_e(rcode)}#zusatzbeleg" class="btn btn-secondary">Zurück</a>'), status_code=400)
    db = get_db()
    try:
        cur = db.cursor()
        cur.execute(f"SELECT reise_code FROM belege WHERE id={ph()}", (bid,))
        r = cur.fetchone(); cur.close()
        if not r or (r[0] if isinstance(r, tuple) else r["reise_code"]) != rcode:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Beleg gehört nicht zu dieser Reise.</div>'), status_code=404)
        zb.entfaellt_setzen(db, bid, rcode, grund, request.session.get("kuerzel") or "?", entfaellt=not rueck)
        db.commit()
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}#zusatzbeleg", status_code=303)


def _zusatz_einstellungen_seite(cfg: dict, ok: bool = False, fehler: list | None = None, test_adresse: str = "",
                                naechste_nr: int = 0) -> str:
    fehler_html = ('<div class="alert alert-err" style="margin-bottom:14px"><b>Bitte prüfen:</b><ul style="margin:6px 0 0 18px">'
                   + "".join(f"<li>{_bw_e(f)}</li>" for f in fehler) + "</ul></div>") if fehler else ""
    ok_html = ('<div class="alert alert-ok" style="margin-bottom:14px">' +
               ("Scharf geschaltet: Echtbetrieb für alle Reisen, Pflicht nur für Belege ab Nr. %s." % _bw_e(cfg.get(zb.S_AB, "")) if ok == "scharf"
                else "Gespeichert.") + '</div>') if ok else ""
    echt = cfg.get(zb.S_ECHT) == "1"
    inhalt = f"""<h1 class="page-title">🍽 Zusatzbelege Verpflegung</h1>
    {ok_html}{fehler_html}
    <div class="card"><div class="card-body">
      <p style="font-size:13px;margin:0 0 14px 0">Zu jedem Restaurant- und Verpflegungsbeleg bekommt der Reisende eine Mail mit Link:
        wer dabei war, warum, Unterschrift am Bildschirm. Fehlt einer, ist die Übergabe an Habel gesperrt.</p>
      <form method="post" action="/einstellungen/zusatzbeleg/speichern">
        <div class="form-group"><label>Gilt für diese Reisen</label>
          <input type="text" name="{zb.S_REISEN}" value="{_bw_e(cfg.get(zb.S_REISEN, ""))}" style="max-width:360px"
                 placeholder="26-030">
          <div class="form-hint">Reisecodes mit Komma getrennt (z. B. 26-030, 26-031). Alle Reisen: * (Stern). Leer = aus.</div></div>
        <div class="form-group"><label>Gilt für Belege ab Nr.</label>
          <input type="number" name="{zb.S_AB}" min="0" value="{_bw_e(cfg.get(zb.S_AB, "0"))}" style="max-width:160px">
          <div class="form-hint">Ältere Belege brauchen keinen Zusatzbeleg (es sei denn, er liegt schon vor). 0 = alle Belege.
            Die nächste neue Belegnummer wäre <b>{naechste_nr}</b>.</div></div>
        <div class="form-group"><label>Betrieb</label>
          <label class="bw-opt"><input type="radio" name="{zb.S_ECHT}" value="0"{"" if echt else " checked"}>
            Testbetrieb: alle Mails gehen an die Test-Adresse (nicht an die Reisenden)</label>
          <label class="bw-opt"><input type="radio" name="{zb.S_ECHT}" value="1"{" checked" if echt else ""}>
            Echtbetrieb: Mails gehen an die Reisenden</label></div>
        <div class="form-group"><label>Test-Adresse</label>
          <input type="email" name="{zb.S_TESTMAIL}" value="{_bw_e(cfg.get(zb.S_TESTMAIL, ""))}" style="max-width:360px"
                 placeholder="{_bw_e(test_adresse or "E-Mail-Adresse")}">
          <div class="form-hint">Leer = die Adresse von Ralf Dießlin aus der Mitarbeiterliste{(" (gefunden: " + _bw_e(test_adresse) + ")") if test_adresse else " (nicht gefunden – bitte hier eintragen)"}.</div></div>
        <div class="form-group"><label>Firmenname auf dem Zusatzbeleg</label>
          <input type="text" name="{zb.S_FIRMA}" value="{_bw_e(cfg.get(zb.S_FIRMA, ""))}" style="max-width:360px" maxlength="120"
                 placeholder="vollständiger Firmenname">
          <div class="form-hint">Erscheint im PDF als „Firma des Bewirtenden“. Leer = Zeile entfällt.</div></div>
        <button class="btn btn-primary" type="submit">Speichern</button>
        <a href="/einstellungen" class="btn btn-secondary">Zurück</a>
      </form>
      <hr style="margin:20px 0;border:none;border-top:1px solid var(--border)">
      <form method="post" action="/einstellungen/zusatzbeleg/scharf"
            onsubmit="return confirm('Jetzt scharf schalten? Ab sofort bekommen Reisende für alle NEUEN Verpflegungsbelege (ab Nr. {naechste_nr}) eine Mail. Ältere Belege sind nicht betroffen.');">
        <b>Scharf schalten</b>
        <p style="font-size:12px;color:var(--muted);margin:4px 0 8px 0">Setzt auf einmal: alle Reisen, Echtbetrieb (Mails an die Reisenden) und den Stichtag
          auf die nächste Belegnummer ({naechste_nr}). Test-Adresse und Firmenname bleiben unverändert.</p>
        <button class="btn btn-primary" type="submit">Jetzt scharf schalten</button>
      </form></div></div>"""
    return shell("Zusatzbelege", f"{_BW_CSS}{inhalt}", "einstellungen")


@app.get("/einstellungen/zusatzbeleg", response_class=HTMLResponse)
def zusatzbeleg_einstellungen(request: Request, ok: str = ""):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    db = get_db()
    try:
        cfg = zb.einstellungen_laden(db)
        test_adresse = zb.test_empfaenger(db, cfg)
        nr = zb.naechste_beleg_nr(db)
    finally:
        db.close()
    return HTMLResponse(_zusatz_einstellungen_seite(cfg, ok=ok, test_adresse=test_adresse, naechste_nr=nr))


@app.post("/einstellungen/zusatzbeleg/speichern", response_class=HTMLResponse)
async def zusatzbeleg_einstellungen_speichern(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    form = await request.form()
    werte, fehler = zb.einstellungen_pruefen(form)
    if fehler:
        db = get_db()
        try:
            nr = zb.naechste_beleg_nr(db)
        finally:
            db.close()
        return HTMLResponse(_zusatz_einstellungen_seite(werte, fehler=fehler, naechste_nr=nr), status_code=400)
    zb.einstellungen_speichern(werte)
    return RedirectResponse("/einstellungen/zusatzbeleg?ok=1", status_code=303)


@app.post("/einstellungen/zusatzbeleg/scharf")
def zusatzbeleg_scharf_schalten(request: Request):
    """Echtbetrieb für alle Reisen, Pflicht nur für Belege, die ab jetzt neu angelegt werden."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)
    zb.scharf_schalten()
    return RedirectResponse("/einstellungen/zusatzbeleg?ok=scharf", status_code=303)


# ═══════════════════════════════════════════════════════════════════════════
# v3.82: Erklärung des Reisenden (digitale Unterschrift) und Freigabe (Vier-Augen-Prinzip)
# ═══════════════════════════════════════════════════════════════════════════
def _erk_fett(t: str) -> str:
    """**fett** im Wortlaut -> <b>fett</b> (nach dem Escapen)."""
    return re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", _bw_e(t))


def _erk_badge(zustand: str, zweite: bool = True) -> str:
    farben = {"offen": "#fee2e2:#991b1b", "zurueck": "#ffedd5:#9a3412", "unterschrieben": "#dbeafe:#1e40af",
              "freigegeben": "#dcfce7:#166534", "verzichtet": "#f1f5f9:#475569",
              "ungueltig": "#fee2e2:#991b1b", "freigabe_ungueltig": "#fee2e2:#991b1b"}
    bg, fg = farben.get(zustand, "#f1f5f9:#475569").split(":")
    text = erkl.zustand_text(zustand, zweite)
    return (f'<span style="font-size:11px;background:{bg};color:{fg};padding:2px 8px;border-radius:10px;'
            f'white-space:nowrap">{_bw_e(text)}</span>')


def _erk_zusammenfassung(roh: dict) -> str:
    """Was der Reisende mit seiner Unterschrift bestätigt – kurz und lesbar."""
    sm = erkl.summen(roh)
    kosten = ", ".join(bw.betrag_text(v, w) for w, v in sm["kosten"].items()) or "–"
    zeilen = ""
    for b in roh["belege"]:
        betrag = "Zusatzbeleg" if b["art"] == "Bewirtungsbeleg" else (bw.betrag_text(b["betrag"], b["waehrung"]) if b["betrag"] is not None else "–")
        zeilen += (f'<tr><td>#{b["id"]}</td><td>{_bw_e(b["art"])}</td><td>{_bw_e(b["anbieter"] or "–")}</td>'
                   f'<td>{bw.datum_de(b["datum"])}</td><td style="text-align:right">{_bw_e(betrag)}</td></tr>')
    tabelle = (f'<div class="table-wrap"><table style="font-size:12px"><thead><tr><th>Nr.</th><th>Art</th><th>Anbieter</th><th>Datum</th>'
               f'<th style="text-align:right">Betrag</th></tr></thead><tbody>{zeilen}</tbody></table></div>') if zeilen else ""
    return (f'<div class="bw-box"><dl class="bw-dl">'
            f'<dt>Belege</dt><dd><b>{sm["belege"]}</b> (Summe je Währung: {_bw_e(kosten)})</dd>'
            f'<dt>Zusatzbelege</dt><dd><b>{sm["zusatz"]}</b> unterschriebene Zusatzbelege zur Verpflegung</dd>'
            f'<dt>Reisetage</dt><dd><b>{len(roh["tage"])}</b> Tage mit deinen Zeiten und Mahlzeiten</dd>'
            f'<dt>Kilometer</dt><dd><b>{_bw_e(str(sm["km"]).replace(".", ","))} km</b> mit dem Privatwagen</dd>'
            f'<dt>Verpflegung</dt><dd>{bw.betrag_text(sm["vma"])} (Verpflegungsmehraufwand und Trennungspauschale)</dd></dl>'
            f'{tabelle}</div>')


def _erk_portal_karte(token: str, info: dict) -> str:
    """Karte auf der Portal-Startseite: Stand der Erklärung. Ein Fehler hier darf das Portal nie verhindern."""
    try:
        db = get_db()
        try:
            cfg = erkl.einstellungen_laden(db)
            if not erkl.reise_aktiv(db, cfg, info["reise_code"]):
                return ""
            s = erkl.status_ermitteln(db, info["reise_code"], info["kuerzel"], cfg)
            hind = erkl.hindernisse_unterschreiben(db, info["reise_code"], info["kuerzel"], cfg)
        finally:
            db.close()
    except Exception:
        return ""
    z = s["zustand"]
    if z in (erkl.ST_UNTERSCHRIEBEN, erkl.ST_FREIGEGEBEN, "freigabe_ungueltig") or z == erkl.ST_VERZICHTET:
        pdf = (f' · <a href="/portal/{token}/erklaerung/pdf" target="_blank">PDF ansehen</a>'
               if z != erkl.ST_VERZICHTET else "")
        return (f'<div class="alert alert-ok" style="margin:0 0 12px 0;font-size:13px"><b>✍ Abrechnung abgegeben:</b> '
                f'{_bw_e(erkl.zustand_text(z if z != "freigabe_ungueltig" else erkl.ST_UNTERSCHRIEBEN, s["zweite"]))}{pdf}</div>')
    if hind and z == erkl.ST_OFFEN:
        return (f'<div class="alert" style="margin:0 0 12px 0;font-size:13px;background:#f8fafc;border:1px solid var(--border)">'
                f'<b>✍ Abrechnung abgeben</b> – möglich, sobald deine Reise beendet und alle Zusatzbelege ausgefüllt sind.</div>')
    titel = {"zurueck": "Abrechnung zurückgeschickt – bitte prüfen und neu unterschreiben",
             "ungueltig": "Nach deiner Unterschrift wurde etwas geändert – bitte erneut unterschreiben"}.get(
        z, "Abrechnung abgeben und unterschreiben")
    return (f'<a href="/portal/{token}/erklaerung" class="alert alert-warn" style="display:block;margin:0 0 12px 0;'
            f'text-decoration:none;font-size:13px"><b>✍ {_bw_e(titel)}</b><br>'
            f'Zum Schluss bestätigst du deine Angaben und unterschreibst am Bildschirm. Das dauert etwa drei Minuten. Jetzt öffnen →</a>')


def _erk_portal_seite(token: str, info: dict, fehler: str = "", name_wert: str = "", ok: bool = False) -> str:
    db = get_db()
    try:
        cfg = erkl.einstellungen_laden(db)
        rc, ku = info["reise_code"], info["kuerzel"]
        if not erkl.reise_aktiv(db, cfg, rc):
            return ('<div class="card"><div class="card-body"><p>Für diese Reise ist keine Abrechnungs-Erklärung vorgesehen.</p>'
                    f'<a href="/portal/{token}" class="btn btn-secondary">← Zurück</a></div></div>')
        s = erkl.status_ermitteln(db, rc, ku, cfg, vermerken=True)
        hind = erkl.hindernisse_unterschreiben(db, rc, ku, cfg)
        code_an = erkl.code_offen(s)
    finally:
        db.close()
    z, row, roh = s["zustand"], s["row"] or {}, s["roh"]
    kopf = (f'<h1 class="page-title" style="margin:0 0 4px 0">✍ Abrechnung abgeben</h1>'
            f'<p style="font-size:13px;color:var(--muted);margin:0 0 12px 0">Reise <b>{_bw_e(rc)}</b> – {_bw_e(info["titel"])}</p>')
    fehler_html = f'<div class="alert alert-err" style="margin-bottom:14px">{_bw_e(fehler)}</div>' if fehler else ""
    zurueck = f'<a href="/portal/{token}" class="btn btn-secondary" style="width:100%;display:block;text-align:center;margin-top:10px">← Zurück zur Reise</a>'
    # Schon erledigt
    if z in (erkl.ST_UNTERSCHRIEBEN, erkl.ST_FREIGEGEBEN, "freigabe_ungueltig", erkl.ST_VERZICHTET):
        if z == erkl.ST_VERZICHTET:
            return (f'<div class="card"><div class="card-body">{kopf}{fehler_html}<div class="alert alert-ok">Für dich entfällt die Erklärung '
                    f'({_bw_e(row.get("ausnahme_grund") or "")}).</div>{zurueck}</div></div>')
        frei = (f'<p style="margin:8px 0 0 0">✓ Freigegeben von <b>{_bw_e(row.get("freigabe_name") or "–")}</b> am {_bw_e(bw.lokal_text(row.get("freigabe_am")))}.</p>'
                if z == erkl.ST_FREIGEGEBEN else
                ('<p style="margin:8px 0 0 0">Als Nächstes prüft ein Kollege deine Abrechnung und gibt sie frei.</p>' if s["zweite"] else ""))
        ok_html = '<div class="alert alert-ok" style="margin-bottom:12px"><b>Danke, deine Erklärung ist gespeichert.</b> Eine Kopie als PDF kommt per Mail.</div>' if ok else ""
        return (f'<div class="card"><div class="card-body">{kopf}{fehler_html}{ok_html}'
                f'<div class="alert alert-ok"><b>✓ Unterschrieben</b> von {_bw_e(row.get("unterschrieben_name") or "")} am '
                f'{_bw_e(bw.lokal_text(row.get("unterschrieben_am")))}.{frei}</div>'
                f'<a href="/portal/{token}/erklaerung/pdf" target="_blank" class="btn btn-primary" '
                f'style="width:100%;display:block;text-align:center">📄 Erklärung als PDF</a>{zurueck}</div></div>')
    # Noch nicht möglich
    if hind:
        zusatz_link = (f'<a href="/portal/{token}/zusatz" class="btn btn-primary" style="width:100%;display:block;text-align:center;margin-top:10px">'
                       f'Zusatzbelege ausfüllen</a>') if any("Zusatzbeleg" in h for h in hind) else ""
        return (f'<div class="card"><div class="card-body">{kopf}{fehler_html}<div class="alert alert-warn">'
                + "<br>".join(_bw_e(h) for h in hind) + f'</div>{zusatz_link}{zurueck}</div></div>')
    # Hinweise zum Stand
    hinweis = ""
    if z == erkl.ST_ZURUECK:
        hinweis = (f'<div class="alert alert-warn" style="margin-bottom:12px"><b>Zurückgeschickt von {_bw_e(row.get("zurueck_von") or "–")}:</b><br>'
                   f'{_bw_e(row.get("zurueck_grund") or "")}<br><span style="font-size:12px">Bitte Angaben korrigieren bzw. Belege nachreichen, '
                   f'dann hier neu unterschreiben.</span></div>')
    elif z == "ungueltig":
        hinweis = ('<div class="alert alert-warn" style="margin-bottom:12px"><b>Seit deiner Unterschrift hat sich etwas geändert:</b><ul style="margin:6px 0 0 18px">'
                   + "".join(f"<li>{_bw_e(a)}</li>" for a in s["aenderungen"]) + '</ul>Bitte kurz prüfen und neu unterschreiben.</div>')
    code_hinweis = (f'<div class="alert alert-ok" style="margin-bottom:12px">Du hast schon einen Code angefordert (an {_bw_e(code_an)}). '
                    f'<a href="/portal/{token}/erklaerung/code"><b>Code jetzt eingeben →</b></a></div>') if code_an else ""
    mit_code = erkl.mail_code_an(cfg)
    test_hinweis = ('' if erkl.echtbetrieb(cfg) else
                    '<div class="alert alert-warn" style="margin-bottom:12px;font-size:12px">Testbetrieb: Mails (auch der Code) gehen an die Test-Adresse, nicht an dich.</div>')
    haken = "".join(f'<label class="bw-opt"><input type="checkbox" name="haken" value="{k}" required> {_erk_fett(t)}</label>' for k, t in erkl.HAKEN)
    knopf = "Weiter: Code per Mail anfordern" if mit_code else "✓ Verbindlich unterschreiben"
    form = f"""
      <form method="post" action="/portal/{token}/erklaerung/unterschreiben" id="bw_best_form">
        <h3 style="font-size:14px;margin:18px 0 6px 0">Meine Erklärung</h3>
        {haken}
        <div class="form-group" style="margin-top:10px"><label style="font-size:12px">Vollständiger Name als Bestätigung <span class="required">*</span></label>
          <input type="text" name="name_eingabe" value="{_bw_e(name_wert or info["klarname"])}" autocomplete="off" placeholder="{_bw_e(info["klarname"])}"></div>
        <div class="form-group"><label style="font-size:12px">Unterschrift (mit Finger oder Maus im Feld zeichnen) <span class="required">*</span></label>
          <canvas id="bw_sig" class="bw-sig" width="600" height="200" data-pflicht="1"></canvas>
          <div id="bw_sig_fehler" class="alert alert-err" style="display:none;margin:6px 0">Bitte im Feld unterschreiben.</div>
          <button type="button" id="bw_sig_clear" class="btn btn-secondary btn-sm" style="margin:6px 0 4px 0;width:auto">Unterschrift löschen</button>
          <input type="hidden" name="signatur" id="bw_sig_data"></div>
        <p style="font-size:12px;color:var(--muted);margin:12px 0">{_bw_e(erkl.HINWEIS_SIGNATUR)}{" Zum Schluss bekommst du einen Code per Mail." if mit_code else ""}</p>
        <button type="submit" class="btn btn-success" style="width:100%">{knopf}</button>
      </form>{_BW_SIG_JS}"""
    return (f'<div class="card"><div class="card-body">{kopf}{fehler_html}{hinweis}{code_hinweis}{test_hinweis}'
            f'<p style="font-size:13px;margin:0 0 6px 0">Bitte kontrolliere, was du abgibst:</p>{_erk_zusammenfassung(roh)}'
            f'<p style="font-size:12px;color:var(--muted);margin:8px 0 0 0">Stimmt etwas nicht? Dann <a href="/portal/{token}">zurück zur Reise</a>, '
            f'ändern oder Beleg hochladen und danach hier unterschreiben.</p>{form}{zurueck}</div></div>')


def _erk_code_seite(token: str, info: dict, fehler: str = "") -> str:
    db = get_db()
    try:
        cfg = erkl.einstellungen_laden(db)
        s = erkl.status_ermitteln(db, info["reise_code"], info["kuerzel"], cfg)
        an = erkl.code_offen(s)
    finally:
        db.close()
    fehler_html = f'<div class="alert alert-err" style="margin-bottom:14px">{_bw_e(fehler)}</div>' if fehler else ""
    if not an:
        return (f'<div class="card"><div class="card-body"><h1 class="page-title" style="margin:0 0 12px 0">✍ Code eingeben</h1>{fehler_html}'
                f'<div class="alert alert-warn">Es läuft keine Unterschrift mehr (Code abgelaufen oder zu oft falsch eingegeben). '
                f'Bitte unterschreibe noch einmal, du bekommst einen neuen Code.</div>'
                f'<a href="/portal/{token}/erklaerung" class="btn btn-primary" style="width:100%;display:block;text-align:center">Neu unterschreiben</a></div></div>')
    test = ('' if erkl.echtbetrieb(cfg) else '<div class="alert alert-warn" style="margin-bottom:12px;font-size:12px">Testbetrieb: Der Code liegt in der Test-Mailbox, nicht bei dir.</div>')
    return (f'<div class="card"><div class="card-body"><h1 class="page-title" style="margin:0 0 12px 0">✍ Code eingeben</h1>{fehler_html}{test}'
            f'<p style="font-size:14px;margin:0 0 12px 0">Wir haben dir einen 6-stelligen Code an <b>{_bw_e(an)}</b> geschickt. '
            f'Er gilt {erkl.CODE_GUELTIG_MINUTEN} Minuten.</p>'
            f'<form method="post" action="/portal/{token}/erklaerung/code">'
            f'<div class="form-group"><label style="font-size:12px">Code aus der Mail</label>'
            f'<input type="text" name="code" inputmode="numeric" autocomplete="one-time-code" maxlength="10" required autofocus '
            f'style="font-size:22px;letter-spacing:6px;text-align:center"></div>'
            f'<button type="submit" class="btn btn-success" style="width:100%">✓ Bestätigen und verbindlich unterschreiben</button></form>'
            f'<a href="/portal/{token}/erklaerung" class="btn btn-secondary" style="width:100%;display:block;text-align:center;margin-top:10px">'
            f'Neuen Code anfordern</a></div></div>')


@app.get("/portal/{token}/erklaerung", response_class=HTMLResponse)
def portal_erklaerung(token: str, ok: int = 0):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    return HTMLResponse(portal_shell("Abrechnung abgeben", f"{_BW_CSS}{_erk_portal_seite(token, info, ok=bool(ok))}"))


@app.post("/portal/{token}/erklaerung/unterschreiben")
async def portal_erklaerung_unterschreiben(token: str, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    form = await request.form()
    name_eingabe = (form.get("name_eingabe") or "").strip()
    db = get_db()
    try:
        try:
            erg = erkl.unterschrift_starten(db, info["reise_code"], info["kuerzel"], form.getlist("haken"), name_eingabe,
                                            form.get("signatur") or None, _bw_client_ip(request), request.headers.get("user-agent", ""))
        except ValueError as e:
            db.rollback()
            return HTMLResponse(portal_shell("Abrechnung abgeben",
                f"{_BW_CSS}{_erk_portal_seite(token, info, fehler=str(e), name_wert=name_eingabe)}"), status_code=400)
    except Exception as e:
        try: db.rollback()
        except Exception: pass
        return HTMLResponse(portal_shell("Fehler",
            '<div class="card"><div class="card-body"><p>Die Unterschrift konnte nicht gespeichert werden. Es wurde nichts verändert. '
            'Bitte versuch es gleich noch einmal oder melde dich beim Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{_bw_e(e)}</p>'
            f'<a href="/portal/{token}/erklaerung" class="btn btn-secondary">← Zurück</a></div></div>'), status_code=500)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/erklaerung/code" if erg["stufe"] == "code" else f"/portal/{token}/erklaerung?ok=1", status_code=303)


@app.get("/portal/{token}/erklaerung/code", response_class=HTMLResponse)
def portal_erklaerung_code(token: str):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    return HTMLResponse(portal_shell("Code eingeben", _erk_code_seite(token, info)))


@app.post("/portal/{token}/erklaerung/code")
async def portal_erklaerung_code_pruefen(token: str, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    form = await request.form()
    db = get_db()
    try:
        try:
            erkl.unterschrift_bestaetigen(db, info["reise_code"], info["kuerzel"], form.get("code") or "",
                                          _bw_client_ip(request), request.headers.get("user-agent", ""))
        except ValueError as e:
            db.rollback()
            return HTMLResponse(portal_shell("Code eingeben", _erk_code_seite(token, info, str(e))), status_code=400)
    except Exception as e:
        try: db.rollback()
        except Exception: pass
        return HTMLResponse(portal_shell("Fehler",
            '<div class="card"><div class="card-body"><p>Die Unterschrift konnte nicht gespeichert werden. Es wurde nichts verändert. '
            'Bitte versuch es gleich noch einmal oder melde dich beim Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{_bw_e(e)}</p>'
            f'<a href="/portal/{token}/erklaerung/code" class="btn btn-secondary">← Zurück</a></div></div>'), status_code=500)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/erklaerung?ok=1", status_code=303)


def _erk_pdf_antwort(rcode: str, kuerzel: str):
    from fastapi.responses import Response
    db = get_db()
    try:
        cfg = erkl.einstellungen_laden(db)
        s = erkl.status_ermitteln(db, rcode, kuerzel, cfg)
        row = s["row"] or {}
        if not row.get("unterschrieben_am") or s["zustand"] not in (erkl.ST_UNTERSCHRIEBEN, erkl.ST_FREIGEGEBEN, "freigabe_ungueltig"):
            return HTMLResponse(portal_shell("Nicht gefunden", '<div class="card"><div class="card-body"><p>Es liegt keine gültige unterschriebene Erklärung vor.</p></div></div>'), status_code=404)
        daten = erkl.pdf_bauen(db, rcode, kuerzel)
    finally:
        db.close()
    return Response(content=daten, media_type="application/pdf",
                    headers={"Content-Disposition": f'inline; filename="{erkl.pdf_name(rcode, kuerzel)}"'})


@app.get("/portal/{token}/erklaerung/pdf")
def portal_erklaerung_pdf(token: str):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    return _erk_pdf_antwort(info["reise_code"], info["kuerzel"])


# ── Prüfer (Organisator): Karte auf der Reise-Seite, Freigabe, Rückgabe, Ausnahme ──
def _erk_nur_org():
    return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren.</div>'), status_code=403)


def _erk_fehlerseite(rcode: str, text: str, status: int = 400):
    return HTMLResponse(shell("Nicht möglich", f'<div class="alert alert-err">{_bw_e(text)}</div>'
                              f'<a href="/reise/{_bw_e(rcode)}#erklaerung" class="btn btn-secondary">← Zurück zur Reise</a>', "reisen"),
                        status_code=status)


def _erk_karte_fuer_reise(rcode: str, request: Request, ok_text: str = "") -> str:
    try:
        db = get_db()
        try:
            cfg = erkl.einstellungen_laden(db)
            if not erkl.reise_aktiv(db, cfg, rcode):
                return ""
            personen = zb._reisende(db, rcode)
            stand = [(p, erkl.status_ermitteln(db, rcode, p["kuerzel"], cfg, vermerken=True)) for p in personen]
            prot = erkl.protokoll_laden(db, rcode)
        finally:
            db.close()
    except Exception:
        return ""
    ich = request.session.get("kuerzel") or ""
    echt = erkl.echtbetrieb(cfg)
    zweite = erkl.zweite_pruefung(cfg)
    modus = ('<span style="margin-left:8px;font-size:11px;background:#dcfce7;color:#166534;padding:2px 8px;border-radius:10px">Echtbetrieb</span>' if echt else
             '<span style="margin-left:8px;font-size:11px;background:#fef3c7;color:#92400e;padding:2px 8px;border-radius:10px">'
             'Testbetrieb: Mails gehen an die Test-Adresse</span>')
    zeilen = ""
    for p, s in stand:
        z, row, k = s["zustand"], s["row"] or {}, p["kuerzel"]
        basis = f"/reise/{_bw_e(rcode)}/erklaerung/{_bw_e(k)}"
        teile = []
        if s["aenderungen"]:
            teile.append('<div style="font-size:12px;color:#991b1b;margin-top:4px">Geändert seit der '
                         + ("Unterschrift" if z == "ungueltig" else "Freigabe") + ": " + _bw_e("; ".join(s["aenderungen"])) + "</div>")
        if row.get("unterschrieben_am") and z in (erkl.ST_UNTERSCHRIEBEN, erkl.ST_FREIGEGEBEN, "freigabe_ungueltig"):
            teile.append(f'<div style="font-size:12px;color:var(--muted);margin-top:4px">Unterschrieben {_bw_e(bw.lokal_text(row["unterschrieben_am"]))} · '
                         f'{_bw_e(row.get("verfahren") or "")} · <a href="{basis}/pdf" target="_blank">PDF ansehen</a></div>')
        if z == erkl.ST_FREIGEGEBEN:
            teile.append(f'<div style="font-size:12px;color:var(--muted);margin-top:2px">Freigegeben von {_bw_e(row.get("freigabe_name") or "–")} '
                         f'{_bw_e(bw.lokal_text(row.get("freigabe_am")))}{(" · Vermerk: " + _bw_e(row["freigabe_vermerk"])) if row.get("freigabe_vermerk") else ""}</div>')
        if z == erkl.ST_ZURUECK:
            teile.append(f'<div style="font-size:12px;color:#9a3412;margin-top:4px">Zurückgeschickt von {_bw_e(row.get("zurueck_von") or "–")}: {_bw_e(row.get("zurueck_grund") or "")}</div>')
        if z == erkl.ST_VERZICHTET:
            teile.append(f'<div style="font-size:12px;color:var(--muted);margin-top:4px">Ausnahme von {_bw_e(row.get("ausnahme_von") or "–")}: {_bw_e(row.get("ausnahme_grund") or "")}</div>')
        aktionen = ""
        if z in (erkl.ST_UNTERSCHRIEBEN, "freigabe_ungueltig"):
            offene_b = [b["id"] for b in s["roh"]["belege"] if not b["geprueft"]]
            if zweite and ich == k:
                aktionen += '<div class="alert alert-warn" style="font-size:12px;margin:8px 0 0 0">Du bist selbst der Reisende. Die Freigabe muss ein anderer Organisator machen.</div>'
            elif offene_b:
                aktionen += ('<div class="alert alert-warn" style="font-size:12px;margin:8px 0 0 0">Freigabe erst möglich, wenn alle Belege geprüft sind (offen: '
                             + _bw_e(", ".join(f"#{i}" for i in offene_b)) + ').</div>')
            else:
                aktionen += (f'<form method="post" action="{basis}/freigeben" class="bw-box">'
                             f'<label class="bw-opt"><input type="checkbox" name="haken" value="1" required> {_bw_e(erkl.FREIGABE_TEXT)}</label>'
                             f'<input type="text" name="vermerk" maxlength="500" placeholder="Vermerk (optional)" style="margin:6px 0;width:100%">'
                             f'<button class="btn btn-success btn-sm" type="submit">✓ Freigeben</button></form>')
        if z in (erkl.ST_UNTERSCHRIEBEN, erkl.ST_FREIGEGEBEN, "ungueltig", "freigabe_ungueltig"):
            aktionen += (f'<form method="post" action="{basis}/zurueck" style="display:flex;gap:6px;margin-top:8px;flex-wrap:wrap">'
                         f'<input type="text" name="grund" required minlength="5" maxlength="500" placeholder="Grund für die Rückgabe (Pflicht)" style="flex:1;min-width:200px;font-size:12px">'
                         f'<button class="btn btn-secondary btn-sm" type="submit">↩ Zurückschicken</button></form>')
        if z in (erkl.ST_OFFEN, erkl.ST_ZURUECK, "ungueltig"):
            aktionen += (f'<form method="post" action="{basis}/ausnahme" style="display:flex;gap:6px;margin-top:8px;flex-wrap:wrap">'
                         f'<input type="text" name="grund" required minlength="5" maxlength="300" placeholder="Ausnahme: Erklärung entfällt, weil … (Pflicht)" style="flex:1;min-width:200px;font-size:12px">'
                         f'<button class="btn btn-secondary btn-sm" type="submit">Erklärung entfällt</button></form>')
        if z == erkl.ST_VERZICHTET:
            aktionen += (f'<form method="post" action="{basis}/ausnahme" style="margin-top:8px"><input type="hidden" name="aufheben" value="1">'
                         f'<button class="btn btn-secondary btn-sm" type="submit">Ausnahme aufheben</button></form>')
        zeilen += (f'<div style="padding:12px 0;border-top:1px solid var(--border)"><div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">'
                   f'<b>{_bw_e(p["klarname"])}</b> {_erk_badge(z, zweite)}</div>{"".join(teile)}{aktionen}</div>')
    protokoll_html = ""
    if prot:
        pz = "".join(f'<tr><td style="white-space:nowrap">{_bw_e(_zb_zeit(x["zeit"]))}</td><td>{_bw_e(x["kuerzel"] or "–")}</td><td>{_bw_e(x["ereignis"])}</td>'
                      f'<td>{_bw_e(x["akteur"])}</td><td style="font-size:12px">{_bw_e(x["details"])}</td></tr>' for x in prot)
        protokoll_html = (f'<details style="margin-top:10px"><summary style="cursor:pointer;font-size:13px">Protokoll ({len(prot)} Einträge)</summary>'
                          f'<div class="table-wrap"><table style="font-size:12px"><thead><tr><th>Zeit</th><th>Reisender</th><th>Ereignis</th><th>Wer</th><th>Einzelheiten</th></tr></thead>'
                          f'<tbody>{pz}</tbody></table></div></details>')
    offen_n = len([1 for _, s in stand if s["zustand"] in (erkl.ST_OFFEN, erkl.ST_ZURUECK, "ungueltig")])
    senden = (f'<form method="post" action="/reise/{_bw_e(rcode)}/erklaerung/senden" style="margin-top:10px">'
              f'<button class="btn btn-secondary btn-sm" type="submit">✉ Jetzt zur Abgabe auffordern ({offen_n})</button></form>') if offen_n else ""
    ok_html = f'<div class="alert alert-ok" style="margin:0 0 10px 0">{_bw_e(ok_text)}</div>' if ok_text else ""
    sperre = erkl.sperrtext(erkl.offene_fuer_reise(rcode))
    sperre_html = f'<div class="alert alert-warn" style="margin:0 0 6px 0;font-size:13px">{_bw_e(sperre)}</div>' if sperre else \
        '<div class="alert alert-ok" style="margin:0 0 6px 0;font-size:13px">✓ Erklärung und Freigabe liegen für alle Reisenden vor.</div>'
    return f"""{_BW_CSS}<div class="card" id="erklaerung" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">✍ Erklärung des Reisenden und Freigabe{modus}</span></div>
      <div class="card-body">{ok_html}{sperre_html}{zeilen}{senden}{protokoll_html}
        <div style="margin-top:10px"><a href="/einstellungen/erklaerung" style="font-size:12px">Einstellungen</a></div>
      </div></div>"""


@app.post("/reise/{code}/erklaerung/senden", response_class=HTMLResponse)
def reise_erklaerung_senden(code: str, request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    rcode = code.upper()
    erg = erkl.lauf(rcode, sofort=True)
    zeilen = "".join(f"<li>an {_bw_e(m['an'])}</li>" for m in erg["mails"])
    fehler = "".join(f"<li>{_bw_e(f)}</li>" for f in erg["fehler"])
    inhalt = (f'<h1 class="page-title">✉ Abrechnung anfordern {_bw_e(rcode)}</h1>'
              + (f'<div class="alert alert-ok"><b>{erg["gesendet"]} Mail{"s" if erg["gesendet"] != 1 else ""} gesendet.</b>'
                 f'<ul style="margin:6px 0 0 18px">{zeilen}</ul></div>' if erg["gesendet"] else
                 '<div class="alert alert-warn">Es wurde keine Mail gesendet (nichts offen, Zusatzbelege fehlen noch oder die Funktion ist für diese Reise nicht aktiv).</div>')
              + (f'<div class="alert alert-err"><b>Fehler:</b><ul style="margin:6px 0 0 18px">{fehler}</ul></div>' if fehler else "")
              + f'<a href="/reise/{_bw_e(rcode)}#erklaerung" class="btn btn-primary">← Zurück zur Reise</a>')
    return HTMLResponse(shell("Abrechnung anfordern", inhalt, "reisen"), status_code=502 if erg["fehler"] and not erg["gesendet"] else 200)


def _erk_pruefer(request: Request) -> tuple:
    kuerzel = request.session.get("kuerzel") or "?"
    db = get_db()
    try:
        cur = db.cursor()
        cur.execute(f"SELECT klarname FROM mitarbeiter WHERE kuerzel={ph()}", (kuerzel,))
        r = cur.fetchone(); cur.close()
    finally:
        db.close()
    name = (r[0] if isinstance(r, tuple) else r["klarname"]) if r else kuerzel
    return kuerzel, name


@app.post("/reise/{code}/erklaerung/{kuerzel}/freigeben")
async def reise_erklaerung_freigeben(code: str, kuerzel: str, request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    rcode = code.upper()
    form = await request.form()
    pk, pn = _erk_pruefer(request)
    db = get_db()
    try:
        try:
            s = erkl.status_ermitteln(db, rcode, kuerzel)
            offene_b = [b["id"] for b in s["roh"]["belege"] if not b["geprueft"]]
            erkl.freigeben(db, rcode, kuerzel, pk, pn, bool(form.get("haken")), form.get("vermerk") or "", offene_b, _bw_client_ip(request))
        except ValueError as e:
            db.rollback()
            return _erk_fehlerseite(rcode, str(e))
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}#erklaerung", status_code=303)


@app.post("/reise/{code}/erklaerung/{kuerzel}/zurueck")
async def reise_erklaerung_zurueck(code: str, kuerzel: str, request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    rcode = code.upper()
    form = await request.form()
    pk, pn = _erk_pruefer(request)
    db = get_db()
    try:
        try:
            erkl.zurueckgeben(db, rcode, kuerzel, pk, pn, form.get("grund") or "", _bw_client_ip(request))
        except ValueError as e:
            db.rollback()
            return _erk_fehlerseite(rcode, str(e))
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}#erklaerung", status_code=303)


@app.post("/reise/{code}/erklaerung/{kuerzel}/ausnahme")
async def reise_erklaerung_ausnahme(code: str, kuerzel: str, request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    rcode = code.upper()
    form = await request.form()
    pk, pn = _erk_pruefer(request)
    db = get_db()
    try:
        try:
            erkl.ausnahme_setzen(db, rcode, kuerzel, form.get("grund") or "", pn, aufheben=bool(form.get("aufheben")), ip=_bw_client_ip(request))
        except ValueError as e:
            db.rollback()
            return _erk_fehlerseite(rcode, str(e))
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}#erklaerung", status_code=303)


@app.get("/reise/{code}/erklaerung/{kuerzel}/pdf")
def reise_erklaerung_pdf(code: str, kuerzel: str, request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    return _erk_pdf_antwort(code.upper(), kuerzel)


# ── v3.88: Einwilligung, Quittung Barauszahlung, Gegenzeichnung Projektleiter, Tablet (eigenes Modul) ──
from types import SimpleNamespace as _NS
unterschr.registrieren(app, _NS(shell=shell, portal_shell=portal_shell, css=_BW_CSS, sig_js=_BW_SIG_JS,
                                client_ip=_bw_client_ip, ist_organisator=ist_organisator))


def _erk_einstellungen_seite(cfg: dict, ok: str = "", fehler: list | None = None, test_adresse: str = "") -> str:
    fehler_html = ('<div class="alert alert-err" style="margin-bottom:14px"><b>Bitte prüfen:</b><ul style="margin:6px 0 0 18px">'
                   + "".join(f"<li>{_bw_e(f)}</li>" for f in fehler) + "</ul></div>") if fehler else ""
    ok_html = ('<div class="alert alert-ok" style="margin-bottom:14px">' +
               ("Scharf geschaltet: Echtbetrieb für alle Reisen mit Rückkehr ab %s." % _bw_e(bw.datum_de(cfg.get(erkl.S_AB, ""))) if ok == "scharf"
                else "Gespeichert.") + '</div>') if ok else ""
    echt = cfg.get(erkl.S_ECHT) == "1"
    zw = cfg.get(erkl.S_ZWEITE, "1") == "1"
    cd = cfg.get(erkl.S_CODE, "1") == "1"
    inhalt = f"""<h1 class="page-title">✍ Erklärung und Freigabe</h1>
    {ok_html}{fehler_html}
    <div class="card"><div class="card-body">
      <p style="font-size:13px;margin:0 0 14px 0">Nach dem Reiseende bestätigt jeder Reisende seine Abrechnung mit gezeichneter Unterschrift
        (und Mail-Code). Danach prüft ein anderer Organisator und gibt frei. Erst dann darf die Reise an Habel gehen.
        Ändert sich danach etwas an den Angaben, werden Unterschrift bzw. Freigabe ungültig.</p>
      <form method="post" action="/einstellungen/erklaerung/speichern">
        <div class="form-group"><label>Gilt für diese Reisen</label>
          <input type="text" name="{erkl.S_REISEN}" value="{_bw_e(cfg.get(erkl.S_REISEN, ""))}" style="max-width:360px" placeholder="26-030">
          <div class="form-hint">Reisecodes mit Komma getrennt (z. B. 26-030, 26-031). Alle Reisen: * (Stern). Leer = aus.</div></div>
        <div class="form-group"><label>Gilt für Reisen mit Rückkehr ab</label>
          <input type="date" name="{erkl.S_AB}" value="{_bw_e(cfg.get(erkl.S_AB, ""))}" style="max-width:200px">
          <div class="form-hint">Ältere Reisen bleiben unberührt. Leer = alle Reisen aus der Liste oben.</div></div>
        <div class="form-group"><label>Betrieb</label>
          <label class="bw-opt"><input type="radio" name="{erkl.S_ECHT}" value="0"{"" if echt else " checked"}>
            Testbetrieb: alle Mails gehen an die Test-Adresse (nicht an die Reisenden); Unterschrift ist jederzeit möglich</label>
          <label class="bw-opt"><input type="radio" name="{erkl.S_ECHT}" value="1"{" checked" if echt else ""}>
            Echtbetrieb: Mails gehen an die Reisenden; Unterschrift erst nach Reiseende</label></div>
        <div class="form-group"><label>Test-Adresse</label>
          <input type="email" name="{erkl.S_TESTMAIL}" value="{_bw_e(cfg.get(erkl.S_TESTMAIL, ""))}" style="max-width:360px" placeholder="{_bw_e(test_adresse or "E-Mail-Adresse")}">
          <div class="form-hint">Leer = die Test-Adresse der Zusatzbelege{(" (jetzt: " + _bw_e(test_adresse) + ")") if test_adresse else " (nicht gefunden – bitte hier eintragen)"}.</div></div>
        <div class="form-group"><label>Zweite Prüfung (Vier-Augen-Prinzip)</label>
          <label class="bw-opt"><input type="radio" name="{erkl.S_ZWEITE}" value="1"{" checked" if zw else ""}>
            Ja: ein anderer Organisator gibt die Abrechnung frei (empfohlen)</label>
          <label class="bw-opt"><input type="radio" name="{erkl.S_ZWEITE}" value="0"{"" if zw else " checked"}>
            Nein: die Unterschrift des Reisenden genügt</label></div>
        <div class="form-group"><label>Nachweis der Unterschrift</label>
          <label class="bw-opt"><input type="radio" name="{erkl.S_CODE}" value="1"{" checked" if cd else ""}>
            Gezeichnete Unterschrift und Code per Mail (empfohlen)</label>
          <label class="bw-opt"><input type="radio" name="{erkl.S_CODE}" value="0"{"" if cd else " checked"}>
            Nur gezeichnete Unterschrift</label></div>
        <button class="btn btn-primary" type="submit">Speichern</button>
        <a href="/einstellungen" class="btn btn-secondary">Zurück</a>
      </form>
      <hr style="margin:20px 0;border:none;border-top:1px solid var(--border)">
      <form method="post" action="/einstellungen/erklaerung/scharf"
            onsubmit="return confirm('Jetzt scharf schalten? Ab sofort gilt die Erklärung für alle Reisen, die ab heute zurückkehren, und die Mails gehen an die Reisenden.');">
        <b>Scharf schalten</b>
        <p style="font-size:12px;color:var(--muted);margin:4px 0 8px 0">Setzt auf einmal: alle Reisen, Echtbetrieb (Mails an die Reisenden) und den Stichtag auf heute
          (Reisen, die vorher zurückgekehrt sind, bleiben unberührt). Test-Adresse und die beiden Schalter oben bleiben unverändert.</p>
        <button class="btn btn-primary" type="submit">Jetzt scharf schalten</button>
      </form></div></div>"""
    return shell("Erklärung und Freigabe", f"{_BW_CSS}{inhalt}", "einstellungen")


@app.get("/einstellungen/erklaerung", response_class=HTMLResponse)
def erklaerung_einstellungen(request: Request, ok: str = ""):
    if not ist_organisator(request):
        return _erk_nur_org()
    db = get_db()
    try:
        cfg = erkl.einstellungen_laden(db)
        test_adresse = erkl.test_empfaenger(db, cfg)
    finally:
        db.close()
    return HTMLResponse(_erk_einstellungen_seite(cfg, ok=ok, test_adresse=test_adresse))


@app.post("/einstellungen/erklaerung/speichern", response_class=HTMLResponse)
async def erklaerung_einstellungen_speichern(request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    form = await request.form()
    werte, fehler = erkl.einstellungen_pruefen(form)
    if fehler:
        return HTMLResponse(_erk_einstellungen_seite(werte, fehler=fehler), status_code=400)
    erkl.einstellungen_speichern(werte)
    return RedirectResponse("/einstellungen/erklaerung?ok=1", status_code=303)


@app.post("/einstellungen/erklaerung/scharf")
def erklaerung_scharf_schalten(request: Request):
    if not ist_organisator(request):
        return _erk_nur_org()
    erkl.scharf_schalten()
    return RedirectResponse("/einstellungen/erklaerung?ok=scharf", status_code=303)


@app.get("/portal/{token}/bewirtung/neu", response_class=HTMLResponse)
def portal_bewirtung_neu(token: str, beleg: int = 0, art: str = "gaeste"):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        belege = bw.belege_zur_auswahl(db, info["reise_code"], info["klarname"], None, beleg or None)
    finally:
        db.close()
    art = art if art in bw.ARTEN else "gaeste"
    d = {"hauptbeleg_id": beleg or None, "teilnehmer": [], "waehrung": "EUR", "version": 1, "art": art}
    if art == "ich":
        d.update({"teilnehmer": [{"name": info["klarname"], "firma": ""}], "anlass": bw.ANLASS_EIGEN})
    for b in belege:
        if b["id"] == beleg:
            d.update({"datum": b["datum"], "ort": b["anbieter"] or "", "betrag": b["betrag"],
                      "waehrung": b["waehrung"]})
    quelle = "beleg" if belege else "upload"
    return HTMLResponse(portal_shell("Bewirtungsbeleg",
                        _bw_form_seite(token, info, d, [], None, quelle, belege)))


@app.get("/portal/{token}/bewirtung/{bid}/bearbeiten", response_class=HTMLResponse)
def portal_bewirtung_bearbeiten(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        if d["status"] != "entwurf":
            return RedirectResponse(f"/portal/{token}/bewirtung/{bid}", status_code=303)
        belege = bw.belege_zur_auswahl(db, info["reise_code"], info["klarname"], d["nummer"], d["hauptbeleg_id"])
    finally:
        db.close()
    quelle = "beleg" if (d["hauptbeleg_id"] or belege) else "upload"
    return HTMLResponse(portal_shell(f"Bewirtungsbeleg {d['nummer']}",
                        _bw_form_seite(token, info, d, [], bid, quelle, belege)))


@app.post("/portal/{token}/bewirtung/speichern")
async def portal_bewirtung_speichern(token: str, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    form = await request.form()
    try:
        bid = int(form.get("bid") or 0) or None
    except ValueError:
        bid = None
    aktion = form.get("aktion") or "weiter"
    d = _bw_form_aus_request(form, info)
    warnung = ""
    db = get_db()
    try:
        bestehend = None
        if bid:
            bestehend = _bw_eigene(db, info, bid)
            if not bestehend:
                return _bw_nicht_gefunden(token)
            if bestehend["status"] != "entwurf":
                return RedirectResponse(f"/portal/{token}/bewirtung/{bid}", status_code=303)
            d.update({"nummer": bestehend["nummer"], "version": bestehend["version"]})
        d.setdefault("version", 1)

        # Nur diese beiden Belege dürfen die Auswahlregeln (eigener Beleg, frei) umgehen:
        # der gerade hochgeladene und der bereits im eigenen Entwurf gespeicherte.
        ausnahme_id = (bestehend or {}).get("hauptbeleg_id")

        # Neuer Beleg im selben Schritt hochgeladen -> normale Beleg-Pipeline (reise_code aus dem Token!)
        datei = form.get("datei")
        if d["quelle"] == "upload" and datei is not None and getattr(datei, "filename", ""):
            try:
                inhalt = await datei.read()
                res = await beleg_verarbeiten(inhalt, datei.filename or "upload", info["reise_code"],
                                              datei.content_type or "application/octet-stream")
                neu_id = res.get("beleg_id")
                kurz = bw.beleg_kurz(db, neu_id) if neu_id else None
                if not kurz or kurz["reise_code"] != info["reise_code"]:
                    warnung = ("Der Beleg wurde schon bei einer anderen Reise erfasst und kann hier nicht "
                               "verwendet werden. Bitte beim Organisator melden.")
                else:
                    d["hauptbeleg_id"] = neu_id
                    ausnahme_id = neu_id
                    d["quelle"] = "beleg"
                    if not d["datum"] and kurz["datum"]:
                        d["datum"] = kurz["datum"]
                    if not d["ort"] and kurz["anbieter"]:
                        d["ort"] = kurz["anbieter"]
                    if d["betrag"] is None and kurz["betrag"] is not None:
                        d["betrag"] = kurz["betrag"]
                    d["waehrung"] = kurz["waehrung"] or d["waehrung"]
            except Exception as e:
                warnung = ("Der Beleg konnte nicht hochgeladen werden. Bitte noch einmal versuchen "
                           f"oder den Beleg über „Beleg hochladen“ senden. ({_bw_e(e)})")
        elif d["quelle"] == "upload" and not d["hauptbeleg_id"]:
            d["quelle"] = "beleg"

        # Gewählter Beleg muss zur Reise und zur Person passen und frei sein
        belege = bw.belege_zur_auswahl(db, info["reise_code"], info["klarname"],
                                       (bestehend or {}).get("nummer"), ausnahme_id)
        if d["hauptbeleg_id"] and d["hauptbeleg_id"] not in {b["id"] for b in belege}:
            d["hauptbeleg_id"] = None
            warnung = warnung or "Der gewählte Beleg ist nicht verfügbar. Bitte einen anderen wählen."
        if d["hauptbeleg_id"]:
            for b in belege:
                if b["id"] == d["hauptbeleg_id"]:
                    # Währung kommt immer aus dem Beleg; leere Felder werden aus dem Beleg ergänzt
                    if b["waehrung"]:
                        d["waehrung"] = b["waehrung"]
                    if not d["datum"] and b["datum"]:
                        d["datum"] = b["datum"]
                    if not d["ort"] and b["anbieter"]:
                        d["ort"] = b["anbieter"]
                    if d["betrag"] is None and b["betrag"] is not None:
                        d["betrag"] = b["betrag"]

        if aktion == "weiter":
            fehler = bw.validieren(d)
            if fehler or warnung:
                return HTMLResponse(portal_shell("Bewirtungsbeleg",
                    _bw_form_seite(token, info, d, fehler, bid, d["quelle"], belege, warnung)))
        new_id = bw.entwurf_speichern(db, d, bid)
        db.commit()
    except Exception as e:
        try:
            db.rollback()
        except Exception:
            pass
        return HTMLResponse(portal_shell("Fehler beim Speichern",
            '<div class="card"><div class="card-body"><p>Der Bewirtungsbeleg konnte nicht gespeichert werden. '
            'Bitte versuch es gleich noch einmal oder melde dich beim Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{_bw_e(e)}</p>'
            f'<a href="/portal/{token}" class="btn btn-secondary">← Zurück</a></div></div>'), status_code=500)
    finally:
        db.close()
    if aktion == "weiter":
        return RedirectResponse(f"/portal/{token}/bewirtung/{new_id}/pruefen", status_code=303)
    return RedirectResponse(f"/portal/{token}", status_code=303)


def _bw_detail_html(d: dict, klarname: str, haupt: dict | None, integritaet: bool | None,
                    pdf_url: str, zeige_technik: bool = True) -> str:
    """Gemeinsame Anzeige (Portal und Organisator) für einen Bewirtungsbeleg."""
    tn = "".join(f'<li>{_bw_e(p.get("name"))}'
                 + (f' <span style="color:var(--muted)">({_bw_e(p.get("firma"))})</span>' if p.get("firma") else "")
                 + "</li>" for p in d["teilnehmer"])
    if d["eigenbeleg"]:
        beleg_txt = (f'<span style="color:#b45309"><b>Eigenbeleg ohne Originalbeleg (Ausnahme)</b></span><br>'
                     f'Begründung: {_bw_e(d["eigenbeleg_begruendung"])}')
    elif haupt:
        beleg_txt = (f'Beleg <b>#{haupt["id"]}</b> – {_bw_e(haupt["anbieter"] or "–")}, '
                     f'{bw.datum_de(haupt["datum"])}, {_bw_betrag_txt(haupt["betrag"], haupt["waehrung"])}')
    else:
        beleg_txt = "–"
    best = ""
    if d["status"] in ("bestaetigt", "ersetzt"):
        integ = ""
        if integritaet is True:
            integ = '<span style="color:#166534">✓ Prüfsumme stimmt – unverändert seit der Bestätigung</span>'
        elif integritaet is False:
            integ = '<span style="color:#b91c1c"><b>✖ Prüfsumme weicht ab – Daten wurden verändert!</b></span>'
        technik = ""
        if zeige_technik:
            technik = (f'<dt>IP-Adresse</dt><dd>{_bw_e(d["bestaetigt_ip"] or "–")}</dd>'
                       f'<dt>Prüfsumme</dt><dd style="font-family:monospace;font-size:11px;'
                       f'word-break:break-all">{_bw_e(d["pruefsumme"])}<br>{integ}</dd>')
        sig = ""
        if d.get("signatur_png"):
            sig = (f'<dt>Unterschrift</dt><dd><img alt="Unterschrift" style="max-width:240px;'
                   f'border:1px solid var(--border);border-radius:6px;background:#fff" '
                   f'src="data:image/png;base64,{_bw_e(d["signatur_png"])}"></dd>')
        best = (f'<h3 style="font-size:14px;margin:16px 0 8px 0">Bestätigung</h3><dl class="bw-dl">'
                f'<dt>Bestätigt von</dt><dd>{_bw_e(d["bestaetigt_name"])}</dd>'
                f'<dt>Zeitpunkt</dt><dd>{_bw_e(bw.lokal_text(d["bestaetigt_am"]))}</dd>{technik}{sig}</dl>')
    pdf_btn = (f'<a href="{pdf_url}" target="_blank" class="btn btn-secondary" '
               f'style="width:100%;display:block;text-align:center;margin-top:12px">📄 PDF ansehen</a>'
               if d.get("s3_pdf") else "")
    return f"""{_BW_CSS}
      <dl class="bw-dl">
        <dt>Nummer</dt><dd><b>{_bw_e(d["nummer"])}</b> · Version {d["version"]} {_bw_status_badge(d)}</dd>
        <dt>Art</dt><dd>{_bw_e(bw.ARTEN.get(d.get("art"), bw.ARTEN["gaeste"]))}</dd>
        <dt>Bewirtender</dt><dd>{_bw_e(klarname)}</dd>
        <dt>Reise</dt><dd>{_bw_e(d["reise_code"])}</dd>
        <dt>Tag</dt><dd>{bw.datum_de(d["datum"])}</dd>
        <dt>Ort / Restaurant</dt><dd>{_bw_e(d["ort"])}</dd>
        <dt>Anlass</dt><dd>{_bw_e(d["anlass"])}</dd>
        <dt>Betrag</dt><dd><b>{_bw_betrag_txt(d["betrag"], d["waehrung"])}</b></dd>
        {('<dt>Davon Bewirtung</dt><dd><b>' + _bw_betrag_txt(d["teilbetrag"], d["waehrung"]) + '</b> '
          '<span style="color:var(--muted);font-size:12px">(der Rest der Rechnung ist keine Bewirtung)</span></dd>')
         if d.get("teilbetrag") is not None else ""}
        <dt>Zugehöriger Beleg</dt><dd>{beleg_txt}</dd>
        <dt>Teilnehmer</dt><dd><ol style="margin:0;padding-left:18px">{tn}</ol></dd>
      </dl>{best}{pdf_btn}"""


@app.get("/portal/{token}/bewirtung/{bid}/pruefen", response_class=HTMLResponse)
def portal_bewirtung_pruefen(token: str, bid: int, fehler: str = ""):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        if d["status"] != "entwurf":
            return RedirectResponse(f"/portal/{token}/bewirtung/{bid}", status_code=303)
        haupt = bw.beleg_kurz(db, d["hauptbeleg_id"]) if d["hauptbeleg_id"] else None
    finally:
        db.close()
    return HTMLResponse(portal_shell("Bewirtungsbeleg bestätigen",
                                     _bw_bestaetigen_seite(token, info, d, haupt, fehler)))


def _bw_bestaetigen_seite(token: str, info: dict, d: dict, haupt: dict | None, fehler: str = "",
                          name_wert: str = "") -> str:
    probleme = bw.validieren(d)
    fehler_html = (f'<div class="alert alert-err" style="margin-bottom:14px">{_bw_e(fehler)}</div>' if fehler else "")
    if probleme:
        form_html = ('<div class="alert alert-err"><b>Es fehlen noch Angaben:</b><ul style="margin:6px 0 0 18px">'
                     + "".join(f"<li>{_bw_e(p)}</li>" for p in probleme) + "</ul></div>"
                     f'<a href="/portal/{token}/bewirtung/{d["id"]}/bearbeiten" class="btn btn-primary" '
                     f'style="width:100%;display:block;text-align:center">Angaben ergänzen</a>')
    else:
        form_html = f"""
      <form method="post" action="/portal/{token}/bewirtung/{d["id"]}/bestaetigen" id="bw_best_form">
        <h3 style="font-size:14px;margin:18px 0 8px 0">Bestätigung</h3>
        <label class="bw-opt"><input type="checkbox" name="haken" value="1">
          {_bw_e(bw.bestaetigungstext(d.get("art")))}</label>
        <div class="form-group" style="margin-top:8px"><label style="font-size:12px">
          Vollständiger Name als Bestätigung <span class="required">*</span></label>
          <input type="text" name="name_eingabe" value="{_bw_e(name_wert or info["klarname"])}" autocomplete="off"
                 placeholder="{_bw_e(info["klarname"])}"></div>
        <div class="form-group"><label style="font-size:12px">Unterschrift (Pflicht, mit Finger oder Maus im Feld zeichnen) <span class="required">*</span></label>
          <canvas id="bw_sig" class="bw-sig" width="600" height="200" data-pflicht="1"></canvas>
          <div id="bw_sig_fehler" class="alert alert-err" style="display:none;margin:6px 0">Bitte im Feld unterschreiben.</div>
          <button type="button" id="bw_sig_clear" class="btn btn-secondary btn-sm"
                  style="margin:6px 0 4px 0;width:auto">Unterschrift löschen</button>
          <input type="hidden" name="signatur" id="bw_sig_data"></div>
        <p style="font-size:12px;color:var(--muted);margin:12px 0">
          Mit „Verbindlich bestätigen“ wird der Beleg gesperrt. Zeitpunkt, Name und eine Prüfsumme werden
          gespeichert. Spätere Änderungen sind nur als neue Version möglich; die alte Version bleibt erhalten.</p>
        <button type="submit" class="btn btn-success" style="width:100%">✓ Verbindlich bestätigen</button>
        <a href="/portal/{token}/bewirtung/{d["id"]}/bearbeiten" class="btn btn-secondary"
           style="width:100%;display:block;text-align:center;margin-top:8px">← Angaben ändern</a>
      </form>{_BW_SIG_JS}"""
    return f"""<div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 12px 0">🍽 {"Bewirtungsbeleg" if d.get("art", "gaeste") == "gaeste" else "Zusatzbeleg Verpflegung"} prüfen und unterschreiben</h1>
      {fehler_html}{_bw_hinweise(d)}
      {_bw_detail_html(d, info["klarname"], haupt, None, "", False)}
      {form_html}
    </div></div>"""


@app.post("/portal/{token}/bewirtung/{bid}/bestaetigen")
async def portal_bewirtung_bestaetigen(token: str, bid: int, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    form = await request.form()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        if d["status"] != "entwurf":
            return RedirectResponse(f"/portal/{token}/bewirtung/{bid}", status_code=303)
        name_eingabe = (form.get("name_eingabe") or "").strip()
        try:
            bw.bestaetigen(db, bid, info["klarname"], name_eingabe, bool(form.get("haken")),
                           form.get("signatur") or None, _bw_client_ip(request),
                           request.headers.get("user-agent", ""))
            db.commit()
        except ValueError as e:
            db.rollback()
            haupt = bw.beleg_kurz(db, d["hauptbeleg_id"]) if d["hauptbeleg_id"] else None
            return HTMLResponse(portal_shell("Bewirtungsbeleg bestätigen",
                _bw_bestaetigen_seite(token, info, d, haupt, str(e), name_eingabe)), status_code=400)
    except Exception as e:
        try:
            db.rollback()
        except Exception:
            pass
        return HTMLResponse(portal_shell("Fehler",
            '<div class="card"><div class="card-body"><p>Die Bestätigung konnte nicht gespeichert werden. '
            'Es wurde nichts verändert. Bitte versuch es gleich noch einmal oder melde dich beim '
            'Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{_bw_e(e)}</p>'
            f'<a href="/portal/{token}/bewirtung/{bid}/pruefen" class="btn btn-secondary">← Zurück</a>'
            '</div></div>'), status_code=500)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/bewirtung/{bid}?ok=1", status_code=303)


@app.get("/portal/{token}/bewirtung/{bid}", response_class=HTMLResponse)
def portal_bewirtung_ansicht(token: str, bid: int, ok: int = 0):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        if d["status"] == "entwurf":
            return RedirectResponse(f"/portal/{token}/bewirtung/{bid}/bearbeiten", status_code=303)
        haupt = bw.beleg_kurz(db, d["hauptbeleg_id"]) if d["hauptbeleg_id"] else None
        alle = bw.versionen(db, d["nummer"])
    finally:
        db.close()
    banner = ""
    if ok:
        banner = ('<div class="alert alert-ok" style="margin-bottom:14px">✓ Bestätigt und gespeichert. '
                  'Der Beleg liegt jetzt beim Organisator zur Prüfung.</div>')
    versionen_html = ""
    if len(alle) > 1:
        versionen_html = '<h3 style="font-size:14px;margin:16px 0 6px 0">Versionen</h3>'
        for v in alle:
            ziel = f"/portal/{token}/bewirtung/{v['id']}"
            versionen_html += (f'<div style="font-size:13px;padding:4px 0"><a href="{ziel}">Version {v["version"]}</a> · '
                               f'{_bw_status_badge(v)} · {_bw_e(bw.lokal_text(v["bestaetigt_am"]))}</div>')
    korrektur = ""
    if d["status"] == "bestaetigt":
        korrektur = (f'<form method="post" action="/portal/{token}/bewirtung/{bid}/korrektur" '
                     f'onsubmit="return confirm(\'Eine Korrektur erzeugt eine neue Version, die erneut '
                     f'bestätigt werden muss. Fortfahren?\')" style="margin-top:10px">'
                     f'<button type="submit" class="btn btn-secondary" style="width:100%">'
                     f'✏ Korrigieren (neue Version)</button></form>')
    elif d["status"] == "ersetzt":
        banner += ('<div class="alert alert-warn" style="margin-bottom:14px">Diese Version wurde durch eine '
                   'neuere ersetzt und bleibt nur zur Nachvollziehbarkeit erhalten.</div>')
    content = f"""<div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 12px 0">🍽 Bewirtungsbeleg</h1>
      {banner}
      {_bw_detail_html(d, info["klarname"], haupt, bw.integritaet_ok(d), f"/portal/{token}/bewirtung/{bid}/pdf", False)}
      {korrektur}{versionen_html}
      <a href="/portal/{token}" class="btn btn-primary"
         style="width:100%;display:block;text-align:center;margin-top:12px">← Zurück zur Übersicht</a>
    </div></div>"""
    return HTMLResponse(portal_shell(f"Bewirtungsbeleg {d['nummer']}", content))


@app.post("/portal/{token}/bewirtung/{bid}/korrektur")
def portal_bewirtung_korrektur(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        try:
            neu_id = bw.korrektur_starten(db, bid)
            db.commit()
        except ValueError:
            db.rollback()
            # Es gibt schon einen offenen Korrektur-Entwurf -> dorthin weiterleiten
            cur = db.cursor()
            cur.execute(f"SELECT id FROM bewirtungen WHERE ersetzt_id={ph()} AND status='entwurf'", (bid,))
            r = cur.fetchone(); cur.close()
            neu_id = (r[0] if isinstance(r, tuple) else r["id"]) if r else None
            if not neu_id:
                return RedirectResponse(f"/portal/{token}/bewirtung/{bid}", status_code=303)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/bewirtung/{neu_id}/bearbeiten", status_code=303)


@app.post("/portal/{token}/bewirtung/{bid}/loeschen")
def portal_bewirtung_loeschen(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
        if d and d["status"] == "entwurf":
            bw.entwurf_loeschen(db, bid)
            db.commit()
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}", status_code=303)


@app.get("/portal/{token}/bewirtung/{bid}/pdf")
def portal_bewirtung_pdf(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _bw_eigene(db, info, bid)
    finally:
        db.close()
    if not d or not d.get("s3_pdf"):
        return _bw_nicht_gefunden(token)
    return _bw_pdf_antwort(d)


def _bw_pdf_antwort(d: dict):
    from fastapi.responses import Response
    try:
        inhalt = bw.pdf_laden(d)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">PDF nicht verfügbar: {_bw_e(e)}</div>'),
                            status_code=500)
    return Response(content=inhalt, media_type="application/pdf",
                    headers={"Content-Disposition": f'inline; filename="Bewirtungsbeleg_{d["nummer"]}_v{d["version"]}.pdf"'})


# ── Bewirtungsbeleg: Organisator-Ansicht ──────────────────────────────────────
def _bewirtung_karte(bid: int) -> str:
    """Karte auf der Beleg-Detailseite: zeigt die Bewirtung, wenn der Beleg ihr Nebenbeleg
    (Eigenbeleg) oder ihr Rechnungsbeleg ist. Fehler (z. B. Tabelle fehlt) -> keine Karte."""
    try:
        db = get_db()
        try:
            liste = bw.zu_beleg(db, bid)
        finally:
            db.close()
    except Exception:
        return ""
    if not liste:
        return ""
    zeilen = ""
    for d in liste:
        rolle = "Eigenbeleg dieser Bewirtung" if d["beleg_id"] == bid else "Rechnungsbeleg dieser Bewirtung"
        zeilen += (f'<div style="padding:8px 0;border-bottom:1px solid var(--border);font-size:13px">'
                   f'<a href="/bewirtung/{d["id"]}" style="color:#2563eb"><b>{_bw_e(d["nummer"])}</b></a> '
                   f'· Version {d["version"]} {_bw_status_badge(d)}<br>'
                   f'<span style="color:var(--muted);font-size:12px">{rolle} · {bw.datum_de(d["datum"])} · '
                   f'{_bw_e(d["ort"] or "–")} · {len(d["teilnehmer"])} Teilnehmer</span></div>')
    return f"""<div class="card">
        <div class="card-header"><span class="card-title">🍽 Bewirtungsbeleg</span></div>
        <div class="card-body">{zeilen}</div>
      </div>"""


def _bewirtung_sperre(bid: int) -> str:
    """Leer, wenn der Beleg frei ist. Sonst eine Meldung: Belege einer Bewirtung (Eigenbeleg oder
    Rechnungsbeleg) werden nicht gelöscht/verschoben, damit der Nachweis vollständig bleibt."""
    try:
        db = get_db()
        try:
            liste = bw.zu_beleg(db, bid)
        finally:
            db.close()
    except Exception:
        return ""
    if not liste:
        return ""
    nummern = ", ".join(sorted({d["nummer"] for d in liste}))
    return (f"Dieser Beleg gehört zum Bewirtungsnachweis {nummern} und kann deshalb nicht gelöscht oder "
            f"einer anderen Reise zugeordnet werden. Zuerst die Bewirtung klären (Entwurf löschen bzw. "
            f"Korrektur über den Reisenden).")


def _bewirtung_vermerk_zusatz(bid: int) -> str:
    """Querverweis für das Prüf-Deckblatt: Rechnungsbeleg -> Bewirtungsbeleg und umgekehrt.
    Nur bestätigte Bewirtungsbelege. Fehler (z. B. Tabelle fehlt) -> kein Zusatz."""
    try:
        db = get_db()
        try:
            liste = [d for d in bw.zu_beleg(db, bid) if d["status"] == "bestaetigt"]
        finally:
            db.close()
    except Exception:
        return ""
    teile = []
    for d in liste:
        stand = f"Version {d['version']}, elektronisch bestätigt am {bw.lokal_text(d['bestaetigt_am'])}"
        if d["beleg_id"] == bid:
            if d["hauptbeleg_id"]:
                teile.append(f"Eigenbeleg {d['nummer']} ({stand}) zur Rechnung/Quittung Beleg #{d['hauptbeleg_id']}")
            else:
                teile.append(f"Eigenbeleg {d['nummer']} ({stand}), ohne Originalbeleg")
        else:
            teil_txt = (f", davon Bewirtung {d['teilbetrag']:.2f} {d['waehrung'] or 'EUR'}"
                        if d.get("teilbetrag") is not None else "")
            teile.append(f"Dazu gehört der Bewirtungsbeleg {d['nummer']} ({stand}){teil_txt}")
    return "; ".join(teile)


def _bw_hinweise(d: dict) -> str:
    """Weiche Hinweise (sperren nichts): 250-€-Regel und zeitnahe Erstellung."""
    out = ""
    try:
        tage = (date.today() - date.fromisoformat(str(d.get("datum"))[:10])).days
    except Exception:
        tage = None
    if tage is not None and tage > 14:
        out += (f'<div class="alert alert-warn" style="margin-bottom:12px;font-size:13px">Die Bewirtung liegt {tage} Tage zurück. '
                'Ein Bewirtungsbeleg soll zeitnah erstellt werden. Bitte nur bestätigen, wenn die Angaben sicher stimmen.</div>')
    betrag = d.get("betrag")
    if betrag is not None and (d.get("waehrung") or "EUR") == "EUR" and float(betrag) >= 250:
        out += ('<div class="alert alert-warn" style="margin-bottom:12px;font-size:13px"><b>Rechnung ab 250 €:</b> '
                'Auf der Rechnung muss der Name des Bewirtenden (unsere Firma) stehen, sonst ist der Abzug gefährdet. '
                'Bitte die Rechnung prüfen.</div>')
    return out


@app.get("/bewirtung/{bid}", response_class=HTMLResponse)
def bewirtung_organisator(request: Request, bid: int):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren haben Zugriff.</div>'), status_code=403)
    db = get_db()
    try:
        d = bw.laden(db, bid)
        if not d:
            return HTMLResponse(shell("Nicht gefunden",
                '<div class="alert alert-err">Bewirtungsbeleg nicht gefunden.</div>'), status_code=404)
        haupt = bw.beleg_kurz(db, d["hauptbeleg_id"]) if d["hauptbeleg_id"] else None
        alle = bw.versionen(db, d["nummer"])
        cur = db.cursor()
        cur.execute(f"SELECT klarname FROM mitarbeiter WHERE kuerzel={ph()}", (d["kuerzel"],))
        r = cur.fetchone(); cur.close()
        klarname = (r[0] if isinstance(r, tuple) else r["klarname"]) if r else d["kuerzel"]
    finally:
        db.close()
    links = f'<a href="/reise/{_bw_e(d["reise_code"])}" class="btn btn-secondary">🧳 Reise {_bw_e(d["reise_code"])}</a> '
    if d["beleg_id"]:
        links += f'<a href="/beleg/{d["beleg_id"]}" class="btn btn-secondary">📎 Eigenbeleg #{d["beleg_id"]}</a> '
    if haupt:
        links += f'<a href="/beleg/{haupt["id"]}" class="btn btn-secondary">🧾 Rechnungsbeleg #{haupt["id"]}</a>'
    warn = ""
    if d["eigenbeleg"]:
        warn = ('<div class="alert alert-warn" style="margin-bottom:14px">⚠ <b>Eigenbeleg ohne Originalbeleg.</b> '
                'Bei Bewirtung in einer Gaststätte ist die Rechnung Pflicht – bitte die Begründung prüfen.</div>')
    warn += _bw_hinweise(d)
    vers = ""
    if len(alle) > 1:
        vers = '<h3 style="font-size:14px;margin:16px 0 6px 0">Versionen</h3>'
        for v in alle:
            vers += (f'<div style="font-size:13px;padding:3px 0"><a href="/bewirtung/{v["id"]}">Version {v["version"]}</a> · '
                     f'{_bw_status_badge(v)} · {_bw_e(bw.lokal_text(v["bestaetigt_am"]))} · '
                     f'{"✓ unverändert" if bw.integritaet_ok(v) else ("–" if v["status"] == "entwurf" else "✖ Prüfsumme weicht ab")}</div>')
    content = f"""
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:16px;flex-wrap:wrap">
      <a href="/belege" class="btn btn-secondary">← Belege</a>
      <h1 class="page-title" style="margin:0">🍽 Bewirtungsbeleg {_bw_e(d["nummer"])}</h1>
    </div>
    <div style="margin-bottom:14px">{links}</div>
    <div class="card" style="max-width:760px"><div class="card-body">
      {warn}
      {_bw_detail_html(d, klarname, haupt, bw.integritaet_ok(d) if d["status"] != "entwurf" else None,
                       f"/bewirtung/{bid}/pdf", True)}
      {vers}
    </div></div>"""
    return HTMLResponse(shell(f"Bewirtung {d['nummer']}", content, "belege"))


@app.get("/bewirtung/{bid}/pdf")
def bewirtung_organisator_pdf(request: Request, bid: int):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren haben Zugriff.</div>'), status_code=403)
    db = get_db()
    try:
        d = bw.laden(db, bid)
    finally:
        db.close()
    if not d or not d.get("s3_pdf"):
        return HTMLResponse(shell("Nicht gefunden",
            '<div class="alert alert-err">Kein PDF vorhanden.</div>'), status_code=404)
    return _bw_pdf_antwort(d)


# ── Reisevorschuss / Bargeld-Konto ────────────────────────────────────────────
# Auszahlung und Rückgabe erfasst der Organisator, der Mitarbeiter bestätigt im Portal.
# Selbst beschafftes Bargeld (Geldautomat, Wechselstube) trägt der Mitarbeiter im Portal ein.
# Kurse werden von Hand eingetragen (1 EUR = x Fremdwährung). Fachlogik: mod_vorschuss.py.

_VS_FORM_JS = """<script>
(function(){
  var f=document.getElementById('vsform'); if(!f) return;
  var w=f.elements['waehrung'], b=f.elements['betrag'], k=f.elements['kurs'], e=f.elements['eur_betrag'];
  function num(x){x=(x||'').replace(/\\s/g,''); if(x.indexOf(',')>-1&&x.indexOf('.')>-1){x=x.replace(/\\./g,'').replace(',','.');}else{x=x.replace(',','.');} var v=parseFloat(x); return isNaN(v)?null:v;}
  function fmt(v,n){return v.toFixed(n).replace('.',',');}
  function istEur(){return (w.value||'').toUpperCase()==='EUR';}
  function umschalten(){var box=document.getElementById('vs_kursbox'); if(box) box.style.display=istEur()?'none':'block';
    var lab=document.getElementById('vs_kurslabel'); if(lab) lab.textContent=(w.value||'…').toUpperCase();}
  function ausKurs(){if(istEur()) return; var bv=num(b.value), kv=num(k.value); if(bv&&kv){e.value=fmt(bv/kv,2);}}
  function ausEur(){if(istEur()) return; var bv=num(b.value), ev=num(e.value); if(bv&&ev){k.value=fmt(bv/ev,6);}}
  w.addEventListener('input',function(){umschalten();ausKurs();});
  b.addEventListener('input',function(){ausKurs();});
  k.addEventListener('input',ausKurs); e.addEventListener('input',ausEur);
  umschalten();
})();
</script>"""


def _vs_zahl(x, n: int = 2) -> str:
    return "" if x is None else f"{float(x):.{n}f}".replace(".", ",")


def _vs_kurs4(k) -> str:
    return "–" if not k else f"{float(k):.4f}".replace(".", ",")


def _vs_eur_signed(v) -> str:
    return "–" if v is None else f"{float(v):+.2f} EUR".replace(".", ",")


def _vs_form_felder(d: dict, eigen: bool) -> str:
    datalist = '<datalist id="vs_wl">' + "".join(f'<option value="{w}">' for w in vs.WAEHRUNGEN) + "</datalist>"
    quellen_opts = "".join(
        f'<option value="{q}"{" selected" if q == d.get("quelle_txt") else ""}>{q}</option>' for q in vs.QUELLEN)
    quelle_html = ""
    if eigen:
        quelle_html = (f'<div class="form-group"><label style="font-size:12px">Beschafft über</label>'
                       f'<select name="quelle_txt"><option value="">– wählen –</option>{quellen_opts}</select></div>')
    eur_label = ("Euro-Betrag laut Kontoauszug (belastet, inkl. Gebühren)" if eigen else "Gegenwert in EUR")
    hinweis = ("Der belastete Euro-Betrag steht auf dem Kontoauszug oder der Kreditkartenabrechnung. "
               "Kurs oder Euro-Betrag genügt, das andere rechnet die Seite aus." if eigen else
               "Kurs von Hand eintragen, wie auf dem Wechselbeleg oder der Bank-Abrechnung. "
               "Kurs oder Euro-Gegenwert genügt, das andere rechnet die Seite aus.")
    return f"""{datalist}
        <div class="form-grid form-grid-2">
          <div class="form-group"><label style="font-size:12px">Datum</label>
            <input type="date" name="datum" value="{_bw_e(d.get("datum"))}"></div>
          {quelle_html}
          <div class="form-group"><label style="font-size:12px">Währung (z. B. USD)</label>
            <input type="text" name="waehrung" list="vs_wl" maxlength="3" value="{_bw_e(d.get("waehrung") or "EUR")}"
                   style="text-transform:uppercase" autocomplete="off"></div>
          <div class="form-group"><label style="font-size:12px">Betrag in dieser Währung</label>
            <input type="text" inputmode="decimal" name="betrag" value="{_vs_zahl(d.get("betrag"))}" placeholder="z. B. 500,00"></div>
        </div>
        <div id="vs_kursbox">
          <div class="form-grid form-grid-2">
            <div class="form-group"><label style="font-size:12px">Kurs: 1 EUR = … <span id="vs_kurslabel">USD</span></label>
              <input type="text" inputmode="decimal" name="kurs" value="{_vs_zahl(d.get("kurs"), 6) if d.get("waehrung") not in (None, "EUR") else ""}" placeholder="z. B. 1,0850"></div>
            <div class="form-group"><label style="font-size:12px">{eur_label}</label>
              <input type="text" inputmode="decimal" name="eur_betrag" value="{_vs_zahl(d.get("eur_betrag")) if d.get("waehrung") not in (None, "EUR") else ""}" placeholder="z. B. 460,83"></div>
          </div>
          <p style="font-size:12px;color:var(--muted);margin:0 0 8px 0">{hinweis}</p>
        </div>
        <div class="form-group"><label style="font-size:12px">Notiz (optional)</label>
          <input type="text" name="notiz" maxlength="200" value="{_bw_e(d.get("notiz"))}"></div>"""


def _vs_form_aus_request(form, art: str) -> dict:
    """Formularwerte in ein Buchungs-Dict übersetzen (Kurs/Euro-Betrag werden ausgerechnet)."""
    datum = (form.get("datum") or "").strip()
    try:
        datum = date.fromisoformat(datum).isoformat() if datum else None
    except ValueError:
        datum = None
    waehrung = (form.get("waehrung") or "").strip().upper()[:3]
    betrag = bw.zahl_parsen(form.get("betrag"))
    d = {"art": art, "datum": datum, "waehrung": waehrung, "betrag": betrag,
         "quelle_txt": (form.get("quelle_txt") or "").strip() if art == "eigenbeschaffung" else "",
         "notiz": (form.get("notiz") or "").strip()}
    kurs, eur, fehler = vs.kurs_berechnen(waehrung, betrag, form.get("kurs"), form.get("eur_betrag"))
    d["kurs"], d["eur_betrag"] = kurs, eur
    d["_kursfehler"] = fehler
    return d


def _vs_fehlerbox(fehler: list) -> str:
    if not fehler:
        return ""
    return ('<div class="alert alert-err" style="margin-bottom:14px"><b>Bitte prüfen:</b><ul '
            'style="margin:6px 0 0 18px;padding:0">' + "".join(f"<li>{_bw_e(f)}</li>" for f in fehler) + "</ul></div>")


def _vs_fehler_sammeln(d: dict) -> list:
    fehler = vs.validieren(d)
    kf = d.get("_kursfehler")
    if kf:
        # Die Standardmeldungen "Betrag/Kurs fehlt" durch die genauere Kursmeldung ersetzen
        fehler = [f for f in fehler if "Kurs oder den Euro-Gegenwert" not in f and "Betrag größer 0" not in f] + [kf]
    return fehler


def _vs_status_badge(d: dict) -> str:
    if d["status"] == "bestaetigt":
        bg, fg, text = "#dcfce7", "#166534", "✓ bestätigt"
    elif d["status"] == "ersetzt":
        bg, fg, text = "#e2e8f0", "#475569", "ersetzt"
    else:
        bg, fg, text = "#fef3c7", "#92400e", "wartet auf Bestätigung"
    return (f'<span style="font-size:11px;background:{bg};color:{fg};padding:2px 8px;border-radius:10px;'
            f'white-space:nowrap">{text}</span>')


def _vs_detail_html(d: dict, klarname: str, integritaet: bool | None, pdf_url: str, technik: bool) -> str:
    aussteller = ""
    if d.get("aussteller_name"):
        label = "Ausgezahlt durch" if d["art"] == "auszahlung" else "Entgegengenommen durch"
        aussteller = (f'<dt>{label}</dt><dd>{_bw_e(d["aussteller_name"])} am '
                      f'{_bw_e(bw.lokal_text(d["aussteller_am"]))}</dd>')
    quelle = f'<dt>Beschafft über</dt><dd>{_bw_e(d["quelle_txt"])}</dd>' if d.get("quelle_txt") else ""
    kurs = (f'<dt>Kurs</dt><dd>{_bw_e(vs.kurs_text(d))}</dd>' if d["waehrung"] != "EUR" else "")
    notiz = f'<dt>Notiz</dt><dd>{_bw_e(d["notiz"])}</dd>' if d.get("notiz") else ""
    best = ""
    if d["status"] in ("bestaetigt", "ersetzt"):
        integ = ""
        if integritaet is True:
            integ = '<span style="color:#166534">✓ Prüfsumme stimmt – unverändert seit der Bestätigung</span>'
        elif integritaet is False:
            integ = '<span style="color:#b91c1c"><b>✖ Prüfsumme weicht ab – Daten wurden verändert!</b></span>'
        tech = ""
        if technik:
            tech = (f'<dt>IP-Adresse</dt><dd>{_bw_e(d["bestaetigt_ip"] or "–")}</dd>'
                    f'<dt>Prüfsumme</dt><dd style="font-family:monospace;font-size:11px;word-break:break-all">'
                    f'{_bw_e(d["pruefsumme"])}<br>{integ}</dd>')
        sig = ""
        if d.get("signatur_png"):
            sig = (f'<dt>Unterschrift</dt><dd><img alt="Unterschrift" style="max-width:240px;border:1px solid '
                   f'var(--border);border-radius:6px;background:#fff" '
                   f'src="data:image/png;base64,{_bw_e(d["signatur_png"])}"></dd>')
        best = (f'<h3 style="font-size:14px;margin:16px 0 8px 0">Bestätigung</h3><dl class="bw-dl">'
                f'<dt>Bestätigt von</dt><dd>{_bw_e(d["bestaetigt_name"])}</dd>'
                f'<dt>Zeitpunkt</dt><dd>{_bw_e(bw.lokal_text(d["bestaetigt_am"]))}</dd>{tech}{sig}</dl>')
    pdf_btn = (f'<a href="{pdf_url}" target="_blank" class="btn btn-secondary" style="width:100%;display:block;'
               f'text-align:center;margin-top:12px">📄 PDF ansehen</a>' if d.get("s3_pdf") else "")
    return f"""{_BW_CSS}
      <dl class="bw-dl">
        <dt>Nummer</dt><dd><b>{_bw_e(d["nummer"])}</b> · Version {d["version"]} {_vs_status_badge(d)}</dd>
        <dt>Art</dt><dd>{_bw_e(vs.ARTEN[d["art"]])}</dd>
        <dt>Mitarbeiter</dt><dd>{_bw_e(klarname)}</dd>
        <dt>Reise</dt><dd>{_bw_e(d["reise_code"])}</dd>
        <dt>Datum</dt><dd>{bw.datum_de(d["datum"])}</dd>{quelle}
        <dt>Betrag</dt><dd><b>{_bw_e(vs.betrag_text(d["betrag"], d["waehrung"]))}</b></dd>{kurs}
        <dt>Gegenwert EUR</dt><dd>{_bw_e(vs.betrag_text(d["eur_betrag"], "EUR"))}</dd>{aussteller}{notiz}
      </dl>{best}{pdf_btn}"""


def _vs_pdf_antwort(d: dict):
    from fastapi.responses import Response
    try:
        inhalt = vs.pdf_laden(d)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">PDF nicht verfügbar: {_bw_e(e)}</div>'),
                            status_code=500)
    return Response(content=inhalt, media_type="application/pdf",
                    headers={"Content-Disposition": f'inline; filename="{vs.BELEGARTEN[d["art"]]}_{d["nummer"]}_v{d["version"]}.pdf"'})


def _vs_name(db, kuerzel: str) -> str:
    cur = db.cursor()
    cur.execute(f"SELECT klarname FROM mitarbeiter WHERE kuerzel={ph()}", (kuerzel,))
    r = cur.fetchone(); cur.close()
    return (r[0] if isinstance(r, tuple) else r["klarname"]) if r else kuerzel


# ── Portal ────────────────────────────────────────────────────────────────────
def _vs_zusammenfassung_html(person: dict) -> str:
    """Kurze Übersicht je Währung für den Mitarbeiter."""
    zeilen = ""
    for c, x in sorted(person["waehrungen"].items()):
        if not (x["V"] or x["T"] or x["R"] or x["A"]):
            continue
        teile = []
        if x["V"]:
            teile.append(f"erhalten {vs.betrag_text(x['V'], c)}")
        if x["T"]:
            teile.append(f"selbst beschafft {vs.betrag_text(x['T'], c)}")
        if x["R"]:
            teile.append(f"zurückgegeben {vs.betrag_text(x['R'], c)}")
        if x["A"]:
            teile.append(f"bar ausgegeben (Belege) {vs.betrag_text(x['A'], c)}")
        hinweis = ""
        if person["offen"]:
            hinweis = '<br><span style="color:var(--muted)">Stand vorläufig, bis alle Buchungen bestätigt sind.</span>'
        elif x["rueckgabe_offen"] > 0.005:
            hinweis = (f'<br><b style="color:#b45309">Noch bei dir (Firmengeld): '
                       f'{vs.betrag_text(x["rueckgabe_offen"], c)} – bitte zurückgeben.</b>')
        elif x["eigenanteil"] > 0.005:
            hinweis = (f'<br><b style="color:#166534">Du hast {vs.betrag_text(x["eigenanteil"], c)} aus eigenem Geld '
                       f'bezahlt – wird dir erstattet.</b>')
        zeilen += (f'<div style="font-size:13px;padding:6px 0;border-bottom:1px solid var(--border)">'
                   f'<b>{c}:</b> {_bw_e(" · ".join(teile))}{hinweis}</div>')
    return zeilen


def _vs_portal_karte(token: str, info: dict) -> str:
    try:
        db = get_db()
        try:
            liste = vs.liste_reise(db, info["reise_code"], info["kuerzel"])
            erg = vs.abrechnung(db, info["reise_code"])
        finally:
            db.close()
    except Exception:
        return ""          # Tabelle fehlt noch (vor /init)
    offene = [b for b in liste if b["status"] == "offen"]
    zeilen = ""
    for b in liste:
        if b["status"] == "offen":
            ziel = f"/portal/{token}/vorschuss/{b['id']}/bestaetigen"
        else:
            ziel = f"/portal/{token}/vorschuss/{b['id']}"
        v = f" · Version {b['version']}" if b["version"] > 1 else ""
        zeilen += (f'<a href="{ziel}" style="display:flex;justify-content:space-between;align-items:center;gap:8px;'
                   f'padding:8px 0;border-bottom:1px solid var(--border);font-size:13px;color:inherit;'
                   f'text-decoration:none"><span><b>{_bw_e(b["nummer"])}</b>{v}<br>'
                   f'<span style="color:var(--muted);font-size:12px">{_bw_e(vs.ARTEN[b["art"]])} · {bw.datum_de(b["datum"])} · '
                   f'{_bw_e(vs.betrag_text(b["betrag"], b["waehrung"]))}</span></span>{_vs_status_badge(b)}</a>')
    warn = ""
    if offene:
        warn = (f'<div class="alert alert-warn" style="margin-bottom:10px;font-size:13px">'
                f'{len(offene)} Buchung(en) warten auf deine Bestätigung. Bitte antippen und bestätigen.</div>')
    person = erg["personen"].get(info["kuerzel"])
    zus = _vs_zusammenfassung_html(person) if person else ""
    return f"""<div class="card" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">💵 Reisevorschuss / Bargeld</span></div>
      <div class="card-body">
        <p style="font-size:12px;color:var(--muted);margin:0 0 10px 0">
          Hier siehst du Vorschuss und Rückgabe und bestätigst sie. Hast du im Reiseland selbst Geld abgehoben
          oder gewechselt, trage es unten ein.</p>
        {warn}{zeilen}{zus}
        <a href="/portal/{token}/vorschuss/neu" class="btn btn-secondary"
           style="width:100%;display:block;text-align:center;margin-top:10px">+ Geldautomat / Wechselstube eintragen</a>
      </div>
    </div>"""


def _vs_eigene(db, info: dict, bid: int):
    d = vs.laden(db, bid)
    if not d or d["reise_code"] != info["reise_code"] or d["kuerzel"] != info["kuerzel"]:
        return None
    return d


def _vs_portal_form_seite(token: str, info: dict, d: dict, fehler: list, bid: int | None) -> str:
    version_hinweis = (f' <span style="font-size:12px;color:var(--muted)">(Korrektur, Version {d["version"]})</span>'
                       if d.get("version", 1) > 1 else "")
    loeschen = ""
    if bid:
        loeschen = (f'<form method="post" action="/portal/{token}/vorschuss/{bid}/loeschen" '
                    f'onsubmit="return confirm(\'Eintrag wirklich löschen?\')" style="margin-top:8px">'
                    f'<button type="submit" class="btn btn-secondary" style="width:100%;color:#b91c1c">'
                    f'🗑 Eintrag löschen</button></form>')
    bid_feld = f'<input type="hidden" name="bid" value="{bid}">' if bid else ""
    return f"""{_BW_CSS}
    <div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 4px 0">💵 Bargeld selbst beschafft{version_hinweis}</h1>
      <p style="font-size:13px;color:var(--muted);margin:0 0 14px 0">Reise <b>{_bw_e(info["reise_code"])}</b> – {_bw_e(info["titel"])}.
        Für Geld, das du im Reiseland selbst abgehoben oder gewechselt hast. Den Kontoauszug oder Wechselbeleg
        lädst du zusätzlich über „Beleg hochladen“ hoch.</p>
      {_vs_fehlerbox(fehler)}
      <form method="post" action="/portal/{token}/vorschuss/speichern" id="vsform">
        {bid_feld}
        {_vs_form_felder(d, True)}
        <button type="submit" class="btn btn-primary" style="width:100%;margin-top:6px">Weiter zur Bestätigung →</button>
      </form>
      {loeschen}
      <a href="/portal/{token}" class="btn btn-secondary" style="width:100%;margin-top:8px;text-align:center;display:block">← Zurück zur Übersicht</a>
    </div></div>
    {_VS_FORM_JS}"""


@app.get("/portal/{token}/vorschuss/neu", response_class=HTMLResponse)
def portal_vorschuss_neu(token: str):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    d = {"art": "eigenbeschaffung", "waehrung": "", "version": 1}
    return HTMLResponse(portal_shell("Bargeld selbst beschafft", _vs_portal_form_seite(token, info, d, [], None)))


@app.get("/portal/{token}/vorschuss/{bid}/bearbeiten", response_class=HTMLResponse)
def portal_vorschuss_bearbeiten(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
    finally:
        db.close()
    if not d or d["art"] != "eigenbeschaffung":
        return _bw_nicht_gefunden(token)
    if d["status"] != "offen":
        return RedirectResponse(f"/portal/{token}/vorschuss/{bid}", status_code=303)
    return HTMLResponse(portal_shell("Bargeld selbst beschafft", _vs_portal_form_seite(token, info, d, [], bid)))


@app.post("/portal/{token}/vorschuss/speichern")
async def portal_vorschuss_speichern(token: str, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    form = await request.form()
    try:
        bid = int(form.get("bid") or 0) or None
    except ValueError:
        bid = None
    d = _vs_form_aus_request(form, "eigenbeschaffung")
    d.update({"reise_code": info["reise_code"], "kuerzel": info["kuerzel"], "version": 1})
    db = get_db()
    try:
        if bid:
            alt = _vs_eigene(db, info, bid)
            if not alt or alt["art"] != "eigenbeschaffung":
                return _bw_nicht_gefunden(token)
            if alt["status"] != "offen":
                return RedirectResponse(f"/portal/{token}/vorschuss/{bid}", status_code=303)
            d["version"] = alt["version"]
        fehler = _vs_fehler_sammeln(d)
        if fehler:
            return HTMLResponse(portal_shell("Bargeld selbst beschafft", _vs_portal_form_seite(token, info, d, fehler, bid)))
        neu = vs.speichern(db, d, bid)
        db.commit()
    except Exception as e:
        try:
            db.rollback()
        except Exception:
            pass
        return HTMLResponse(portal_shell("Fehler beim Speichern",
            '<div class="card"><div class="card-body"><p>Der Eintrag konnte nicht gespeichert werden. Bitte versuch es '
            'gleich noch einmal oder melde dich beim Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{_bw_e(e)}</p>'
            f'<a href="/portal/{token}" class="btn btn-secondary">← Zurück</a></div></div>'), status_code=500)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/vorschuss/{neu}/bestaetigen", status_code=303)


def _vs_bestaetigen_seite(token: str, info: dict, d: dict, fehler: str = "", name_wert: str = "") -> str:
    fehler_html = f'<div class="alert alert-err" style="margin-bottom:14px">{_bw_e(fehler)}</div>' if fehler else ""
    text = {"auszahlung": "Ich bestätige, den Betrag als Reisevorschuss für diese Reise erhalten zu haben. "
                          "Er wird mit den tatsächlichen Reisekosten abgerechnet, nicht verbrauchtes Bargeld gebe ich zurück.",
            "rueckgabe": "Ich bestätige, den Betrag in bar zurückgegeben zu haben.",
            "eigenbeschaffung": "Ich bestätige, das Bargeld wie angegeben selbst beschafft zu haben und dass die "
                                "Angaben vollständig und richtig sind."}[d["art"]]
    bearbeiten = ""
    if d["art"] == "eigenbeschaffung":
        bearbeiten = (f'<a href="/portal/{token}/vorschuss/{d["id"]}/bearbeiten" class="btn btn-secondary" '
                      f'style="width:100%;display:block;text-align:center;margin-top:8px">← Angaben ändern</a>')
    else:
        bearbeiten = ('<p style="font-size:12px;color:var(--muted)">Stimmt etwas nicht? Dann nicht bestätigen, '
                      'sondern beim Organisator melden.</p>')
    return f"""<div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 12px 0">💵 {_bw_e(vs.ARTEN[d["art"]])} bestätigen</h1>
      {fehler_html}
      {_vs_detail_html(d, info["klarname"], None, "", False)}
      <form method="post" action="/portal/{token}/vorschuss/{d["id"]}/bestaetigen" id="bw_best_form">
        <h3 style="font-size:14px;margin:18px 0 8px 0">Bestätigung</h3>
        <label class="bw-opt"><input type="checkbox" name="haken" value="1"> {_bw_e(text)}</label>
        <div class="form-group" style="margin-top:8px"><label style="font-size:12px">
          Vollständiger Name als Bestätigung <span class="required">*</span></label>
          <input type="text" name="name_eingabe" value="{_bw_e(name_wert or info["klarname"])}" autocomplete="off"
                 placeholder="{_bw_e(info["klarname"])}"></div>
        <div class="form-group"><label style="font-size:12px">Unterschrift (optional, mit Finger oder Maus)</label>
          <canvas id="bw_sig" class="bw-sig" width="600" height="200"></canvas>
          <button type="button" id="bw_sig_clear" class="btn btn-secondary btn-sm" style="margin:6px 0 4px 0;width:auto">Unterschrift löschen</button>
          <input type="hidden" name="signatur" id="bw_sig_data"></div>
        <p style="font-size:12px;color:var(--muted);margin:12px 0">
          Mit „Verbindlich bestätigen“ wird die Buchung gesperrt. Zeitpunkt, Name und eine Prüfsumme werden
          gespeichert. Spätere Änderungen sind nur als neue Version möglich.</p>
        <button type="submit" class="btn btn-success" style="width:100%">✓ Verbindlich bestätigen</button>
        {bearbeiten}
        <a href="/portal/{token}" class="btn btn-secondary" style="width:100%;display:block;text-align:center;margin-top:8px">Später bestätigen</a>
      </form>{_BW_SIG_JS}
    </div></div>"""


@app.get("/portal/{token}/vorschuss/{bid}/bestaetigen", response_class=HTMLResponse)
def portal_vorschuss_bestaetigen_seite(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
    finally:
        db.close()
    if not d:
        return _bw_nicht_gefunden(token)
    if d["status"] != "offen":
        return RedirectResponse(f"/portal/{token}/vorschuss/{bid}", status_code=303)
    return HTMLResponse(portal_shell("Bestätigen", _vs_bestaetigen_seite(token, info, d)))


@app.post("/portal/{token}/vorschuss/{bid}/bestaetigen")
async def portal_vorschuss_bestaetigen(token: str, bid: int, request: Request):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    form = await request.form()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        if d["status"] != "offen":
            return RedirectResponse(f"/portal/{token}/vorschuss/{bid}", status_code=303)
        name_eingabe = (form.get("name_eingabe") or "").strip()
        try:
            vs.bestaetigen(db, bid, info["klarname"], name_eingabe, bool(form.get("haken")),
                           form.get("signatur") or None, _bw_client_ip(request), request.headers.get("user-agent", ""))
            db.commit()
        except ValueError as e:
            db.rollback()
            return HTMLResponse(portal_shell("Bestätigen", _vs_bestaetigen_seite(token, info, d, str(e), name_eingabe)),
                                status_code=400)
    except Exception as e:
        try:
            db.rollback()
        except Exception:
            pass
        return HTMLResponse(portal_shell("Fehler",
            '<div class="card"><div class="card-body"><p>Die Bestätigung konnte nicht gespeichert werden. Es wurde nichts '
            'verändert. Bitte versuch es gleich noch einmal oder melde dich beim Organisator.</p>'
            f'<p style="font-size:11px;color:#94a3b8">{_bw_e(e)}</p>'
            f'<a href="/portal/{token}/vorschuss/{bid}/bestaetigen" class="btn btn-secondary">← Zurück</a></div></div>'),
            status_code=500)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/vorschuss/{bid}?ok=1", status_code=303)


@app.get("/portal/{token}/vorschuss/{bid}", response_class=HTMLResponse)
def portal_vorschuss_ansicht(token: str, bid: int, ok: int = 0):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
        if not d:
            return _bw_nicht_gefunden(token)
        if d["status"] == "offen":
            return RedirectResponse(f"/portal/{token}/vorschuss/{bid}/bestaetigen", status_code=303)
        alle = vs.versionen(db, d["nummer"])
    finally:
        db.close()
    banner = ""
    if ok:
        banner = ('<div class="alert alert-ok" style="margin-bottom:14px">✓ Bestätigt und gespeichert. '
                  'Die Buchung liegt jetzt beim Organisator.</div>')
    if d["status"] == "ersetzt":
        banner += ('<div class="alert alert-warn" style="margin-bottom:14px">Diese Version wurde durch eine neuere ersetzt '
                   'und bleibt nur zur Nachvollziehbarkeit erhalten.</div>')
    versionen_html = ""
    if len(alle) > 1:
        versionen_html = '<h3 style="font-size:14px;margin:16px 0 6px 0">Versionen</h3>' + "".join(
            f'<div style="font-size:13px;padding:4px 0"><a href="/portal/{token}/vorschuss/{v["id"]}">Version {v["version"]}</a> · '
            f'{_vs_status_badge(v)}</div>' for v in alle)
    korrektur = ""
    if d["status"] == "bestaetigt" and d["art"] == "eigenbeschaffung":
        korrektur = (f'<form method="post" action="/portal/{token}/vorschuss/{bid}/korrektur" '
                     f'onsubmit="return confirm(\'Eine Korrektur erzeugt eine neue Version, die erneut bestätigt '
                     f'werden muss. Fortfahren?\')" style="margin-top:10px"><button type="submit" '
                     f'class="btn btn-secondary" style="width:100%">✏ Korrigieren (neue Version)</button></form>')
    elif d["status"] == "bestaetigt":
        korrektur = ('<p style="font-size:12px;color:var(--muted);margin-top:10px">Korrekturen an Auszahlung und '
                     'Rückgabe macht der Organisator. Danach bestätigst du die neue Version erneut.</p>')
    content = f"""<div class="card"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 12px 0">💵 {_bw_e(vs.ARTEN[d["art"]])}</h1>
      {banner}
      {_vs_detail_html(d, info["klarname"], vs.integritaet_ok(d), f"/portal/{token}/vorschuss/{bid}/pdf", False)}
      {korrektur}{versionen_html}
      <a href="/portal/{token}" class="btn btn-primary" style="width:100%;display:block;text-align:center;margin-top:12px">← Zurück zur Übersicht</a>
    </div></div>"""
    return HTMLResponse(portal_shell(f"{d['nummer']}", content))


@app.post("/portal/{token}/vorschuss/{bid}/korrektur")
def portal_vorschuss_korrektur(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
        if not d or d["art"] != "eigenbeschaffung":
            return _bw_nicht_gefunden(token)
        try:
            neu = vs.korrektur_starten(db, bid)
            db.commit()
        except ValueError:
            db.rollback()
            cur = db.cursor()
            cur.execute(f"SELECT id FROM bargeld_buchungen WHERE ersetzt_id={ph()} AND status='offen'", (bid,))
            r = cur.fetchone(); cur.close()
            neu = (r[0] if isinstance(r, tuple) else r["id"]) if r else None
            if not neu:
                return RedirectResponse(f"/portal/{token}/vorschuss/{bid}", status_code=303)
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}/vorschuss/{neu}/bearbeiten", status_code=303)


@app.post("/portal/{token}/vorschuss/{bid}/loeschen")
def portal_vorschuss_loeschen(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
        if d and d["status"] == "offen" and d["art"] == "eigenbeschaffung":
            vs.loeschen(db, bid)
            db.commit()
    finally:
        db.close()
    return RedirectResponse(f"/portal/{token}", status_code=303)


@app.get("/portal/{token}/vorschuss/{bid}/pdf")
def portal_vorschuss_pdf(token: str, bid: int):
    info = zugang_aus_token(token)
    if not info:
        return _bw_ungueltig()
    db = get_db()
    try:
        d = _vs_eigene(db, info, bid)
    finally:
        db.close()
    if not d or not d.get("s3_pdf"):
        return _bw_nicht_gefunden(token)
    return _vs_pdf_antwort(d)


# ── Organisator ───────────────────────────────────────────────────────────────
def _vs_kein_zugriff():
    return HTMLResponse(shell("Kein Zugriff", '<div class="alert alert-err">Nur Organisatoren haben Zugriff.</div>'),
                        status_code=403)


def _vs_selbst_sperre(request: Request, rcode: str, kuerzel: str):
    """v3.84: Ein Organisator erfasst, bewertet oder ändert keinen Vorschuss und keine Rückgabe für sich selbst.
    Gibt eine fertige Antwortseite zurück (oder None, wenn alles in Ordnung ist)."""
    t = pr.vorschuss_selbst_text(request.session.get("kuerzel"), kuerzel)
    if not t:
        return None
    return HTMLResponse(shell("Nicht möglich", f'<div class="alert alert-err">{t}</div>'
                              f'<a href="/reise/{_bw_e(rcode)}/vorschuss" class="btn btn-secondary">← Zurück</a>'),
                        status_code=403)


def _vs_abrechnung_html(code: str, erg: dict) -> str:
    """Abrechnung je Mitarbeiter und Währung."""
    out = ""
    for k, p in erg["personen"].items():
        zeilen = ""
        details = ""
        for c, x in sorted(p["waehrungen"].items()):
            def t(v):
                return vs.betrag_text(v, c) if v else "–"
            rest = ("–" if x["rueckgabe_offen"] <= 0.005 else
                    f'<b style="color:#b45309">{_bw_e(vs.betrag_text(x["rueckgabe_offen"], c))}</b>'
                    + ("" if x["rueckgabe_offen_eur"] is None else f'<br><span style="color:var(--muted);font-size:11px">≈ {x["rueckgabe_offen_eur"]:.2f} EUR</span>'))
            eigen = ("–" if x["eigenanteil"] <= 0.005 else
                     f'<b style="color:#166534">{_bw_e(vs.betrag_text(x["eigenanteil"], c))}</b>'
                     + ("" if x["eigenanteil_eur"] is None else f'<br><span style="color:var(--muted);font-size:11px">≈ {x["eigenanteil_eur"]:.2f} EUR</span>'))
            kurs = "–" if c == "EUR" else _vs_kurs4(x["kurs_V"])
            kerg = _vs_eur_signed(x["kursergebnis"])
            zeilen += (f'<tr><td><b>{c}</b></td><td style="text-align:right">{_bw_e(t(x["V"]))}</td>'
                       f'<td style="text-align:right">{_bw_e(t(x["T"]))}</td><td style="text-align:right">{_bw_e(t(x["R"]))}</td>'
                       f'<td style="text-align:right">{_bw_e(t(x["A"]))}<br><span style="color:var(--muted);font-size:11px">{len(x["belege"])} Beleg(e)</span></td>'
                       f'<td style="text-align:right">{rest}</td><td style="text-align:right">{eigen}</td>'
                       f'<td style="text-align:right">{kurs}</td><td style="text-align:right">{kerg}</td></tr>')
            for wtxt in x["warnungen"]:
                details += f'<div class="alert alert-warn" style="font-size:12px;margin:6px 0">⚠ {c}: {_bw_e(wtxt)}</div>'
            if c != "EUR" and x["bewertung_eur_je_fw"] and x["belege"]:
                aend = [{"id": b["id"], "anbieter": b["anbieter"], "betrag": b["betrag"], "alt": b["eur_final"],
                         "neu": round(b["betrag"] * x["bewertung_eur_je_fw"], 2),
                         "frei": b["eur_final"] is None or (b["kurs_quelle"] or "").startswith("Bargeld-Konto")} for b in x["belege"]]
                zl = ""
                for a in aend:
                    alt_txt = "–" if a["alt"] is None else f'{a["alt"]:.2f}'
                    zl += (f'<tr><td>#{a["id"]}</td><td>{_bw_e(a["anbieter"] or "–")}</td>'
                           f'<td style="text-align:right">{_bw_e(vs.betrag_text(a["betrag"], c))}</td>'
                           f'<td style="text-align:right">{alt_txt}</td>'
                           f'<td style="text-align:right"><b>{a["neu"]:.2f}</b></td>'
                           f'<td>{"" if a["frei"] else "bleibt (manuell gesetzt)"}</td></tr>')
                kurs_je = f'{x["bewertung_eur_je_fw"]:.6f}'.replace(".", ",")
                details += f"""<details style="margin:8px 0"><summary style="cursor:pointer;font-size:13px">
                  Bar-Belege in {c} bewerten: 1 {c} = {kurs_je} EUR ({len(aend)} Beleg(e))</summary>
                  <div class="table-wrap"><table><thead><tr><th>Beleg</th><th>Anbieter</th><th style="text-align:right">Betrag</th>
                  <th style="text-align:right">EUR final alt</th><th style="text-align:right">EUR final neu</th><th></th></tr></thead>
                  <tbody>{zl}</tbody></table></div>
                  <form method="post" action="/reise/{_bw_e(code)}/vorschuss/bewerten" style="margin-top:8px">
                    <input type="hidden" name="kuerzel" value="{_bw_e(k)}"><input type="hidden" name="waehrung" value="{c}">
                    <button type="submit" class="btn btn-primary btn-sm">Bewertung in die Belege übernehmen</button>
                  </form></details>"""
        if not zeilen:
            continue
        vorlaeufig = ""
        if p["offen"]:
            vorlaeufig = ('<div class="alert alert-warn" style="font-size:12px;margin:0 0 8px 0">Vorläufig: Es gibt unbestätigte '
                          'Buchungen. „Rückgabe offen“ und „Erstattung“ sind erst nach der Bestätigung verlässlich.</div>')
        out += f"""<div class="card" style="margin-bottom:16px">
          <div class="card-header"><span class="card-title">📊 Abrechnung {_bw_e(p["name"])}</span>
            {f'<span style="font-size:12px;color:#b45309">{p["offen"]} Buchung(en) noch nicht bestätigt (zählen noch nicht)</span>' if p["offen"] else ""}</div>
          <div class="table-wrap"><table>
            <thead><tr><th>Währung</th><th style="text-align:right">Ausgezahlt</th><th style="text-align:right">Selbst beschafft</th>
              <th style="text-align:right">Zurückgegeben</th><th style="text-align:right">Bar-Belege</th>
              <th style="text-align:right">Rückgabe offen</th><th style="text-align:right">Erstattung (Eigenanteil)</th>
              <th style="text-align:right">Kurs Auszahlung (1 EUR =)</th><th style="text-align:right">Kursergebnis</th></tr></thead>
            <tbody>{zeilen}</tbody></table></div>
          <div class="card-body">{vorlaeufig}{details}</div></div>"""
    if erg["unzugeordnet"]:
        liste = "".join(f'<li><a href="/beleg/{b["id"]}">#{b["id"]}</a> {_bw_e(b["anbieter"] or "–")} · '
                        f'{_bw_e(vs.betrag_text(b["betrag"], b["waehrung"]))} · Reisender: {_bw_e(b["reisender"] or "–")}</li>'
                        for b in erg["unzugeordnet"])
        out += ('<div class="alert alert-warn" style="margin-bottom:16px"><b>Bar-Belege ohne eindeutigen Mitarbeiter</b> '
                '(bitte am Beleg über „Daten nachtragen“ den Reisenden eintragen):'
                f'<ul style="margin:6px 0 0 18px">{liste}</ul></div>')
    return out


@app.get("/reise/{code}/vorschuss", response_class=HTMLResponse)
def vorschuss_uebersicht(request: Request, code: str, ok: str = ""):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    db = get_db()
    try:
        cur = db.cursor()
        cur.execute(f"SELECT titel FROM reisen WHERE code={ph()}", (rcode,))
        r = cur.fetchone(); cur.close()
        if not r:
            return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Reise nicht gefunden.</div>'), status_code=404)
        titel = r[0] if isinstance(r, tuple) else r["titel"]
        teilnehmer = reisende_der_reise(rcode)
        buchungen = vs.liste_reise(db, rcode)
        erg = vs.abrechnung(db, rcode)
    finally:
        db.close()
    personen = {}
    for m in teilnehmer:
        personen[m[0] if isinstance(m, tuple) else m["kuerzel"]] = m[1] if isinstance(m, tuple) else m["klarname"]
    for b in buchungen:
        personen.setdefault(b["kuerzel"], erg["personen"].get(b["kuerzel"], {}).get("name", b["kuerzel"]))
    banner = ""
    if ok == "gespeichert":
        banner = ('<div class="alert alert-ok" style="margin-bottom:14px">Gespeichert. Die Buchung wartet jetzt auf die '
                  'Bestätigung des Mitarbeiters (im Portal-Link).</div>')
    elif ok == "bewertet":
        banner = '<div class="alert alert-ok" style="margin-bottom:14px">Die Bar-Belege wurden bewertet.</div>'
    karten = ""
    for k, name in personen.items():
        zeilen = ""
        for b in [x for x in buchungen if x["kuerzel"] == k]:
            akt = f'<a href="/vorschuss/{b["id"]}" class="btn btn-secondary btn-sm">Ansehen</a> '
            if b["status"] == "offen" and b["art"] in ("auszahlung", "rueckgabe"):
                akt += (f'<a href="/reise/{rcode}/vorschuss/{b["id"]}/bearbeiten" class="btn btn-secondary btn-sm">Bearbeiten</a> ')
            if b["status"] == "offen":
                akt += (f'<form method="post" action="/reise/{rcode}/vorschuss/{b["id"]}/loeschen" style="display:inline" '
                        f'onsubmit="return confirm(\'Buchung wirklich löschen?\')"><button type="submit" '
                        f'class="btn btn-secondary btn-sm" style="color:#b91c1c">Löschen</button></form>')
            if b["status"] == "bestaetigt" and b["art"] in ("auszahlung", "rueckgabe"):
                akt += (f'<form method="post" action="/reise/{rcode}/vorschuss/{b["id"]}/korrektur" style="display:inline" '
                        f'onsubmit="return confirm(\'Korrektur erzeugt eine neue Version, die der Mitarbeiter erneut bestätigen muss. Fortfahren?\')">'
                        f'<button type="submit" class="btn btn-secondary btn-sm">Korrigieren</button></form>')
            zeilen += (f'<tr><td><b>{_bw_e(b["nummer"])}</b>{" v" + str(b["version"]) if b["version"] > 1 else ""}</td>'
                       f'<td>{_bw_e(vs.ARTEN[b["art"]])}</td><td>{bw.datum_de(b["datum"])}</td>'
                       f'<td style="text-align:right">{_bw_e(vs.betrag_text(b["betrag"], b["waehrung"]))}</td>'
                       f'<td style="text-align:right">{"–" if b["waehrung"] == "EUR" else _vs_kurs4(b["kurs"])}</td>'
                       f'<td style="text-align:right">{_bw_e(vs.betrag_text(b["eur_betrag"], "EUR"))}</td>'
                       f'<td>{_vs_status_badge(b)}</td><td>{akt}</td></tr>')
        tab = (f'<div class="table-wrap"><table><thead><tr><th>Nr.</th><th>Art</th><th>Datum</th>'
               f'<th style="text-align:right">Betrag</th><th style="text-align:right">Kurs (1 EUR =)</th>'
               f'<th style="text-align:right">EUR</th><th>Status</th><th></th></tr></thead><tbody>{zeilen}</tbody></table></div>'
               if zeilen else '<div class="empty-state" style="padding:14px">Noch keine Buchungen.</div>')
        karten += f"""<div class="card" style="margin-bottom:16px">
          <div class="card-header"><span class="card-title">👤 {_bw_e(name)} <span style="color:var(--muted);font-weight:400">({_bw_e(k)})</span></span>
            {('<span style="font-size:12px;color:var(--muted)">Eigener Vorschuss: bitte einen anderen Organisator erfassen lassen</span>'
              if k == request.session.get("kuerzel") else
              f'<span><a href="/reise/{rcode}/vorschuss/neu?kuerzel={_bw_e(k)}&art=auszahlung" class="btn btn-primary btn-sm">+ Auszahlung</a> '
              f'<a href="/reise/{rcode}/vorschuss/neu?kuerzel={_bw_e(k)}&art=rueckgabe" class="btn btn-secondary btn-sm">+ Rückgabe</a></span>')}</div>
          {tab}</div>"""
    content = f"""{_BW_CSS}
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:16px;flex-wrap:wrap">
      <a href="/reise/{rcode}" class="btn btn-secondary">← Reise {rcode}</a>
      <h1 class="page-title" style="margin:0">💵 Reisevorschuss {rcode} – {_bw_e(titel)}</h1>
    </div>
    <p style="font-size:13px;color:var(--muted);margin:0 0 14px 0">Auszahlung und Rückgabe erfassen Sie hier mit Kurs von Hand,
      der Mitarbeiter bestätigt im Portal. Selbst beschafftes Bargeld trägt der Mitarbeiter im Portal ein.
      In die Abrechnung zählen nur bestätigte Buchungen.</p>
    {banner}{karten or '<div class="alert alert-warn">Dieser Reise sind keine Mitarbeiter zugeordnet.</div>'}
    {_vs_abrechnung_html(rcode, erg)}"""
    return HTMLResponse(shell(f"Vorschuss {rcode}", content, "reisen"))


def _vs_org_form_seite(code: str, d: dict, fehler: list, bid: int | None, name: str, aussteller: str = "") -> str:
    art = d["art"]
    titel = {"auszahlung": "Vorschuss auszahlen", "rueckgabe": "Rückgabe Bargeld erfassen"}[art]
    bid_feld = f'<input type="hidden" name="bid" value="{bid}">' if bid else ""
    version_hinweis = (f' <span style="font-size:12px;color:var(--muted)">(Korrektur, Version {d["version"]})</span>'
                       if d.get("version", 1) > 1 else "")
    return f"""{_BW_CSS}
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:16px;flex-wrap:wrap">
      <a href="/reise/{code}/vorschuss" class="btn btn-secondary">← Vorschuss {code}</a>
      <h1 class="page-title" style="margin:0">💵 {titel}{version_hinweis}</h1>
    </div>
    <div class="card" style="max-width:640px"><div class="card-body">
      <p style="font-size:13px;margin:0 0 12px 0">Mitarbeiter: <b>{_bw_e(name)}</b> · Reise <b>{_bw_e(code)}</b></p>
      {_vs_fehlerbox(fehler)}
      <form method="post" action="/reise/{code}/vorschuss/speichern" id="vsform">
        {bid_feld}<input type="hidden" name="kuerzel" value="{_bw_e(d["kuerzel"])}"><input type="hidden" name="art" value="{art}">
        {_vs_form_felder(d, False)}
        <p style="font-size:12px;color:var(--muted)">Mit dem Speichern erfassen Sie die Buchung unter Ihrem Login
          ({_bw_e(aussteller)}). Danach bestätigt der Mitarbeiter im Portal.</p>
        <button type="submit" class="btn btn-primary">Speichern</button>
        <a href="/reise/{code}/vorschuss" class="btn btn-secondary">Abbrechen</a>
      </form>
    </div></div>
    {_VS_FORM_JS}"""


def _vs_pruefe_reise_und_person(db, code: str, kuerzel: str):
    cur = db.cursor()
    cur.execute(f"SELECT COUNT(*) FROM reisen WHERE code={ph()}", (code,))
    reise_da = (cur.fetchone() or [0])[0]
    cur.close()
    return bool(reise_da) and bool(kuerzel)


@app.get("/reise/{code}/vorschuss/neu", response_class=HTMLResponse)
def vorschuss_neu(request: Request, code: str, kuerzel: str = "", art: str = "auszahlung"):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    if art not in ("auszahlung", "rueckgabe"):
        art = "auszahlung"
    gesperrt = _vs_selbst_sperre(request, rcode, kuerzel)
    if gesperrt:
        return gesperrt
    db = get_db()
    try:
        if not _vs_pruefe_reise_und_person(db, rcode, kuerzel):
            return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
        name = _vs_name(db, kuerzel)
    finally:
        db.close()
    d = {"art": art, "kuerzel": kuerzel, "waehrung": "", "datum": date.today().isoformat(), "version": 1}
    return HTMLResponse(shell("Vorschuss", _vs_org_form_seite(rcode, d, [], None, name, request.session.get("klarname") or request.session.get("kuerzel") or ""), "reisen"))


@app.get("/reise/{code}/vorschuss/{bid}/bearbeiten", response_class=HTMLResponse)
def vorschuss_bearbeiten(request: Request, code: str, bid: int):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    db = get_db()
    try:
        d = vs.laden(db, bid)
        name = _vs_name(db, d["kuerzel"]) if d else ""
    finally:
        db.close()
    if not d or d["reise_code"] != rcode or d["art"] not in ("auszahlung", "rueckgabe"):
        return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
    gesperrt = _vs_selbst_sperre(request, rcode, d["kuerzel"])
    if gesperrt:
        return gesperrt
    if d["status"] != "offen":
        return RedirectResponse(f"/vorschuss/{bid}", status_code=303)
    return HTMLResponse(shell("Vorschuss", _vs_org_form_seite(rcode, d, [], bid, name, request.session.get("klarname") or request.session.get("kuerzel") or ""), "reisen"))


@app.post("/reise/{code}/vorschuss/speichern")
async def vorschuss_speichern(request: Request, code: str):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    form = await request.form()
    art = form.get("art") or ""
    if art not in ("auszahlung", "rueckgabe"):
        return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
    try:
        bid = int(form.get("bid") or 0) or None
    except ValueError:
        bid = None
    kuerzel = (form.get("kuerzel") or "").strip()
    gesperrt = _vs_selbst_sperre(request, rcode, kuerzel)
    if gesperrt:
        return gesperrt
    d = _vs_form_aus_request(form, art)
    d.update({"reise_code": rcode, "kuerzel": kuerzel, "version": 1,
              "aussteller_kuerzel": request.session.get("kuerzel"),
              "aussteller_name": request.session.get("klarname") or request.session.get("kuerzel"),
              "aussteller_am": bw.jetzt_utc_iso()})
    db = get_db()
    try:
        if not _vs_pruefe_reise_und_person(db, rcode, kuerzel):
            return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
        name = _vs_name(db, kuerzel)
        if bid:
            alt = vs.laden(db, bid)
            if not alt or alt["reise_code"] != rcode or alt["kuerzel"] != kuerzel or alt["status"] != "offen" \
                    or alt["art"] not in ("auszahlung", "rueckgabe"):
                return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
            d["version"] = alt["version"]
        fehler = _vs_fehler_sammeln(d)
        if fehler:
            return HTMLResponse(shell("Vorschuss", _vs_org_form_seite(rcode, d, fehler, bid, name, request.session.get("klarname") or request.session.get("kuerzel") or ""), "reisen"))
        vs.speichern(db, d, bid)
        db.commit()
    except Exception as e:
        try:
            db.rollback()
        except Exception:
            pass
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">Speichern fehlgeschlagen: {_bw_e(e)}</div>'
                                  f'<a href="/reise/{rcode}/vorschuss" class="btn btn-secondary">← Zurück</a>'), status_code=500)
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}/vorschuss?ok=gespeichert", status_code=303)


@app.post("/reise/{code}/vorschuss/{bid}/loeschen")
def vorschuss_loeschen(request: Request, code: str, bid: int):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    db = get_db()
    try:
        d = vs.laden(db, bid)
        if d:
            gesperrt = _vs_selbst_sperre(request, rcode, d["kuerzel"])
            if gesperrt:
                return gesperrt
        if d and d["reise_code"] == rcode and d["status"] == "offen":
            vs.loeschen(db, bid)
            db.commit()
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)


@app.post("/reise/{code}/vorschuss/{bid}/korrektur")
def vorschuss_korrektur(request: Request, code: str, bid: int):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    db = get_db()
    try:
        d = vs.laden(db, bid)
        if not d or d["reise_code"] != rcode or d["art"] not in ("auszahlung", "rueckgabe"):
            return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
        gesperrt = _vs_selbst_sperre(request, rcode, d["kuerzel"])
        if gesperrt:
            return gesperrt
        try:
            neu = vs.korrektur_starten(db, bid)
            db.commit()
        except ValueError:
            db.rollback()
            cur = db.cursor()
            cur.execute(f"SELECT id FROM bargeld_buchungen WHERE ersetzt_id={ph()} AND status='offen'", (bid,))
            r = cur.fetchone(); cur.close()
            neu = (r[0] if isinstance(r, tuple) else r["id"]) if r else None
            if not neu:
                return RedirectResponse(f"/reise/{rcode}/vorschuss", status_code=303)
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}/vorschuss/{neu}/bearbeiten", status_code=303)


@app.post("/reise/{code}/vorschuss/bewerten")
async def vorschuss_bewerten(request: Request, code: str):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    rcode = code.upper()
    form = await request.form()
    gesperrt = _vs_selbst_sperre(request, rcode, (form.get("kuerzel") or "").strip())
    if gesperrt:
        return gesperrt
    db = get_db()
    try:
        vs.belege_bewerten(db, rcode, (form.get("kuerzel") or "").strip(),
                           (form.get("waehrung") or "").strip().upper(), anwenden=True)
        db.commit()
    finally:
        db.close()
    return RedirectResponse(f"/reise/{rcode}/vorschuss?ok=bewertet", status_code=303)


@app.get("/vorschuss/{bid}", response_class=HTMLResponse)
def vorschuss_detail(request: Request, bid: int):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    db = get_db()
    try:
        d = vs.laden(db, bid)
        if not d:
            return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Buchung nicht gefunden.</div>'), status_code=404)
        name = _vs_name(db, d["kuerzel"])
        alle = vs.versionen(db, d["nummer"])
    finally:
        db.close()
    links = f'<a href="/reise/{_bw_e(d["reise_code"])}/vorschuss" class="btn btn-secondary">← Vorschuss {_bw_e(d["reise_code"])}</a> '
    if d["beleg_id"]:
        links += f'<a href="/beleg/{d["beleg_id"]}" class="btn btn-secondary">📎 Beleg #{d["beleg_id"]}</a>'
    vers = ""
    if len(alle) > 1:
        vers = '<h3 style="font-size:14px;margin:16px 0 6px 0">Versionen</h3>' + "".join(
            f'<div style="font-size:13px;padding:3px 0"><a href="/vorschuss/{v["id"]}">Version {v["version"]}</a> · '
            f'{_vs_status_badge(v)} · {_bw_e(bw.lokal_text(v["bestaetigt_am"]))} · '
            f'{"✓ unverändert" if vs.integritaet_ok(v) else ("–" if v["status"] == "offen" else "✖ Prüfsumme weicht ab")}</div>'
            for v in alle)
    content = f"""<div style="margin-bottom:14px">{links}</div>
    <div class="card" style="max-width:760px"><div class="card-body">
      <h1 class="page-title" style="margin:0 0 12px 0">💵 {_bw_e(d["nummer"])}</h1>
      {_vs_detail_html(d, name, vs.integritaet_ok(d) if d["status"] != "offen" else None, f"/vorschuss/{bid}/pdf", True)}
      {vers}
    </div></div>"""
    return HTMLResponse(shell(f"Vorschuss {d['nummer']}", content, "reisen"))


@app.get("/vorschuss/{bid}/pdf")
def vorschuss_pdf(request: Request, bid: int):
    if not ist_organisator(request):
        return _vs_kein_zugriff()
    db = get_db()
    try:
        d = vs.laden(db, bid)
    finally:
        db.close()
    if not d or not d.get("s3_pdf"):
        return HTMLResponse(shell("Nicht gefunden", '<div class="alert alert-err">Kein PDF vorhanden.</div>'), status_code=404)
    return _vs_pdf_antwort(d)


# ── Einbindung in Beleg-Detailseite, Abschluss und ToDo ───────────────────────
def _vorschuss_karte(bid: int) -> str:
    try:
        db = get_db()
        try:
            liste = vs.zu_beleg(db, bid)
        finally:
            db.close()
    except Exception:
        return ""
    if not liste:
        return ""
    zeilen = "".join(
        f'<div style="padding:8px 0;font-size:13px"><a href="/vorschuss/{d["id"]}" style="color:#2563eb"><b>{_bw_e(d["nummer"])}</b></a> '
        f'· Version {d["version"]} {_vs_status_badge(d)}<br><span style="color:var(--muted);font-size:12px">'
        f'{_bw_e(vs.ARTEN[d["art"]])} · {bw.datum_de(d["datum"])} · {_bw_e(vs.betrag_text(d["betrag"], d["waehrung"]))}</span></div>'
        for d in liste)
    return (f'<div class="card"><div class="card-header"><span class="card-title">💵 Bargeld-Konto</span></div>'
            f'<div class="card-body">{zeilen}</div></div>')


def _vorschuss_sperre(bid: int) -> str:
    try:
        db = get_db()
        try:
            liste = vs.zu_beleg(db, bid)
        finally:
            db.close()
    except Exception:
        return ""
    if not liste:
        return ""
    return (f"Dieser Beleg gehört zur Bargeld-Buchung {', '.join(sorted({d['nummer'] for d in liste}))} und kann nicht "
            f"gelöscht oder einer anderen Reise zugeordnet werden. Zuerst die Buchung klären (Korrektur über die "
            f"Vorschuss-Seite der Reise).")


def _vorschuss_abschluss_html(rcode: str) -> str:
    try:
        db = get_db()
        try:
            buchungen = vs.liste_reise(db, rcode)
            erg = vs.abrechnung(db, rcode) if buchungen else None
        finally:
            db.close()
    except Exception:
        return ""
    if not buchungen:
        return ""
    zeilen = ""
    for k, p in erg["personen"].items():
        for c, x in sorted(p["waehrungen"].items()):
            if not (x["V"] or x["T"] or x["R"] or x["A"]):
                continue
            rest = []
            if x["rueckgabe_offen"] > 0.005:
                rest.append(f'Rückgabe offen {vs.betrag_text(x["rueckgabe_offen"], c)}')
            if x["eigenanteil"] > 0.005:
                rest.append(f'Erstattung {vs.betrag_text(x["eigenanteil"], c)}')
            if p["offen"]:
                rest.append("vorläufig, Buchung unbestätigt")
            zeilen += (f'<tr><td>{_bw_e(p["name"])}</td><td>{c}</td><td style="text-align:right">{_bw_e(vs.betrag_text(x["V"], c))}</td>'
                       f'<td style="text-align:right">{_bw_e(vs.betrag_text(x["T"], c))}</td>'
                       f'<td style="text-align:right">{_bw_e(vs.betrag_text(x["R"], c))}</td>'
                       f'<td style="text-align:right">{_bw_e(vs.betrag_text(x["A"], c))}</td>'
                       f'<td>{_bw_e(" · ".join(rest) or "ausgeglichen")}</td>'
                       f'<td style="text-align:right">{_vs_eur_signed(x["kursergebnis"])}</td></tr>')
    punkte = vs.offene_punkte_aus(erg)
    warn = ""
    if punkte:
        warn = ('<div style="padding:8px 16px;background:#fef2f2;color:#991b1b;font-size:12px;font-weight:600">⚠ '
                + _bw_e(" · ".join(punkte)) + "</div>")
    return f"""<div class="card" style="margin-bottom:16px">
      <div class="card-header"><span class="card-title">💵 Reisevorschuss / Bargeld</span>
        <a href="/reise/{_bw_e(rcode)}/vorschuss" class="btn btn-secondary btn-sm">Details</a></div>{warn}
      <div class="table-wrap"><table><thead><tr><th>Mitarbeiter</th><th>Währung</th><th style="text-align:right">Ausgezahlt</th>
        <th style="text-align:right">Selbst beschafft</th><th style="text-align:right">Zurückgegeben</th>
        <th style="text-align:right">Bar-Belege</th><th>Stand</th><th style="text-align:right">Kursergebnis</th></tr></thead>
        <tbody>{zeilen}</tbody></table></div></div>"""


def _vorschuss_abschluss_pdf_daten(rcode: str) -> list:
    """Tabellenzeilen für den Abschluss-PDF (erste Zeile = Kopf), leer wenn kein Bargeld-Konto."""
    try:
        db = get_db()
        try:
            buchungen = vs.liste_reise(db, rcode)
            erg = vs.abrechnung(db, rcode) if buchungen else None
        finally:
            db.close()
    except Exception:
        return []
    if not buchungen:
        return []
    daten = [["Mitarbeiter", "Währ.", "Ausgezahlt", "Selbst besch.", "Zurück", "Bar-Belege", "Stand"]]
    for k, p in erg["personen"].items():
        for c, x in sorted(p["waehrungen"].items()):
            if not (x["V"] or x["T"] or x["R"] or x["A"]):
                continue
            rest = []
            if x["rueckgabe_offen"] > 0.005:
                rest.append(f'Rückgabe offen {x["rueckgabe_offen"]:.2f}')
            if x["eigenanteil"] > 0.005:
                rest.append(f'Erstattung {x["eigenanteil"]:.2f}')
            if p["offen"]:
                rest.append("vorläufig")
            daten.append([p["name"], c, f'{x["V"]:.2f}', f'{x["T"]:.2f}', f'{x["R"]:.2f}', f'{x["A"]:.2f}',
                          " · ".join(rest) or "ausgeglichen"])
    return daten if len(daten) > 1 else []


def _vorschuss_todo_laden() -> list:
    """Reisen nach Rückkehr mit offenem Bargeld-Konto (Rückgabe offen, Buchung unbestätigt, Beleg ohne Zuordnung)."""
    ergebnis = []
    try:
        db = get_db()
        try:
            cur = db.cursor()
            cur.execute(f"""SELECT DISTINCT b.reise_code, r.titel, r.rueckkehr FROM bargeld_buchungen b
                            LEFT JOIN reisen r ON r.code = b.reise_code WHERE b.status != 'ersetzt'""")
            reisen = cur.fetchall(); cur.close()
            heute = date.today()
            zu_codes = rab.abgeschlossene_codes()
            for r in reisen:
                code = r[0] if isinstance(r, tuple) else r["reise_code"]
                if code in zu_codes:
                    continue
                titel = r[1] if isinstance(r, tuple) else r["titel"]
                rk = r[2] if isinstance(r, tuple) else r["rueckkehr"]
                try:
                    rk_d = rk if isinstance(rk, date) else date.fromisoformat(str(rk)[:10])
                except Exception:
                    rk_d = None
                punkte = vs.offene_punkte(db, code)
                unbestaetigt = [p for p in punkte if "nicht bestätigt" in p]
                nach_reise = [p for p in punkte if "nicht bestätigt" not in p] if (rk_d and rk_d < heute) else []
                if unbestaetigt or nach_reise:
                    ergebnis.append({"reise_code": code, "titel": titel or "", "punkte": unbestaetigt + nach_reise})
        finally:
            db.close()
    except Exception:
        return []
    return ergebnis


# ── Kreditkarten-Abrechnung (lokal, ohne KI) ──────────────────────────────────
# Organisator lädt die Monatsabrechnung (PDF) hoch. Die Datei wird nur im
# Arbeitsspeicher gelesen und NICHT gespeichert. Es wird keine KI und kein
# externer Dienst benutzt. Gespeichert wird nur, was der Organisator in der
# Vorschau bestätigt: endgültiger Euro-Betrag, echte Auslandsgebühr,
# Abrechnungsdatum am jeweiligen Beleg.

def _kk_mitarbeiter_laden() -> list:
    db = get_db(); cur = db.cursor()
    cur.execute("SELECT kuerzel, klarname, kreditkarten_typ FROM mitarbeiter WHERE aktiv=" +
                ("TRUE" if is_postgres() else "1") + " ORDER BY klarname")
    rows = cur.fetchall()
    cur.close(); db.close()
    out = []
    for r in rows:
        out.append({"kuerzel": r[0] if isinstance(r, tuple) else r["kuerzel"],
                    "klarname": r[1] if isinstance(r, tuple) else r["klarname"],
                    "typ": (r[2] if isinstance(r, tuple) else r["kreditkarten_typ"]) or "privat"})
    return out


def _kk_abgerechnet_hinweis(bid) -> str:
    """Zeigt am Beleg, ob er mit einer Kreditkartenabrechnung abgeglichen wurde.
    Eigene Verbindung und Fehler werden abgefangen: fehlt die Spalte noch
    (vor /init), bleibt die Belegseite trotzdem benutzbar."""
    try:
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT kk_abrechnung_datum FROM belege WHERE id={ph()}", (bid,))
        r = cur.fetchone()
        cur.close(); db.close()
        d = (r[0] if isinstance(r, tuple) else r["kk_abrechnung_datum"]) if r else None
        if d:
            return (f'<div style="font-size:12px;color:#15803d;margin-top:4px">'
                    f'✔ Mit Kreditkartenabrechnung vom {fmt_date(d)} abgeglichen</div>')
    except Exception:
        pass
    return ""


def _kk_kein_zugriff():
    return HTMLResponse(shell("Kein Zugriff",
        '<div class="alert alert-err">Nur Organisatoren haben Zugriff.</div>'), status_code=403)


def _kk_upload_seite(meldung: str = "") -> str:
    from html import escape as e
    opts = '<option value="">automatisch erkennen (Karteninhaber)</option>'
    for m in _kk_mitarbeiter_laden():
        opts += f'<option value="{e(m["kuerzel"])}">{e(m["kuerzel"])} – {e(m["klarname"])}</option>'
    return f"""
    <h1 class="page-title">💳 Kreditkarten-Abrechnung</h1>
    <p style="color:var(--muted);font-size:13px;margin-bottom:16px">
      Monatsabrechnung der Firmenkarte hochladen. Die App trägt bei Fremdwährungsbelegen den
      endgültigen Euro-Betrag und die echte Auslandsgebühr ein. Alles andere auf der Abrechnung
      wird ignoriert.</p>
    {meldung}
    <div class="card" style="max-width:640px"><div class="card-body">
      <form method="post" action="/einstellungen/kreditkarten/pruefen" enctype="multipart/form-data">
        <div class="form-group">
          <label>Abrechnung (PDF) <span class="required">*</span></label>
          <input type="file" name="datei" required accept=".pdf"
                 style="width:100%;padding:8px;border:1px solid var(--border);
                        border-radius:var(--radius-s);background:white">
        </div>
        <div class="form-group">
          <label>Karteninhaber</label>
          <select name="mitarbeiter" style="width:100%">{opts}</select>
        </div>
        <button type="submit" class="btn btn-primary">Abrechnung prüfen</button>
        <a href="/einstellungen/kreditkarten/zuordnungen" class="btn btn-secondary">📋 Alle Zuordnungen</a>
        <a href="/einstellungen" class="btn btn-secondary">Abbrechen</a>
      </form>
      <p style="font-size:12px;color:var(--muted);margin-top:14px">
        🔒 Das PDF wird nur gelesen und nicht gespeichert. Keine KI, kein externer Dienst.
        Name, Kartennummer und fremde Buchungen werden nicht abgelegt. Es passiert nichts,
        bevor Sie die Vorschau bestätigen.</p>
    </div></div>"""


@app.get("/einstellungen/kreditkarten", response_class=HTMLResponse)
def kk_upload_formular(request: Request):
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    return HTMLResponse(shell("Kreditkarten-Abrechnung", _kk_upload_seite(), "einstellungen"))


def _kk_betrag(x) -> str:
    return f"{float(x):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


@app.post("/einstellungen/kreditkarten/pruefen", response_class=HTMLResponse)
async def kk_pruefen(request: Request, datei: UploadFile = File(...), mitarbeiter: str = Form("")):
    from html import escape as e
    if not ist_organisator(request):
        return _kk_kein_zugriff()

    def fehler(text):
        return HTMLResponse(shell("Kreditkarten-Abrechnung", _kk_upload_seite(
            f'<div class="alert alert-err" style="max-width:640px">{e(text)}</div>'), "einstellungen"))

    pdf_bytes = await datei.read()
    if not pdf_bytes or len(pdf_bytes) > 10 * 1024 * 1024:
        return fehler("Datei leer oder größer als 10 MB.")
    parsed = abrechnung_parsen(pdf_bytes)
    del pdf_bytes
    if parsed.get("fehler"):
        return fehler(parsed["fehler"])

    ma_liste = _kk_mitarbeiter_laden()
    if mitarbeiter:
        ma = next((m for m in ma_liste if m["kuerzel"] == mitarbeiter), None)
    else:
        ma = mitarbeiter_finden(parsed["karteninhaber"], ma_liste)
    if not ma:
        return fehler("Der Karteninhaber konnte keinem Mitarbeiter eindeutig zugeordnet werden. "
                      "Bitte oben den Karteninhaber auswählen und erneut hochladen.")

    try:
        db = get_db()
        belege = kk_belege_laden(db, parsed["zeitraum"])
        db.close()
    except Exception as ex:
        return fehler(f"Belege konnten nicht geladen werden: {ex}. "
                      "Falls die Meldung eine fehlende Spalte nennt: einmal /init aufrufen.")

    erg = abrechnung_zuordnen(parsed["positionen"], belege, parsed["karteninhaber"], ma["kuerzel"])
    label_typ = "Privatkreditkarte" if ma["typ"] == "privat" else "Firmenkreditkarte"
    karten_label = f"{label_typ}-{ma['kuerzel']}"
    abr_datum = parsed["abrechnungsdatum"] or date.today()

    def beleg_zelle(b):
        name = b.get("hotel_name") or b.get("anbieter") or b.get("tanken_tankstelle") or b.get("belegart") or "Beleg"
        return (f'<a href="/beleg/{b["id"]}" target="_blank">#{b["id"]} {e(str(name))}</a>'
                f'<div style="font-size:11px;color:var(--muted)">Reise {e(str(b.get("reise_code") or "–"))}</div>')

    def status_zelle(t):
        grund = e(", ".join(t["gruende"]))
        if t["sicher"]:
            return f'<span style="color:#15803d">✔ sicher</span><div style="font-size:11px;color:var(--muted)">{grund}</div>'
        return (f'<span style="color:#b45309">⚠ bitte prüfen</span>'
                f'<div style="font-size:11px;color:var(--muted)">{grund}</div>')

    zeilen_fremd, zeilen_eur = "", ""
    for t in erg["treffer"]:
        p, b = t["pos"], t["beleg"]
        fremd = p["waehrung"] != "EUR"
        wert = f'{b["id"]}|{1 if fremd else 0}|{p["betrag_eur"]:.2f}|{p["entgelt_eur"]:.2f}'
        haken = "checked" if t["sicher"] else ""
        if fremd:
            zeilen_fremd += f"""<tr>
              <td><input type="checkbox" name="auswahl" value="{wert}" {haken} style="width:auto"></td>
              <td>{beleg_zelle(b)}</td>
              <td>{e(p["text"])}<div style="font-size:11px;color:var(--muted)">{fmt_date(p["datum_beleg"])}</div></td>
              <td style="text-align:right">{_kk_betrag(p["betrag_fremd"])} {e(p["waehrung"])}</td>
              <td style="text-align:right"><b>{_kk_betrag(p["betrag_eur"])} €</b></td>
              <td style="text-align:right">{_kk_betrag(p["entgelt_eur"])} €</td>
              <td>{status_zelle(t)}</td></tr>"""
        else:
            zeilen_eur += f"""<tr>
              <td><input type="checkbox" name="auswahl" value="{wert}" {haken} style="width:auto"></td>
              <td>{beleg_zelle(b)}</td>
              <td>{e(p["text"])}<div style="font-size:11px;color:var(--muted)">{fmt_date(p["datum_beleg"])}</div></td>
              <td style="text-align:right">{_kk_betrag(p["betrag_eur"])} €</td>
              <td>{status_zelle(t)}</td></tr>"""

    def vorschlag_zelle(p, vorschlaege):
        if not vorschlaege:
            return '<span style="font-size:12px;color:var(--muted)">kein ähnlicher Beleg gefunden</span>'
        opts = '<option value="">– nicht zuordnen –</option>'
        for v in vorschlaege:
            b = v["beleg"]
            name = str(b.get("hotel_name") or b.get("anbieter") or b.get("tanken_tankstelle")
                       or b.get("belegart") or "Beleg")
            if v["betrag_gleich"]:
                betrag_txt = "Betrag gleich"
            elif v["diff"] is not None:
                betrag_txt = "Abweichung " + f"{v['diff']:+.2f}".replace(".", ",")
            else:
                betrag_txt = "Betrag nicht vergleichbar"
            tage_txt = f"{v['tage']} Tage Abstand" if v["tage"] is not None else "ohne Datum"
            waehr = b.get("waehrung") or "EUR"
            label = (f"#{b['id']} {name} · {_kk_betrag(b['betrag_brutto'])} {waehr} · "
                     f"{fmt_date(b.get('belegdatum'))} · Reise {b.get('reise_code')} · "
                     f"{betrag_txt}, {tage_txt}")
            opts += f'<option value="{auswahl_wert(p, b)}">{e(label)}</option>'
        return f'<select name="manuell" style="max-width:460px;font-size:12px">{opts}</select>'

    offen_paare = list(zip(erg["offen"], erg["vorschlaege"]))
    offen_fremd = [(p, v) for p, v in offen_paare if p["waehrung"] != "EUR"]
    offen_aehnlich = [(p, v) for p, v in offen_paare if p["waehrung"] == "EUR" and v]
    offen_rest = [p for p, v in offen_paare if p["waehrung"] == "EUR" and not v]
    zeilen_offen_fremd = "".join(
        f'<tr><td>{fmt_date(p["datum_beleg"])}</td><td>{e(p["text"])}</td>'
        f'<td style="text-align:right">{_kk_betrag(p["betrag_fremd"])} {e(p["waehrung"])}</td>'
        f'<td style="text-align:right">{_kk_betrag(p["betrag_eur"] + p["entgelt_eur"])} €</td>'
        f'<td>{vorschlag_zelle(p, v)}</td></tr>'
        for p, v in offen_fremd)
    zeilen_offen_aehnlich = "".join(
        f'<tr><td>{fmt_date(p["datum_beleg"])}</td><td>{e(p["text"])}</td>'
        f'<td style="text-align:right">{_kk_betrag(p["betrag_eur"])} €</td>'
        f'<td>{vorschlag_zelle(p, v)}</td></tr>'
        for p, v in offen_aehnlich)
    zeilen_offen_rest = "".join(
        f'<tr><td>{fmt_date(p["datum_beleg"])}</td><td>{e(p["text"])}</td>'
        f'<td style="text-align:right">{_kk_betrag(p["betrag_eur"])} €</td></tr>' for p in offen_rest)

    if parsed["summe_ok"] is True:
        kontrolle = (f'<span style="color:#15803d">✔ Kontrolle: Summe der gelesenen Positionen '
                     f'({_kk_betrag(parsed["summe_positionen"])} €) = Neuer Saldo</span>')
    elif parsed["summe_ok"] is False:
        kontrolle = (f'<span style="color:#b91c1c">⚠ Summe der gelesenen Positionen '
                     f'({_kk_betrag(parsed["summe_positionen"])} €) weicht vom Neuen Saldo '
                     f'({_kk_betrag(parsed["saldo_neu"])} €) ab, {parsed["nicht_gelesen"]} Position(en) '
                     f'nicht lesbar. Bitte nichts übernehmen, sondern die Abrechnung prüfen.</span>')
    else:
        kontrolle = '<span style="color:var(--muted)">Keine Kontrollsumme gefunden.</span>'

    zr = parsed["zeitraum"]
    zeitraum_txt = f"{fmt_date(zr[0])} – {fmt_date(zr[1])}" if zr else "–"
    anzahl_treffer = len(erg["treffer"])

    tab_fremd = (f"""<div class="card" style="margin-bottom:16px"><div class="card-body">
        <h3 style="margin-bottom:8px">Fremdwährung: Euro-Betrag und Gebühr werden eingetragen</h3>
        <div class="table-wrap"><table>
        <tr><th></th><th>Beleg</th><th>Abrechnung</th><th style="text-align:right">Betrag</th>
            <th style="text-align:right">Euro endgültig</th><th style="text-align:right">Gebühr</th><th>Status</th></tr>
        {zeilen_fremd}</table></div></div></div>""") if zeilen_fremd else ""
    tab_eur = (f"""<div class="card" style="margin-bottom:16px"><div class="card-body">
        <h3 style="margin-bottom:8px">Euro-Belege: Zahlung mit Karte wird bestätigt</h3>
        <div class="table-wrap"><table>
        <tr><th></th><th>Beleg</th><th>Abrechnung</th><th style="text-align:right">Betrag</th><th>Status</th></tr>
        {zeilen_eur}</table></div></div></div>""") if zeilen_eur else ""
    tab_offen_fremd = (f"""<div class="card" style="margin-bottom:16px"><div class="card-body">
        <h3 style="margin-bottom:8px">Fremdwährung ohne exakt passenden Beleg</h3>
        <p style="font-size:12px;color:var(--muted)">Entweder nicht reisebezogen oder der Beleg fehlt noch.
        Bei ähnlichem Beleg können Sie ihn wählen: Euro-Betrag und Gebühr der Abrechnung werden dann
        am Beleg eingetragen.</p>
        <div class="table-wrap"><table>
        <tr><th>Datum</th><th>Abrechnung</th><th style="text-align:right">Betrag</th>
            <th style="text-align:right">Euro inkl. Gebühr</th><th>Ähnliche Belege zuordnen</th></tr>
        {zeilen_offen_fremd}</table></div></div></div>""") if zeilen_offen_fremd else ""
    tab_offen_aehnlich = (f"""<div class="card" style="margin-bottom:16px"><div class="card-body">
        <h3 style="margin-bottom:8px">Euro-Positionen mit möglichem Beleg</h3>
        <p style="font-size:12px;color:var(--muted)">Kein sicherer Treffer, aber ein Beleg mit ähnlichem
        Betrag oder Datum. Weicht der Betrag ab (z. B. Trinkgeld), wird der Betrag der Abrechnung als
        endgültiger Betrag eingetragen.</p>
        <div class="table-wrap"><table>
        <tr><th>Datum</th><th>Abrechnung</th><th style="text-align:right">Betrag</th>
            <th>Ähnliche Belege zuordnen</th></tr>
        {zeilen_offen_aehnlich}</table></div></div></div>""") if zeilen_offen_aehnlich else ""
    tab_offen_rest = (f"""<details style="margin-bottom:16px"><summary style="cursor:pointer;font-size:13px">
        {len(offen_rest)} weitere Euro-Positionen ohne Beleg (werden ignoriert und nicht gespeichert)</summary>
        <div class="table-wrap"><table>
        <tr><th>Datum</th><th>Abrechnung</th><th style="text-align:right">Betrag</th></tr>
        {zeilen_offen_rest}</table></div></details>""") if zeilen_offen_rest else ""

    keine = ""
    if not anzahl_treffer:
        keine = '<div class="alert alert-warn">Es wurde kein Beleg dieser Abrechnung sicher zugeordnet.</div>'

    uebernehmen = ""
    if anzahl_treffer or offen_fremd or offen_aehnlich:
        uebernehmen = '<button type="submit" class="btn btn-primary">Ausgewählte übernehmen</button> '

    content = f"""
    <h1 class="page-title">💳 Abrechnung prüfen</h1>
    <div class="card" style="margin-bottom:16px"><div class="card-body" style="font-size:13px">
      <b>{e(ma["kuerzel"])} – {e(ma["klarname"])}</b> · Karte ••••{e(parsed["karte_ende"] or "")} ·
      Abrechnung vom {fmt_date(abr_datum)} (Zeitraum {zeitraum_txt})<br>
      {len(parsed["positionen"])} Positionen gelesen, {anzahl_treffer} Belegen zugeordnet.<br>{kontrolle}
    </div></div>
    {keine}
    <form method="post" action="/einstellungen/kreditkarten/uebernehmen">
      <input type="hidden" name="datum" value="{abr_datum.isoformat()}">
      <input type="hidden" name="kuerzel" value="{e(ma["kuerzel"])}">
      {tab_fremd}{tab_eur}{tab_offen_fremd}{tab_offen_aehnlich}
      <div style="margin-bottom:20px">{uebernehmen}
        <a href="/einstellungen/kreditkarten" class="btn btn-secondary">Abbrechen</a></div>
    </form>
    {tab_offen_rest}"""
    return HTMLResponse(shell("Abrechnung prüfen", content, "einstellungen"))


@app.post("/einstellungen/kreditkarten/uebernehmen", response_class=HTMLResponse)
async def kk_uebernehmen(request: Request):
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    form = await request.form()
    try:
        abr_datum = date.fromisoformat((form.get("datum") or "").strip())
        kuerzel = (form.get("kuerzel") or "").strip()
        ma = next((m for m in _kk_mitarbeiter_laden() if m["kuerzel"] == kuerzel), None)
        if not ma:
            raise ValueError("Mitarbeiter unbekannt")
        eintraege, gesehen = [], set()
        werte = list(form.getlist("auswahl")) + [v for v in form.getlist("manuell") if v]
        for v in werte:
            bid, setzen, eur, fee = v.split("|")
            if setzen not in ("0", "1"):
                raise ValueError("Ungültige Auswahl")
            if int(bid) in gesehen:
                raise ValueError(f"Beleg #{int(bid)} wurde mehrfach gewählt. "
                                 "Bitte jeden Beleg nur einer Position zuordnen.")
            gesehen.add(int(bid))
            eintraege.append({"beleg_id": int(bid), "betrag_setzen": setzen == "1",
                              "betrag_eur": round(float(eur), 2), "entgelt_eur": round(float(fee), 2)})
        label_typ = "Privatkreditkarte" if ma["typ"] == "privat" else "Firmenkreditkarte"
        db = get_db()
        n = kk_treffer_speichern(db, eintraege, abr_datum, f"{label_typ}-{kuerzel}")
        db.commit(); db.close()
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err"><b>Fehler:</b> {ex}</div>'),
                            status_code=400)
    content = f"""
    <h1 class="page-title">💳 Abrechnung übernommen</h1>
    <div class="alert alert-ok">✔ {n} Beleg(e) aktualisiert (Abrechnung vom {fmt_date(abr_datum)}).</div>
    <a href="/einstellungen/kreditkarten" class="btn btn-primary">Weitere Abrechnung</a>
    <a href="/einstellungen/kreditkarten/zuordnungen" class="btn btn-secondary">Alle Zuordnungen</a>
    <a href="/einstellungen" class="btn btn-secondary">Einstellungen</a>"""
    return HTMLResponse(shell("Abrechnung übernommen", content, "einstellungen"))


@app.get("/einstellungen/kreditkarten/zuordnungen", response_class=HTMLResponse)
def kk_zuordnungen(request: Request):
    """Übersicht aller Belege, die mit einer Kreditkartenabrechnung abgeglichen wurden."""
    from html import escape as e
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    try:
        db = get_db()
        rows = kk_zuordnungen_laden(db)
        db.close()
    except Exception as ex:
        return HTMLResponse(shell("Zuordnungen", f'<div class="alert alert-err"><b>Fehler:</b> {e(str(ex))}. '
                                  'Falls eine Spalte fehlt: einmal /init aufrufen.</div>', "einstellungen"))
    gruppen = {}
    for r in rows:
        gruppen.setdefault(str(r["kk_abrechnung_datum"])[:10], []).append(r)
    html = ""
    for datum_s, liste in gruppen.items():
        summe = 0.0
        zeilen = ""
        for r in liste:
            final = r.get("betrag_eur_final")
            gebuehr = r.get("kreditkarte_auslandsentgelt_eur")
            summe += float(final if final is not None else (r["betrag_brutto"] if (r["waehrung"] or "EUR") == "EUR" else 0)) \
                + float(gebuehr or 0)
            name = str(r.get("hotel_name") or r.get("anbieter") or r.get("belegart") or "Beleg")
            waehr = r.get("waehrung") or "EUR"
            final_txt = (_kk_betrag(final) + " €") if final is not None else "–"
            gebuehr_txt = (_kk_betrag(gebuehr) + " €") if gebuehr is not None else "–"
            zeilen += f"""<tr>
              <td><a href="/beleg/{r["id"]}" target="_blank">#{r["id"]} {e(name)}</a></td>
              <td>{e(str(r.get("reise_code") or "–"))}</td>
              <td style="text-align:right">{_kk_betrag(r["betrag_brutto"])} {e(waehr)}</td>
              <td style="text-align:right">{final_txt}</td>
              <td style="text-align:right">{gebuehr_txt}</td>
              <td>{e(str(r.get("kreditkarte_karte") or "–"))}</td>
              <td><form method="post" action="/einstellungen/kreditkarten/loesen" style="margin:0"
                        onsubmit="return confirm('Zuordnung lösen? Endgültiger Euro-Betrag und Gebühr werden zurückgesetzt (Gebühr wird wieder berechnet).')">
                  <input type="hidden" name="beleg_id" value="{r["id"]}">
                  <button type="submit" class="btn btn-secondary btn-sm">lösen</button></form></td></tr>"""
        html += f"""<div class="card" style="margin-bottom:16px"><div class="card-body">
          <h3 style="margin-bottom:8px">Abrechnung vom {fmt_date(datum_s)} · {len(liste)} Beleg(e) · {_kk_betrag(summe)} €</h3>
          <div class="table-wrap"><table>
          <tr><th>Beleg</th><th>Reise</th><th style="text-align:right">Betrag Beleg</th>
              <th style="text-align:right">Euro endgültig</th><th style="text-align:right">Gebühr</th>
              <th>Karte</th><th></th></tr>{zeilen}</table></div></div></div>"""
    if not html:
        html = '<div class="alert alert-warn">Noch keine Zuordnungen vorhanden.</div>'
    content = f"""
    <h1 class="page-title">📋 Zuordnungen Kreditkarten-Abrechnung</h1>
    <p style="color:var(--muted);font-size:13px;margin-bottom:16px">
      Alle Belege, die mit einer Abrechnung abgeglichen wurden. Die Abrechnungsposition selbst
      wird aus Datenschutzgründen nicht gespeichert.</p>
    <p><a href="/einstellungen/kreditkarten" class="btn btn-primary">Neue Abrechnung hochladen</a></p>
    {html}"""
    return HTMLResponse(shell("Zuordnungen", content, "einstellungen"))


@app.post("/einstellungen/kreditkarten/loesen")
async def kk_zuordnung_loesen(request: Request):
    """Löst die Zuordnung eines Belegs zur Abrechnung wieder: endgültiger Betrag und
    Gebühr aus der Abrechnung werden zurückgesetzt, die Gebühr danach wieder berechnet."""
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    form = await request.form()
    try:
        bid = int((form.get("beleg_id") or "").strip())
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"""UPDATE belege SET kk_abrechnung_datum=NULL, betrag_eur_final=NULL,
                        kreditkarte_auslandsentgelt_eur=NULL WHERE id={P}""", (bid,))
        auslandsentgelt_neu_berechnen(bid, db)
        db.commit(); cur.close(); db.close()
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err"><b>Fehler:</b> {ex}</div>'),
                            status_code=400)
    return RedirectResponse("/einstellungen/kreditkarten/zuordnungen", status_code=303)


# ── Kreditkarten-Belege aus dem Ausland: Liste zum Abgleich mit der VISA-Abrechnung (FIWE / Herr Kolbert) ────
# Jede Rechnung und Quittung, die mit Kreditkarte im Ausland bezahlt wurde (a. Fremdwährung, b. EUR im Ausland),
# wird gegen die Kartenabrechnung abgeglichen. Bis dahin bleibt der Betrag in Originalwährung führend, der Euro-Wert
# daneben ist nur geschätzt (≈). „Abgeglichen“ heißt: belege.kk_abrechnung_datum ist gesetzt (wie beim PDF-Abgleich).
_KK_AUSLAND_WHERE = ("b.zahlungsart = 'Kreditkarte' AND b.belegart IN ('Rechnung','Quittung') "
                     "AND b.betrag_brutto IS NOT NULL "
                     "AND (COALESCE(b.waehrung,'EUR') <> 'EUR' "
                     "OR (COALESCE(b.land_beleg,'') <> '' AND UPPER(b.land_beleg) <> 'DE'))")
_KK_AUSLAND_SPALTEN = ["id", "reise_code", "belegart", "anbieter", "belegdatum", "betrag_brutto", "waehrung",
                       "land_beleg", "betrag_eur", "betrag_eur_final", "kreditkarte_karte",
                       "kreditkarte_auslandsentgelt_eur", "kk_abrechnung_datum", "reisender", "titel"]


def kk_ausland_laden(status: str = "offen", reise: str = "") -> list:
    """Belege für die Ausland-Liste als dicts. status: offen | erledigt | alle."""
    P = ph()
    bedingung = _KK_AUSLAND_WHERE
    params = []
    if status == "offen":
        bedingung += " AND b.kk_abrechnung_datum IS NULL AND " + rab.sql_beleg_reise_offen("b")
    elif status == "erledigt":
        bedingung += " AND b.kk_abrechnung_datum IS NOT NULL"
    if reise:
        bedingung += f" AND b.reise_code = {P}"
        params.append(reise)
    spalten = ", ".join(("r.titel" if k == "titel" else f"b.{k}") for k in _KK_AUSLAND_SPALTEN)
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT {spalten} FROM belege b LEFT JOIN reisen r ON r.code = b.reise_code "
                    f"WHERE {bedingung} ORDER BY b.belegdatum NULLS LAST, b.id", tuple(params))
        rows = cur.fetchall()
    finally:
        cur.close(); db.close()
    return [{k: (r[k] if hasattr(r, "keys") else r[i]) for i, k in enumerate(_KK_AUSLAND_SPALTEN)} for r in rows]


def kk_ausland_offen_anzahl() -> int:
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT COUNT(*) FROM belege b WHERE {_KK_AUSLAND_WHERE} AND b.kk_abrechnung_datum IS NULL "
                    f"AND {rab.sql_beleg_reise_offen('b')}")
        return int(cur.fetchone()[0])
    finally:
        cur.close(); db.close()


def _kk_ausland_euro(b: dict) -> tuple:
    """(Text, Art) für den Euro-Wert: ('= 11,50 €', 'final') | ('≈ 6,00 €', 'schaetzung') | ('Kurs fehlt', 'fehlt')
    | ('', 'eur') für Beträge, die schon in EUR lauten."""
    if (b.get("waehrung") or "EUR") == "EUR":
        if b.get("betrag_eur_final") is not None:
            return "= " + _kk_betrag(b["betrag_eur_final"]) + " €", "final"
        return "", "eur"
    if b.get("betrag_eur_final") is not None:
        return "= " + _kk_betrag(b["betrag_eur_final"]) + " €", "final"
    if b.get("betrag_eur") is not None:
        return "≈ " + _kk_betrag(b["betrag_eur"]) + " €", "schaetzung"
    return "Kurs fehlt", "fehlt"


def _kk_ausland_filter(request: Request) -> tuple:
    status = (request.query_params.get("status") or "offen").strip()
    if status not in ("offen", "erledigt", "alle"):
        status = "offen"
    reise = (request.query_params.get("reise") or "").strip().upper()
    return status, reise


@app.get("/einstellungen/kreditkarten/ausland", response_class=HTMLResponse)
def kk_ausland_seite(request: Request):
    from html import escape as e
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    status, reise = _kk_ausland_filter(request)
    try:
        liste = kk_ausland_laden(status, reise)
        alle = kk_ausland_laden("alle", "")
    except Exception as ex:
        return HTMLResponse(shell("Kreditkarten-Belege Ausland", f'<div class="alert alert-err"><b>Fehler:</b> {e(str(ex))}. '
                                  'Falls eine Spalte fehlt: einmal /init aufrufen.</div>', "einstellungen"))
    n_offen = sum(1 for b in alle if not b["kk_abrechnung_datum"])
    n_fertig = len(alle) - n_offen
    reisen = sorted({b["reise_code"] for b in alle if b["reise_code"]})
    reise_opts = '<option value="">alle Reisen</option>' + "".join(
        f'<option value="{e(c)}"{" selected" if c == reise else ""}>{e(c)}</option>' for c in reisen)
    status_opts = "".join(f'<option value="{k}"{" selected" if k == status else ""}>{t}</option>'
                          for k, t in (("offen", "Offen (noch abzugleichen)"), ("erledigt", "Abgeglichen"), ("alle", "Alle")))
    zeilen = ""
    for b in liste:
        bid = b["id"]
        waehr = b.get("waehrung") or "EUR"
        euro_txt, euro_art = _kk_ausland_euro(b)
        farbe = {"final": "#15803d", "schaetzung": "#b45309", "fehlt": "#b91c1c", "eur": "var(--muted)"}[euro_art]
        land = (b.get("land_beleg") or "").upper() or "–"
        original = f'<b>{_kk_betrag(b["betrag_brutto"])} {e(waehr)}</b>'
        gebuehr = b.get("kreditkarte_auslandsentgelt_eur")
        gebuehr_txt = (_kk_betrag(gebuehr) + " €") if gebuehr is not None else "–"
        if b["kk_abrechnung_datum"]:
            aktion = f'<span style="color:#15803d;font-size:12px">✔ abgeglichen am {fmt_date(b["kk_abrechnung_datum"])}</span>'
        else:
            aktion = (f'<input type="text" inputmode="decimal" name="eur_{bid}" placeholder="Euro lt. VISA" '
                      f'style="width:96px" title="Endgültiger Euro-Betrag laut Kartenabrechnung">'
                      f' <input type="text" inputmode="decimal" name="fee_{bid}" placeholder="Gebühr" '
                      f'style="width:72px" title="Auslandsgebühr laut Abrechnung. Leer = bleibt unverändert">'
                      f' <label style="font-size:12px;white-space:nowrap"><input type="checkbox" name="ok_{bid}" value="1" '
                      f'style="width:auto"> abgeglichen</label>')
        zeilen += (f'<tr><td style="white-space:nowrap">{fmt_date(b["belegdatum"]) if b["belegdatum"] else "–"}</td>'
                   f'<td><a href="/reise/{e(str(b["reise_code"] or ""))}">{e(str(b["reise_code"] or "–"))}</a></td>'
                   f'<td><a href="/beleg/{bid}" target="_blank">#{bid}</a> {e(str(b["anbieter"] or "–"))}'
                   f'<div style="font-size:11px;color:var(--muted)">{e(b["belegart"])} · {e(str(b.get("reisender") or "–"))}</div></td>'
                   f'<td>{e(land)}</td><td style="font-size:12px">{e(str(b.get("kreditkarte_karte") or "–"))}</td>'
                   f'<td style="text-align:right;white-space:nowrap">{original}</td>'
                   f'<td style="text-align:right;white-space:nowrap;color:{farbe}">{e(euro_txt) or "–"}</td>'
                   f'<td style="text-align:right;white-space:nowrap">{gebuehr_txt}</td>'
                   f'<td style="white-space:nowrap">{aktion}</td></tr>')
    if not zeilen:
        zeilen = ('<tr><td colspan="9"><div class="empty-state">Keine Belege in dieser Auswahl.</div></td></tr>')
    meldung = ""
    if request.query_params.get("gespeichert"):
        meldung = (f'<div class="alert alert-ok" style="margin-bottom:12px">✔ {e(request.query_params.get("gespeichert"))} '
                   'Beleg(e) gespeichert.</div>')
    csv_link = f'/einstellungen/kreditkarten/ausland/csv?status={e(status)}&reise={e(reise)}'
    speichern = ""
    if status != "erledigt" and any(not b["kk_abrechnung_datum"] for b in liste):
        speichern = ('<div style="display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-top:12px">'
                     '<label style="font-size:13px">Datum der Kartenabrechnung '
                     f'<input type="date" name="datum" value="{date.today().isoformat()}" style="width:auto"></label>'
                     '<button type="submit" class="btn btn-success">💾 Eingaben speichern</button>'
                     '<span style="font-size:12px;color:var(--muted)">Gespeichert werden nur Zeilen mit Eingabe oder Haken.</span></div>')
    content = f"""
    <h1 class="page-title">💳 Kreditkarten-Belege Ausland</h1>
    <p style="color:var(--muted);font-size:13px;margin-bottom:12px">
      Alle Rechnungen und Quittungen, die mit Kreditkarte im Ausland bezahlt wurden (Fremdwährung oder EUR im Ausland).
      Zum Abgleich mit der VISA-Abrechnung: Euro-Betrag und Gebühr eintragen, oder bei EUR-Beträgen nur „abgeglichen“ ankreuzen.
      Bis dahin bleibt der Betrag in Originalwährung führend, der Euro-Wert daneben ist nur geschätzt (≈).</p>
    {meldung}
    <div class="card" style="margin-bottom:12px"><div class="card-body">
      <form method="get" style="display:flex;gap:10px;align-items:end;flex-wrap:wrap;margin:0">
        <label style="font-size:13px">Status<br><select name="status">{status_opts}</select></label>
        <label style="font-size:13px">Reise<br><select name="reise">{reise_opts}</select></label>
        <button type="submit" class="btn btn-secondary">Filtern</button>
        <a href="{csv_link}" class="btn btn-secondary">⬇ CSV (Excel)</a>
        <span style="font-size:13px;color:var(--muted)">{n_offen} offen · {n_fertig} abgeglichen</span>
      </form></div></div>
    <form method="post" action="/einstellungen/kreditkarten/ausland/speichern">
      <input type="hidden" name="status" value="{e(status)}"><input type="hidden" name="reise" value="{e(reise)}">
      <div class="card"><div class="table-wrap"><table>
        <thead><tr><th>Datum</th><th>Reise</th><th>Beleg</th><th>Land</th><th>Karte</th>
          <th style="text-align:right">Betrag (Original)</th><th style="text-align:right">Euro</th>
          <th style="text-align:right">Gebühr</th><th>Abgleich mit VISA</th></tr></thead>
        <tbody>{zeilen}</tbody></table></div></div>
      {speichern}
    </form>
    <p style="margin-top:12px"><a href="/einstellungen/kreditkarten" class="btn btn-secondary">PDF-Abrechnung hochladen</a>
       <a href="/einstellungen/kreditkarten/zuordnungen" class="btn btn-secondary">Alle Zuordnungen</a></p>"""
    return HTMLResponse(shell("Kreditkarten-Belege Ausland", content, "einstellungen"))


def _csv_zelle(wert) -> str:
    """Eine CSV-Zelle (Semikolon, UTF-8): Anführungszeichen verdoppeln, Formelzeichen am Anfang entschärfen."""
    t = "" if wert is None else str(wert)
    if t[:1] in ("=", "+", "-", "@"):
        t = "'" + t
    return '"' + t.replace('"', '""') + '"'


def _csv_zahl(x) -> str:
    return "" if x is None else f"{float(x):.2f}".replace(".", ",")


@app.get("/einstellungen/kreditkarten/ausland/csv")
def kk_ausland_csv(request: Request):
    from fastapi.responses import Response
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    status, reise = _kk_ausland_filter(request)
    liste = kk_ausland_laden(status, reise)
    kopf = ["Beleg-Nr", "Reise", "Reisetitel", "Belegdatum", "Reisender", "Karte", "Belegart", "Anbieter", "Land",
            "Betrag Original", "Währung", "Euro geschätzt", "Euro lt. Abrechnung", "Auslandsgebühr",
            "Abrechnung vom", "Status"]
    zeilen = [";".join(_csv_zelle(k) for k in kopf)]
    for b in liste:
        zeilen.append(";".join([
            _csv_zelle(b["id"]), _csv_zelle(b["reise_code"]), _csv_zelle(b["titel"]),
            _csv_zelle(fmt_date(b["belegdatum"]) if b["belegdatum"] else ""),
            _csv_zelle(b.get("reisender")), _csv_zelle(b.get("kreditkarte_karte")), _csv_zelle(b["belegart"]),
            _csv_zelle(b["anbieter"]), _csv_zelle((b.get("land_beleg") or "").upper()),
            _csv_zahl(b["betrag_brutto"]), _csv_zelle(b.get("waehrung") or "EUR"),
            _csv_zahl(b.get("betrag_eur")), _csv_zahl(b.get("betrag_eur_final")),
            _csv_zahl(b.get("kreditkarte_auslandsentgelt_eur")),
            _csv_zelle(fmt_date(b["kk_abrechnung_datum"]) if b["kk_abrechnung_datum"] else ""),
            _csv_zelle("abgeglichen" if b["kk_abrechnung_datum"] else "offen")]))
    daten = ("﻿" + "\r\n".join(zeilen) + "\r\n").encode("utf-8")
    name = f"Kreditkarten-Ausland_{status}_{date.today().strftime('%Y%m%d')}.csv"
    return Response(content=daten, media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{name}"'})


def _kk_zahl_de(text: str):
    """„12,40“ / „1.234,56“ / „12.40“ -> float. Leer -> None. Ungültig oder negativ -> ValueError."""
    t = (text or "").strip().replace(" ", "")
    if not t:
        return None
    if "," in t:
        t = t.replace(".", "").replace(",", ".")
    wert = float(t)
    if wert != wert or wert < 0:
        raise ValueError("Betrag ungültig")
    return round(wert, 2)


@app.post("/einstellungen/kreditkarten/ausland/speichern", response_class=HTMLResponse)
async def kk_ausland_speichern(request: Request):
    """Trägt Euro-Betrag/Gebühr aus der Kartenabrechnung nach und/oder markiert Belege als abgeglichen.
    Verarbeitet werden nur Zeilen mit Eingabe oder Haken; geprüft wird alles, bevor etwas gespeichert wird."""
    from html import escape as e
    if not ist_organisator(request):
        return _kk_kein_zugriff()
    form = await request.form()
    status = (form.get("status") or "offen"); reise = (form.get("reise") or "")
    zurueck = f"/einstellungen/kreditkarten/ausland?status={status}&reise={reise}"
    fehler, auftraege = [], []
    try:
        abr_datum = date.fromisoformat((form.get("datum") or "").strip())
    except ValueError:
        abr_datum = None
        fehler.append("Bitte das Datum der Kartenabrechnung eintragen.")
    ids = set()
    for k in form.keys():
        m = re.fullmatch(r"(eur|fee|ok)_(\d+)", k)
        if m:
            ids.add(int(m.group(2)))
    offen = {b["id"]: b for b in kk_ausland_laden("offen", "")}
    for bid in sorted(ids):
        eur_s, fee_s, ok = form.get(f"eur_{bid}") or "", form.get(f"fee_{bid}") or "", form.get(f"ok_{bid}")
        if not (eur_s.strip() or fee_s.strip() or ok):
            continue
        b = offen.get(bid)
        if not b:
            continue                      # nicht (mehr) offen oder kein Ausland-Kreditkartenbeleg: ignorieren
        try:
            eur, fee = _kk_zahl_de(eur_s), _kk_zahl_de(fee_s)
        except ValueError:
            fehler.append(f"Beleg #{bid}: Betrag oder Gebühr ist keine gültige Zahl.")
            continue
        if eur is not None and eur <= 0 and (b.get("waehrung") or "EUR") != "EUR":
            fehler.append(f"Beleg #{bid}: Der Euro-Betrag muss größer als 0 sein.")
            continue
        auftraege.append((bid, eur, fee))
    if not fehler and not auftraege:
        fehler.append("Es wurde nichts eingetragen oder angekreuzt.")
    if fehler:
        return HTMLResponse(shell("Kreditkarten-Belege Ausland",
            '<div class="alert alert-err"><b>Nicht gespeichert:</b>' + "".join(f"<div>• {e(x)}</div>" for x in fehler)
            + f'</div><a href="{e(zurueck)}" class="btn btn-primary">← Zurück zur Liste</a>', "einstellungen"), status_code=400)
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        for bid, eur, fee in auftraege:
            sets, params = [f"kk_abrechnung_datum={P}"], [abr_datum.isoformat()]
            if eur is not None:
                sets.append(f"betrag_eur_final={P}"); params.append(eur)
            if fee is not None:
                sets.append(f"kreditkarte_auslandsentgelt_eur={P}"); params.append(fee)
            cur.execute(f"UPDATE belege SET {', '.join(sets)} WHERE id={P}", tuple(params + [bid]))
        db.commit()
    except Exception:
        db.rollback(); raise
    finally:
        cur.close(); db.close()
    return RedirectResponse(f"{zurueck}&gespeichert={len(auftraege)}", status_code=303)


def _version_zeit_text(zeit: str) -> str:
    """'2026-10-12 08:20' -> '12.10.2026, 08:20 Uhr'"""
    try:
        d, t = zeit.split(" ")
        j, m, tg = d.split("-")
        return f"{tg}.{m}.{j}, {t} Uhr"
    except Exception:
        return zeit


@app.get("/einstellungen/versionen", response_class=HTMLResponse)
def versionen_seite(request: Request):
    """Änderungsverlauf: je Version Datum/Uhrzeit und 2-3 Zeilen, was sich zur Vorgängerversion geändert hat."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren haben Zugriff auf die Einstellungen.</div>'), status_code=403)
    karten = ""
    for i, v in enumerate(VERSIONEN):
        punkte = "".join(f"<li>{_bw_e(t)}</li>" for t in v["aenderungen"])
        aktuell = ' <span style="font-size:11px;background:#dcfce7;color:#166534;padding:2px 8px;border-radius:10px">aktuell</span>' if i == 0 else ""
        karten += f"""<div class="card" style="margin-bottom:12px">
          <div class="card-header"><span class="card-title">Version {_bw_e(v["version"])}{aktuell}</span>
            <span style="font-size:12px;color:var(--muted)">{_bw_e(_version_zeit_text(v["zeit"]))}</span></div>
          <div class="card-body"><ul style="margin:0 0 0 18px;padding:0;font-size:13px;line-height:1.6">{punkte}</ul></div>
        </div>"""
    content = f"""
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:16px;flex-wrap:wrap">
      <a href="/einstellungen" class="btn btn-secondary">← Einstellungen</a>
      <h1 class="page-title" style="margin:0">🆕 Versionen</h1>
    </div>
    <p style="color:var(--muted);font-size:13px;margin-bottom:16px">Was sich in jeder Version gegenüber der Vorgängerversion geändert hat
      (neueste oben, Ortszeit der Auslieferung).</p>
    {karten}"""
    return HTMLResponse(shell("Versionen", content))


@app.get("/einstellungen", response_class=HTMLResponse)
def einstellungen_uebersicht(request: Request):
    """
    Zentrale Übersicht aller Sonder-/Einstellungsseiten, die über die Zeit
    entstanden sind (Backups, Flug-Alerts, offene Aufgaben, Posteingang,
    VMA-Sätze) – bisher jeweils nur über einzelne Buttons an verschiedenen
    Stellen erreichbar, hier an einem Ort gebündelt.
    """
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren haben Zugriff auf die Einstellungen.</div>'), status_code=403)

    neu = VERSIONEN[0]
    versions_text = (f'<b>Version {_bw_e(neu["version"])}</b> · {_bw_e(_version_zeit_text(neu["zeit"]))}<br>'
                     + "<br>".join("• " + _bw_e(t) for t in neu["aenderungen"]))
    karten = [
        ("🆕", "Versionen", versions_text, "/einstellungen/versionen"),
        ("📋", "Offene Aufgaben", "Belege ohne Prüfung/finalen Betrag, unversendete Belege, "
         "nicht abgerechnete Reisen – alles an einem Ort.", "/todo"),
        ("✈", "Flug-/Bahn-Alerts", "Prüfplan, Testlauf, Diagnose der Verspätungs-Überwachung.",
         "/einstellungen/alerts"),
        ("💾", "Backups", "Tägliche Datenbank-Sicherung, manuell anstoßen, Liste vorhandener Backups.",
         "/einstellungen/backups"),
        ("📬", "Posteingang", "Mails/Belege, die noch keiner Reise zugeordnet werden konnten.",
         "/unzugeordnet"),
        ("💰", "VMA-Sätze", "Amtliche Verpflegungsmehraufwand-Sätze einsehen und importieren.",
         "/vma"),
        ("🗺", "Karte", "Wo sich zugeordnete Mitarbeiter bei laufenden Reisen aktuell befinden.",
         "/maps"),
        ("💳", "Kreditkarten-Abrechnung", "Monatsabrechnung hochladen: endgültige Euro-Beträge und "
         "echte Auslandsgebühren werden den Belegen zugeordnet (ohne KI).", "/einstellungen/kreditkarten"),
        ("🌍", "Kreditkarten-Belege Ausland", "Liste aller im Ausland mit Kreditkarte bezahlten Rechnungen und Quittungen "
         "zum Abgleich mit der VISA-Abrechnung (Euro-Betrag und Gebühr nachtragen, CSV-Export).",
         "/einstellungen/kreditkarten/ausland"),
        ("⏱", "Zuschläge", "Zuschläge für Reisezeit, Arbeitszeit, Nacht, Samstag, Sonntag und Feiertage sowie Beginn von Nacht und Tag "
         "einstellen.", "/einstellungen/zuschlaege"),
        ("🍽", "Zusatzbelege Verpflegung", "Unterschriebener Zusatzbeleg (Anwesende, Anlass) zu jedem Restaurantbeleg: "
         "für welche Reisen, Testbetrieb oder Echtbetrieb, Test-Adresse.", "/einstellungen/zusatzbeleg"),
        ("📱", "Tablet", "Startseite für das Tablet: Beleg scannen, Einwilligung, Quittung und Abrechnung unterschreiben lassen.", "/tablet"),
        ("🔏", "Einwilligung (DSGVO)", "Einwilligung der Mitarbeiter in die digitale Zusendung persönlicher Links (auch an private Adressen), Widerruf, "
         "Schalter „Pflicht“.", "/einwilligung"),
        ("✍", "Erklärung und Freigabe", "Unterschrift des Reisenden unter die Abrechnung (gezeichnet, mit Mail-Code) und Freigabe durch einen "
         "zweiten Organisator, bevor die Reise an Habel geht.", "/einstellungen/erklaerung"),
        ("📎", "Reise-PDFs", "PDF-Dokumente, die in jede Reisemappe gehören (z. B. Kopie der Krankenversicherung) – "
         "für alle Mitarbeiter oder nur für einen.", "/einstellungen/reise-pdfs"),
        ("🔧", "Mail-Diagnose", "Prüft den Mail-Postausgang Schritt für Schritt (es wird keine Mail gesendet).",
         "/einstellungen/mail-diagnose"),
        ("🔒", "Reisen abschließen", "Alte Reisen (bis Ende 2026) abschließen: ihre Aufgaben und Warnungen verschwinden, nichts wird gelöscht. "
         "Ausgewählte Reisen bleiben offen, jede Reise lässt sich wieder öffnen.", "/einstellungen/reisen-abschliessen"),
        ("🧹", "Kalender-Antworten aufräumen", "Alte „Accepted: …“-Antworten auf Einladungen und Abwesenheitsnotizen, die als Beleg abgelegt wurden, "
         "auflisten und löschen.", "/einstellungen/kalender-antworten"),
        ("📖", "Dokumentation", "Handbuch für Reisende und Organisatoren, alle Einstellungen und Funktionen – "
         "als Seite und PDF.", "/einstellungen/dokumentation"),
    ]
    karten_html = "".join(f"""
        <a href="{url}" style="text-decoration:none;color:inherit">
          <div class="card" style="height:100%">
            <div class="card-body">
              <div style="font-size:28px;margin-bottom:8px">{icon}</div>
              <div style="font-weight:700;font-size:15px;margin-bottom:4px">{titel}</div>
              <div style="font-size:13px;color:var(--muted)">{beschreibung}</div>
            </div>
          </div>
        </a>""" for icon, titel, beschreibung, url in karten)

    content = f"""
    <h1 class="page-title">⚙ Einstellungen</h1>
    <p style="color:var(--muted);font-size:13px;margin-bottom:20px">
      Übersicht aller Sonderseiten – Version {APP_VERSION}, {"PostgreSQL" if is_postgres() else "SQLite"}.</p>
    <div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(220px,1fr));gap:14px">
      {karten_html}
    </div>"""
    return HTMLResponse(shell("Einstellungen", content))


# ── Einstellungen › Reise-PDFs (v3.41) ─────────────────────────────────────────────────────

def _reisepdf_mitarbeiter() -> list:
    """[(kuerzel, klarname)] aller aktiven Mitarbeiter für die Auswahl „Gilt für“."""
    db = get_db(); cur = db.cursor()
    try:
        cur.execute("SELECT kuerzel, klarname FROM mitarbeiter WHERE aktiv = " + ("TRUE" if is_postgres() else "1")
                    + " ORDER BY klarname")
        return [(r[0] if isinstance(r, tuple) else r["kuerzel"], (r[1] if isinstance(r, tuple) else r["klarname"]) or "")
                for r in cur.fetchall()]
    finally:
        cur.close(); db.close()


def _reisepdf_seite(ok: str = "", fehler: str = "") -> str:
    leise = "font-size:12px;color:var(--muted)"
    ma = _reisepdf_mitarbeiter()
    namen = dict(ma)
    zeilen = ""
    for d in mod_reisepdf.liste():
        gilt = "Alle Mitarbeiter" if not d["kuerzel"] else _bw_e(namen.get(d["kuerzel"]) or d["kuerzel"])
        kb = int(round((d["groesse"] or 0) / 1024))
        akt_txt = "✅ aktiv" if d["aktiv"] else "⏸ pausiert"
        akt_btn = "Pausieren" if d["aktiv"] else "Aktivieren"
        qr_info = ""
        qr_btn = ""
        if d["nur_qr"] and d["qr_token"]:
            qr_info = (f'<div style="{leise};margin-top:4px">🔳 <b>Reisemappe: nur QR-Code</b> (wird nicht ausgedruckt)<br>'
                       f'Dauerhafter Link: <span style="word-break:break-all">{_bw_e(basis_url() + "/portal/dokument/" + d["qr_token"])}</span></div>')
        if not d["kuerzel"]:
            qr_btn = (f'<form method="post" action="/einstellungen/reise-pdfs/{d["id"]}/qr" style="display:inline">'
                      f'<button type="submit" class="btn btn-secondary btn-sm">'
                      f'{"Wieder anhängen" if d["nur_qr"] else "Nur QR-Code"}</button></form> ')
        ersetzen_form = (f'<form method="post" action="/einstellungen/reise-pdfs/{d["id"]}/ersetzen" enctype="multipart/form-data" '
                         f'style="display:block;margin-top:6px"><input type="file" name="datei" accept=".pdf,image/*" required '
                         f'style="font-size:12px;max-width:190px"> '
                         f'<button type="submit" class="btn btn-secondary btn-sm">Datei ersetzen</button></form>')
        titel_form = (f'<form method="post" action="/einstellungen/reise-pdfs/{d["id"]}/titel" style="display:block;margin-top:6px">'
                      f'<input type="text" name="titel" value="{_bw_e(d["titel"])}" required maxlength="120" '
                      f'style="font-size:12px;width:200px"> '
                      f'<button type="submit" class="btn btn-secondary btn-sm">Titel ändern</button></form>')
        zeilen += (f'<tr><td><b>{_bw_e(d["titel"])}</b><div style="{leise}">{_bw_e(d["dateiname"] or "")}</div>{titel_form}{qr_info}</td>'
                   f'<td>{gilt}</td><td>{d["seiten"] or "?"} S. · {kb} KB</td><td>{akt_txt}</td>'
                   f'<td style="white-space:nowrap">'
                   f'<a href="/einstellungen/reise-pdfs/{d["id"]}/ansehen" target="_blank" class="btn btn-secondary btn-sm">Ansehen</a> '
                   f'{qr_btn}'
                   f'<form method="post" action="/einstellungen/reise-pdfs/{d["id"]}/aktiv" style="display:inline">'
                   f'<button type="submit" class="btn btn-secondary btn-sm">{akt_btn}</button></form> '
                   f'<form method="post" action="/einstellungen/reise-pdfs/{d["id"]}/loeschen" style="display:inline" '
                   f'onsubmit="return confirm(\'Dokument wirklich entfernen?\')">'
                   f'<button type="submit" class="btn btn-secondary btn-sm">Entfernen</button></form>{ersetzen_form}</td></tr>')
    opts = '<option value="">Alle Mitarbeiter</option>' + "".join(
        f'<option value="{_bw_e(k)}">{_bw_e(n)} ({_bw_e(k)})</option>' for k, n in ma)
    meldung = ""
    if ok:
        meldung = f'<div class="alert alert-ok" style="margin-bottom:12px">✓ {_bw_e(ok)}</div>'
    if fehler:
        meldung = f'<div class="alert alert-err" style="margin-bottom:12px">{_bw_e(fehler)}</div>'
    return f"""
    <h1 class="page-title">📎 Reise-PDFs</h1>
    <p style="{leise};margin-bottom:16px;max-width:720px">
      Diese PDFs werden automatisch hinten an die <b>Reisemappe</b> (Reiseplan-PDF) gehängt, zum Beispiel die Kopie der
      Krankenversicherung. Ein Dokument gilt entweder für <b>alle Mitarbeiter</b> oder nur für <b>einen bestimmten
      Mitarbeiter</b> (z. B. seine persönliche Versicherungskarte). Die A1-Bescheinigung kommt automatisch dazu und wird
      an der Reise verwaltet. In der E-Mail-Variante des Reiseplans sind <b>nie</b> Anlagen enthalten.<br>
      Große Dokumente wie die <b>Weltpolice</b> werden nicht mitgedruckt: Mit <b>„Nur QR-Code“</b> steht am Ende der
      Reisemappe nur ein QR-Code mit einem dauerhaften Link (auch ohne Anmeldung erreichbar). Der Link bleibt gleich, auch wenn
      Sie die Datei später mit <b>„Datei ersetzen“</b> austauschen. „Pausieren“ oder „Entfernen“ sperrt den Link.</p>
    {meldung}
    <div class="card" style="margin-bottom:20px">
      <div class="card-header"><span class="card-title">Dokumente für die Reisemappe ({len(mod_reisepdf.liste())})</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>Dokument</th><th>Gilt für</th><th>Umfang</th><th>Status</th><th></th></tr></thead>
        <tbody>{zeilen or '<tr><td colspan="5" class="empty-state">Noch keine Dokumente hochgeladen</td></tr>'}</tbody>
      </table></div>
    </div>
    <div class="card" style="max-width:720px">
      <div class="card-header"><span class="card-title">Neues Dokument hochladen</span></div>
      <div class="card-body">
        <form method="post" action="/einstellungen/reise-pdfs/hochladen" enctype="multipart/form-data">
          <div class="form-group"><label>Titel (erscheint im Inhaltsverzeichnis)</label>
            <input type="text" name="titel" required maxlength="120" placeholder="z. B. Krankenversicherung – Kopie der Karte"></div>
          <div class="form-group"><label>Gilt für</label><select name="kuerzel">{opts}</select></div>
          <div class="form-group"><label>Datei (PDF oder Foto, höchstens {mod_reisepdf.MAX_MB} MB)</label>
            <input type="file" name="datei" accept=".pdf,image/*" required></div>
          <div class="form-group"><label style="display:flex;gap:8px;align-items:center;font-weight:normal">
            <input type="checkbox" name="nur_qr" value="1" style="width:auto">
            Nur als QR-Code ans Ende der Reisemappe (nicht ausdrucken) – nur bei „Alle Mitarbeiter“, z. B. Weltpolice</label></div>
          <div style="display:flex;gap:8px;margin-top:12px">
            <button type="submit" class="btn btn-primary">📎 Hochladen</button>
            <a href="/einstellungen" class="btn btn-secondary">Zurück</a></div>
        </form>
      </div>
    </div>"""


def _reisepdf_kein_zugriff():
    return HTMLResponse(shell("Kein Zugriff",
        '<div class="alert alert-err">Nur Organisatoren dürfen die Reise-PDFs ändern.</div>'), status_code=403)


@app.get("/einstellungen/reise-pdfs", response_class=HTMLResponse)
def reisepdfs_seite(request: Request, ok: str = "", fehler: str = ""):
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(ok, fehler), "einstellungen"))


@app.post("/einstellungen/reise-pdfs/hochladen", response_class=HTMLResponse)
async def reisepdfs_hochladen(request: Request, datei: UploadFile = File(...), titel: str = Form(""),
                              kuerzel: str = Form(""), nur_qr: str = Form("")):
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    try:
        daten_b = await datei.read()
        mod_reisepdf.hinzufuegen(titel, kuerzel, daten_b, datei.filename or "dokument.pdf", datei.content_type or "",
                                 nur_qr=bool(nur_qr))
    except ValueError as ex:
        return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(fehler=str(ex)), "einstellungen"), status_code=400)
    except Exception as ex:
        return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(fehler=f"Speichern fehlgeschlagen: {ex}"), "einstellungen"),
                            status_code=500)
    return RedirectResponse("/einstellungen/reise-pdfs?ok=" + urllib.parse.quote("Dokument gespeichert"), status_code=303)


@app.post("/einstellungen/reise-pdfs/{pid}/aktiv")
async def reisepdfs_aktiv(pid: int, request: Request):
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    d = mod_reisepdf.holen(pid)
    if d:
        mod_reisepdf.aktiv_setzen(pid, not d["aktiv"])
    return RedirectResponse("/einstellungen/reise-pdfs", status_code=303)


@app.post("/einstellungen/reise-pdfs/{pid}/qr", response_class=HTMLResponse)
async def reisepdfs_qr(pid: int, request: Request):
    """Schaltet um: Dokument wird angehängt  <->  nur als QR-Code ans Ende der Reisemappe."""
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    d = mod_reisepdf.holen(pid)
    if not d:
        return RedirectResponse("/einstellungen/reise-pdfs", status_code=303)
    try:
        mod_reisepdf.qr_setzen(pid, not d["nur_qr"])
    except ValueError as ex:
        return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(fehler=str(ex)), "einstellungen"), status_code=400)
    return RedirectResponse("/einstellungen/reise-pdfs?ok=" + urllib.parse.quote(
        "Ab jetzt nur noch als QR-Code in der Reisemappe" if not d["nur_qr"] else "Wird wieder an die Reisemappe angehängt"), status_code=303)


@app.post("/einstellungen/reise-pdfs/{pid}/titel", response_class=HTMLResponse)
async def reisepdfs_titel(pid: int, request: Request, titel: str = Form("")):
    """Titel ändern (z. B. Tippfehler). Datei, Zuordnung und QR-Link bleiben gleich."""
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    try:
        mod_reisepdf.umbenennen(pid, titel)
    except ValueError as ex:
        return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(fehler=str(ex)), "einstellungen"), status_code=400)
    return RedirectResponse("/einstellungen/reise-pdfs?ok=" + urllib.parse.quote("Titel geändert"), status_code=303)


@app.post("/einstellungen/reise-pdfs/{pid}/ersetzen", response_class=HTMLResponse)
async def reisepdfs_ersetzen(pid: int, request: Request, datei: UploadFile = File(...)):
    """Tauscht nur die Datei aus – Titel, Zuordnung und der QR-Link bleiben gleich."""
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    try:
        daten_b = await datei.read()
        mod_reisepdf.ersetzen(pid, daten_b, datei.filename or "dokument.pdf", datei.content_type or "")
    except ValueError as ex:
        return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(fehler=str(ex)), "einstellungen"), status_code=400)
    except Exception as ex:
        return HTMLResponse(shell("Reise-PDFs", _reisepdf_seite(fehler=f"Ersetzen fehlgeschlagen: {ex}"), "einstellungen"),
                            status_code=500)
    return RedirectResponse("/einstellungen/reise-pdfs?ok=" + urllib.parse.quote("Datei ersetzt (der Link bleibt gleich)"), status_code=303)


@app.post("/einstellungen/reise-pdfs/{pid}/loeschen")
async def reisepdfs_loeschen(pid: int, request: Request):
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    mod_reisepdf.loeschen(pid)
    return RedirectResponse("/einstellungen/reise-pdfs?ok=" + urllib.parse.quote("Dokument entfernt"), status_code=303)


@app.get("/einstellungen/reise-pdfs/{pid}/ansehen")
def reisepdfs_ansehen(pid: int, request: Request):
    if not ist_organisator(request):
        return _reisepdf_kein_zugriff()
    from fastapi.responses import Response
    try:
        daten_b = mod_reisepdf.pdf_bytes(pid)
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">Datei nicht ladbar: {_bw_e(str(ex))}</div>'),
                            status_code=500)
    if not daten_b:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Dokument nicht gefunden.</div>'), status_code=404)
    return Response(content=daten_b, media_type="application/pdf",
                    headers={"Content-Disposition": f"inline; filename=Reise-PDF_{pid}.pdf"})


# ── Visa im Mitarbeiterprofil (v3.44) ─────────────────────────────────────────────────────

def _visa_darf(request: Request, kuerzel: str) -> bool:
    """Visa sehen und ändern darf ein Organisator oder der Mitarbeiter selbst."""
    try:
        if ist_organisator(request):
            return True
        eigen = (request.session.get("kuerzel") or "").strip().upper()
        return bool(eigen) and eigen == (kuerzel or "").strip().upper()
    except Exception:
        return False


def _visa_kein_zugriff():
    return HTMLResponse(shell("Kein Zugriff",
        '<div class="alert alert-err">Visa dürfen nur Organisatoren und der Mitarbeiter selbst ansehen oder ändern.</div>'),
        status_code=403)


def _visa_klarname(kuerzel: str):
    """Klarname des Mitarbeiters oder None, wenn es ihn nicht gibt."""
    P = ph()
    db = get_db(); cur = db.cursor()
    try:
        cur.execute(f"SELECT klarname FROM mitarbeiter WHERE kuerzel={P}", ((kuerzel or "").strip().upper(),))
        r = cur.fetchone()
    finally:
        cur.close(); db.close()
    return (r["klarname"] if hasattr(r, "keys") else r[0]) if r else None


def _visa_badge(v: dict, heute: date) -> str:
    st, tage = mod_visa.status(v, heute)
    if st == "abgelaufen":
        return f'<span class="badge badge-red">abgelaufen seit {tage} Tag{"en" if tage != 1 else ""}</span>'
    if st == "bald":
        return f'<span class="badge badge-amber">läuft in {tage} Tag{"en" if tage != 1 else ""} ab</span>' if tage else \
               '<span class="badge badge-amber">läuft heute ab</span>'
    if st == "zukunft":
        return f'<span class="badge badge-blue">gültig ab {mod_visa.datum_text(v["von"])}</span>'
    return '<span class="badge badge-green">gültig</span>'


def _visa_karte_html(kuerzel: str, request: Request) -> str:
    """Karte „Visa“ im Mitarbeiterprofil: Liste mit Status, Ansehen, Bearbeiten, Löschen und „+ Hinzufügen“."""
    if not _visa_darf(request, kuerzel):
        return ""
    k = _bw_e(kuerzel)
    heute = date.today()
    try:
        visa = mod_visa.liste(kuerzel)
    except Exception as ex:
        print(f"[Visa] Liste nicht geladen: {ex}")
        visa = []
    zeilen = ""
    for v in visa:
        datei = (f'<a href="/mitarbeiter/{k}/visum/{v["id"]}/ansehen" target="_blank" class="btn btn-secondary btn-sm">📎 Ansehen</a> '
                 if v["hat_datei"] else '<span style="font-size:12px;color:var(--muted)">keine Datei</span> ')
        zeilen += (
            f'<div style="padding:10px 0;border-bottom:1px solid var(--border)">'
            f'<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">'
            f'<b>🛂 {_bw_e(v["land_name"])} ({_bw_e(v["land_code"])})</b>{_visa_badge(v, heute)}</div>'
            f'<div style="font-size:12px;color:var(--muted);margin:2px 0 6px">'
            f'{mod_visa.datum_text(v["von"])} – {mod_visa.datum_text(v["bis"])}'
            f'{" · " + _bw_e(v["notiz"]) if v["notiz"] else ""}</div>'
            f'<div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">{datei}'
            f'<a href="/mitarbeiter/{k}/visum/{v["id"]}/bearbeiten" class="btn btn-secondary btn-sm">✏ Bearbeiten</a>'
            f'<form method="post" action="/mitarbeiter/{k}/visum/{v["id"]}/loeschen" style="display:inline" '
            f'onsubmit="return confirm(\'Dieses Visum wirklich löschen?\')">'
            f'<button type="submit" class="btn btn-secondary btn-sm">Löschen</button></form></div></div>')
    return f"""
        <div class="card" id="visa" style="max-width:480px;margin-top:16px">
          <div class="card-header"><span class="card-title">🛂 Visa ({len(visa)})</span>
            <a href="/mitarbeiter/{k}/visum/neu" class="btn btn-primary btn-sm">+ Hinzufügen</a></div>
          <div class="card-body">
            <p style="font-size:12px;color:var(--muted);margin:0 0 6px">Läuft ein Visum in den nächsten 4 Wochen ab, erscheint
              ein Hinweis im Dashboard (bis „OK“ geklickt wird). Reist der Mitarbeiter in das Land, liegt die Kopie im Portal bereit
              und hängt an der Reisemappe.</p>
            {zeilen or '<div style="font-size:13px;color:var(--muted);padding:8px 0">Noch kein Visum erfasst.</div>'}
          </div>
        </div>"""


def _visa_formular(kuerzel: str, klarname: str, v: dict | None = None, fehler: str = "", werte: dict | None = None) -> str:
    """Formular „Visum hinzufügen / bearbeiten“. v = bestehendes Visum (Bearbeiten), werte = eingegebene Werte nach Fehler."""
    k = _bw_e(kuerzel)
    w = werte or {}
    land = w.get("land") if "land" in w else (v["land_code"] if v else "")
    von = w.get("von") if "von" in w else (v["von"].isoformat() if v and v["von"] else "")
    bis = w.get("bis") if "bis" in w else (v["bis"].isoformat() if v and v["bis"] else "")
    notiz = w.get("notiz") if "notiz" in w else (v["notiz"] if v else "")
    aktion = f"/mitarbeiter/{k}/visum/{v['id']}/bearbeiten" if v else f"/mitarbeiter/{k}/visum/neu"
    titel = "Visum bearbeiten" if v else "Visum hinzufügen"
    meldung = f'<div class="alert alert-err" style="margin-bottom:12px">{_bw_e(fehler)}</div>' if fehler else ""
    datei_zeile = ""
    if v and v["hat_datei"]:
        datei_zeile = (f'<div style="font-size:13px;margin-bottom:6px">📎 Vorhanden: {_bw_e(v["dateiname"] or "Datei")} · '
                       f'<a href="/mitarbeiter/{k}/visum/{v["id"]}/ansehen" target="_blank">Ansehen</a><br>'
                       f'<label style="font-weight:400"><input type="checkbox" name="datei_entfernen" value="1" style="width:auto"> '
                       f'Datei entfernen</label></div>')
    return f"""
    <h1 class="page-title">🛂 {titel}</h1>
    <p style="font-size:13px;color:var(--muted)">{_bw_e(klarname)} ({k})</p>
    {meldung}
    <div class="card" style="max-width:480px">
      <div class="card-body">
        <form method="post" action="{aktion}" enctype="multipart/form-data">
          <div class="form-grid">
            <div class="form-group full"><label>Land <span class="required">*</span></label>
              <select name="land" required>{mod_laender.land_optionen_html(land, "– Land wählen –")}</select></div>
            <div class="form-group"><label>Gültig von <span class="required">*</span></label>
              <input type="date" name="von" value="{_bw_e(von)}" required></div>
            <div class="form-group"><label>Gültig bis <span class="required">*</span></label>
              <input type="date" name="bis" value="{_bw_e(bis)}" required></div>
            <div class="form-group full"><label>Notiz (z. B. Art des Visums)</label>
              <input type="text" name="notiz" value="{_bw_e(notiz)}" maxlength="200" placeholder="z. B. Business-Visum, Mehrfacheinreise"></div>
            <div class="form-group full"><label>Kopie des Visums (PDF oder Foto, höchstens {mod_reisepdf.MAX_MB} MB)</label>
              {datei_zeile}
              <input type="file" name="datei" accept=".pdf,image/*">
              <div class="form-hint">Optional. Ohne Datei wird nur der Ablauf überwacht. Eine neue Datei ersetzt die vorhandene.</div></div>
          </div>
          <div class="form-actions">
            <button type="submit" class="btn btn-primary">Speichern</button>
            <a href="/mitarbeiter/{k}/bearbeiten#visa" class="btn btn-secondary">Abbrechen</a>
          </div>
        </form>
      </div>
    </div>"""


def _visa_dashboard_html(request: Request) -> str:
    """Dashboard-Hinweis: Visa, die in den nächsten 4 Wochen ablaufen oder abgelaufen sind, bis „OK“ geklickt wird.
    Organisatoren sehen alle, andere Mitarbeiter nur ihre eigenen."""
    try:
        if ist_organisator(request):
            kz = None
        else:
            kz = (request.session.get("kuerzel") or "").strip().upper()
            if not kz:
                return ""
        items = mod_visa.ablauf_hinweise(kz)
    except Exception as ex:
        print(f"[Visa] Dashboard-Hinweis nicht ermittelt: {ex}")
        return ""
    if not items:
        return ""
    heute = date.today()
    zeilen = ""
    for v in items:
        tage = (v["bis"] - heute).days
        if tage < 0:
            txt = f'ist am {mod_visa.datum_text(v["bis"])} abgelaufen'
            fg = "#991b1b"
        else:
            txt = (f'läuft am {mod_visa.datum_text(v["bis"])} ab ' +
                   ("(heute)" if tage == 0 else f'(in {tage} Tag{"en" if tage != 1 else ""})'))
            fg = "#92400e"
        zeilen += (
            f'<div style="display:flex;align-items:center;gap:10px;padding:10px 16px;border-bottom:1px solid #fde68a">'
            f'<span style="flex:1;font-size:13px;font-weight:600;color:{fg}">🛂 {_bw_e(v["klarname"])}: '
            f'Visum {_bw_e(v["land_name"])} {txt}</span>'
            f'<a href="/mitarbeiter/{_bw_e(v["kuerzel"])}/bearbeiten#visa" style="font-size:12px;color:#92400e">Profil</a>'
            f'<form method="post" action="/visum/{v["id"]}/ok" style="margin:0">'
            f'<button type="submit" class="btn btn-secondary btn-sm">OK</button></form></div>')
    return (f'<div style="background:#fffbeb;border:1px solid #fcd34d;border-radius:var(--radius);margin-bottom:20px;overflow:hidden">'
            f'<div style="padding:8px 16px;background:#fef3c7;font-size:11px;font-weight:700;color:#92400e;'
            f'text-transform:uppercase;letter-spacing:.05em">🛂 Visa laufen ab ({len(items)})</div>{zeilen}</div>')


@app.get("/mitarbeiter/{kuerzel}/visum/neu", response_class=HTMLResponse)
def visum_neu_form(kuerzel: str, request: Request):
    k = kuerzel.strip().upper()
    if not _visa_darf(request, k):
        return _visa_kein_zugriff()
    name = _visa_klarname(k)
    if name is None:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Mitarbeiter nicht gefunden.</div>'), status_code=404)
    return HTMLResponse(shell("Visum hinzufügen", _visa_formular(k, name), "mitarbeiter"))


@app.post("/mitarbeiter/{kuerzel}/visum/neu", response_class=HTMLResponse)
async def visum_neu(kuerzel: str, request: Request, datei: UploadFile = File(None), land: str = Form(""),
                    von: str = Form(""), bis: str = Form(""), notiz: str = Form("")):
    k = kuerzel.strip().upper()
    if not _visa_darf(request, k):
        return _visa_kein_zugriff()
    name = _visa_klarname(k)
    if name is None:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Mitarbeiter nicht gefunden.</div>'), status_code=404)
    daten_b, dn, ct = None, "", ""
    if datei is not None and datei.filename:
        daten_b, dn, ct = await datei.read(), datei.filename, datei.content_type or ""
    werte = {"land": land, "von": von, "bis": bis, "notiz": notiz}
    try:
        mod_visa.hinzufuegen(k, land, von, bis, notiz, daten_b, dn, ct)
    except ValueError as ex:
        return HTMLResponse(shell("Visum hinzufügen", _visa_formular(k, name, None, str(ex), werte), "mitarbeiter"), status_code=400)
    except Exception as ex:
        return HTMLResponse(shell("Visum hinzufügen", _visa_formular(k, name, None, f"Speichern fehlgeschlagen: {ex}", werte), "mitarbeiter"),
                            status_code=500)
    return RedirectResponse(f"/mitarbeiter/{k}/bearbeiten#visa", status_code=303)


@app.get("/mitarbeiter/{kuerzel}/visum/{vid}/bearbeiten", response_class=HTMLResponse)
def visum_bearbeiten_form(kuerzel: str, vid: int, request: Request):
    k = kuerzel.strip().upper()
    if not _visa_darf(request, k):
        return _visa_kein_zugriff()
    v = mod_visa.holen(vid)
    name = _visa_klarname(k)
    if not v or v["kuerzel"] != k or name is None:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Visum nicht gefunden.</div>'), status_code=404)
    return HTMLResponse(shell("Visum bearbeiten", _visa_formular(k, name, v), "mitarbeiter"))


@app.post("/mitarbeiter/{kuerzel}/visum/{vid}/bearbeiten", response_class=HTMLResponse)
async def visum_bearbeiten(kuerzel: str, vid: int, request: Request, datei: UploadFile = File(None), land: str = Form(""),
                           von: str = Form(""), bis: str = Form(""), notiz: str = Form(""), datei_entfernen: str = Form("")):
    k = kuerzel.strip().upper()
    if not _visa_darf(request, k):
        return _visa_kein_zugriff()
    v = mod_visa.holen(vid)
    name = _visa_klarname(k)
    if not v or v["kuerzel"] != k or name is None:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Visum nicht gefunden.</div>'), status_code=404)
    daten_b, dn, ct = None, "", ""
    if datei is not None and datei.filename:
        daten_b, dn, ct = await datei.read(), datei.filename, datei.content_type or ""
    werte = {"land": land, "von": von, "bis": bis, "notiz": notiz}
    try:
        mod_visa.aendern(vid, land, von, bis, notiz, daten_b, dn, ct, datei_entfernen=bool(datei_entfernen))
    except ValueError as ex:
        return HTMLResponse(shell("Visum bearbeiten", _visa_formular(k, name, v, str(ex), werte), "mitarbeiter"), status_code=400)
    except Exception as ex:
        return HTMLResponse(shell("Visum bearbeiten", _visa_formular(k, name, v, f"Speichern fehlgeschlagen: {ex}", werte), "mitarbeiter"),
                            status_code=500)
    return RedirectResponse(f"/mitarbeiter/{k}/bearbeiten#visa", status_code=303)


@app.post("/mitarbeiter/{kuerzel}/visum/{vid}/loeschen")
async def visum_loeschen(kuerzel: str, vid: int, request: Request):
    k = kuerzel.strip().upper()
    if not _visa_darf(request, k):
        return _visa_kein_zugriff()
    v = mod_visa.holen(vid)
    if v and v["kuerzel"] == k:
        mod_visa.loeschen(vid)
    return RedirectResponse(f"/mitarbeiter/{k}/bearbeiten#visa", status_code=303)


@app.get("/mitarbeiter/{kuerzel}/visum/{vid}/ansehen")
def visum_ansehen(kuerzel: str, vid: int, request: Request):
    k = kuerzel.strip().upper()
    if not _visa_darf(request, k):
        return _visa_kein_zugriff()
    v = mod_visa.holen(vid)
    if not v or v["kuerzel"] != k or not v["hat_datei"]:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Visum oder Datei nicht gefunden.</div>'), status_code=404)
    try:
        daten_b = mod_visa.pdf_bytes(vid)
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">Datei nicht ladbar: {_bw_e(str(ex))}</div>'), status_code=500)
    if not daten_b:
        return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Datei nicht gefunden.</div>'), status_code=404)
    return _datei_antwort(daten_b, f"Visum_{v['land_name']}_{k}")


@app.post("/visum/{vid}/ok")
async def visum_ok(vid: int, request: Request):
    """„OK“ im Dashboard: der Ablauf-Hinweis zu diesem Visum verschwindet."""
    v = mod_visa.holen(vid)
    if not v:
        return RedirectResponse("/", status_code=303)
    if not _visa_darf(request, v["kuerzel"]):
        return _visa_kein_zugriff()
    mod_visa.ok_setzen(vid)
    return RedirectResponse("/", status_code=303)


@app.get("/einstellungen/zuschlaege", response_class=HTMLResponse)
def zuschlaege_form(request: Request, ok: str = "", fehler: str = ""):
    """Einstellungen für Arbeitsstunden und Zuschläge (Abschluss und PDF)."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen diese Einstellungen ändern.</div>'), status_code=403)
    return HTMLResponse(shell("Zuschläge", _zuschlaege_seite(zs.einstellungen_laden(), ok=bool(ok), fehler=[fehler] if fehler else [])))


def _zuschlaege_seite(cfg: dict, ok: bool = False, fehler: list | None = None) -> str:
    def feld(name, label, hinweis=""):
        return (f'<div class="form-group"><label>{label}</label>'
                f'<input type="text" inputmode="decimal" name="{name}" value="{_bw_e(cfg.get(name, ""))}" style="max-width:110px"> %'
                f'{"<div class=form-hint>" + hinweis + "</div>" if hinweis else ""}</div>')
    def zeit(name, label):
        return (f'<div class="form-group"><label>{label}</label>'
                f'<input type="time" name="{name}" value="{_bw_e(cfg.get(name, ""))}" style="max-width:140px"></div>')
    komb_opts = "".join(f'<option value="{k}"{" selected" if cfg.get("kombination") == k else ""}>{_bw_e(t)}</option>'
                        for k, t in zs.KOMBINATIONEN.items())
    land_opts = "".join(f'<option value="{k}"{" selected" if cfg.get("bundesland") == k else ""}>{_bw_e(n)} ({k})</option>'
                        for k, n in zs.BUNDESLAENDER.items())
    # Probe mit den aktuellen Einstellungen (feste Beispieltage: Montag, Samstag, Sonntag)
    c = zs.konfiguration(cfg)
    proben = [("Arbeit Montag 08:00–16:00", date(2026, 9, 7), "08:00", "16:00", "arbeit"),
              ("Reise Montag 20:00–23:30", date(2026, 9, 7), "20:00", "23:30", "reise"),
              ("Arbeit Samstag 20:00–02:00", date(2026, 9, 12), "20:00", "02:00", "arbeit"),
              ("Arbeit Sonntag 08:00–12:00", date(2026, 9, 13), "08:00", "12:00", "arbeit")]
    proben_html = ""
    for titel_p, tag_p, von_p, bis_p, art_p in proben:
        e = zs.intervall_berechnen(tag_p, von_p, bis_p, art_p, c)
        proben_html += (f'<tr><td>{titel_p}</td><td style="text-align:right;font-family:monospace">{zs.stunden_text(e["min"])}</td>'
                        f'<td style="text-align:right;font-family:monospace">{zs.zuschlag_stunden_text(e["zuschlag"])}</td>'
                        f'<td>{zs.je_satz_text(e["je_satz"])}</td></tr>')
    meldung = ""
    if ok:
        meldung = '<div class="alert alert-ok" style="margin-bottom:16px">✓ Gespeichert.</div>'
    if fehler:
        meldung = ('<div class="alert alert-err" style="margin-bottom:16px"><b>Bitte prüfen:</b><ul style="margin:6px 0 0 18px">'
                   + "".join(f"<li>{_bw_e(f)}</li>" for f in fehler) + "</ul></div>")
    return f"""
    <h1 class="page-title">⏱ Zuschläge – Einstellungen</h1>
    {meldung}
    <p style="color:var(--muted);font-size:13px;margin-bottom:16px;max-width:760px">
      Aus den Reise- und Arbeitszeiten, die die Reisenden im Portal eintragen, rechnet die App Stunden und Zuschläge aus.
      Sie erscheinen im Abschluss und im Abschluss-PDF. Gerechnet wird minutengenau; zählt ein Tag als Samstag, Sonntag
      oder Feiertag, gilt dieser Zuschlag statt des Werktags-Zuschlags. Läuft eine Zeit über Mitternacht (z. B. 22:00–06:00),
      zählt jede Minute für den Kalendertag, an dem sie liegt.</p>
    <form method="post" action="/einstellungen/zuschlaege/speichern">
      <div class="card" style="max-width:760px;margin-bottom:16px">
        <div class="card-header"><span class="card-title">Zuschläge in Prozent</span></div>
        <div class="card-body"><div class="form-grid form-grid-2">
          {feld("zuschlag_reise", "Reisezeit (Reisetage, Mo–Fr)")}
          {feld("zuschlag_arbeit", "Arbeitszeit (Arbeitstage, Mo–Fr)")}
          {feld("zuschlag_samstag", "Samstag")}
          {feld("zuschlag_sonntag", "Sonntag")}
          {feld("zuschlag_feiertag", "Feiertag", "wie Sonntag; gilt für Reise- und Arbeitszeit")}
          {feld("zuschlag_nacht", "Nacht", "zusätzlich oder statt, siehe Kombination")}
        </div></div>
      </div>
      <div class="card" style="max-width:760px;margin-bottom:16px">
        <div class="card-header"><span class="card-title">Nacht und Tag</span></div>
        <div class="card-body"><div class="form-grid form-grid-2">
          {zeit("nacht_beginn", "Beginn der Nacht")}
          {zeit("tag_beginn", "Beginn des Tages (Ende der Nacht)")}
        </div></div>
      </div>
      <div class="card" style="max-width:760px;margin-bottom:16px">
        <div class="card-header"><span class="card-title">Kombination und Feiertage</span></div>
        <div class="card-body"><div class="form-grid form-grid-2">
          <div class="form-group full"><label>Treffen mehrere Zuschläge zu</label><select name="kombination">{komb_opts}</select></div>
          <div class="form-group full"><label>Bundesland für die Feiertage</label><select name="bundesland">{land_opts}</select>
            <div class="form-hint">Es gelten immer die deutschen Feiertage dieses Bundeslandes, auch bei Arbeit im Ausland.
              Örtliche Sonderfälle (z. B. Augsburger Friedensfest) sind nicht enthalten.</div></div>
        </div></div>
      </div>
      <div class="form-actions" style="max-width:760px">
        <button type="submit" class="btn btn-primary">Speichern</button>
        <a href="/einstellungen" class="btn btn-secondary">Zurück</a>
      </div>
    </form>
    <div class="card" style="max-width:760px;margin-top:20px">
      <div class="card-header"><span class="card-title">Probe mit den gespeicherten Einstellungen</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>Beispiel</th><th style="text-align:right">Stunden</th><th style="text-align:right">Zuschlag (h)</th><th>Stunden je Zuschlagssatz</th></tr></thead>
        <tbody>{proben_html}</tbody></table></div>
      <div style="padding:8px 16px;font-size:11px;color:var(--muted)">{_bw_e(zs.regeln_text(cfg))}</div>
    </div>"""


@app.post("/einstellungen/zuschlaege/speichern", response_class=HTMLResponse)
async def zuschlaege_speichern(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen diese Einstellungen ändern.</div>'), status_code=403)
    form = await request.form()
    werte, fehler = zs.einstellungen_pruefen(form)
    if fehler:
        cfg = zs.einstellungen_laden()
        cfg.update({k: (form.get(k) or "") for k in list(zs.PROZENT_FELDER) + list(zs.ZEIT_FELDER)})
        cfg.update({k: v for k, v in werte.items() if k in ("kombination", "bundesland")})
        return HTMLResponse(shell("Zuschläge", _zuschlaege_seite(cfg, fehler=fehler)), status_code=400)
    try:
        zs.einstellungen_speichern(werte)
    except Exception as ex:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">Speichern nicht möglich: {_bw_e(str(ex))}</div>'
                                            '<a href="/einstellungen/zuschlaege" class="btn btn-secondary">Zurück</a>'), status_code=500)
    return RedirectResponse("/einstellungen/zuschlaege?ok=1", status_code=303)


@app.get("/einstellungen/backups", response_class=HTMLResponse)
def backups_uebersicht(request: Request):
    """Zeigt vorhandene Backups und erlaubt, sofort eines manuell anzustoßen."""
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen Backups einsehen.</div>'), status_code=403)
    from mod_backup import backups_auflisten
    try:
        backups = backups_auflisten()
    except Exception as e:
        backups = []
        fehler_hinweis = f'<div class="alert alert-err">Backup-Liste konnte nicht geladen werden: {e}</div>'
    else:
        fehler_hinweis = ""

    zeilen = "".join(
        f'<tr><td>{b["datum"].strftime("%d.%m.%Y %H:%M")} UTC</td>'
        f'<td style="font-family:monospace;font-size:12px">{b["key"]}</td>'
        f'<td style="text-align:right">{b["groesse_kb"]:.1f} KB</td></tr>'
        for b in backups)

    content = f"""
    <h1 class="page-title">💾 Datenbank-Backups</h1>
    <p style="color:var(--muted);font-size:13px;margin-bottom:16px">
      Läuft automatisch einmal täglich (sofern der Cron-Job eingerichtet ist),
      behält die letzten {30} Sicherungen. Gespeichert im selben S3-Speicher
      wie die Beleg-PDFs, komprimiert als JSON.</p>
    {fehler_hinweis}
    <div class="card" style="margin-bottom:16px">
      <div class="card-body">
        <form method="post" action="/einstellungen/backups/jetzt">
          <button type="submit" class="btn btn-primary">💾 Jetzt sofort sichern</button>
        </form>
      </div>
    </div>
    <div class="card">
      <div class="card-header"><span class="card-title">Vorhandene Backups ({len(backups)})</span></div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>Erstellt</th><th>Datei</th><th style="text-align:right">Größe</th></tr></thead>
          <tbody>{zeilen or '<tr><td colspan="3" class="empty-state">Noch keine Backups vorhanden</td></tr>'}</tbody>
        </table>
      </div>
    </div>
    <p style="font-size:12px;color:var(--muted);margin-top:12px">
      Externen Cron-Dienst (z.B. cron-job.org) täglich auf
      <code>/cron/backup?key=DEIN_CRON_SECRET</code> einrichten, damit das automatisch läuft.</p>
    """
    return HTMLResponse(shell("Backups", content))


@app.post("/einstellungen/backups/jetzt")
def backup_jetzt(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen Backups anstoßen.</div>'), status_code=403)
    from mod_backup import backup_erstellen
    try:
        backup_erstellen()
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">Backup fehlgeschlagen: {e}</div>'))
    return RedirectResponse("/einstellungen/backups", status_code=303)


@app.get("/einstellungen/alerts", response_class=HTMLResponse)
def alert_einstellungen_form(request: Request, testergebnis: str = ""):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen diese Einstellungen ändern.</div>'), status_code=403)
    k = konfiguration_laden()
    testergebnis_html = ""
    if testergebnis:
        try:
            r = json.loads(testergebnis)
            fehler_html = ""
            if r.get("fehler"):
                fehler_html = "<ul style='margin:6px 0 0 18px;font-size:12px'>" + "".join(
                    f"<li>{e}</li>" for e in r["fehler"]) + "</ul>"
            diagnose_html = ""
            diag = r.get("diagnose")
            if diag:
                zeilen = ""
                for b in diag.get("belege_details", []):
                    verworfen_html = ("<ul style='margin:4px 0 0 18px'>" + "".join(
                        f"<li>{v}</li>" for v in b["verworfen"]) + "</ul>") if b["verworfen"] else ""
                    zeilen += f"""<div style="padding:8px 0;border-bottom:1px solid var(--border);font-size:12px">
                        <a href="/beleg/{b['beleg_id']}" style="font-weight:600">Beleg #{b['beleg_id']}</a>
                        – KI-JSON vorhanden: {'ja' if b['hat_ki_json'] else 'nein'},
                        Segmente im Beleg: {b['segmente_roh']}, davon im Zeitfenster übernommen: {b['segmente_uebernommen']}
                        {verworfen_html}
                    </div>"""
                if not zeilen:
                    zeilen = ('<div style="font-size:12px;color:var(--muted)">Kein einziger Flug-/Bahn-Beleg '
                               'im Datumsfenster (heute -2 bis +3 Tage) gefunden – prüfe, ob der Beleg als '
                               '"Flug" oder "Bahn" (Transportart) erkannt wurde und ein Belegdatum hat.</div>')

                verarbeitung_zeilen = ""
                for v in diag.get("verarbeitung", []):
                    api_html = ""
                    if v.get("api_antwort"):
                        api_html = (f'<pre style="font-size:11px;background:var(--bg);padding:8px;'
                                     f'border-radius:6px;margin-top:6px;white-space:pre-wrap">'
                                     f'{json.dumps(v["api_antwort"], ensure_ascii=False, indent=2)[:1500]}</pre>')
                    checkpoints_txt = ", ".join(v.get("checkpoints") or []) or "–"
                    verarbeitung_zeilen += f"""<div style="padding:8px 0;border-bottom:1px solid var(--border);font-size:12px">
                        <b>Beleg #{v['beleg_id']} · Segment {v['segment_index']} ({v['transport_nummer']})</b>
                        – {v['stunden_bis_abreise']}h bis Abreise<br>
                        <span style="color:var(--muted)">Checkpoints: {checkpoints_txt}<br>
                        Quelle: {v.get('quelle','–')}
                        {' · API-Key gesetzt: ' + ('ja' if v.get('api_key_gesetzt') else 'NEIN') if 'api_key_gesetzt' in v else ''}
                        {' · letzter Check: ' + str(v.get('letzter_check_am')) if v.get('letzter_check_am') else ' · noch nie geprüft'}</span><br>
                        <b>→ {v.get('ergebnis','?')}</b>
                        {api_html}
                    </div>"""
                if verarbeitung_zeilen:
                    diagnose_html_verarbeitung = f"""<div class="card" style="margin-bottom:16px">
                      <div class="card-header"><span class="card-title">⚙ Verarbeitung der Segmente im Fenster</span></div>
                      <div class="card-body">{verarbeitung_zeilen}</div>
                    </div>"""
                else:
                    diagnose_html_verarbeitung = ""

                diagnose_html = f"""<div class="card" style="margin-bottom:16px">
                  <div class="card-header"><span class="card-title">🔍 Diagnose (aktuelle Zeit lokal: {diag.get('jetzt_lokal','?')})</span></div>
                  <div class="card-body">{zeilen}</div>
                </div>{diagnose_html_verarbeitung}"""
            testergebnis_html = f"""<div class="alert {'alert-warn' if r.get('fehler') else 'alert-ok'}" style="margin-bottom:16px">
              <b>Testlauf abgeschlossen:</b> {r.get('segmente_im_fenster',0)} Segmente im 24h-Fenster gefunden,
              {r.get('geprueft',0)} davon bei der API abgefragt, {r.get('alerts_gesendet',0)} Alert(s) verschickt.
              {fehler_html}
            </div>{diagnose_html}"""
        except Exception:
            testergebnis_html = f'<div class="alert alert-err">Testlauf-Ergebnis konnte nicht gelesen werden.</div>'
    nutzung = api_nutzung_laden()
    nutzung_zeilen = "".join(
        f'<tr><td style="padding:4px 0"><b>{q}</b></td><td style="text-align:right">{z["heute"]}</td>'
        f'<td style="text-align:right">{z["sieben_tage"]}</td><td style="text-align:right">{z["monat"]}</td></tr>'
        for q, z in sorted(nutzung.items())) or (
        '<tr><td colspan="4" style="padding:6px 0;color:var(--muted)">Noch keine Abfragen gezählt.</td></tr>')
    nutzung_html = f"""
    <div class="card" style="max-width:560px;margin-bottom:16px">
      <div class="card-header"><span class="card-title">📊 Abfragen bei den Flug-/Bahn-Schnittstellen</span></div>
      <div class="card-body">
        <table style="width:100%;font-size:13px">
          <tr style="color:var(--muted)"><td></td><td style="text-align:right">heute</td>
              <td style="text-align:right">7 Tage</td><td style="text-align:right">dieser Monat</td></tr>
          {nutzung_zeilen}
        </table>
        <p style="font-size:12px;color:var(--muted);margin:10px 0 0">
          Gezählt wird jeder Aufruf der App (Zählung ab Version 3.67). Derselbe Flug mehrerer Reisender zählt nur einmal.
          Verbindlich ist die Anzeige bei RapidAPI – dort kann der Abrechnungsmonat vom Kalendermonat abweichen.</p>
      </div>
    </div>"""
    content = f"""
    <h1 class="page-title">✈ Flug-/Bahn-Alerts – Einstellungen</h1>
    {testergebnis_html}
    {nutzung_html}
    <div class="alert alert-warn" style="margin-bottom:16px">
      Ein externer Cron-Dienst (z.B. cron-job.org) muss regelmäßig
      <code>/cron/flug-alerts?key=DEIN_CRON_SECRET</code> aufrufen – am besten minütlich,
      damit die feinste Stufe (15 Min. vor Abflug) tatsächlich greifen kann. Wie oft dabei
      wirklich bei der externen Flug-/Bahn-API nachgefragt wird, steuert NICHT ein
      laufendes Intervall, sondern feste Checkpoints (siehe unten).
    </div>
    <div class="card" style="max-width:560px">
      <div class="card-header"><span class="card-title">📅 Fester Prüfplan (nicht editierbar)</span></div>
      <div class="card-body">
        <table style="width:100%;font-size:13px">
          <tr><td style="padding:4px 0"><b>Vor der geplanten Abreise</b></td>
              <td style="text-align:right">4h · 3h · 2h · 1h · 30 Min · 15 Min</td></tr>
          <tr><td style="padding:4px 0">Bei erkannter Verspätung (ab {k['verspaetung_alarm_ab_min']} Min) zusätzlich</td>
              <td style="text-align:right">15 Min vor der neuen erwarteten Abreise<br>
                  und alle 30 Min zwischen geplanter und neuer Abreise</td></tr>
          <tr><td style="padding:4px 0">Während des Fluges/der Zugfahrt</td>
              <td style="text-align:right">kein Check</td></tr>
          <tr><td style="padding:4px 0">Vor der erwarteten Landung/Ankunft</td>
              <td style="text-align:right">30 Min vorher</td></tr>
          <tr><td style="padding:4px 0">Nach der Ankunft</td>
              <td style="text-align:right">kein Check mehr</td></tr>
        </table>
        <hr style="border:none;border-top:1px solid var(--border);margin:12px 0">
        <p style="font-size:12px;color:var(--muted);margin:0">
          Bei einer Verspätung ab <b>{k['verspaetung_alarm_ab_min']} Minuten</b> (oder Stornierung/
          Umleitung) geht sofort eine Mail an alle zugeordneten Reisenden dieser Reise
          <b>und</b> alle Organisatoren – unabhängig vom nächsten Checkpoint.</p>
      </div>
    </div>
    <div class="card" style="max-width:560px;margin-top:16px">
      <div class="card-body">
        <p style="font-size:12px;color:var(--muted);margin-bottom:10px">
          Führt den Prüflauf einmal sofort aus (wie es der Cron sonst regelmäßig tun würde) –
          zum Testen, ohne auf den externen Cron-Dienst zu warten.</p>
        <form method="post" action="/einstellungen/alerts/testlauf">
          <button type="submit" class="btn btn-secondary" style="width:100%">🧪 Jetzt testweise abrufen</button>
        </form>
      </div>
    </div>
    <div class="card" style="max-width:560px;margin-top:16px">
      <div class="card-body">
        <p style="font-size:12px;color:var(--muted);margin-bottom:10px">
          <b>Bahn-Schnittstelle OpenBoards testen</b> (Nachfolger der Timetables-API, die DB voraussichtlich Mitte 2027
          abschaltet). Ruft die Schnittstelle einmal mit Ihrem Zugang ab und zeigt die rohe Antwort.</p>
        <form method="post" action="/einstellungen/alerts/openboards-test">
          <label style="font-size:12px">Bahnhof (EVA-Nummer oder Name)</label>
          <input type="text" name="bahnhof" value="8000105" style="width:100%;margin-bottom:8px">
          <select name="art" style="width:100%;margin-bottom:8px">
            <option value="arrivals">Ankünfte</option><option value="departures">Abfahrten</option>
          </select>
          <button type="submit" class="btn btn-secondary" style="width:100%">🚆 OpenBoards testen</button>
        </form>
      </div>
    </div>"""
    return HTMLResponse(shell("Alert-Einstellungen", content))


@app.post("/einstellungen/alerts/openboards-test", response_class=HTMLResponse)
def alert_openboards_test(request: Request, bahnhof: str = Form("8000105"), art: str = Form("arrivals")):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen diese Einstellungen ändern.</div>'), status_code=403)
    import html as _html
    r = openboards_test(bahnhof, art)
    if r.get("fehler"):
        kern = f'<div class="alert alert-err">{_html.escape(str(r["fehler"]))}</div>'
    else:
        antwort = r.get("antwort") or ""
        try:   # lesbar einrücken, wenn es JSON ist
            antwort = json.dumps(json.loads(antwort), ensure_ascii=False, indent=1)
        except Exception:
            pass
        ok = 200 <= int(r.get("status", 0)) < 300
        kern = f"""<div class="alert {'alert-ok' if ok else 'alert-err'}">
            <b>HTTP {r.get('status')}</b> · {'Ankünfte' if r.get('art') == 'arrivals' else 'Abfahrten'} · Bahnhof (EVA) {_html.escape(str(r.get('eva')))}
            {'· Antwort gekürzt' if r.get('gekuerzt') else ''}</div>
          <p style="font-size:12px;color:var(--muted)">Bitte die komplette Antwort unten markieren, kopieren und an Claude schicken.</p>
          <textarea readonly style="width:100%;height:420px;font-family:monospace;font-size:11px">{_html.escape(antwort)}</textarea>
          <details style="margin-top:8px"><summary style="font-size:12px">Gesendete Anfrage</summary>
            <pre style="font-size:11px;white-space:pre-wrap">{_html.escape(json.dumps(r.get('anfrage'), ensure_ascii=False, indent=1))}</pre></details>"""
    content = f"""<div class="card" style="max-width:900px">
      <div class="card-header"><span class="card-title">🚆 OpenBoards-Test</span></div>
      <div class="card-body">{kern}
        <p style="margin-top:12px"><a href="/einstellungen/alerts" class="btn btn-secondary">← zurück zu den Alert-Einstellungen</a></p>
      </div></div>"""
    return HTMLResponse(shell("OpenBoards-Test", content))


@app.post("/einstellungen/alerts/testlauf")
def alert_testlauf(request: Request):
    if not ist_organisator(request):
        return HTMLResponse(shell("Kein Zugriff",
            '<div class="alert alert-err">Nur Organisatoren dürfen diese Einstellungen ändern.</div>'), status_code=403)
    result = cron_flug_alerts(debug=True)
    import urllib.parse
    return RedirectResponse(
        f"/einstellungen/alerts?testergebnis={urllib.parse.quote(json.dumps(result))}",
        status_code=303)



def _basis_aus_anfrage(request: Request) -> str:
    """Adresse der App aus der aktuellen Anfrage (Ersatz, falls weder PORTAL_BASE_URL noch RENDER_EXTERNAL_URL gesetzt sind)."""
    try:
        host = request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc
        proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "https").split(",")[0].strip()
        return f"{proto}://{host}"
    except Exception:
        return ""


@app.post("/reise/{code}/zugang/{kuerzel}/senden")
def reise_zugang_senden(code: str, kuerzel: str, request: Request):
    rcode = code.upper(); kuerzel = kuerzel.upper()
    try:
        P = ph()
        db = get_db(); cur = db.cursor()
        cur.execute(f"SELECT titel, abreise, rueckkehr FROM reisen WHERE code={P}", (rcode,))
        r = cur.fetchone()
        cur.execute(f"SELECT klarname, email FROM mitarbeiter WHERE kuerzel={P}", (kuerzel,))
        m = cur.fetchone()
        cur.close(); db.close()
        if not r or not m:
            return HTMLResponse(shell("Fehler", '<div class="alert alert-err">Reise oder Mitarbeiter nicht gefunden.</div>'))
        g = lambda row, i: row[i]
        titel, abreise, rueckkehr = g(r,0), g(r,1), g(r,2)
        klarname, email = g(m,0), g(m,1)
        result = portal_mail_senden(rcode, kuerzel, klarname, email, titel, abreise, rueckkehr,
                                    _basis_aus_anfrage(request))
        if result.get("fehler"):
            return HTMLResponse(shell("Fehler",
                f'<div class="alert alert-err">Versand fehlgeschlagen: {result["fehler"]}</div>'
                f'<a href="/reise/{rcode}" class="btn btn-secondary">Zurück</a>'))
        return RedirectResponse(f"/reise/{rcode}", status_code=303)
    except Exception as e:
        return HTMLResponse(shell("Fehler", f'<div class="alert alert-err">{e}</div>'))
