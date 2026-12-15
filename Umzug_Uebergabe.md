# Umzug Reisekosten-App auf eigene Server-Basis – Übergabe

## Ziel
Die App (bisher Render, Region EU) läuft künftig auf der eigenen VM im Büro:
Datenschutz (Daten bleiben im Haus), schneller, Mail-Versand vom Büro aus
(Hetzner sperrt ausgehende Mail-Ports). Die Weiterentwicklung der App bleibt im
Projekt „Reisekosten“. Hier geht es NUR um Server, Installation und Umzug.

## Bestandteile der App
- Python 3.11, FastAPI (Start: `uvicorn main:app`)
- Zeitzonen: `tzdata` (Sommer-/Winterzeit) und `tzfpy` (Zeitzone aus Koordinaten, für Länder mit mehreren Zonen; steht in `requirements.txt`, ohne sie gilt die Hauptzone des Landes)
- PostgreSQL (Umgebungsvariable `DATABASE_URL`)
- S3-kompatibler Dateispeicher für Belege/PDFs (auf der VM: MinIO)
- OpenAI GPT-4o für die Belegerkennung (ausgehendes Internet nötig)
- Mail: SMTP ausgehend (Standard-Port 465), IMAP eingehend (Port 993)
- Zeitgesteuerte Aufrufe (Cron) mit `CRON_SECRET`:
  `/cron/portal-mails`, `/cron/flug-alerts`, `/cron/kalender`, `/cron/backup`
- Reisende öffnen Portal-Links von unterwegs → die App muss aus dem Internet
  per HTTPS erreichbar sein (Domain, Portfreigabe oder Tunnel)

## Umgebungsvariablen (nur Namen, Werte stehen in den Render-Einstellungen)
DATABASE_URL, SESSION_SECRET, CRON_SECRET, PORTAL_BASE_URL, PORTAL_TAGE_VORHER,
OPENAI_API_KEY, OPENAI_MODEL, OPENAI_REASONING_EFFORT,
S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY, S3_SECRET_KEY,
IMAP_HOST, IMAP_USER, IMAP_PASS, SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASS,
DMS_EMAIL_TO, KALENDER_ABSENDER, KALENDER_RUHE_SEKUNDEN,
GOOGLE_PLACES_API_KEY, AERODATABOX_API_KEY, AERODATABOX_HOST,
DB_TIMETABLES_API_KEY, DB_TIMETABLES_CLIENT_ID

## Plan (Schritt für Schritt, jeweils erst testen, dann weiter)
1. Umgebungstest auf der VM: `bash umgebungstest.sh` (Datei liegt bei) – Ausgabe schicken
2. Basis installieren: Docker, PostgreSQL, MinIO, HTTPS-Proxy (Caddy)
3. App mit leerer Datenbank und Testdaten starten
4. Mail-Versand (SMTP) und Postfach-Abruf (IMAP) testen
5. Erreichbarkeit von außen testen (z. B. Handy über Mobilfunk)
6. Daten von Render übernehmen (Datenbank-Dump + Belegdateien), Cron-Jobs
   einrichten, dann umschalten. Render bleibt bis zum Abschluss als Rückfallebene.

## Wichtige Regeln
- Nichts auf der Nextcloud-Installation verändern; die App läuft daneben (Docker).
- Vor jedem Schritt Datensicherung. Render erst abschalten, wenn alles läuft.
- Backups auf der neuen Basis gehören zum Umzug (Belege sind steuerlich aufzubewahren).
- Der Anwender ist kein Programmierer: kurze, klare Anweisungen, komplette Dateien
  zum Kopieren, Deutsch.
