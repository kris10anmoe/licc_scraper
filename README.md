# LICC B2B Contact Scraper

Python-scraper som henter HR/People-kontakter og selskapsinformasjon for norske B2B-selskaper, og skriver resultater til Google Sheets.

## Arkitektur (v5)

```
Brønnøysundregister-data
        ↓
  Domenehåndtering
  (www/apex, redirect, .no-preferanse)
        ↓
  Playwright-crawl
  (header/footer-separasjon, kategori-diversitet, PDF-oppdagelse)
        ↓
  Regex pre-ekstraksjon
  (e-poster, telefon, navn+rolle-par)
        ↓
  Rollenormalisering + Kandidatmatrise
  (seniority_fit × reachability_fit → combined_score)
        ↓
  Pass A – Claude Haiku (blob-splitting)
  contact_blob → kontaktekstraksjon
  values_blob  → verdiekstraksjon
        ↓
  Difficulty routing (easy / medium / hard)
        ↓
  Pass B – Claude Haiku
  (rangerer ferdig kandidatmatrise)
        ↓
  Hierarkisk fallback ved behov
  A: site:-søk → B: morselskapssøk → C: ekstern web
        ↓
  Google Sheets (resultater)
```

## Oppsett

### 1. Avhengigheter

```bash
pip install anthropic gspread google-auth playwright requests pdfminer.six
playwright install chromium
```

### 2. Credentials

Legg `credentials.json` (Google Service Account) i prosjektmappen. Filen skal **ikke** committes – den er i `.gitignore`.

### 3. Miljøvariabel

```bash
export ANTHROPIC_API_KEY=sk-ant-...
```

### 4. Google Sheet

Sheet ID er konfigurert i toppen av `licc_scraper.py`:
```python
SPREADSHEET_ID = "1-nhfsVO-8ObZVbELNL-i6Sb2yfk3WiMpqWpTmoeH9bE"
```

Service account-e-posten må ha editor-tilgang til sheetet.

### 5. Kjør

```bash
python licc_scraper.py
```

`MAX_ROWS` øverst i filen styrer hvor mange selskaper som behandles per kjøring (standard: 1 for testing).

## Output-kolonner (Google Sheets)

| Kolonne | Innhold |
|---|---|
| Domene | Funnet/bekreftet domene |
| Domene_kilde | current_domain / breg_domene / breg_epost / search |
| Status | done / error / processing |
| Epost_rolle | hr@, people@, post@ etc. |
| Epost_personlig | Direkte e-post til person |
| Kontakt_navn | Navn |
| Kontakt_rolle | Stilling (normalisert klasse i Raw_agent_output) |
| Kontakt_telefon | Telefon |
| Konfidens_kontakt | 0–5 |
| Om_selskapet_snippet | Kort selskapsbeskrivelse |
| Verdier_snippet | Verdier (verbatim + tolket) |
| Konfidens_verdier | 0–5 |
| Raw_agent_output | JSON med sporbarhetsfelt |

## Versjonshistorikk

- **v5** – Rollenormalisering, kandidatmatrise med dual scoring, blob-splitting, header/footer-crawl, PDF-oppdagelse, hierarkisk fallback, difficulty routing, rekrutteringsspråk-penalty
- **v4** – Cache TTL, React/Vue DOM-advarsel, domenekrysssjekk, Pass A to-seksjon
- **v3** – To-pass Claude-arkitektur, regex pre-ekstraksjon, datterselskapsdeteksjon
