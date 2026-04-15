"""
LICC B2B Contact Scraper – v5
Mål: >90 % dekning der relevant info finnes på nett.

v3: To-pass Claude-arkitektur, regex pre-ekstraksjon, datterselskapsdeteksjon,
    utvidet crawl, sporbarhetsfelt, domain-nivå caching.
v4: Cache TTL, React/Vue DOM-advarsel, domenekrysssjekk, Pass A to-seksjon,
    www/apex-fallback, networkidle, _extract_rich_section, smart fallback-trigger,
    depth-counting JSON-parser, to-strategi semantisk søk.
v5 – fra ekspertgjennomgang (prioritert):
  P1. Rollenormalisering: rå rollestrengar → kanoniske klasser (people_exec etc.)
  P2. Kandidatmatrise i Python med kildevekting (5=eget HTML → 1=ekstern katalog)
      og to separate scores: seniority_fit + reachability_fit → combined_score
  P3. E-postgenerering som separat lav-konfidens modul basert på domenemønster
  P4. Footer/header-lenker samles separat → kategori-diversitet i crawl
      + begrenset PDF-oppdagelse (maks 2 scorede PDF-er)
  P5. Soft-block karriere (tillat hvis people/kultur-score er høy)
  P6. Blob-splitting: contact_blob og values_blob sendes separat til Pass A
  P7. Hierarkisk fallback: A=domeneintern → B=morselskap → C=ekstern web
  P8. Difficulty routing: easy (Python+Pass B) / medium (to-pass) / hard (+web)
  P9. Rekrutteringsspråk gir negativ score for kontaktrelevans
"""

import json
import os
import re
import time
import hashlib
import requests
import gspread
import anthropic
from datetime import datetime, timedelta
from urllib.parse import urlparse
from google.oauth2.service_account import Credentials

# ─────────────────────────────────────────────
# KONFIGURASJON
# ─────────────────────────────────────────────
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
SPREADSHEET_ID    = "1-nhfsVO-8ObZVbELNL-i6Sb2yfk3WiMpqWpTmoeH9bE"
SHEET_NAME        = "Ark 1"
CREDENTIALS_FILE  = "credentials.json"
MAX_ROWS          = 1
SLEEP_BETWEEN     = 3
CACHE_TTL_DAYS    = 7   # Antall dager før cachet page_text ugyldiggjøres
# ─────────────────────────────────────────────

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

COL = {
    "Selskapsnavn":         1,
    "Breg_domene":          2,
    "Breg_epost":           3,
    "Domene":               4,
    "Domene_kilde":         5,
    "Status":               6,
    "Epost_rolle":          7,
    "Epost_personlig":      8,
    "Kontakt_navn":         9,
    "Kontakt_rolle":        10,
    "Kontakt_telefon":      11,
    "Konfidens_kontakt":    12,
    "Om_selskapet_snippet": 13,
    "Verdier_snippet":      14,
    "Konfidens_verdier":    15,
    "Siste_kjoring":        16,
    "Error_bakgrunn":       17,
    "Raw_agent_output":     18,
}

GENERIC_EMAIL_DOMAINS = {
    "gmail.com", "hotmail.com", "outlook.com",
    "icloud.com", "yahoo.com", "live.com"
}

# ── Domain-level cache ─────────────────────────────────────────────────────────
# Nøkkel: domain-streng. Verdi: dict med resolved_domain, page_text, parent_info,
# og cached_at (datetime) for TTL-håndtering.
_DOMAIN_CACHE: dict = {}


def _cache_is_fresh(domain: str) -> bool:
    """Returnerer True hvis cachet page_text er yngre enn CACHE_TTL_DAYS."""
    entry = _DOMAIN_CACHE.get(domain, {})
    cached_at = entry.get("cached_at")
    if not cached_at or "page_text" not in entry:
        return False
    return datetime.now() - cached_at < timedelta(days=CACHE_TTL_DAYS)


# ══════════════════════════════════════════════════════════════════════════════
# ROLLENORMALISERING  (P1)
# Mapper rå rolle-strenger → kanoniske klasser og seniority-score.
# Gjør hierarkiet robust mot norsk/engelsk/kreativ rolletitulatur.
# ══════════════════════════════════════════════════════════════════════════════

# (kanonisk_klasse, seniority_score)
_ROLE_CANON: list[tuple[list[str], str, int]] = [
    # Triggerord,                              klasse,           score
    (["chief people", "cpo", "evp people", "vp people",
      "head of people", "people director", "people & culture director",
      "people and culture director", "hr director", "hr-direktør",
      "personalsjef", "personaldirektør", "direktør personal",
      "organisasjonsdirektør", "konserndirektør hr",
      "direktør organisasjon", "human resources director"],   "people_exec",    5),

    (["hr manager", "hr-leder", "hr-sjef", "hr manager",
      "personalleder", "people manager", "people & culture manager",
      "people and culture manager", "hr business partner",
      "chief of staff", "office manager", "kontorsjef",
      "workplace manager", "employee experience",
      "medarbeideropplevelse"],                               "people_manager",  4),

    (["bærekraft", "baerekraft", "sustainability", "esg",
      "hms", "hse", "hseq", "samfunnsansvar", "csr",
      "miljø", "miljo", "klima", "kvalitet", "quality",
      "ks-leder", "kvalitetsleder", "helse", "sikkerhet",
      "chief strategy", "strategy director", "strategidirektør"],
                                                              "sustainability",  3),

    (["kommunikasjonsdirektør", "communications director",
      "marketing director", "markedssjef", "cmo",
      "brand director", "pr director"],                      "communications",  2),

    (["coo", "operations director", "driftssjef",
      "drift og vedlikehold", "teknisk direktør"],           "operations",      1),

    (["ceo", "adm. dir", "administrerende direktør",
      "daglig leder", "general manager", "country manager",
      "managing director", "president", "cfo", "økonomisjef",
      "finansdirektør"],                                     "ceo_cfo",        -1),
]

# Rekrutteringsspråk senker kontaktrelevansen (P9)
_RECRUIT_SIGNALS = re.compile(
    r'\b(?:søk nå|søk her|bli en del av|ledige stillinger|send søknad|'
    r'vi søker|looking for|join us|apply now|open positions|karriere hos)\b',
    re.IGNORECASE
)

# Kildevektingskonstanter (P2)
SOURCE_WEIGHT = {
    "own_html":    5,
    "parent_html": 4,
    "own_pdf":     3,
    "breg":        2,
    "external":    1,
    "inferred":    0,
}


def normalize_role(role_text: str) -> tuple[str, int]:
    """
    Mapper rolle-streng → (kanonisk_klasse, seniority_score).
    Returnerer ('unknown', 0) hvis ingen match.
    """
    r = role_text.lower()
    for triggers, canon, score in _ROLE_CANON:
        for t in triggers:
            if t in r:
                return canon, score
    return "unknown", 0


def _score_role(role_text: str) -> int:
    """Bakoverkompatibel hjelper for eksisterende kode."""
    _, score = normalize_role(role_text)
    return score if score != 0 else -2


def _has_recruit_signal(text: str) -> bool:
    return bool(_RECRUIT_SIGNALS.search(text))


# ══════════════════════════════════════════════════════════════════════════════
# REGEX PRE-EKSTRAKSJON  (kjøres i Python, ikke av Claude)
# ══════════════════════════════════════════════════════════════════════════════

# E-poster som aldri skal brukes
_BLOCKED_EMAIL_PREFIXES = {"presse", "media", "pr", "investor", "kommunikasjon", "press"}


def extract_emails(text: str) -> list[dict]:
    """Finn alle e-poster i teksten, klassifiser type."""
    pattern = r'[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}'
    found = []
    seen = set()
    for m in re.finditer(pattern, text):
        email = m.group().lower()
        if email in seen:
            continue
        seen.add(email)
        domain = email.split("@")[1]
        if domain in GENERIC_EMAIL_DOMAINS:
            continue
        prefix = email.split("@")[0]
        if prefix in _BLOCKED_EMAIL_PREFIXES:
            continue
        if re.match(r'^[a-z]+\.[a-z]+$', prefix):
            etype = "personal"
        elif re.match(r'^[a-z]+$', prefix) and len(prefix) > 3:
            etype = "ambiguous"
        elif prefix in {"hr", "people", "careers", "jobs", "kontor", "post",
                        "info", "kontakt", "hjelp", "team", "folk"}:
            etype = "role"
        else:
            etype = "ambiguous"
        found.append({"email": email, "type": etype, "context": _get_context(text, m.start())})
    return found


def extract_phones(text: str) -> list[str]:
    """Finn norske telefonnumre."""
    patterns = [
        r'\+47[\s\-]?\d{2}[\s\-]?\d{2}[\s\-]?\d{2}[\s\-]?\d{2}',
        r'\b\d{2}[\s\-]?\d{2}[\s\-]?\d{2}[\s\-]?\d{2}\b',
        r'\b\d{8}\b',
    ]
    found = []
    seen = set()
    for pat in patterns:
        for m in re.finditer(pat, text):
            num = re.sub(r'[\s\-]', '', m.group())
            if num not in seen and len(num) >= 8:
                seen.add(num)
                found.append(num)
    return found[:5]


def extract_candidate_roles(text: str) -> list[dict]:
    """
    Finn navn+rolle-par i teksten med enkel NER-light.
    Returnerer kandidater med seniority_score og role_class.
    """
    candidates = []
    seen_names: set[str] = set()

    # Mønster 1: Navn over rolle (vanlig på ledelsessider)
    pattern1 = re.compile(
        r'([A-ZÆØÅ][a-zæøå]+(?:\s[A-ZÆØÅ][a-zæøå]+){1,3})\s*\n\s*([^\n]{5,80})',
        re.MULTILINE
    )
    for m in pattern1.finditer(text):
        name = m.group(1).strip()
        role = m.group(2).strip()
        if name in seen_names:
            continue
        role_class, score = normalize_role(role)
        if score > -2:
            seen_names.add(name)
            candidates.append({
                "name": name, "role": role,
                "role_class": role_class, "score": score,
                "context": _get_context(text, m.start()),
            })

    # Mønster 2: Rolle: Navn
    pattern2 = re.compile(
        r'([^\n:]{5,60}):\s*([A-ZÆØÅ][a-zæøå]+(?:\s[A-ZÆØÅ][a-zæøå]+){1,3})',
        re.MULTILINE
    )
    for m in pattern2.finditer(text):
        role = m.group(1).strip()
        name = m.group(2).strip()
        if name in seen_names:
            continue
        role_class, score = normalize_role(role)
        if score > -2:
            seen_names.add(name)
            candidates.append({
                "name": name, "role": role,
                "role_class": role_class, "score": score,
                "context": _get_context(text, m.start()),
            })

    candidates.sort(key=lambda x: x["score"], reverse=True)
    return candidates[:15]


def _get_context(text: str, pos: int, chars: int = 80) -> str:
    start = max(0, pos - chars // 2)
    end   = min(len(text), pos + chars // 2)
    return text[start:end].replace("\n", " ").strip()


# ══════════════════════════════════════════════════════════════════════════════
# KANDIDATMATRISE  (P2) – bygges i Python, Claude rangerer innenfor denne
# ══════════════════════════════════════════════════════════════════════════════

def _guess_email(name: str, domain: str, known_emails: list[dict]) -> tuple[str, str]:
    """
    E-postgenerering basert på domenemønster  (P3).
    Identifiserer mønster fra kjente e-posters lokaldel og anvender det på nytt navn.
    Støttede mønstre: first.last, f.last, first, firstlast.
    Returnerer (email, guess_basis) eller ("", "").
    """
    personal = [e["email"] for e in known_emails if e["type"] == "personal"]
    if not personal or not name or not domain:
        return "", ""

    parts = name.lower().split()
    if len(parts) < 2:
        return "", ""
    first, last = parts[0], parts[-1]

    # Detekter mønster fra de kjente e-postenes lokaldeler
    # Vi ser PÅ e-postens lokaldel og bestemmer hva slags mønster den trolig bruker
    patterns_found: dict[str, int] = {}
    for e in personal:
        local = e.split("@")[0]
        if "." in local:
            parts_local = local.split(".", 1)
            if len(parts_local[0]) == 1:
                # Sannsynligvis f.last
                patterns_found["f.last"] = patterns_found.get("f.last", 0) + 1
            else:
                # Sannsynligvis first.last
                patterns_found["first.last"] = patterns_found.get("first.last", 0) + 1
        elif re.match(r'^[a-z]{2,6}$', local):
            patterns_found["first"] = patterns_found.get("first", 0) + 1
        elif re.match(r'^[a-z]{6,}$', local):
            patterns_found["firstlast"] = patterns_found.get("firstlast", 0) + 1

    if not patterns_found:
        return "", ""

    dominant = max(patterns_found, key=lambda k: patterns_found[k])

    candidate_local = {
        "first.last":  f"{first}.{last}",
        "first":       first,
        "f.last":      f"{first[0]}.{last}",
        "firstlast":   f"{first}{last}",
    }.get(dominant, "")

    if not candidate_local:
        return "", ""

    return f"{candidate_local}@{domain}", f"domain_pattern:{dominant}"


def build_candidate_matrix(
    regex_candidates: list[dict],
    emails: list[dict],
    phones: list[str],
    source_urls: list[str],
    domain: str,
    source_type: str = "own_html",
) -> list[dict]:
    """
    Bygger en strukturert kandidatmatrise med to separate scores  (P2):
      seniority_fit:   hvor nær idealprofilen er rollen? (fra rollenormalisering)
      reachability_fit: hvor lett er personen faktisk å kontakte?
        +3 personlig e-post koblet til navn
        +2 rollebasert e-post på domenet
        +1 telefonnummer funnet
        -1 kun generisk e-post (info@, post@)
        -2 ingen kontaktinfo funnet
      combined_score = seniority_fit * 2 + reachability_fit + source_weight

    Returnerer deduplikert liste, sortert etter combined_score.
    """
    sw = SOURCE_WEIGHT.get(source_type, 1)
    personal_emails  = {e["email"] for e in emails if e["type"] == "personal"}
    role_emails      = {e["email"] for e in emails if e["type"] == "role"}
    domain_base      = domain.replace("www.", "").lower()

    matrix = []
    seen_norm: set[str] = set()

    for cand in regex_candidates:
        name = cand.get("name", "")
        role = cand.get("role", "")
        role_class, seniority = normalize_role(role)

        # Dedup på normalisert navn
        name_norm = re.sub(r'\s+', ' ', name.lower().strip())
        if name_norm in seen_norm:
            continue
        seen_norm.add(name_norm)

        # Finn koblet e-post: søk etter domenemail nær personens navn i context
        personal_match = ""
        for e in emails:
            if (e["type"] == "personal"
                    and domain_base in e["email"]
                    and name.split()[0].lower() in e["context"].lower()):
                personal_match = e["email"]
                break

        # Finn telefon nær navn (kontekstsøk)
        phone_match = ""
        for ph in phones:
            if ph in cand.get("context", ""):
                phone_match = ph
                break

        # Beregn reachability
        if personal_match:
            reach = 3
            email_type = "personal"
            email = personal_match
        elif role_emails:
            reach = 2
            email_type = "role_based"
            email = sorted(role_emails)[0]  # deterministisk valg
        elif phone_match:
            reach = 1
            email_type = "missing"
            email = ""
        else:
            # Prøv e-postgenerering
            guessed, guess_basis = _guess_email(name, domain_base, emails)
            if guessed:
                reach = 0
                email_type = "guessed"
                email = guessed
            else:
                reach = -2
                email_type = "missing"
                email = ""

        combined = seniority * 2 + reach + sw

        # Rekrutteringsspråk i kontekst senker score (P9)
        if _has_recruit_signal(cand.get("context", "")):
            combined -= 2

        matrix.append({
            "name":             name,
            "role":             role,
            "role_class":       role_class,
            "seniority_fit":    seniority,
            "reachability_fit": reach,
            "combined_score":   combined,
            "source_weight":    sw,
            "source_type":      source_type,
            "email":            email,
            "email_type":       email_type,
            "phone":            phone_match,
            "source_url":       source_urls[0] if source_urls else "",
            "explicitness":     "explicit" if personal_match else "inferred",
            "evidence_snippet": cand.get("context", ""),
        })

    matrix.sort(key=lambda x: x["combined_score"], reverse=True)
    return matrix


def split_blobs(page_text: str) -> tuple[str, str]:
    """
    Splitter page_text i contact_blob og values_blob  (P6).
    Pass A mottar kun relevant blob for hvert delspørsmål – reduserer
    tokenbruk og bedrer presisjon.

    Strategi: del i 600-tegns vinduer, score hvert vindu.
    Kontaktvindu: personnavnmønstre + rollenøkkelord
    Verdisvindu:  verdiseksjons-triggere
    """
    _VALUES_TRIGGERS = re.compile(
        r'\b(?:verdier|kjerneverdier|visjon|kultur|bærekraft|baerekraft|'
        r'vi tror|dette tror|vi er|our values|our culture|our mission|'
        r'sustainability|samfunnsansvar|hva vi står for|hvem vi er)\b',
        re.IGNORECASE
    )
    _CONTACT_TRIGGERS = re.compile(
        r'\b(?:direktør|leder|manager|officer|chief|head of|sjef|ansvarlig|'
        r'director|president|partner|hr|ceo|cfo|coo|cpo|@)\b',
        re.IGNORECASE
    )

    win_size = 600
    step     = 300
    contact_chunks: list[tuple[int, str]] = []
    values_chunks:  list[tuple[int, str]] = []

    for start in range(0, max(1, len(page_text) - win_size), step):
        chunk = page_text[start:start + win_size]
        c_score = len(_CONTACT_TRIGGERS.findall(chunk))
        v_score = len(_VALUES_TRIGGERS.findall(chunk))
        if c_score > 0:
            contact_chunks.append((c_score, chunk))
        if v_score > 0:
            values_chunks.append((v_score, chunk))

    contact_chunks.sort(reverse=True)
    values_chunks.sort(reverse=True)

    contact_blob = "\n…\n".join(c for _, c in contact_chunks[:6])[:4000]
    values_blob  = "\n…\n".join(c for _, c in values_chunks[:4])[:3000]

    # Fallback: ta begynnelsen hvis ingenting scoret
    if not contact_blob:
        contact_blob = page_text[:3000]
    if not values_blob:
        values_blob = page_text[:2000]

    return contact_blob, values_blob


# ══════════════════════════════════════════════════════════════════════════════
# DATTERSELSKAPSDETEKSJON  (kode, ikke Claude)
# ══════════════════════════════════════════════════════════════════════════════

_PARENT_SIGNALS = [
    r'er\s+(?:en\s+del\s+av|nå\s+en\s+del\s+av|eid\s+av|part\s+of|owned\s+by)',
    r'(?:part\s+of|member\s+of|a\s+[a-z]+\s+company)',
    r'©\s*\d{4}\s+([A-ZÆØÅ][A-Za-zæøå\s]+(?:AS|ASA|Group|Gruppen))',
    r'et\s+selskap\s+i\s+([A-ZÆØÅ][A-Za-zæøå\s]+)',
    r'tilhører\s+([A-ZÆØÅ][A-Za-zæøå\s]+)',
]


def detect_parent_company(text: str, original_domain: str, resolved_domain: str) -> dict:
    """
    Undersøker tekst og redirect-info for signaler om morselskap.

    Signal 3 (v4): Domenekrysssjekk – teller referanser til andre domener i
    interne lenker og footer-tekst. Hvis ett fremmed domene dominerer med
    5+ forekomster, er det sannsynligvis morselskapet.

    Returnerer dict med parent_detected, possible_parent, evidence.
    """
    result = {
        "parent_detected": False,
        "possible_parent": "",
        "evidence": [],
        "redirected_domain": resolved_domain if resolved_domain != original_domain else "",
    }

    # Signal 1: redirect til annet domene
    if resolved_domain and resolved_domain != original_domain:
        result["parent_detected"] = True
        result["evidence"].append(f"HTTP redirect: {original_domain} → {resolved_domain}")

    # Signal 2: tekst-mønstre
    for pat in _PARENT_SIGNALS:
        for m in re.finditer(pat, text, re.IGNORECASE):
            result["parent_detected"] = True
            snippet = text[max(0, m.start()-30):m.end()+60].replace("\n", " ").strip()
            result["evidence"].append(f"Tekstsignal: «{snippet}»")
            if m.lastindex and m.lastindex >= 1:
                result["possible_parent"] = m.group(1).strip()

    # Signal 3 (v4): domenekrysssjekk – tell referanser til andre domener
    # Ser etter href="https://annetdomene.no" og tekst som inneholder .no/.com-lenker
    own_base = (original_domain or "").replace("www.", "").lower()
    foreign_domain_counts: dict[str, int] = {}
    for m in re.finditer(r'https?://(?:www\.)?([a-z0-9\-]+\.[a-z]{2,})(?:/[^\s"\'<>]*)?', text, re.IGNORECASE):
        fd = m.group(1).lower()
        if fd == own_base or fd in ("facebook.com", "linkedin.com", "instagram.com",
                                    "twitter.com", "youtube.com", "vimeo.com",
                                    "google.com", "microsoft.com", "apple.com"):
            continue
        foreign_domain_counts[fd] = foreign_domain_counts.get(fd, 0) + 1

    # Domener med 5+ referanser er sterke kandidater til å være morselskap
    strong_foreign = [(d, c) for d, c in foreign_domain_counts.items() if c >= 5]
    strong_foreign.sort(key=lambda x: x[1], reverse=True)
    if strong_foreign:
        top_domain, top_count = strong_foreign[0]
        result["parent_detected"] = True
        result["evidence"].append(
            f"Domenekrysssjekk: {top_domain} nevnt {top_count}x i lenker/tekst"
        )
        if not result["possible_parent"]:
            result["possible_parent"] = top_domain

    return result


# ══════════════════════════════════════════════════════════════════════════════
# URL-SCORING OG PLAYWRIGHT-NAVIGASJON
# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
# URL-SCORING OG PLAYWRIGHT-NAVIGASJON
# ══════════════════════════════════════════════════════════════════════════════

# Hard-blokkerte mønstre – aldri relevante
_HARD_EXCLUDE = [
    "/news/", "/nyheter/", "/nyhet/", "/press/", "/presse/",
    "/artikler/", "/article/", "/articles/", "/aktuelt/",
    "/blogg/", "/blog/", "/posts/", "/post/",
    "/prosjekter/", "/projects/", "/project/", "/cases/", "/case/",
    "/tjenester/", "/services/", "/service/", "/products/", "/produkter/",
    "/media/", "/rapport/", "/reports/", "/aarsrapport/", "/annual-report/",
    "/cookie", "/privacy", "/personvern", "/gdpr/", "/vilkaar/", "/terms/",
    "/kontaktpersoner/",
    "/investor", "/aksjonær", "/shareholder",
]

# Soft-blokkerte mønstre (P5): karriere blokkeres KUN hvis ingen people/kultur-score
_SOFT_EXCLUDE_KARRIERE = [
    "/karriere/", "/career/", "/jobs/", "/stillinger/", "/ledige-stillinger/",
    "/jobb/",
]

# People/kultur-ord i URL som løfter karrieresider ut av soft-blokk
_KARRIERE_RESCUE = ["people", "kultur", "kultur/", "team", "medarbeidere",
                    "ansatte", "verdier", "om-oss", "about"]

_KEYWORD_GROUPS = [
    (5, ["konsernledelse", "ledergruppe", "toppledelse",
         "management", "leadership", "executive", "our-leaders"]),
    (4, ["ledelse", "organisasjon", "people", "employees",
         "staff", "team", "our-people", "ansatte", "medarbeidere"]),
    (3, ["om-oss", "om-gruppen", "om-selskapet", "about", "about-us", "company"]),
    (2, ["verdier", "kjerneverdier", "visjon", "kultur", "baerekraft",
         "values", "vision", "culture", "sustainability", "csr"]),
    (1, ["kontakt", "contact"]),
]

# PDF-er som matcher disse mønstre hentes (maks 2 per domene)
_PDF_SCORE_TRIGGERS = re.compile(
    r'(?:ledelse|ledergruppe|organisasjon|bærekraft|baerekraft|sustainability|'
    r'årsrapport|annual.report|virksomhet|corporate.governance|om.oss|about)',
    re.IGNORECASE
)


def _score_path(path: str, anchor: str = "") -> int:
    """
    Scorer en URL-path med soft-block for karrieresider (P5).
    Karrieresider reddes hvis de inneholder people/kultur-signal.
    """
    p = path.lower()
    a = anchor.lower()

    # Hard blokk
    for pattern in _HARD_EXCLUDE:
        if pattern in p:
            return 0

    # Soft blokk: karriere (P5)
    is_karriere = any(k in p for k in _SOFT_EXCLUDE_KARRIERE)
    if is_karriere:
        # Reddes kun hvis URL eller ankertekst inneholder people-signal
        rescued = any(r in p or r in a for r in _KARRIERE_RESCUE)
        if not rescued:
            return 0

    total = 0
    for score, keywords in _KEYWORD_GROUPS:
        for kw in keywords:
            if kw in p or kw in a:
                total += score
                break
    return total


def _score_pdf_url(url: str, anchor: str = "") -> int:
    """Scorer PDF-lenker – returnerer >0 kun for relevante PDF-er."""
    if not url.lower().endswith(".pdf"):
        return 0
    combined = (url + " " + anchor).lower()
    return 3 if _PDF_SCORE_TRIGGERS.search(combined) else 0


def get_page_text(page) -> str:
    """Henter tekstinnhold og fjerner cookie-bannere via JS."""
    try:
        text = page.evaluate("""() => {
            ['[id*="cookie"]','[class*="cookie"]','[id*="consent"]','[class*="consent"]',
             '[id*="overlay"]','[class*="overlay"]','[id*="modal"]','[class*="modal"]',
             '#onetrust-banner-sdk','.cc-window','#CookieConsent','.cookiebanner'
            ].forEach(sel => {
                try { document.querySelectorAll(sel).forEach(el => el.remove()); } catch(e) {}
            });
            const main = document.querySelector(
                'main,[role="main"],article,#main-content,.main-content,#content,.content'
            );
            return (main || document.body).innerText;
        }""")
        if text and len(text) > 300:
            return text
    except Exception:
        pass
    try:
        return page.inner_text("body")
    except Exception:
        return ""


def _collect_internal_links(
    page, d_clean: str, seen: set, bonus: int = 0
) -> tuple[list[tuple], list[tuple], list[tuple]]:
    """
    Leser alle interne lenker fra gjeldende side og returnerer tre lister  (P4):
      header_links: fra <header>, <nav>, rolle=navigation
      footer_links: fra <footer>, rolle=contentinfo
      pdf_links:    PDF-lenker med relevant ankertekst/URL
    Hvert element er (score, href).

    Kategori-diversitet er viktigere enn ren score – footer og om-oss-lenker
    legges ikke i samme "pool" som header-nav.
    """
    header_links: list[tuple] = []
    footer_links: list[tuple] = []
    pdf_links:    list[tuple] = []

    try:
        all_links = page.evaluate("""() => {
            const results = [];
            document.querySelectorAll('a[href]').forEach(a => {
                const rect = a.getBoundingClientRect();
                const inHeader = !!a.closest('header, nav, [role="navigation"], .header, #header');
                const inFooter = !!a.closest('footer, [role="contentinfo"], .footer, #footer');
                results.push({
                    href: a.href,
                    text: a.innerText.trim().toLowerCase().substring(0, 80),
                    inHeader,
                    inFooter,
                });
            });
            return results;
        }""")
    except Exception:
        all_links = []

    for item in all_links:
        href = item.get("href", "")
        text = item.get("text", "")
        in_header = item.get("inHeader", False)
        in_footer = item.get("inFooter", False)

        parsed      = urlparse(href)
        link_domain = parsed.netloc.replace("www.", "").lower()
        if link_domain != d_clean and not link_domain.endswith("." + d_clean):
            continue

        path = parsed.path

        # PDF-lenker
        pdf_score = _score_pdf_url(href, text)
        if pdf_score > 0 and href not in seen:
            seen.add(href)
            pdf_links.append((pdf_score, href))
            continue

        if path in seen or path in ("/", ""):
            continue
        seen.add(path)

        s = max(_score_path(path, text), 0) + bonus
        if s <= 0:
            continue

        if in_footer:
            footer_links.append((s, href))
        else:
            header_links.append((s, href))

    return header_links, footer_links, pdf_links


def _diverse_top_urls(
    header: list[tuple], footer: list[tuple],
    pdfs: list[tuple], max_total: int = 8
) -> list[tuple]:
    """
    Velger kategori-diverse URL-er (P4):
      Topp 3 fra header
      Topp 2 fra footer
      Topp 2 PDF-er
      Fyll opp til max_total med nest-beste header

    Forhindrer at seks nesten-like "about"-sider spiser hele crawl-budsjettet.
    """
    selected: list[tuple] = []

    for bucket, cap in [(sorted(header, reverse=True), 3),
                        (sorted(footer, reverse=True), 2),
                        (sorted(pdfs,   reverse=True), 2)]:
        for item in bucket[:cap]:
            if item not in selected:
                selected.append(item)

    # Fyll opp
    for item in sorted(header, reverse=True):
        if len(selected) >= max_total:
            break
        if item not in selected:
            selected.append(item)

    return selected


def _goto_with_fallback(page, domain: str, path: str = "") -> tuple:
    """
    Prøver URL-er i prioritert rekkefølge:
      1. https://www.{domain}{path}
      2. https://{domain}{path}   (apex – mange .no-sider bruker ikke www)
    Returnerer (response, actual_base_url) for den som lykkes.

    Bruker networkidle med 5s timeout for SPA-er (React/Vue), faller
    tilbake til domcontentloaded + 2s ekstra vent.
    """
    candidates = [f"https://www.{domain}{path}", f"https://{domain}{path}"]
    for url in candidates:
        try:
            try:
                resp = page.goto(url, timeout=20000, wait_until="networkidle")
            except Exception:
                # networkidle timed out – siden er lastet men polling fortsetter
                # (vanlig på sider med live-chat, analytics-polling etc.)
                resp = page.goto(url, timeout=20000, wait_until="domcontentloaded")
                page.wait_for_timeout(2500)  # Gi SPA ekstra tid

            if resp and resp.status in (200, 301, 302):
                # Vent på at evt. lazy-load og JS-render skal fullføres
                page.wait_for_timeout(1000)
                return resp, url
        except Exception as e:
            print(f"   {url} feilet: {str(e)[:80]}")
            continue
    return None, candidates[0]


def _extract_rich_section(text: str, max_chars: int = 4000) -> str:
    """
    Returnerer den mest innholdsrike seksjonen av teksten (inntil max_chars).

    Strategien: del teksten i vinduer à 1000 tegn, score hvert vindu på
    antall person-mønstre og rolle-nøkkelord, returner de topp-scorende
    vinduene sammenkjedet.

    Dette er kritisk fordi 2000-tegn cutoff fra starten av en side
    ofte kutter ledelseslisten midt i – typisk etter 8-10 av 20 personer.
    """
    if len(text) <= max_chars:
        return text

    window = 800
    step   = 400
    _PERSON_PAT = re.compile(
        r'[A-ZÆØÅ][a-zæøå]+ [A-ZÆØÅ][a-zæøå]+', re.MULTILINE
    )
    _ROLE_PAT = re.compile(
        r'(?:direktør|leder|manager|officer|chief|head of|sjef|ansvarlig|'
        r'director|president|partner|hr|ceo|cfo|coo|cpo)',
        re.IGNORECASE
    )

    windows = []
    for start in range(0, len(text) - window, step):
        chunk = text[start:start + window]
        score = len(_PERSON_PAT.findall(chunk)) * 3 + len(_ROLE_PAT.findall(chunk))
        windows.append((score, start, chunk))

    # Sorter etter score, ta topp-vinduer uten for mye overlapp
    windows.sort(reverse=True)
    selected_ranges = []
    result_chunks   = []
    chars_used      = 0

    for score, start, chunk in windows:
        if chars_used >= max_chars:
            break
        # Sjekk om dette vinduet overlapper for mye med allerede valgte
        overlaps = any(abs(start - s) < step * 2 for s in selected_ranges)
        if overlaps:
            continue
        selected_ranges.append(start)
        result_chunks.append((start, chunk))
        chars_used += len(chunk)

    # Sorter etter originalposisjon for lesbar rekkefølge
    result_chunks.sort(key=lambda x: x[0])
    return "\n…\n".join(c for _, c in result_chunks)[:max_chars]


def crawl_domain(domain: str) -> tuple[str, str, list[str]]:
    """
    To-trinns crawl (uten sitemap) – v5.

    v5 forbedringer:
    - Header/footer-lenker samles separat → kategori-diversitet (P4)
    - _diverse_top_urls velger topp 3 header + 2 footer + 2 PDF, deretter fyll
    - Begrenset PDF-oppdagelse: maks 2 scorede PDF-er per domene (P4)
    - Soft-block karrieresider (P5)
    - v4: www/apex-fallback, networkidle/SPA-timing, _extract_rich_section
    """
    if _cache_is_fresh(domain):
        cached = _DOMAIN_CACHE[domain]
        age = (datetime.now() - cached["cached_at"]).seconds // 60
        print(f"   Cache-treff for {domain} (cachet for {age} min siden)")
        return cached["page_text"], cached["primary_url"], cached["source_urls"]

    try:
        from playwright.sync_api import sync_playwright

        d_clean = domain.replace("www.", "").lower()
        seen: set = set()
        all_header: list[tuple] = []
        all_footer: list[tuple] = []
        all_pdfs:   list[tuple] = []

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx = browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
                ),
                locale="nb-NO",
                viewport={"width": 1280, "height": 800},
            )
            page = ctx.new_page()

            # ── Trinn 1: Forsiden (www eller apex) ────────────────────────────
            resp, actual_base = _goto_with_fallback(page, d_clean)
            if not resp:
                print(f"   Ingen respons på verken www.{d_clean} eller {d_clean}")
                browser.close()
                return "", f"https://www.{d_clean}", []

            h, f, pdfs = _collect_internal_links(page, d_clean, seen)
            all_header.extend(h)
            all_footer.extend(f)
            all_pdfs.extend(pdfs[:2])   # Hard cap PDF allerede her
            print(f"   Forsiden ({actual_base}): {len(h)} header, {len(f)} footer, {len(pdfs)} PDF")

            # ── Trinn 2: Dypere crawl på topp-3 header-lenker ─────────────────
            top3_for_deeper = [u for _, u in sorted(all_header, reverse=True)[:3]]
            print(f"   Dypere crawl på: {top3_for_deeper}")
            for url in top3_for_deeper:
                try:
                    try:
                        r = page.goto(url, timeout=12000, wait_until="networkidle")
                    except Exception:
                        r = page.goto(url, timeout=12000, wait_until="domcontentloaded")
                        page.wait_for_timeout(2000)
                    if r and r.status == 200:
                        dh, df, dp = _collect_internal_links(page, d_clean, seen)
                        all_header.extend(dh)
                        all_footer.extend(df)
                        # Ikke legg til PDF-er fra dypere crawl utover caps
                        if len(all_pdfs) < 2:
                            all_pdfs.extend(dp[:2 - len(all_pdfs)])
                except Exception:
                    pass

            # Kategori-diverse toppliste (P4): 3 header + 2 footer + 2 PDF, fyll til 8
            diverse = _diverse_top_urls(all_header, all_footer, all_pdfs[:2], max_total=8)
            print(f"   Diverse kandidater ({len(diverse)}): {[u for _, u in diverse[:6]]}")

            # ── Hent innhold ──────────────────────────────────────────────────
            combined_content = ""
            source_urls: list[str] = []

            for score, url in diverse:
                try:
                    is_pdf = url.lower().endswith(".pdf")
                    print(f"   Henter: {url} (score {score}{'  PDF' if is_pdf else ''})")

                    if is_pdf:
                        pdf_text = _fetch_pdf_text(url)
                        if pdf_text and len(pdf_text) > 200:
                            combined_content += f"\n\n=== {url} [PDF] ===\n{pdf_text[:3000]}"
                            source_urls.append(url)
                        continue

                    try:
                        r = page.goto(url, timeout=12000, wait_until="networkidle")
                    except Exception:
                        r = page.goto(url, timeout=12000, wait_until="domcontentloaded")
                        page.wait_for_timeout(2500)

                    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                    page.wait_for_timeout(600)

                    fetched     = get_page_text(page)
                    http_status = r.status if r else "?"
                    low         = fetched[:200].lower() if fetched else ""
                    is_404      = (
                        http_status in (404, 403)
                        or "siden finnes ikke" in low
                        or ("not found" in low and "404" in low)
                    )
                    print(f"   => {len(fetched)} tegn, HTTP={http_status}, 404/403={is_404}")

                    if fetched and len(fetched) > 300 and not is_404:
                        section = _extract_rich_section(fetched, max_chars=4000)
                        combined_content += f"\n\n=== {url} ===\n{section}"
                        source_urls.append(url)
                        if len(combined_content) > 16000:
                            break
                except Exception as e:
                    print(f"   FEIL {url}: {str(e)[:100]}")

            browser.close()

        primary_url = source_urls[0] if source_urls else actual_base

        if domain not in _DOMAIN_CACHE:
            _DOMAIN_CACHE[domain] = {}
        _DOMAIN_CACHE[domain].update({
            "page_text":   combined_content,
            "primary_url": primary_url,
            "source_urls": source_urls,
            "cached_at":   datetime.now(),
        })

        return combined_content, primary_url, source_urls

    except Exception as e:
        print(f"   Playwright feil for {domain}: {e}")
        return "", f"https://www.{domain}", []


def _fetch_pdf_text(url: str) -> str:
    """
    Henter PDF og ekstraher tekst med pdfminer.six.
    Returnerer tom streng stille hvis biblioteket mangler.
    """
    try:
        from pdfminer.high_level import extract_text_to_fp
        from pdfminer.layout import LAParams
        import io
        resp = requests.get(url, timeout=15,
                            headers={"User-Agent": "Mozilla/5.0"})
        if resp.status_code != 200:
            return ""
        buf = io.BytesIO(resp.content)
        out = io.StringIO()
        extract_text_to_fp(buf, out, laparams=LAParams(), output_type="text", codec="utf-8")
        return out.getvalue()[:5000]
    except ImportError:
        return ""
    except Exception as e:
        print(f"   PDF-ekstraksjon feilet: {str(e)[:80]}")
        return ""


def fetch_single_page(url: str) -> str:
    """Henter én enkelt side."""
    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx = browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
                ),
                locale="nb-NO",
            )
            page = ctx.new_page()
            page.goto(url, timeout=20000, wait_until="domcontentloaded")
            page.wait_for_timeout(1500)
            content = get_page_text(page)
            browser.close()
            return content
    except Exception as e:
        print(f"   fetch_single_page feil for {url}: {e}")
        return ""


# ══════════════════════════════════════════════════════════════════════════════
# PASS A – STRUKTURERT EKSTRAKSJON  (Claude)
# ══════════════════════════════════════════════════════════════════════════════

PASS_A_CONTACT_SYSTEM = """Du er en presis kontaktekstraktør. Jobb KUN mot den gitte contact_blob.
Returner KUN gyldig JSON. Ingen forklaringer.

{
  "persons": [
    {
      "name": "...",
      "role": "...",
      "email": "...",
      "phone": "...",
      "confidence": "high|medium|low",
      "evidence_snippet": "20-40 tegn kontekst"
    }
  ],
  "role_emails": ["hr@...", "people@..."],
  "generic_emails": ["post@...", "info@..."],
  "phones": ["..."]
}

VIKTIG OM REGEX-HINT:
React/Vue DOM-rekkefølge reflekterer IKKE alltid visuell layout.
Bruk regex-hintene som startpunkt, men verifiser alltid mot bloben.
Hvis et navn+rolle-par ikke kan gjenfinnes som sammenhengende enhet,
senk confidence til "low" eller utelat paret.

CONFIDENCE-REGLER:
- high: navn + rolle + kontaktinfo eksplisitt koblet i teksten
- medium: navn+rolle tydelig koblet, ingen kontaktinfo
- low: navn eller rolle funnet isolert, kobling usikker

Ikke analyser, ikke ranger – bare ekstraher."""


PASS_A_VALUES_SYSTEM = """Du er en presis verdiekstraktør. Jobb KUN mot den gitte values_blob.
Returner KUN gyldig JSON. Ingen forklaringer.

{
  "values_verbatim": "Eksakt sitat fra verdiseksjon, eller tom streng",
  "values_quotes": ["sitat 1", "sitat 2"],
  "values_topics": ["kvalitet", "bærekraft", "mennesker"],
  "values_section_found": true,
  "values_primary_source_url": "",
  "company_description": "1-2 setninger om hva selskapet faktisk gjør",
  "parent_signals": ["tekst som antyder morselskap"]
}

REGLER:
- values_verbatim: EKSAKT tekst fra tydelig verdiseksjon. Tom streng hvis ingen dedikert seksjon.
- values_quotes: Maks 3 korte, presise sitater (< 30 ord hver).
- values_topics: Oppsummerende nøkkelord fra verdiene.
- values_section_found: true kun ved tydelig dedikert verdiseksjon.
- company_description: Hva selskapet gjør (ikke verdier, ikke reklame).
Ikke konstruer verdier fra løpende brødtekst. Ikke analyser – bare ekstraher."""


PASS_B_SYSTEM = """Du er en B2B-salgsanalytiker. Du mottar en ferdigstrukturert kandidatmatrise
og skal ta én beslutning: hvem er beste kontakt for outreach om ansattgode?

Returner KUN gyldig JSON:

{
  "domain": "",
  "domain_source": "current_domain|breg_domene|breg_epost|search",
  "status": "done|error",
  "epost_rolle": "",
  "epost_personlig": "",
  "kontakt_navn": "",
  "kontakt_rolle": "",
  "kontakt_telefon": "",
  "konfidens_kontakt": 0,
  "contact_selection_reason": "",
  "contact_basis": "explicit|inferred|fallback",
  "email_type": "personal|role_based|guessed|missing",
  "om_selskapet_snippet": "",
  "verdier_snippet": "",
  "verdier_verbatim": "",
  "verdier_tolket": "",
  "konfidens_verdier": 0,
  "parent_company_used": false,
  "parent_company_name": "",
  "parent_company_reason": "",
  "source_urls": [],
  "evidence_snippets": [],
  "error_bakgrunn": "",
  "raw_agent_output": ""
}

BESLUTNINGSREGLER – ranger etter combined_score fra matrisen, men overstyres slik:
1. Dersom topk-kandidat mangler kontaktinfo (email_type=missing) og det finnes en lavere
   kandidat MED personlig e-post, foretrekk sistnevnte (reachability-prinsipp).
2. Velg ALDRI kandidater fra rekrutteringssider (evidens inneholder "søk nå" / "ledige stillinger").
3. parent_company_used=true hvis data hentes fra morselskap, IKKE datterselskapet.
4. Separate verdier og kontaktkilder: company_description_source og values_source kan være
   parent mens contact_source er subsidiary.
5. ALDRI bruk presse@, media@, pr@, investor@ som kontaktkanal.

KONFIDENSSKALA – beregnet i Python, du kan kun justere ±1:
- konfidens_kontakt 0-5 (høy hvis combined_score>8, lav hvis <3)
- konfidens_verdier 0-5"""


def classify_difficulty(
    candidates: list[dict],
    emails: list[dict],
    pass_a: dict,
    parent_info: dict,
) -> str:
    """
    Difficulty routing (P8):
      easy   → Python-kandidater er tydelige, Claude trenger bare rangere
      medium → normalt to-pass scenario
      hard   → usikker parent, svak kontaktinfo, trenger websøk
    """
    top = candidates[:3]
    has_good_role  = any(c.get("seniority_fit", 0) >= 4 for c in top)
    has_email      = any(c.get("email_type") in ("personal", "role_based") for c in top)
    parent_ambig   = (parent_info.get("parent_detected") and
                      not parent_info.get("redirected_domain"))
    good_persons   = len([p for p in pass_a.get("persons", [])
                          if p.get("confidence") in ("high", "medium")])

    if has_good_role and has_email and not parent_ambig and good_persons >= 1:
        return "easy"
    if not has_email and good_persons == 0 and parent_ambig:
        return "hard"
    return "medium"


def run_pass_a(
    client,
    page_text: str,
    pre_extracted: dict,
    source_urls: list[str],
) -> dict:
    """
    Pass A v5: bruker blob-splitting (P6).
    Sender contact_blob til kontakt-prompt og values_blob til verdiprompt separat.
    Reduserer tokenbruk og øker presisjon.
    """
    contact_blob, values_blob = split_blobs(page_text)

    # ── Kontaktpass ──────────────────────────────────────────────────────────
    contact_prompt = f"""Ekstraher kontaktpersoner fra denne contact_blob.

REGEX-HINTS (uverifiserte – kan inneholde React-DOM-falske par):
E-POST: {json.dumps(pre_extracted['emails'][:6], ensure_ascii=False)}
TELEFON: {pre_extracted['phones']}
NAVN+ROLLE-PAR: {json.dumps(pre_extracted['candidates'][:8], ensure_ascii=False)}
KILDE-URL-ER: {source_urls}

CONTACT_BLOB:
{contact_blob}

Returner JSON."""

    raw_c = _call_claude(client, PASS_A_CONTACT_SYSTEM, contact_prompt,
                         max_tokens=1000, use_search=False)
    contact_result = _parse_json(raw_c) or {
        "persons": pre_extracted.get("candidates", []),
        "role_emails": [],
        "generic_emails": [],
        "phones": pre_extracted.get("phones", []),
    }

    # ── Verdiepass ───────────────────────────────────────────────────────────
    values_prompt = f"""Ekstraher verdier og selskapsbeskrivelse fra denne values_blob.

KILDE-URL-ER: {source_urls}

VALUES_BLOB:
{values_blob}

Returner JSON."""

    raw_v = _call_claude(client, PASS_A_VALUES_SYSTEM, values_prompt,
                         max_tokens=700, use_search=False)
    values_result = _parse_json(raw_v) or {
        "values_verbatim": "",
        "values_quotes": [],
        "values_topics": [],
        "values_section_found": False,
        "values_primary_source_url": "",
        "company_description": "",
        "parent_signals": [],
    }

    # Slå sammen til ett Pass A-output
    return {**contact_result, **values_result, "source_urls": source_urls}


def run_pass_b(
    client,
    company_name: str,
    domain: str,
    domain_source: str,
    pass_a_result: dict,
    parent_info: dict,
    source_urls: list[str],
    candidate_matrix: list[dict],
    difficulty: str = "medium",
) -> dict:
    """
    Pass B v5: mottar ferdigstrukturert kandidatmatrise (P2).
    Claude rangerer blant konkrete kandidater – trenger ikke tyde rå tekst.
    """
    # Bygg kompakt matrise-visning (maks 6 kandidater)
    matrix_summary = json.dumps(candidate_matrix[:6], ensure_ascii=False, indent=2)

    prompt = f"""Ta beslutning basert på ferdigstrukturert kandidatmatrise og verdier.

SELSKAP: {company_name}
DOMENE: {domain} (kilde: {domain_source})
VANSKELIGHETSGRAD: {difficulty}

KANDIDATMATRISE (combined_score = seniority*2 + reachability + source_weight):
{matrix_summary}

VERDIER OG BESKRIVELSE:
values_verbatim: {pass_a_result.get('values_verbatim', '')}
values_quotes: {pass_a_result.get('values_quotes', [])}
values_topics: {pass_a_result.get('values_topics', [])}
company_description: {pass_a_result.get('company_description', '')}

DATTERSELSKAPSANALYSE:
{json.dumps(parent_info, ensure_ascii=False)}

KILDE-URL-ER: {source_urls}

Velg beste kontakt etter reglene. Returner komplett JSON."""

    raw = _call_claude(client, PASS_B_SYSTEM, prompt, max_tokens=1500, use_search=False)
    result = _parse_json(raw)
    return result or {}


# ══════════════════════════════════════════════════════════════════════════════
# HIERARKISK FALLBACK  (P7)
# A: domeneintern  → B: morselskapsdomene  → C: ekstern web
# ══════════════════════════════════════════════════════════════════════════════

SEARCH_FALLBACK_SYSTEM = """Du er en kostnadseffektiv selskapsresearcher for norske selskaper.
Bruk websøk til å finne HR-kontakt og selskapsinformasjon.
Returner KUN gyldig JSON med samme struktur som Pass B."""


def run_hierarchical_fallback(
    client,
    company_name: str,
    domain: str,
    domain_source: str,
    parent_info: dict,
    page_text: str,
) -> dict:
    """
    Hierarkisk fallback (P7):
      A: domeneintern søkestrategi (site:-søk)
      B: morselskapsdomene hvis parent_info har kandidat
      C: ekstern web (Proff, LinkedIn, kataloger)
    Returnerer første ikke-tomme resultat.
    """
    # ── Fallback A: domeneintern ─────────────────────────────────────────────
    print("   Fallback A: domeneintern søk...")
    queries_a = [
        f"site:{domain} ledelse",
        f"site:{domain} ledergruppe",
        f"site:{domain} people",
        f"site:{domain} bærekraft",
    ]
    result_a = _run_search_queries(client, company_name, domain, domain_source, queries_a)
    if result_a and result_a.get("kontakt_navn"):
        print("   Fallback A gav resultat.")
        return result_a

    # ── Fallback B: morselskapsdomene ────────────────────────────────────────
    parent_domain = parent_info.get("possible_parent", "").replace("www.", "").strip()
    if parent_domain and "." in parent_domain:
        print(f"   Fallback B: søker mot morselskap {parent_domain}...")
        queries_b = [
            f"site:{parent_domain} {company_name} HR ledelse",
            f"site:{parent_domain} people organisation",
        ]
        result_b = _run_search_queries(client, company_name, parent_domain, "parent", queries_b)
        if result_b and result_b.get("kontakt_navn"):
            result_b["parent_company_used"] = True
            result_b["parent_company_name"] = parent_domain
            result_b["parent_company_reason"] = "Fallback B: domeneintern søk feilet, bruker morselskap"
            print("   Fallback B gav resultat.")
            return result_b

    # ── Fallback C: ekstern web ──────────────────────────────────────────────
    print("   Fallback C: ekstern web-søk...")
    queries_c = [
        f'"{company_name}" HR kontakt',
        f'"{company_name}" people director OR head of people',
        f'"{company_name}" HR manager',
    ]
    result_c = _run_search_queries(client, company_name, domain, domain_source, queries_c,
                                   source_weight=SOURCE_WEIGHT["external"])
    if result_c:
        print("   Fallback C gav resultat.")
        return result_c

    return {}


def _run_search_queries(
    client,
    company_name: str,
    domain: str,
    domain_source: str,
    queries: list[str],
    source_weight: int = SOURCE_WEIGHT["own_html"],
) -> dict:
    """Kjører Claude med websøk for en liste spørringer, returnerer første gode JSON."""
    queries_str = "\n".join(f"- {q}" for q in queries)
    prompt = f"""Research this Norwegian company using web search.

Company: {company_name}
Domain: {domain}
domain_source: {domain_source}
source_weight: {source_weight}

Search using these queries in order, stop when you find HR/People contact info:
{queries_str}

Return JSON with: domain, domain_source, status, epost_rolle, epost_personlig,
kontakt_navn, kontakt_rolle, kontakt_telefon, konfidens_kontakt,
contact_selection_reason, contact_basis, email_type,
om_selskapet_snippet, verdier_snippet, verdier_verbatim, verdier_tolket,
konfidens_verdier, parent_company_used, parent_company_name, parent_company_reason,
source_urls, evidence_snippets, error_bakgrunn, raw_agent_output"""

    raw = _call_claude(client, SEARCH_FALLBACK_SYSTEM, prompt,
                       max_tokens=2000, use_search=True)
    return _parse_json(raw) or {}


# ══════════════════════════════════════════════════════════════════════════════
# FELLES CLAUDE-HJELPER
# ══════════════════════════════════════════════════════════════════════════════

def _call_claude(client, system: str, prompt: str, max_tokens: int = 1500,
                 use_search: bool = False) -> str:
    messages = [{"role": "user", "content": prompt}]
    tools    = [{"type": "web_search_20250305", "name": "web_search"}] if use_search else []
    kwargs   = dict(
        model="claude-haiku-4-5-20251001",
        max_tokens=max_tokens,
        system=system,
        messages=messages,
    )
    if tools:
        kwargs["tools"] = tools

    for _ in range(8):
        for attempt in range(4):
            try:
                resp = client.messages.create(**kwargs)
                break
            except Exception as e:
                if "429" in str(e) and attempt < 3:
                    wait = 15 * (attempt + 1)
                    print(f"   Rate limit – venter {wait}s...")
                    time.sleep(wait)
                else:
                    raise

        messages.append({"role": "assistant", "content": resp.content})

        if resp.stop_reason == "end_turn":
            return "".join(b.text for b in resp.content if hasattr(b, "text"))

        elif resp.stop_reason == "tool_use" and use_search:
            kwargs["messages"] = messages
            kwargs["messages"].append({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": b.id, "content": ""}
                for b in resp.content if hasattr(b, "type") and b.type == "tool_use"
            ]})
        else:
            return "".join(b.text for b in resp.content if hasattr(b, "text"))

    return ""


def _parse_json(raw: str) -> dict | None:
    """
    Robust JSON-parsing med tre lag:
      1. Strip markdown-fences og prøv direkte json.loads
      2. Depth-counting brace-matching (finner riktig avsluttende } selv om
         Claude skriver forklaring etter JSON-blokken)
      3. Siste forsøk: finn alle {...}-blokker og prøv hver

    Bruker depth-counting fordi rfind("}") gir feil slutt hvis Claude
    skriver f.eks. "Her er JSON: {...}\n\nMerk: ..." – da peker rfind på
    den siste } i forklaringsteksten, ikke slutten av JSON-objektet.
    """
    if not raw:
        return None

    # Lag 1: strip markdown-fences, prøv direkte parse
    clean = re.sub(r'```(?:json)?\s*|\s*```', '', raw).strip()
    try:
        return json.loads(clean)
    except Exception:
        pass

    # Lag 2: depth-counting fra første { for å finne matchende }
    start = clean.find("{")
    if start >= 0:
        depth = 0
        in_string = False
        escape = False
        for i, c in enumerate(clean[start:], start):
            if escape:
                escape = False
                continue
            if c == "\\" and in_string:
                escape = True
                continue
            if c == '"':
                in_string = not in_string
                continue
            if in_string:
                continue
            if c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(clean[start:i + 1])
                    except Exception:
                        break  # Prøv lag 3

    # Lag 3: finn alle {...}-blokker og prøv hver (fanger tilfeller der
    # Claude skriver to JSON-blokker og den første er den riktige)
    for m in re.finditer(r'\{[^{}]{20,}\}', clean, re.DOTALL):
        try:
            result = json.loads(m.group())
            if isinstance(result, dict) and len(result) > 1:
                return result
        except Exception:
            continue

    return None


# ══════════════════════════════════════════════════════════════════════════════
# DOMENEHÅNDTERING
# ══════════════════════════════════════════════════════════════════════════════

def extract_domain_from_email(email: str) -> str:
    if email and "@" in email:
        domain = email.split("@")[-1].strip().lower()
        if domain and "." in domain and domain not in GENERIC_EMAIL_DOMAINS:
            return domain
    return ""


def resolve_redirect(domain: str) -> tuple[str, bool]:
    if not domain:
        return domain, False
    cache_key = f"redirect:{domain}"
    if cache_key in _DOMAIN_CACHE:
        return _DOMAIN_CACHE[cache_key]
    try:
        response = requests.get(
            f"https://{domain}", allow_redirects=True, timeout=8,
            headers={"User-Agent": "Mozilla/5.0"}
        )
        final_domain = urlparse(response.url).netloc.replace("www.", "").strip()
        result = (final_domain, True) if final_domain and final_domain != domain else (domain, False)
        if result[1]:
            print(f"   REDIRECT: {domain} → {final_domain}")
    except Exception as e:
        print(f"   Redirect-sjekk feilet for {domain}: {e}")
        result = (domain, False)
    _DOMAIN_CACHE[cache_key] = result
    return result


def lookup_domain_via_search(company_name: str, client) -> str:
    messages = [{"role": "user", "content": (
        f"Find the official website domain for this Norwegian company: {company_name}\n\n"
        "Return ONLY the domain name. Example: veidekke.no\n"
        "If not found, return: unknown"
    )}]
    tools = [{"type": "web_search_20250305", "name": "web_search"}]
    for _ in range(4):
        resp = client.messages.create(
            model="claude-haiku-4-5-20251001", max_tokens=100,
            tools=tools, messages=messages
        )
        messages.append({"role": "assistant", "content": resp.content})
        if resp.stop_reason == "end_turn":
            for block in resp.content:
                if hasattr(block, "text"):
                    t = block.text.strip().lower()
                    if t and t != "unknown" and "." in t:
                        return t.replace("https://","").replace("http://","").replace("www.","").strip("/")
            return ""
        elif resp.stop_reason == "tool_use":
            messages.append({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": b.id, "content": ""}
                for b in resp.content if hasattr(b, "type") and b.type == "tool_use"
            ]})
    return ""


def search_for_leadership_pages(domain: str, company_name: str, client) -> list[str]:
    """
    Finner ledelse- og verdisider via websøk.

    Prøver to søkestrategier i sekvens:
      1. site:{domain} ledelse OR HR – presis, men gir tomt for små selskaper
         uten mye indeksert innhold
      2. "{company_name}" ledelse kontakt – bredere, fanger LinkedIn, Proff.no,
         og lokale kataloger som ofte lister direktekontakt

    Strategi 2 er viktig fordi ~30% av norske SMB har lite indeksert eget innhold.
    """
    # Strategi 1: site:-søk
    queries = [
        f"site:{domain} ledelse OR management OR HR OR \"om oss\"",
        f'"{company_name}" ledelse HR kontakt direktør',
    ]

    for qi, query in enumerate(queries):
        messages = [{"role": "user", "content": (
            f"Search for this query and return up to 4 URLs from {domain} that show "
            f"leadership, management, HR or about-us pages.\n\n"
            f"Query: {query}\n\n"
            f"Return ONLY a JSON list of full URLs. Example: [\"https://www.example.com/om-oss\"]\n"
            f"Only include URLs from {domain}. If none found: []"
        )}]
        tools = [{"type": "web_search_20250305", "name": "web_search"}]
        try:
            for _ in range(5):
                for attempt in range(3):
                    try:
                        resp = client.messages.create(
                            model="claude-haiku-4-5-20251001", max_tokens=300,
                            tools=tools, messages=messages
                        )
                        break
                    except Exception as e:
                        if "429" in str(e) and attempt < 2:
                            time.sleep(20)
                        else:
                            raise
                messages.append({"role": "assistant", "content": resp.content})
                if resp.stop_reason == "end_turn":
                    for block in resp.content:
                        if hasattr(block, "text"):
                            m = re.search(r'\[.*?\]', block.text, re.DOTALL)
                            if m:
                                try:
                                    urls = json.loads(m.group())
                                    valid = [u for u in urls
                                             if isinstance(u, str)
                                             and domain.replace("www.", "") in u]
                                    if valid:
                                        print(f"   Søkestrategi {qi+1} fant: {valid}")
                                        return valid
                                except Exception:
                                    pass
                    break  # Prøv neste søkestrategi
                elif resp.stop_reason == "tool_use":
                    messages.append({"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": b.id, "content": ""}
                        for b in resp.content if hasattr(b, "type") and b.type == "tool_use"
                    ]})
        except Exception as e:
            print(f"   Søkestrategi {qi+1} feilet: {e}")

    return []


# ══════════════════════════════════════════════════════════════════════════════
# GOOGLE SHEETS
# ══════════════════════════════════════════════════════════════════════════════

def connect_to_sheet():
    creds = Credentials.from_service_account_file(CREDENTIALS_FILE, scopes=SCOPES)
    client = gspread.authorize(creds)
    return client.open_by_key(SPREADSHEET_ID).worksheet(SHEET_NAME)


def get_unprocessed_rows(sheet):
    all_rows = sheet.get_all_records()
    unprocessed = []
    for i, row in enumerate(all_rows, start=2):
        status = str(row.get("Status", "")).strip().lower()
        if status not in ("done", "no_contact", "not_found", "processing", "error"):
            unprocessed.append((i, row))
    return unprocessed[:MAX_ROWS]


def write_result_to_sheet(sheet, row_num: int, result: dict, error: str = ""):
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    if error:
        updates = {"Status": "error", "Siste_kjoring": now, "Error_bakgrunn": error[:500]}
    else:
        # Kombiner sporbarhetsfelt til raw_agent_output
        raw_summary = json.dumps({
            "contact_selection_reason": result.get("contact_selection_reason", ""),
            "contact_basis":            result.get("contact_basis", ""),
            "email_type":               result.get("email_type", ""),
            "parent_company_used":      result.get("parent_company_used", False),
            "parent_company_name":      result.get("parent_company_name", ""),
            "parent_company_reason":    result.get("parent_company_reason", ""),
            "source_urls":              result.get("source_urls", []),
        }, ensure_ascii=False)

        updates = {
            "Domene":               result.get("domain", ""),
            "Domene_kilde":         result.get("domain_source", ""),
            "Status":               result.get("status", "done"),
            "Epost_rolle":          result.get("epost_rolle", ""),
            "Epost_personlig":      result.get("epost_personlig", ""),
            "Kontakt_navn":         result.get("kontakt_navn", ""),
            "Kontakt_rolle":        result.get("kontakt_rolle", ""),
            "Kontakt_telefon":      result.get("kontakt_telefon", ""),
            "Konfidens_kontakt":    str(result.get("konfidens_kontakt", "")),
            "Om_selskapet_snippet": result.get("om_selskapet_snippet", ""),
            "Verdier_snippet":      result.get("verdier_snippet", ""),
            "Konfidens_verdier":    str(result.get("konfidens_verdier", "")),
            "Error_bakgrunn":       result.get("error_bakgrunn", ""),
            "Raw_agent_output":     raw_summary[:1000],
            "Siste_kjoring":        now,
        }
    for col_name, value in updates.items():
        col_idx = COL.get(col_name)
        if col_idx:
            sheet.update_cell(row_num, col_idx, value)


# ══════════════════════════════════════════════════════════════════════════════
# HOVEDLØKKE
# ══════════════════════════════════════════════════════════════════════════════

def main():
    print("Kobler til Google Sheet...")
    sheet = connect_to_sheet()

    print("Kobler til Claude API...")
    client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)

    print("Henter ubehandlede rader...")
    rows = get_unprocessed_rows(sheet)
    print(f"   Fant {len(rows)} selskaper\n")

    if not rows:
        print("Ingen ubehandlede rader.")
        return

    for i, (row_num, row) in enumerate(rows, 1):
        company_name    = row.get("Selskapsnavn", "").strip()
        breg_domene     = row.get("Breg_domene",  "").strip()
        breg_epost      = row.get("Breg_epost",   "").strip()
        current_domain  = row.get("Domene",        "").strip()

        print(f"[{i}/{len(rows)}] {company_name}")
        print(f"   current_domain : {current_domain or '-'}")
        print(f"   breg_domene    : {breg_domene or '-'}")
        print(f"   breg_epost     : {breg_epost or '-'}")

        # ── 1. Domenehåndtering ───────────────────────────────────────────────
        original_domain = current_domain or breg_domene or extract_domain_from_email(breg_epost) or ""
        domain_source   = ("current_domain" if current_domain else
                           "breg_domene"    if breg_domene    else
                           "breg_epost"     if breg_epost     else "search")

        if not original_domain:
            print("   Ingen domeneinformasjon – søker...")
            original_domain = lookup_domain_via_search(company_name, client)
            domain_source   = "search"
            if original_domain:
                print(f"   Fant domene: {original_domain}")

        resolved_domain, was_redirected = resolve_redirect(original_domain) if original_domain else ("", False)
        working_domain = resolved_domain or original_domain

        # Foretrekk .no over .com
        if working_domain and not was_redirected and ".com" in working_domain:
            alt = working_domain.replace(".com", ".no")
            _, alt_redir = resolve_redirect(alt)
            if not alt_redir:
                print("   Bruker .no-variant")
                working_domain = alt

        print(f"   => starter med: {working_domain or 'ingen (agent søker)'}")
        sheet.update_cell(row_num, COL["Status"], "processing")

        try:
            # ── 2. Crawl med Playwright ───────────────────────────────────────
            page_text   = ""
            source_urls = []
            primary_url = ""

            if working_domain:
                print(f"   Crawling {working_domain}...")
                page_text, primary_url, source_urls = crawl_domain(working_domain)
                print(f"   Innhold: {len(page_text)} tegn fra {len(source_urls)} sider")

                # Semantisk søk-tillegg hvis svakt kontaktinnhold
                pre_check      = extract_candidate_roles(page_text)
                good_candidates = [c for c in pre_check if c.get("score", 0) >= 3]
                has_useful     = len(good_candidates) >= 1 and len(page_text) >= 1500

                if not has_useful:
                    print(f"   Svakt kontaktinnhold "
                          f"({len(good_candidates)} gode kandidater, {len(page_text)} tegn) "
                          f"– prøver semantisk søk...")
                    search_urls = search_for_leadership_pages(working_domain, company_name, client)
                    for surl in search_urls:
                        fetched = fetch_single_page(surl)
                        if fetched and len(fetched) > 300:
                            page_text   += f"\n\n=== {surl} ===\n{fetched[:4000]}"
                            source_urls.append(surl)
                            if len(page_text) > 12000:
                                break

            # ── 3. Regex pre-ekstraksjon ──────────────────────────────────────
            pre_extracted = {
                "emails":     extract_emails(page_text),
                "phones":     extract_phones(page_text),
                "candidates": extract_candidate_roles(page_text),
            }
            print(f"   Regex: {len(pre_extracted['emails'])} e-poster, "
                  f"{len(pre_extracted['phones'])} tlf, "
                  f"{len(pre_extracted['candidates'])} kandidater")

            # ── 4. Datterselskapsdeteksjon ────────────────────────────────────
            parent_info = detect_parent_company(page_text, original_domain, resolved_domain)
            if parent_info["parent_detected"]:
                print(f"   Morselskapsignal: {parent_info['evidence'][:1]}")

            # ── 5. Bygg kandidatmatrise (P2) ──────────────────────────────────
            candidate_matrix = build_candidate_matrix(
                regex_candidates=pre_extracted["candidates"],
                emails=pre_extracted["emails"],
                phones=pre_extracted["phones"],
                source_urls=source_urls,
                domain=working_domain,
                source_type="own_html",
            )
            print(f"   Kandidatmatrise: {len(candidate_matrix)} kandidater, "
                  f"topp: {candidate_matrix[0].get('name','–')} "
                  f"(score {candidate_matrix[0].get('combined_score','?')})"
                  if candidate_matrix else "   Kandidatmatrise: tom")

            if page_text:
                # ── 6. Pass A – ekstraksjon (blob-splitting P6) ───────────────
                print("   Pass A: kontakt- og verdiekstraksjon...")
                pass_a = run_pass_a(client, page_text, pre_extracted, source_urls)

                # ── 7. Difficulty routing (P8) ────────────────────────────────
                difficulty = classify_difficulty(
                    candidate_matrix, pre_extracted["emails"], pass_a, parent_info
                )
                print(f"   Vanskelighetsgrad: {difficulty}")

                # ── 8. Pass B – beslutning med kandidatmatrise ────────────────
                print("   Pass B: beslutning...")
                result = run_pass_b(
                    client, company_name, working_domain, domain_source,
                    pass_a, parent_info, source_urls, candidate_matrix, difficulty
                )
            else:
                # ── Hierarkisk fallback hvis ingen innhold (P7) ───────────────
                print("   Ingen innhold – hierarkisk fallback...")
                result = run_hierarchical_fallback(
                    client, company_name, working_domain, domain_source,
                    parent_info, page_text
                )

            # Hvis pipeline ga resultat uten kontakt, prøv hierarkisk fallback
            if result and not result.get("kontakt_navn") and not result.get("epost_rolle"):
                print("   Ingen kontakt funnet – hierarkisk fallback...")
                fb = run_hierarchical_fallback(
                    client, company_name, working_domain, domain_source,
                    parent_info, page_text
                )
                if fb and (fb.get("kontakt_navn") or fb.get("epost_rolle")):
                    result = fb

            if not result:
                raise ValueError("Ingen gyldig JSON fra Claude")

            # Sikre at domain alltid er satt
            if not result.get("domain"):
                result["domain"] = working_domain
            if not result.get("domain_source"):
                result["domain_source"] = domain_source

            print(f"   OK [{result.get('status')}] "
                  f"{result.get('kontakt_navn','ingen')} | "
                  f"{result.get('kontakt_rolle','')} | "
                  f"konfidens: {result.get('konfidens_kontakt','')} | "
                  f"basis: {result.get('contact_basis','')}")

            write_result_to_sheet(sheet, row_num, result)

        except Exception as e:
            print(f"   FEIL: {e}")
            write_result_to_sheet(sheet, row_num, {}, error=str(e))

        if i < len(rows):
            print(f"   Venter {SLEEP_BETWEEN + 5}s...\n")
            time.sleep(SLEEP_BETWEEN + 5)

    print("\nFerdig!")


if __name__ == "__main__":
    main()
