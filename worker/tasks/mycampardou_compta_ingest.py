"""Outil 1 (Lot 1 — BES-SI-GFA-2026-02) : Ingestion automatisée des factures GFA Campardou.

Pipeline :
1. Scan du dossier Google Drive Factures (PDF, JPG, PNG) sans déplacement destructif.
2. Filtrage idempotent par `drive_file_id` dans Supabase (`finance_documents`).
3. Extraction texte (`pypdf`) puis analyse IA hybride : Ollama local prioritaire,
   repli automatique sur Google AI Studio (Gemini Flash) si Ollama indisponible ou vision requise.
4. Insertion non destructive dans `1_Journal_Depenses_Recettes` (sans écraser les formules
   ni la ligne `TOTAL`) et enregistrement dans `finance_documents` + `job_runs`.
"""

from __future__ import annotations

import argparse
import base64
import io
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pymupdf as fitz
import gspread
import httpx
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from pypdf import PdfReader
from supabase import Client, create_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("mycampardou.compta_ingest")

SUPPORTED_MIME_TYPES = {
    "application/pdf": ".pdf",
    "image/jpeg": ".jpg",
    "image/png": ".png",
}

DEFAULT_CATEGORIES = [
    "Impôts fonciers et taxes assimilées",
    "Primes d'assurance (propriétaire non exploitant / RC)",
    "Honoraires et frais de gestion administrative",
    "Frais d'actes et honoraires sur opérations en capital",
    "Entretien et réparations courantes (foncier et bâti)",
    "Services bancaires et frais de tenue de compte",
    "Frais de mission et déplacements de la gérance",
    "Immobilisations corporelles — Terrains nus et foncier",
    "Immobilisations corporelles — Aménagements et plantations pérennes",
    "Immobilisations corporelles — Ouvrages hydrauliques et réseaux",
    "Travaux d'amélioration sur propriétés bâties existantes",
    "Immobilisations corporelles — Constructions et agrandissements",
    "Fermages et loyers de terres agricoles",
    "Loyers de propriétés bâties et annexes",
    "Redevances d'occupation, servitudes et droits assimilés",
    "Subventions d'exploitation et aides environnementales",
    "Subventions d'investissement et d'équipement",
    "Produits financiers de placements de trésorerie",
]

ACCOUNT_NAME_TO_CODE = {
    "CIC - Compte Courant GFA": "CPT-CIC",
    "Spiko - Compte Rémunéré GFA": "CPT-SPIKO",
    "SPIKO - Compte Trésorerie Rémunéré": "CPT-SPIKO",
    "CCA - Jean-Frédéric": "CCA-JFR",
    "CCA - Jean-Pierre": "CCA-JPR",
    "CCA - Jacques": "CCA-JAC",
    "CCA - Maurice": "CCA-MAU",
}

DEFAULT_CCA_RULES = {
    "amex": "CCA - Jean-Frédéric",
    "jean-frederic": "CCA - Jean-Frédéric",
    "jean frederic": "CCA - Jean-Frédéric",
    "real jean-frederic": "CCA - Jean-Frédéric",
    "jean-pierre": "CCA - Jean-Pierre",
    "jacques": "CCA - Jacques",
    "maurice": "CCA - Maurice",
}

SEUIL_GERANCE_EUR = 3000.0
SHEET_PARAMETRES = "0_Parametres"
SHEET_JOURNAL = "1_Journal_Depenses_Recettes"
MIN_TEXT_LEN_FOR_TEXT_MODE = 40


@dataclass
class ExtractedInvoice:
    doc_date: str
    sens: str
    tiers: str
    libelle: str
    categorie: str
    type_depense: str
    montant_ttc: float
    compte_paiement: str
    ai_provider: str
    anomalies: list[str] = field(default_factory=list)


def load_config() -> dict[str, Any]:
    repo_root = Path(__file__).resolve().parents[2]
    env_path = repo_root / ".env"
    if env_path.exists():
        load_dotenv(dotenv_path=env_path)
    else:
        load_dotenv()
    required = [
        "SUPABASE_URL",
        "SUPABASE_SERVICE_KEY",
        "GOOGLE_SERVICE_ACCOUNT_FILE",
        "GFA_DRIVE_FACTURES_FOLDER_ID",
        "GFA_GSHEET_ID",
    ]
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise RuntimeError(f"Variables d'environnement manquantes : {', '.join(missing)}")

    cca_rules = dict(DEFAULT_CCA_RULES)
    raw_rules = os.getenv("CCA_MATCH_RULES_JSON", "").strip()
    if raw_rules:
        cca_rules.update({k.lower(): v for k, v in json.loads(raw_rules).items()})

    return {
        "supabase_url": os.environ["SUPABASE_URL"],
        "supabase_key": os.environ["SUPABASE_SERVICE_KEY"],
        "tenant_slug": os.getenv("TENANT_SLUG", "gfa-campardou"),
        "gcp_sa_file": os.environ["GOOGLE_SERVICE_ACCOUNT_FILE"],
        "drive_folder_id": os.environ["GFA_DRIVE_FACTURES_FOLDER_ID"],
        "drive_a_traiter_folder_id": os.getenv("GFA_DRIVE_A_TRAITER_FOLDER_ID", "").strip(),
        "gsheet_id": os.environ["GFA_GSHEET_ID"],
        "ollama_base_url": os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434").rstrip("/"),
        "ollama_text_model": os.getenv("OLLAMA_TEXT_MODEL", "qwen2.5:7b"),
        "ollama_vision_model": os.getenv("OLLAMA_VISION_MODEL", "llama3.2-vision"),
        "gemini_api_key": os.getenv("GEMINI_API_KEY", "").strip(),
        "gemini_model": os.getenv("GEMINI_MODEL", "gemini-2.5-flash"),
        "gemini_fallback_model": os.getenv("GEMINI_FALLBACK_MODEL", "gemini-3.5-flash-lite").strip(),
        "cca_rules": cca_rules,
    }


def build_google_clients(sa_file: str) -> tuple[Any, gspread.Client]:
    scopes = [
        "https://www.googleapis.com/auth/drive",
        "https://www.googleapis.com/auth/spreadsheets",
    ]
    creds = Credentials.from_service_account_file(sa_file, scopes=scopes)
    drive_service = build("drive", "v3", credentials=creds, cache_discovery=False)
    gs_client = gspread.authorize(creds)
    return drive_service, gs_client


def find_subfolder(drive_service: Any, parent_id: str, candidate_names: list[str]) -> str | None:
    query = (
        f"'{parent_id}' in parents and trashed=false "
        "and mimeType='application/vnd.google-apps.folder'"
    )
    resp = drive_service.files().list(q=query, fields="files(id, name)").execute()
    lowered = {c.lower() for c in candidate_names}
    for folder in resp.get("files", []):
        if folder.get("name", "").strip().lower() in lowered:
            return folder["id"]
    return None


def get_or_create_subfolder(drive_service: Any, parent_id: str, folder_name: str) -> str:
    existing = find_subfolder(drive_service, parent_id, [folder_name])
    if existing:
        return existing
    created = (
        drive_service.files()
        .create(
            body={
                "name": folder_name,
                "mimeType": "application/vnd.google-apps.folder",
                "parents": [parent_id],
            },
            fields="id",
        )
        .execute()
    )
    return created["id"]


def _sanitize_filename_part(value: str, max_len: int) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\-]+', " ", value).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    return (cleaned[:max_len].strip() or "Document")


def normalize_invoice_filename(original_name: str, doc_date: str, tiers: str, libelle: str) -> str:
    stem = Path(original_name).stem
    ext = Path(original_name).suffix.lower() or ".pdf"
    if re.fullmatch(r"\d{8}-[^-]+-.+", stem):
        return original_name
    date_part = re.sub(r"[^0-9]", "", doc_date)[:8]
    if len(date_part) != 8:
        date_part = date.today().strftime("%Y%m%d")
    tiers_clean = _sanitize_filename_part(tiers, 30)
    libelle_clean = _sanitize_filename_part(libelle, 50)
    return f"{date_part}-{tiers_clean}-{libelle_clean}{ext}"


def move_and_rename_drive_file(
    drive_service: Any,
    file_id: str,
    source_parent_id: str,
    target_parent_id: str,
    new_name: str,
    current_name: str,
) -> None:
    body: dict[str, Any] = {}
    if new_name != current_name:
        body["name"] = new_name
    drive_service.files().update(
        fileId=file_id,
        addParents=target_parent_id,
        removeParents=source_parent_id,
        body=body,
        fields="id, name, parents",
    ).execute()


def get_tenant_id(supabase: Client, tenant_slug: str) -> str:
    res = supabase.table("tenants").select("id").eq("slug", tenant_slug).single().execute()
    if not res.data:
        raise RuntimeError(f"Tenant introuvable dans Supabase : {tenant_slug}")
    return res.data["id"]


def get_accounts_map(supabase: Client, tenant_id: str) -> dict[str, str]:
    res = (
        supabase.table("finance_accounts")
        .select("id, name")
        .eq("tenant_id", tenant_id)
        .execute()
    )
    return {row["name"]: row["id"] for row in (res.data or [])}


def get_existing_drive_ids(supabase: Client, tenant_id: str) -> set[str]:
    res = (
        supabase.table("finance_documents")
        .select("drive_file_id")
        .eq("tenant_id", tenant_id)
        .execute()
    )
    return {row["drive_file_id"] for row in (res.data or []) if row.get("drive_file_id")}


def list_drive_invoices(drive_service: Any, folder_id: str) -> list[dict[str, Any]]:
    mime_filter = " or ".join(f"mimeType='{m}'" for m in SUPPORTED_MIME_TYPES)
    query = f"'{folder_id}' in parents and trashed=false and ({mime_filter})"
    files: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        resp = (
            drive_service.files()
            .list(
                q=query,
                fields="nextPageToken, files(id, name, mimeType, webViewLink, createdTime)",
                orderBy="name asc",
                pageToken=page_token,
            )
            .execute()
        )
        files.extend(resp.get("files", []))
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return files


def download_drive_file(drive_service: Any, file_id: str) -> bytes:
    request = drive_service.files().get_media(fileId=file_id)
    buffer = io.BytesIO()
    downloader = MediaIoBaseDownload(buffer, request)
    done = False
    while not done:
        _, done = downloader.next_chunk()
    return buffer.getvalue()


def parse_filename_hint(filename: str) -> dict[str, str | None]:
    stem = Path(filename).stem
    parts = stem.split("-")
    hint_date: str | None = None
    if parts and re.fullmatch(r"\d{8}", parts[0]):
        raw = parts[0]
        hint_date = f"{raw[0:4]}-{raw[4:6]}-{raw[6:8]}"
    supplier = parts[1].strip() if len(parts) > 1 else None
    subject = "-".join(parts[2:]).strip() if len(parts) > 2 else None
    return {"hint_date": hint_date, "supplier": supplier, "subject": subject}


def extract_pdf_text(pdf_bytes: bytes) -> str:
    reader = PdfReader(io.BytesIO(pdf_bytes))
    chunks = [(page.extract_text() or "").strip() for page in reader.pages]
    return "\n".join(c for c in chunks if c).strip()


def render_images_for_vision(
    file_bytes: bytes,
    mime_type: str,
    max_pages: int = 3,
    max_dim: int = 1600,
) -> list[tuple[bytes, str]]:
    if mime_type != "application/pdf":
        filetype = "jpeg" if mime_type == "image/jpeg" else "png"
        try:
            doc = fitz.open(stream=file_bytes, filetype=filetype)
            page = doc[0]
            rect = page.rect
            longest = max(rect.width, rect.height)
            if longest > max_dim:
                scale = max_dim / longest
                pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale))
                return [(pix.tobytes("jpeg", jpg_quality=85), "image/jpeg")]
        except Exception as exc:
            logger.warning("Redimensionnement image ignoré (%s), envoi brut.", exc)
        return [(file_bytes, mime_type)]

    doc = fitz.open(stream=file_bytes, filetype="pdf")
    images: list[tuple[bytes, str]] = []
    for idx in range(min(len(doc), max_pages)):
        pix = doc[idx].get_pixmap(dpi=150)
        images.append((pix.tobytes("png"), "image/png"))
    return images


def load_categories_from_gsheet(spreadsheet: gspread.Spreadsheet) -> list[str]:
    try:
        ws = spreadsheet.worksheet(SHEET_PARAMETRES)
        values = ws.get_all_values()
        cats: list[str] = []
        for row in values:
            if len(row) >= 2 and row[0].strip().startswith("CAT-"):
                val = row[1].strip()
                if val and val not in cats:
                    cats.append(val)
        return cats if len(cats) >= 5 else DEFAULT_CATEGORIES
    except Exception as exc:
        logger.warning("Lecture des catégories dans %s impossible (%s), repli défaut.", SHEET_PARAMETRES, exc)
        return DEFAULT_CATEGORIES


def build_extraction_prompt(filename: str, categories: list[str], text_content: str | None) -> str:
    cats_str = "\n".join(f"- {c}" for c in categories)
    text_block = f"\nTEXTE EXTRAIT DU DOCUMENT :\n{text_content[:12000]}\n" if text_content else ""
    return (
        "Tu es un assistant comptable pour le GFA Campardou (société civile agricole NON assujettie à la TVA).\n"
        f"Nom du fichier Drive (indice uniquement, le document fait foi) : {filename}\n"
        f"{text_block}\n"
        "Extrais les informations comptables au format JSON STRICT (sans markdown ni texte autour) :\n"
        "{\n"
        '  "doc_date": "YYYY-MM-DD",\n'
        '  "sens": "Dépense" ou "Recette",\n'
        '  "tiers": "Nom synthétique du fournisseur ou client",\n'
        '  "libelle": "Description synthétique (mentionner acompte déduit si applicable)",\n'
        '  "categorie": "Une valeur EXACTE de la liste ci-dessous",\n'
        '  "type_depense": "Exploitation" ou "CAPEX",\n'
        '  "montant_ttc": 0.00,\n'
        '  "payment_hints": "Indices de paiement (ex: Amex, carte perso, adresse personnelle, virement CIC)"\n'
        "}\n"
        "Règles impératives :\n"
        "1. Régime non-assujetti TVA : prends toujours le montant NET À PAYER TTC.\n"
        "2. Si un acompte est déjà déduit sur la facture, retourne uniquement le solde net à payer et mentionne l'acompte dans libelle.\n"
        "3. Choisis categorie UNIQUEMENT dans cette liste :\n"
        f"{cats_str}\n"
    )


def parse_json_response(raw: str) -> dict[str, Any]:
    cleaned = raw.strip()
    match = re.search(r"\{.*\}", cleaned, flags=re.DOTALL)
    if not match:
        raise ValueError(f"Réponse IA non JSON : {cleaned[:200]}")
    return json.loads(match.group(0))


def get_available_ollama_models(ollama_base_url: str) -> set[str]:
    try:
        with httpx.Client(timeout=httpx.Timeout(2.0, connect=2.0)) as client:
            resp = client.get(f"{ollama_base_url}/api/tags")
            if resp.status_code != 200:
                return set()
            data = resp.json()
            names: set[str] = set()
            for model in data.get("models", []):
                name = str(model.get("name") or "").strip()
                if name:
                    names.add(name)
                    if name.endswith(":latest"):
                        names.add(name[: -len(":latest")])
            return names
    except Exception:
        return set()


def call_ollama(
    cfg: dict[str, Any],
    prompt: str,
    images: list[tuple[bytes, str]] | None = None,
) -> tuple[dict[str, Any], str]:
    model = cfg["ollama_vision_model"] if images else cfg["ollama_text_model"]
    payload: dict[str, Any] = {
        "model": model,
        "prompt": prompt,
        "stream": False,
        "format": "json",
    }
    if images:
        payload["images"] = [base64.b64encode(img_bytes).decode("ascii") for img_bytes, _ in images]
    with httpx.Client(timeout=httpx.Timeout(90.0, connect=5.0)) as client:
        resp = client.post(f"{cfg['ollama_base_url']}/api/generate", json=payload)
        resp.raise_for_status()
        data = resp.json()
    return parse_json_response(data.get("response", "")), f"ollama:{model}"


def _call_gemini_model(
    api_key: str,
    model_name: str,
    parts: list[dict[str, Any]],
) -> tuple[dict[str, Any], str]:
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{model_name}:generateContent?key={api_key}"
    )
    payload = {
        "contents": [{"parts": parts}],
        "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
    }
    last_exc: Exception | None = None
    with httpx.Client(timeout=httpx.Timeout(90.0, connect=5.0)) as client:
        for attempt in range(3):
            try:
                resp = client.post(url, json=payload)
                if resp.status_code in (429, 503) and attempt < 2:
                    if resp.status_code == 429:
                        if "exceeded your current quota" in resp.text.lower():
                            resp.raise_for_status()
                        retry_after = resp.headers.get("Retry-After", "").strip()
                        delay = int(retry_after) if retry_after.isdigit() else 15 * (attempt + 1)
                    else:
                        delay = 2 ** (attempt + 1)
                    logger.warning(
                        "Gemini (%s) HTTP %s, attente %ds avant nouvelle tentative (%d/3)...",
                        model_name,
                        resp.status_code,
                        delay,
                        attempt + 2,
                    )
                    time.sleep(delay)
                    continue
                resp.raise_for_status()
                data = resp.json()
                break
            except httpx.TimeoutException as exc:
                last_exc = exc
                if attempt < 2:
                    logger.warning("Gemini (%s) timeout, nouvelle tentative (%d/3)...", model_name, attempt + 2)
                    time.sleep(2 ** (attempt + 1))
                    continue
                raise
        else:
            if last_exc:
                raise last_exc
            raise RuntimeError(f"Échec Gemini ({model_name}) après 3 tentatives.")
    text = data["candidates"][0]["content"]["parts"][0]["text"]
    return parse_json_response(text), f"gemini:{model_name}"


def call_gemini(
    cfg: dict[str, Any],
    prompt: str,
    images: list[tuple[bytes, str]] | None = None,
) -> tuple[dict[str, Any], str]:
    if not cfg["gemini_api_key"]:
        raise RuntimeError("GEMINI_API_KEY absent pour le repli IA.")
    parts: list[dict[str, Any]] = [{"text": prompt}]
    for img_bytes, img_mime in images or []:
        parts.append(
            {
                "inline_data": {
                    "mime_type": img_mime,
                    "data": base64.b64encode(img_bytes).decode("ascii"),
                }
            }
        )
    primary = cfg["gemini_model"]
    fallback = cfg.get("gemini_fallback_model", "")
    try:
        return _call_gemini_model(cfg["gemini_api_key"], primary, parts)
    except httpx.HTTPStatusError as exc:
        if fallback and fallback != primary and exc.response.status_code in (404, 429, 503):
            logger.warning("Gemini %s indisponible (HTTP %s), bascule sur %s.", primary, exc.response.status_code, fallback)
            return _call_gemini_model(cfg["gemini_api_key"], fallback, parts)
        raise


def resolve_payment_account(
    payment_hints: str,
    text_content: str,
    cca_rules: dict[str, str],
) -> str:
    haystack = f"{payment_hints} {text_content}".lower()
    for keyword, account_name in cca_rules.items():
        if keyword in haystack:
            return account_name
    return "CIC - Compte Courant GFA"


def analyze_invoice(
    cfg: dict[str, Any],
    file_meta: dict[str, Any],
    file_bytes: bytes,
    categories: list[str],
    ollama_models: set[str] | None = None,
) -> ExtractedInvoice:
    mime_type = file_meta["mimeType"]
    filename = file_meta["name"]
    text_content = extract_pdf_text(file_bytes) if mime_type == "application/pdf" else ""
    use_vision = len(text_content) < MIN_TEXT_LEN_FOR_TEXT_MODE
    images = render_images_for_vision(file_bytes, mime_type) if use_vision else None
    prompt = build_extraction_prompt(filename, categories, None if use_vision else text_content)

    models = ollama_models or set()
    target_ollama_model = cfg["ollama_vision_model"] if use_vision else cfg["ollama_text_model"]
    if use_vision:
        # Traitement complexe (OCR / Vision) : Gemini en priorité, repli Ollama Vision si disponible
        try:
            parsed, provider = call_gemini(cfg, prompt, images=images)
        except Exception as gemini_err:
            if target_ollama_model in models:
                logger.warning(
                    "Gemini Vision indisponible (%s), bascule sur Ollama (%s).",
                    gemini_err,
                    target_ollama_model,
                )
                parsed, provider = call_ollama(cfg, prompt, images=images)
            else:
                raise
    elif target_ollama_model in models:
        # Traitement simple (PDF texte) : Ollama en priorité, repli Gemini si timeout/erreur
        try:
            parsed, provider = call_ollama(cfg, prompt, images=images)
        except Exception as ollama_err:
            logger.warning("Ollama indisponible/échec (%s), bascule sur Gemini Flash.", ollama_err)
            parsed, provider = call_gemini(cfg, prompt, images=images)
    else:
        parsed, provider = call_gemini(cfg, prompt, images=images)

    anomalies: list[str] = []
    hint = parse_filename_hint(filename)
    doc_date = str(parsed.get("doc_date") or hint["hint_date"] or date.today().isoformat())
    if hint["hint_date"] and doc_date != hint["hint_date"]:
        anomalies.append(f"Écart date nom fichier ({hint['hint_date']}) vs PDF ({doc_date})")

    montant_ttc = round(float(parsed.get("montant_ttc") or 0.0), 2)
    if montant_ttc <= 0:
        anomalies.append("Montant TTC nul ou illisible")
    if montant_ttc > SEUIL_GERANCE_EUR:
        anomalies.append(f"Seuil gérance dépassé (> {SEUIL_GERANCE_EUR:.0f} €)")

    categorie = str(parsed.get("categorie") or categories[-1])
    if categorie not in categories:
        categorie = categories[-1]

    type_depense = "CAPEX" if str(parsed.get("type_depense", "")).upper() == "CAPEX" else "Exploitation"
    sens = "Recette" if str(parsed.get("sens", "")).lower().startswith("rec") else "Dépense"
    compte_paiement = resolve_payment_account(
        str(parsed.get("payment_hints") or ""),
        text_content,
        cfg["cca_rules"],
    )

    return ExtractedInvoice(
        doc_date=doc_date,
        sens=sens,
        tiers=str(parsed.get("tiers") or hint["supplier"] or "Inconnu").strip(),
        libelle=str(parsed.get("libelle") or hint["subject"] or filename).strip(),
        categorie=categorie,
        type_depense=type_depense,
        montant_ttc=montant_ttc,
        compte_paiement=compte_paiement,
        ai_provider=provider,
        anomalies=anomalies,
    )


def compute_next_id_piece(
    year: str,
    journal_rows: list[list[str]],
    supabase_ids: list[str],
) -> str:
    prefix = f"GFA-{year}-"
    max_seq = 0
    for row in journal_rows:
        if row and row[0].startswith(prefix):
            suffix = row[0][len(prefix) :]
            if suffix.isdigit():
                max_seq = max(max_seq, int(suffix))
    for doc_id in supabase_ids:
        if doc_id.startswith(prefix):
            suffix = doc_id[len(prefix) :]
            if suffix.isdigit():
                max_seq = max(max_seq, int(suffix))
    return f"{prefix}{max_seq + 1:03d}"


def insert_into_journal_gsheet(
    ws: gspread.Worksheet,
    id_piece: str,
    inv: ExtractedInvoice,
    drive_url: str,
) -> int:
    all_values = ws.get_all_values()
    if not all_values:
        raise RuntimeError(f"Onglet {SHEET_JOURNAL} vide.")

    header_idx: int | None = None
    headers: list[str] = []
    for idx, row in enumerate(all_values, start=1):
        cleaned = [h.strip() for h in row]
        if "ID_Piece" in cleaned and "Date_Piece" in cleaned:
            header_idx = idx
            headers = cleaned
            break
    if header_idx is None:
        raise RuntimeError(f"Ligne d'en-tête introuvable dans {SHEET_JOURNAL}.")

    total_row_idx: int | None = None
    for idx, row in enumerate(all_values[header_idx:], start=header_idx + 1):
        if any(cell.strip().upper() == "TOTAL" for cell in row[:3]):
            total_row_idx = idx
            break

    account_code = ACCOUNT_NAME_TO_CODE.get(inv.compte_paiement, inv.compte_paiement)
    gsheet_expense_type = "Immobilisation (CAPEX)" if inv.type_depense == "CAPEX" else inv.type_depense

    row_by_col = {
        "ID_Piece": id_piece,
        "Date_Piece": inv.doc_date,
        "Sens": inv.sens,
        "Tiers": inv.tiers,
        "Libellé": inv.libelle,
        "Libelle": inv.libelle,
        "Categorie": inv.categorie,
        "Catégorie": inv.categorie,
        "Type_Depense": gsheet_expense_type,
        "Montant_TTC": inv.montant_ttc,
        "Paye_Par_Ou_Encaisse_Sur": account_code,
        "Compte_Paiement": inv.compte_paiement,
        "Statut_Validation": "À valider (IA)",
        "Lien_Justificatif_Drive": drive_url,
    }

    # Laisser None sur les colonnes calculées par ARRAYFORMULA (Exercice, Alerte_Seuil, Statut_Pointage)
    new_row = [row_by_col.get(h, None) for h in headers]

    if total_row_idx is not None:
        ws.insert_row(["" if v is None else v for v in new_row], index=total_row_idx, value_input_option="USER_ENTERED")
        return total_row_idx

    last_non_empty = header_idx
    for idx, row in enumerate(all_values[header_idx:], start=header_idx + 1):
        if any(cell.strip() for cell in row):
            last_non_empty = idx
    target_row = last_non_empty + 1
    if target_row > ws.row_count:
        ws.add_rows(target_row - ws.row_count)
    ws.update(range_name=f"A{target_row}", values=[new_row], value_input_option="USER_ENTERED")
    return target_row


def ensure_job_run(supabase: Client, job_run_id: str | None, dry_run: bool) -> str | None:
    if job_run_id or dry_run:
        return job_run_id
    try:
        res = (
            supabase.table("job_runs")
            .insert(
                {
                    "workflow_slug": "mycampardou-compta-ingest",
                    "status": "running",
                    "input_payload": {"source": "cli-runner"},
                    "started_at": datetime.now(timezone.utc).isoformat(),
                }
            )
            .execute()
        )
        if res.data:
            return res.data[0]["id"]
    except Exception as exc:
        logger.warning("Impossible de créer l'entrée job_runs : %s", exc)
    return None


def update_job_run(
    supabase: Client,
    job_run_id: str | None,
    status: str,
    output_result: dict[str, Any] | None = None,
    error_message: str | None = None,
) -> None:
    if not job_run_id:
        return
    payload: dict[str, Any] = {"status": status}
    now_iso = datetime.now(timezone.utc).isoformat()
    if status == "running":
        payload["started_at"] = now_iso
    if status in ("success", "error"):
        payload["finished_at"] = now_iso
    if output_result is not None:
        payload["output_result"] = output_result
    if error_message is not None:
        payload["error_message"] = error_message
    supabase.table("job_runs").update(payload).eq("id", job_run_id).execute()


def run_ingest(
    dry_run: bool = False,
    job_run_id: str | None = None,
    record_job_run: bool = True,
) -> dict[str, Any]:
    cfg = load_config()
    supabase = create_client(cfg["supabase_url"], cfg["supabase_key"])
    if record_job_run:
        if job_run_id:
            update_job_run(supabase, job_run_id, "running")
        else:
            job_run_id = ensure_job_run(supabase, job_run_id, dry_run)
    else:
        job_run_id = None

    try:
        tenant_id = get_tenant_id(supabase, cfg["tenant_slug"])
        accounts_map = get_accounts_map(supabase, tenant_id)
        existing_drive_ids = get_existing_drive_ids(supabase, tenant_id)

        drive_service, gs_client = build_google_clients(cfg["gcp_sa_file"])
        spreadsheet = gs_client.open_by_key(cfg["gsheet_id"])
        categories = load_categories_from_gsheet(spreadsheet)
        journal_ws = spreadsheet.worksheet(SHEET_JOURNAL)
        journal_rows = journal_ws.get_all_values()

        existing_sb_ids = [
            r["id_piece"]
            for r in (
                supabase.table("finance_documents")
                .select("id_piece")
                .eq("tenant_id", tenant_id)
                .execute()
                .data
                or []
            )
        ]

        inbox_folder_id = cfg["drive_a_traiter_folder_id"] or find_subfolder(
            drive_service,
            cfg["drive_folder_id"],
            ["_A Traiter", "_A traiter"],
        )
        if not inbox_folder_id:
            raise RuntimeError(
                "Sous-dossier '_A Traiter' introuvable et GFA_DRIVE_A_TRAITER_FOLDER_ID non défini."
            )

        drive_files = list_drive_invoices(drive_service, inbox_folder_id)
        pending_files = [f for f in drive_files if f["id"] not in existing_drive_ids]
        already_ingested_files = [f for f in drive_files if f["id"] in existing_drive_ids]
        logger.info(
            "%d fichier(s) dans '_A Traiter' (%d nouveau(x), %d déjà ingéré(s)).",
            len(drive_files),
            len(pending_files),
            len(already_ingested_files),
        )

        moved_existing: list[dict[str, str]] = []
        for file_meta in already_ingested_files:
            sb_doc = (
                supabase.table("finance_documents")
                .select("doc_date, drive_file_name")
                .eq("tenant_id", tenant_id)
                .eq("drive_file_id", file_meta["id"])
                .limit(1)
                .execute()
                .data
            )
            doc_date = (sb_doc[0].get("doc_date") if sb_doc else None) or date.today().isoformat()
            fy_name = f"FY{doc_date[2:4]}"
            final_name = (sb_doc[0].get("drive_file_name") if sb_doc else None) or file_meta["name"]
            if not dry_run:
                fy_folder_id = get_or_create_subfolder(drive_service, cfg["drive_folder_id"], fy_name)
                move_and_rename_drive_file(
                    drive_service,
                    file_meta["id"],
                    inbox_folder_id,
                    fy_folder_id,
                    final_name,
                    file_meta["name"],
                )
            moved_existing.append({"file": final_name, "target_folder": fy_name})

        processed: list[dict[str, Any]] = []
        anomalies_report: list[dict[str, Any]] = []
        errors_report: list[dict[str, str]] = []

        ollama_models = get_available_ollama_models(cfg["ollama_base_url"]) if pending_files else set()
        if pending_files:
            logger.info("Modèles Ollama disponibles : %s", sorted(ollama_models) if ollama_models else "aucun (Gemini direct)")

        for idx, file_meta in enumerate(pending_files):
            try:
                if idx > 0:
                    time.sleep(2)
                file_bytes = download_drive_file(drive_service, file_meta["id"])
                inv = analyze_invoice(
                    cfg,
                    file_meta,
                    file_bytes,
                    categories,
                    ollama_models=ollama_models,
                )
                year = inv.doc_date[:4]
                fy_name = f"FY{inv.doc_date[2:4]}"
                final_name = normalize_invoice_filename(
                    file_meta["name"],
                    inv.doc_date,
                    inv.tiers,
                    inv.libelle,
                )
                id_piece = compute_next_id_piece(year, journal_rows, existing_sb_ids)
                existing_sb_ids.append(id_piece)
                drive_url = file_meta.get("webViewLink") or f"https://drive.google.com/file/d/{file_meta['id']}/view"

                row_idx: int | None = None
                if not dry_run:
                    row_idx = insert_into_journal_gsheet(journal_ws, id_piece, inv, drive_url)
                    journal_rows = journal_ws.get_all_values()
                    supabase.table("finance_documents").insert(
                        {
                            "tenant_id": tenant_id,
                            "drive_file_id": file_meta["id"],
                            "drive_file_name": final_name,
                            "drive_url": drive_url,
                            "id_piece": id_piece,
                            "doc_date": inv.doc_date,
                            "sens": inv.sens,
                            "tiers": inv.tiers,
                            "label": inv.libelle,
                            "category": inv.categorie,
                            "expense_type": inv.type_depense,
                            "amount_ttc": inv.montant_ttc,
                            "account_id": accounts_map.get(inv.compte_paiement),
                            "payment_account_label": inv.compte_paiement,
                            "validation_status": "À valider (IA)",
                            "ai_provider": inv.ai_provider,
                            "anomalies": inv.anomalies,
                            "gsheet_row_index": row_idx,
                        }
                    ).execute()
                    fy_folder_id = get_or_create_subfolder(drive_service, cfg["drive_folder_id"], fy_name)
                    move_and_rename_drive_file(
                        drive_service,
                        file_meta["id"],
                        inbox_folder_id,
                        fy_folder_id,
                        final_name,
                        file_meta["name"],
                    )

                item_summary = {
                    "id_piece": id_piece,
                    "original_file": file_meta["name"],
                    "file": final_name,
                    "drive_url": drive_url,
                    "target_folder": fy_name,
                    "doc_date": inv.doc_date,
                    "tiers": inv.tiers,
                    "libelle": inv.libelle,
                    "montant_ttc": inv.montant_ttc,
                    "compte": inv.compte_paiement,
                    "ai_provider": inv.ai_provider,
                    "anomalies": inv.anomalies,
                    "gsheet_row_index": row_idx,
                }
                processed.append(item_summary)
                if inv.anomalies:
                    anomalies_report.append(item_summary)
            except Exception as file_err:
                logger.exception("Erreur traitement fichier %s", file_meta.get("name"))
                errors_report.append({"file": file_meta.get("name", file_meta["id"]), "error": str(file_err)})

        if errors_report and not processed:
            first_err = errors_report[0]
            raise RuntimeError(f"Échec sur {len(errors_report)} fichier(s) ({first_err['file']}: {first_err['error']})")

        summary = {
            "dry_run": dry_run,
            "gsheet_url": f"https://docs.google.com/spreadsheets/d/{cfg['gsheet_id']}/edit#gid={journal_ws.id}",
            "total_drive_files": len(drive_files),
            "already_ingested_count": len(already_ingested_files),
            "ingested_count": len(processed),
            "anomalies_count": len(anomalies_report),
            "errors_count": len(errors_report),
            "drive_files": [f["name"] for f in drive_files],
            "moved_existing": moved_existing,
            "processed": processed,
            "errors": errors_report,
        }
        update_job_run(supabase, job_run_id, "success", output_result=summary)
        return summary
    except Exception as exc:
        logger.exception("Échec ingestion MyCampardou")
        update_job_run(supabase, job_run_id, "error", error_message=str(exc))
        raise


def run(
    payload: dict[str, Any] | None = None,
    tenant_id: str | None = None,
    on_progress: Any = None,
) -> dict[str, Any]:
    """Point d'entrée compatible JRL-Worker."""
    data = payload or {}
    dry_run = bool(data.get("dry_run", False))
    return run_ingest(dry_run=dry_run, job_run_id=None, record_job_run=False)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestion automatisée des factures MyCampardou")
    parser.add_argument("--dry-run", action="store_true", help="Analyse sans écriture GSheet/Supabase")
    parser.add_argument("--job-run-id", default=None, help="UUID job_runs Supabase à mettre à jour")
    parser.add_argument("--no-job-run", action="store_true", help="Ne pas créer/mettre à jour job_runs")
    args = parser.parse_args()

    result = run_ingest(
        dry_run=args.dry_run,
        job_run_id=args.job_run_id,
        record_job_run=not args.no_job_run,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
