import os
import glob
import json
from datetime import datetime
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

SCOPES = ["https://www.googleapis.com/auth/drive.file"]

GOOGLE_DRIVE_FOLDER_ID = os.environ.get("GOOGLE_DRIVE_FOLDER_ID")
GOOGLE_OAUTH_CLIENT_ID = os.environ.get("GOOGLE_OAUTH_CLIENT_ID")
GOOGLE_OAUTH_CLIENT_SECRET = os.environ.get("GOOGLE_OAUTH_CLIENT_SECRET")
GOOGLE_OAUTH_REFRESH_TOKEN = os.environ.get("GOOGLE_OAUTH_REFRESH_TOKEN")

REQUIRED_VARS = {
    "GOOGLE_DRIVE_FOLDER_ID": GOOGLE_DRIVE_FOLDER_ID,
    "GOOGLE_OAUTH_CLIENT_ID": GOOGLE_OAUTH_CLIENT_ID,
    "GOOGLE_OAUTH_CLIENT_SECRET": GOOGLE_OAUTH_CLIENT_SECRET,
    "GOOGLE_OAUTH_REFRESH_TOKEN": GOOGLE_OAUTH_REFRESH_TOKEN,
}

for name, value in REQUIRED_VARS.items():
    if not value:
        raise RuntimeError(f"❌ {name} n'est pas défini.")


def get_drive_service():
    """
    Construit le client Drive à partir des identifiants OAuth du compte
    .org dédié (ex: automation-sociavault@polaris-asso.org, ou celui
    utilisé temporairement).

    Le refresh_token a été généré UNE SEULE FOIS en local via
    generate_refresh_token.py, avec l'app OAuth configurée en mode
    "Internal" (donc sans expiration côté Google Workspace).

    google-auth rafraîchit automatiquement le token d'accès à partir
    du refresh_token à chaque appel, pas besoin de le faire à la main.
    """
    credentials = Credentials(
        token=None,
        refresh_token=GOOGLE_OAUTH_REFRESH_TOKEN,
        client_id=GOOGLE_OAUTH_CLIENT_ID,
        client_secret=GOOGLE_OAUTH_CLIENT_SECRET,
        token_uri="https://oauth2.googleapis.com/token",
        scopes=SCOPES,
    )
    return build("drive", "v3", credentials=credentials)


def find_latest_corpus_file(pattern_name):
    """
    Trouve le fichier corpus à envoyer sur Drive.

    1) Pour le corpus principal (sociavault_raw*.json) : on prend EXACTEMENT le fichier
       de la collecte en cours, indiqué par data/progression.json ("output_file").
       (Un tri par date de modification n'est pas fiable : après un git checkout, tous
       les fichiers ont la même date, et le motif sociavault_raw*.json attrape aussi
       les vieux sociavault_raw_complet_*.json et sociavault_raw_international*.json.)
    2) Sinon : on se limite aux fichiers dont le nom est "<préfixe>AAAA-MM-JJ_HH-MM-SS.json"
       et on prend le plus récent PAR LE NOM (la date est dans le nom).
    """
    import re
    if pattern_name == "sociavault_raw*.json":
        try:
            with open(os.path.join(DATA_DIR, "progression.json"), "r", encoding="utf-8") as f:
                out = json.load(f).get("output_file")
            if out and os.path.exists(os.path.join(DATA_DIR, out)):
                return os.path.join(DATA_DIR, out)
        except Exception:
            pass
    prefix = pattern_name.split("*")[0]
    rx = re.compile(re.escape(prefix) + r"\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}\.json$")
    files = [f for f in glob.glob(os.path.join(DATA_DIR, pattern_name)) if rx.search(os.path.basename(f))]
    if not files:
        return None
    files.sort(key=os.path.basename)
    return files[-1]


def merge_corpus_files(filepaths):
    """
    Fusionne plusieurs fichiers corpus (chacun une liste de 'target' au
    format {target_name, platform, target_url, country_code,
    posts_collectes: [...]}) en une seule liste, et l'écrit dans un
    nouveau fichier horodaté sociavault_raw_complet_{date}.json.

    Ne modifie ni ne supprime les fichiers sources : ils restent
    disponibles individuellement dans data/ si besoin de les inspecter
    separement.
    """
    merged = []
    for path in filepaths:
        with open(path, "r", encoding="utf-8") as f:
            content = json.load(f)
        if not isinstance(content, list):
            print(f"⚠️  {path} n'est pas une liste, ignoré dans la fusion.")
            continue
        merged.extend(content)
        print(f"   + {len(content)} cible(s) ajoutée(s) depuis {os.path.basename(path)}")

    merged_filename = f"sociavault_raw_complet_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.json"
    merged_path = os.path.join(DATA_DIR, merged_filename)
    with open(merged_path, "w", encoding="utf-8") as f:
        json.dump(merged, f, ensure_ascii=False, indent=2)

    total_comments = sum(
        p.get("comments_count", 0) for t in merged for p in t.get("posts_collectes", [])
    )
    print(f"📦 Fusion : {len(merged)} cible(s) au total, {total_comments} commentaire(s), écrit dans {merged_path}")
    return merged_path


def upload_file_to_drive(filepath, folder_id):
    service = get_drive_service()

    filename = os.path.basename(filepath)

    file_metadata = {
        "name": filename,
        "parents": [folder_id]
    }

    media = MediaFileUpload(filepath, mimetype="application/json", resumable=True)

    uploaded = service.files().create(
        body=file_metadata,
        media_body=media,
        fields="id, name, webViewLink"
    ).execute()

    print(f"✅ Fichier uploadé : {uploaded.get('name')}")
    print(f"   ID Drive : {uploaded.get('id')}")
    print(f"   Lien : {uploaded.get('webViewLink')}")

    return uploaded


def main():
    sources = [
        ("sociavault_raw*.json", "corpus SociaVault (cibles propres)"),
        ("sociavault_medias_internationaux_raw*.json", "corpus médias internationaux"),
    ]

    found_files = []
    for pattern, label in sources:
        latest_file = find_latest_corpus_file(pattern)
        if not latest_file:
            print(f"⚠️  Aucun fichier trouvé pour {label} (motif {pattern}), on passe.")
            continue
        print(f"📄 Fichier trouvé ({label}) : {latest_file}")
        found_files.append((latest_file, label))

    if not found_files:
        raise RuntimeError(f"❌ Aucun fichier corpus trouvé dans {DATA_DIR}")

    # Fusion temporairement desactivee : elle produisait des entrees vides/
    # incoherentes cote corpus domestique, encore en cours d'investigation.
    # En attendant, on uploade chaque fichier separement vers Drive, tel quel.
    print(f"ℹ️  Fusion desactivee pour l'instant -- upload separe de {len(found_files)} fichier(s).")
    for filepath, label in found_files:
        print(f"⬆️  Upload ({label}) : {os.path.basename(filepath)}")
        upload_file_to_drive(filepath, GOOGLE_DRIVE_FOLDER_ID)


if __name__ == "__main__":
    main()