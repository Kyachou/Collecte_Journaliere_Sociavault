"""
Fusionne les fichiers des morceaux parallèles (raw_shard0.json, raw_shard1.json, ...) en UN SEUL fichier
data/sociavault_raw<date>.json, puis écrit data/progression.json pour que drive_upload.py envoie ce fichier.

Usage : python merge_shards.py <dossier_des_morceaux> <nombre_de_morceaux_attendus>
"""
import os, sys, json, glob
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(BASE, "data")
src = sys.argv[1] if len(sys.argv) > 1 else os.path.join(DATA, "shards_in")
expected = int(sys.argv[2]) if len(sys.argv) > 2 else 0

files = sorted(glob.glob(os.path.join(src, "**", "raw_shard*.json"), recursive=True))
print(f"{len(files)} fichier(s) de morceaux trouvé(s) sur {expected or '?'} attendu(s)")

merged, index = [], {}
for f in files:
    with open(f, "r", encoding="utf-8") as fh:
        part = json.load(fh)
    n_posts = 0
    for t in part:
        key = (t.get("target_name"), t.get("platform"))
        if key in index:            # même cible dans deux morceaux (cas du pending) : on réunit les posts
            index[key]["posts_collectes"].extend(t.get("posts_collectes", []))
        else:
            index[key] = t
            merged.append(t)
        n_posts += len(t.get("posts_collectes", []))
    print(f"  + {os.path.basename(f)} : {len(part)} cible(s), {n_posts} post(s)")

if not files:
    sys.exit("Aucun morceau à fusionner : rien n'a été collecté ou les artefacts manquent.")

name = f"sociavault_raw{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.json"
os.makedirs(DATA, exist_ok=True)
with open(os.path.join(DATA, name), "w", encoding="utf-8") as f:
    json.dump(merged, f, ensure_ascii=False, indent=2)

posts = [p for t in merged for p in t.get("posts_collectes", [])]
com = sum(p.get("comments_count", 0) for p in posts)
rep = sum(len(c.get("replies") or []) for p in posts for c in p.get("comments", []))
complete = bool(expected) and len(files) == expected
with open(os.path.join(DATA, "progression.json"), "w", encoding="utf-8") as f:
    json.dump({"started_at": datetime.now(timezone.utc).isoformat(), "output_file": name,
               "complete": complete, "mode": "morceaux", "morceaux_recus": len(files),
               "morceaux_attendus": expected}, f, ensure_ascii=False, indent=1)
print(f"\nFichier unique : {name}")
print(f"{len(merged)} cible(s) | {len(posts)} post(s) | {com} commentaires + {rep} réponses = {com + rep}")
if expected and len(files) < expected:
    print(f"ATTENTION : {expected - len(files)} morceau(x) manquant(s) (job échoué ?)")