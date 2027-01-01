import re
import os
import json
import time
import yaml
import requests
from datetime import datetime, timedelta, timezone

# CONFIGURATION
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
YAML_PATH = os.path.join(BASE_DIR, "targets.yaml")
DATA_DIR = os.path.join(BASE_DIR, "data")
PENDING_FILE = os.path.join(DATA_DIR, "pending_posts.json")
OUTPUT_JSON = os.path.join(
    DATA_DIR,
    f"sociavault_raw{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.json"
)  # sera remplacé dans main() par le fichier de la collecte en cours (le même pour tous les jobs enchaînés)
PROGRESS_FILE = os.path.join(DATA_DIR, "progression.json")   # où en est la collecte en cours
SEEN_FILE = os.path.join(DATA_DIR, "posts_vus.json")         # posts déjà traités (anti-doublons)
RESUME_MAX_AGE_HOURS = 20   # une collecte non terminée est reprise si elle a démarré il y a moins de 20 h
SHARD_COUNT = int(os.environ.get("SHARD_COUNT", "0") or 0)    # >0 : mode "morceaux en parallèle"
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "0") or 0)    # numéro de ce morceau (0 .. SHARD_COUNT-1)
SHARD_MODE = SHARD_COUNT > 0
SHARD_DIR = os.path.join(DATA_DIR, "shards")
SEEN_KEEP_DAYS = 3          # on oublie les posts vus il y a plus de 3 jours (ils sont de toute façon > 24 h)

SOCIAVAULT_API_KEY = os.environ.get("SOCIAVAULT_API_KEY")

if not SOCIAVAULT_API_KEY:
    raise RuntimeError(
        " La variable d'environnement SOCIAVAULT_API_KEY n'est pas définie."
    )


BASE_URL = "https://api.sociavault.com/v1"

HEADERS = {
    "X-API-Key": SOCIAVAULT_API_KEY,
    "Content-Type": "application/json"
}

# PARAMÈTRES DU WORKFLOW
WINDOW_HOURS = 24
RECHECK_DELAY_HOURS = 72
MAX_FACEBOOK_PAGES = 200
MAX_OLD_CONSECUTIVE = 1
REPLIES_MIN_COUNT = 5  # réponses récupérées seulement si le commentaire en a >= 5
MAX_TWITTER_TWEET_PAGES = 30
MAX_TWITTER_OLD_CONSECUTIVE = 5  # tolère un tweet épinglé ancien en tête de timeline
MAX_TWITTER_REPLIES_PAGES = 100
TWITTER_REPLIES_MIN_COUNT = 3
MAX_TIKTOK_VIDEO_PAGES = 10
MAX_TIKTOK_OLD_CONSECUTIVE = 2   # stop dès 2 vidéos de plus de 24h d'affilée (les épinglées anciennes ne comptent pas)
MAX_TIKTOK_COMMENT_PAGES = 200
MAX_TIKTOK_REPLY_PAGES = 50
TIKTOK_COMMENTS_MIN_COUNT = 3    # on ne va chercher les commentaires que si la vidéo en annonce >= 3
REQUEST_TIMEOUT = 30
SLEEP_BETWEEN_REQUESTS = 1
RATE_LIMIT_BACKOFF_SECONDS = [5, 10, 15]

# --- Pagination des commentaires : on veut TOUT récupérer ---
# Ces valeurs ne sont plus des limites de collecte mais de simples garde-fous
# contre une vraie boucle infinie (1000 pages ≈ 10 000 commentaires par post).
# Le vrai frein est le watchdog de durée ci-dessous, vérifié à CHAQUE page.
MAX_FACEBOOK_COMMENT_PAGES = 1000
MAX_REPLY_PAGES = 100

# --- Watchdog de durée globale ---
# IMPORTANT : cette valeur doit rester INFÉRIEURE au "timeout-minutes" du step
# correspondant dans cron_collecte.yml (335 min pour ce script), sinon GitHub
# tue le process de force avant que le watchdog n'ait pu s'arrêter proprement.
# (anciennement RUN_TIME_BUDGET_HOURS = 5.33, trop élevé par rapport au timeout YAML)
RUN_TIME_BUDGET_HOURS = 320 / 60  # 5h20 (320 min) PAR JOB (timeout-minutes du step = 335 dans le yml)
MAX_RUNTIME_SECONDS = RUN_TIME_BUDGET_HOURS * 3600

# --- NOUVEAU : seuil de faible engagement pour le nettoyage du pending ---
PENDING_LOW_ENGAGEMENT_THRESHOLD = 5

# --- NOUVEAU : seuil pour aller directement au raw JSON sans passer par le pending ---
INITIAL_DIRECT_THRESHOLD = 10
# Seuils propres à X (les comptes de médias reçoivent peu de réponses)
TWITTER_DIRECT_THRESHOLD = 5        # > 5 réponses à la capture -> direct dans le raw JSON
TWITTER_PENDING_KEEP_THRESHOLD = 2  # > 2 réponses à la revérification -> gardé (recheck_ok)


def direct_threshold(platform):
    return TWITTER_DIRECT_THRESHOLD if platform in ("twitter", "x") else INITIAL_DIRECT_THRESHOLD


def keep_threshold(platform):
    return TWITTER_PENDING_KEEP_THRESHOLD if platform in ("twitter", "x") else PENDING_LOW_ENGAGEMENT_THRESHOLD

SCRIPT_START = time.time()


def runtime_budget_exceeded():
    return (time.time() - SCRIPT_START) > MAX_RUNTIME_SECONDS


def api_get(endpoint, params=None, timeout=None):
    if timeout is None:
        timeout = REQUEST_TIMEOUT

    max_attempts = len(RATE_LIMIT_BACKOFF_SECONDS) + 1

    for attempt in range(1, max_attempts + 1):
        try:
            res = requests.get(endpoint, headers=HEADERS, params=params, timeout=timeout)
        except requests.RequestException as e:
            print(f"       Erreur réseau : {e}")
            return None

        if res.status_code != 429:
            return res

        if attempt <= len(RATE_LIMIT_BACKOFF_SECONDS):
            delay = RATE_LIMIT_BACKOFF_SECONDS[attempt - 1]
            print(f"       429 Too Many Requests — nouvelle tentative dans {delay}s "
                  f"(essai {attempt}/{max_attempts})")
            time.sleep(delay)
        else:
            print(f"       429 persistant après {max_attempts} tentatives — abandon de cet appel.")
            return res

    return res


def now_utc():
    return datetime.now(timezone.utc)


def cutoff_24h():
    return now_utc() - timedelta(hours=WINDOW_HOURS)


def parse_datetime(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value, tz=timezone.utc)
        except Exception:
            return None
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value:
        return None
    try:
        normalized = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        pass
    formats = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"]
    for fmt in formats:
        try:
            return datetime.strptime(value, fmt).replace(tzinfo=timezone.utc)
        except Exception:
            pass
    return None


def get_post_date(post):
    creation_time = post.get("creation_time")
    if creation_time:
        dt = parse_datetime(creation_time)
        if dt:
            return dt
    publish_time = post.get("publishTime")
    if publish_time:
        dt = parse_datetime(publish_time)
        if dt:
            return dt
    return None


def get_post_id(post):
    return str(post.get("id") or "").strip()


def get_post_url(post):
    return post.get("url") or post.get("permalink") or post.get("post_url")


def load_targets(yaml_file):
    if not os.path.exists(yaml_file):
        return []
    with open(yaml_file, "r", encoding="utf-8") as f:
        content = yaml.safe_load(f) or {}
    return content.get("targets", [])


def load_pending():
    if not os.path.exists(PENDING_FILE):
        return []
    try:
        with open(PENDING_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception as e:
        print(f" Impossible de lire pending_posts.json : {e}")
        return []


def save_pending(pending):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(PENDING_FILE, "w", encoding="utf-8") as f:
        json.dump(pending, f, ensure_ascii=False, indent=2)


def save_corpus(corpus):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(corpus, f, ensure_ascii=False, indent=2)


SEEN_POSTS = {}   # {"facebook:123": "2026-12-01T21:00:00+00:00"}


def seen_key(platform, post):
    pid = get_post_id(post) or get_post_url(post) or ""
    return f"{'twitter' if platform == 'x' else platform}:{pid}"


def load_seen():
    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}
    limit = now_utc() - timedelta(days=SEEN_KEEP_DAYS)
    out = {}
    for k, v in (data.items() if isinstance(data, dict) else []):
        dt = parse_datetime(v)
        if dt and dt >= limit:
            out[k] = v
    return out


def save_seen():
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(SEEN_POSTS, f, ensure_ascii=False, indent=1)


def load_progress():
    try:
        with open(PROGRESS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def save_progress(progress):
    os.makedirs(DATA_DIR, exist_ok=True)
    if SHARD_MODE:
        progress["shard_count"] = SHARD_COUNT   # repère : répartition dans laquelle cet état a été écrit
    with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
        json.dump(progress, f, ensure_ascii=False, indent=1)


def target_id(target):
    return f"{str(target.get('platform', '')).lower()}|{target.get('name', '')}|{target.get('url') or ''}"


def pending_key(item):
    post = item.get("post", item)
    post_id = get_post_id(post)
    if post_id:
        return post_id
    return item.get("post_url") or post.get("url") or post.get("permalink")


def add_to_pending(pending, post, target_name, platform, target_url, country_code):
    post_id = get_post_id(post)
    post["_target_url"] = target_url
    item = {
        "post": post,
        "post_id": post_id,
        "post_url": get_post_url(post),
        "target_name": target_name,
        "target_url": target_url,
        "platform": platform,
        "country_code": country_code,
        "added_at": now_utc().isoformat()
    }
    new_key = pending_key(item)
    for existing in pending:
        if pending_key(existing) == new_key:
            return False
    pending.append(item)
    print(f"       Ajout pending : {post_id or get_post_url(post)}")
    return True


def remove_from_pending(pending, key):
    new_pending = [item for item in pending if pending_key(item) != key]
    removed = len(new_pending) != len(pending)
    pending[:] = new_pending
    return removed


def extract_posts_from_response(response):
    data = response.get("data", {})
    posts_data = data.get("posts", {})
    if isinstance(posts_data, dict):
        return list(posts_data.values())
    if isinstance(posts_data, list):
        return posts_data
    return []


def get_facebook_recent_posts(page_url):
    endpoint = f"{BASE_URL}/scrape/facebook/profile/posts"
    max_old = MAX_OLD_CONSECUTIVE
    recent_posts = []
    cursor = None
    page_num = 1
    old_consecutive = 0
    seen_ids = set()
    cutoff = cutoff_24h()

    print(f"    Recherche des posts depuis {cutoff.isoformat()}")

    while page_num <= MAX_FACEBOOK_PAGES:
        if runtime_budget_exceeded():
            print("    Budget de temps atteint — arrêt de la recherche de posts.")
            break
        params = {"url": page_url}
        if cursor:
            params["cursor"] = cursor
        try:
            print(f"    Scraping Facebook (page {page_num})...")
            res = api_get(endpoint, params=params, timeout=REQUEST_TIMEOUT)
            if res is None:
                break
            print(f"   ↳ HTTP {res.status_code}")
            if res.status_code != 200:
                print(f"    Erreur Facebook : {res.text[:500]}")
                break

            response = res.json()
            posts_batch = extract_posts_from_response(response)
            print(f"    {len(posts_batch)} post(s) reçus.")
            if not posts_batch:
                print("    Aucun post reçu.")
                break

            page_recent = 0
            page_old = 0
            for post in posts_batch:
                post_id = get_post_id(post)
                if post_id and post_id in seen_ids:
                    continue
                if post_id:
                    seen_ids.add(post_id)
                post_date = get_post_date(post)
                if not post_date:
                    print(f"       Date inconnue : {post_id}")
                    continue
                if post_date >= cutoff:
                    recent_posts.append(post)
                    page_recent += 1
                    old_consecutive = 0
                    print(f"       Récent : {post_date.isoformat()}")
                else:
                    page_old += 1
                    old_consecutive += 1
                    print(f"       Ancien : {post_date.isoformat()} | ancien consécutif={old_consecutive}")

            print(f"    Page {page_num} : {page_recent} récent(s), {page_old} ancien(s)")

            data = response.get("data", {})
            cursor = data.get("cursor") or data.get("next_cursor")
            if not cursor:
                print("    Aucun cursor suivant.")
                break
            if old_consecutive >= max_old:
                print(f"    {max_old} posts anciens consécutifs rencontrés.")
                print("    Arrêt de la pagination Facebook.")
                break
            page_num += 1
            time.sleep(SLEEP_BETWEEN_REQUESTS)

        except requests.RequestException as e:
            print(f"    Erreur réseau Facebook : {e}")
            break
        except Exception as e:
            print(f"    Erreur Facebook : {e}")
            break

    recent_posts.sort(
        key=lambda p: get_post_date(p) or datetime.min.replace(tzinfo=timezone.utc),
        reverse=True
    )
    return recent_posts


def get_all_facebook_comments(post_url):
    endpoint = f"{BASE_URL}/scrape/facebook/post/comments"
    all_comments = []
    seen_ids = set()
    cursor = None
    page = 1

    # NOUVEAU : plafond de pages pour éviter une pagination infinie sur un post à gros volume
    while page <= MAX_FACEBOOK_COMMENT_PAGES:
        if runtime_budget_exceeded():
            print("          Budget de temps atteint — arrêt de la pagination (commentaires déjà récupérés conservés).")
            break
        params = {"url": post_url}
        if cursor:
            params["cursor"] = cursor
        try:
            print(f"       Commentaires page {page}")
            res = api_get(endpoint, params=params, timeout=REQUEST_TIMEOUT)
            if res is None:
                if page == 1:
                    print("       Echec reseau des la 1ere page -- resultat non fiable")
                    return None
                break
            print(f"         ↳ HTTP {res.status_code}")
            if res.status_code != 200:
                print(f"       Erreur Sociavault : {res.text[:500]}")
                if page == 1:
                    return None
                break

            response = res.json()
            if not response.get("success"):
                print("       Sociavault success=false")
                if page == 1:
                    return None
                break

            data = response.get("data", {})
            comments_data = data.get("comments", {})
            if isinstance(comments_data, dict):
                comments_batch = list(comments_data.values())
            elif isinstance(comments_data, list):
                comments_batch = comments_data
            else:
                comments_batch = []

            print(f"          {len(comments_batch)} commentaire(s)")
            for c in comments_batch:
                cid = c.get("id")
                if cid and cid in seen_ids:
                    continue
                if cid:
                    seen_ids.add(cid)
                all_comments.append(c)

            has_next_page = data.get("has_next_page", False)
            next_cursor = data.get("cursor")
            if not has_next_page:
                print("          Fin des commentaires")
                break
            if not next_cursor:
                print("          Page suivante annoncee mais cursor absent")
                break
            cursor = next_cursor
            page += 1
            time.sleep(SLEEP_BETWEEN_REQUESTS)

        except requests.RequestException as e:
            print(f"       Erreur reseau commentaires : {e}")
            if page == 1:
                return None
            break
        except Exception as e:
            print(f"       Erreur commentaires : {e}")
            if page == 1:
                return None
            break

    else:
        print(f"          Plafond de {MAX_FACEBOOK_COMMENT_PAGES} pages de commentaires atteint — arrêt.")

    return enrich_comments_with_replies(all_comments)


def get_comment_replies(feedback_id, expansion_token):
    endpoint = f"{BASE_URL}/scrape/facebook/comment/replies"
    all_replies = []
    seen_ids = set()
    cursor = None
    page = 1

    # NOUVEAU : plafond de pages pour les réponses à un commentaire
    while page <= MAX_REPLY_PAGES:
        if runtime_budget_exceeded():
            break
        params = {"feedback_id": feedback_id, "expansion_token": expansion_token}
        if cursor:
            params["cursor"] = cursor
        try:
            res = api_get(endpoint, params=params, timeout=REQUEST_TIMEOUT)
            if res is None:
                break
            if res.status_code != 200:
                print(f"          Erreur replies HTTP {res.status_code} : {res.text[:200]}")
                break

            response = res.json()
            if not response.get("success"):
                print("          Sociavault success=false (replies)")
                break

            data = response.get("data", {})
            replies_data = data.get("replies", {})
            if isinstance(replies_data, dict):
                batch = list(replies_data.values())
            elif isinstance(replies_data, list):
                batch = replies_data
            else:
                batch = []

            if not batch:
                break

            for r in batch:
                rid = r.get("id")
                if rid and rid in seen_ids:
                    continue
                if rid:
                    seen_ids.add(rid)
                all_replies.append(r)

            has_next_page = data.get("has_next_page", False)
            next_cursor = data.get("cursor")
            if not has_next_page or not next_cursor:
                break
            cursor = next_cursor
            page += 1
            time.sleep(SLEEP_BETWEEN_REQUESTS)

        except Exception as e:
            print(f"          Erreur replies : {e}")
            break

    else:
        print(f"          Plafond de {MAX_REPLY_PAGES} pages de réponses atteint — arrêt.")

    return all_replies


def enrich_comments_with_replies(comments):
    for c in comments:
        reply_count = c.get("reply_count", 0) or 0
        if reply_count < REPLIES_MIN_COUNT:
            c["replies"] = []
            continue
        if runtime_budget_exceeded():
            c["replies"] = []
            continue
        feedback_id = c.get("feedback_id")
        expansion_token = c.get("expansion_token")
        if not feedback_id or not expansion_token:
            c["replies"] = []
            continue
        print(f"       {reply_count} réponse(s) annoncée(s) pour le commentaire {c.get('id')}")
        replies = get_comment_replies(feedback_id, expansion_token)
        print(f"          {len(replies)} réponse(s) récupérée(s)")
        c["replies"] = replies
        time.sleep(SLEEP_BETWEEN_REQUESTS)
    return comments


def get_twitter_user_rest_id(handle):
    endpoint = f"{BASE_URL}/scrape/twitter/profile"
    try:
        res = api_get(endpoint, params={"handle": handle}, timeout=20)
        if res is None:
            return None
        if res.status_code != 200:
            print(f" Erreur profil Twitter HTTP {res.status_code}")
            return None
        data = res.json().get("data", {})
        return data.get("rest_id") or data.get("id")
    except Exception as e:
        print(f" Erreur Twitter profil : {e}")
        return None


def extract_tweets_from_timeline(data):
    tweets = []
    seen_ids = set()

    def walk(node):
        if isinstance(node, dict):
            tr = node.get("tweet_results")
            if isinstance(tr, dict):
                result = tr.get("result")
                if isinstance(result, dict):
                    # Certains tweets sont enveloppés (TweetWithVisibilityResults)
                    if not result.get("legacy") and isinstance(result.get("tweet"), dict):
                        result = result["tweet"]
                    legacy = result.get("legacy") or {}
                    rest_id = result.get("rest_id") or legacy.get("id_str")
                    if rest_id and rest_id not in seen_ids:
                        seen_ids.add(rest_id)
                        tweets.append(result)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    instructions = data.get("result", {}).get("timeline", {}).get("instructions", [])
    walk(instructions)
    return tweets


def tweet_date_from_id(tweet):
    """Date exacte déduite de l'identifiant du tweet (snowflake X), sans dépendre
    d'un champ created_at qui peut manquer dans la réponse de l'API."""
    legacy = tweet.get("legacy", {}) or {}
    rid = tweet.get("rest_id") or legacy.get("id_str") or tweet.get("id")
    try:
        ms = (int(rid) >> 22) + 1288834974657
        return datetime.fromtimestamp(ms / 1000, timezone.utc)
    except Exception:
        return None


def get_tweet_date(tweet):
    legacy = tweet.get("legacy", {}) or {}
    created_at = legacy.get("created_at") or tweet.get("created_at")
    if created_at:
        try:
            return datetime.strptime(created_at, "%a %b %d %H:%M:%S %z %Y").astimezone(timezone.utc)
        except Exception:
            pass
    return tweet_date_from_id(tweet)


def get_twitter_recent_tweets(profile_url):
    handle = profile_url.rstrip("/").split("/")[-1]
    rest_id = get_twitter_user_rest_id(handle)
    if not rest_id:
        return []

    endpoint = f"{BASE_URL}/scrape/twitter/user-tweets-all"
    all_tweets = []
    cursor = None
    page = 1
    old_consecutive = 0
    cutoff = cutoff_24h()

    print(f"    Recherche des tweets depuis {cutoff.isoformat()}")

    while page <= MAX_TWITTER_TWEET_PAGES:
        params = {"user_id": rest_id}
        if cursor:
            params["cursor"] = cursor
        try:
            res = api_get(endpoint, params=params, timeout=20)
            if res is None:
                break
            if res.status_code != 200:
                print(f" Erreur tweets HTTP {res.status_code}")
                break

            data = res.json().get("data", {})
            batch = extract_tweets_from_timeline(data)
            if not batch:
                break

            page_recent = 0
            page_old = 0
            for tweet in batch:
                tweet_date = get_tweet_date(tweet)
                if not tweet_date:
                    all_tweets.append(tweet)
                    continue
                if tweet_date >= cutoff:
                    all_tweets.append(tweet)
                    page_recent += 1
                    old_consecutive = 0
                else:
                    page_old += 1
                    old_consecutive += 1

            print(f"    Page {page} : {page_recent} récent(s), {page_old} ancien(s)")

            cursor_data = data.get("cursor", {})
            cursor = cursor_data.get("bottom") if isinstance(cursor_data, dict) else None
            if not cursor:
                print("    Aucun cursor suivant.")
                break
            if old_consecutive >= MAX_TWITTER_OLD_CONSECUTIVE:
                print(f"    {MAX_TWITTER_OLD_CONSECUTIVE} tweets anciens consécutifs rencontrés.")
                print("    Arrêt de la pagination Twitter.")
                break
            page += 1
            time.sleep(SLEEP_BETWEEN_REQUESTS)

        except Exception as e:
            print(f" Erreur Twitter : {e}")
            break

    return all_tweets


def get_tweet_replies(tweet_id):
    endpoint = f"{BASE_URL}/scrape/twitter/search"
    all_replies = []
    seen_ids = set()
    cursor = None
    page = 1

    while page <= MAX_TWITTER_REPLIES_PAGES:
        if runtime_budget_exceeded():
            print("          Budget de temps atteint — arrêt de la pagination des réponses Twitter.")
            break
        params = {"query": f"conversation_id:{tweet_id}"}
        if cursor:
            params["cursor"] = cursor
        try:
            print(f"       Reponses Twitter page {page}")
            res = api_get(endpoint, params=params, timeout=REQUEST_TIMEOUT)
            if res is None:
                if page == 1:
                    print("       Echec reseau des la 1ere page -- resultat non fiable")
                    return None
                break
            print(f"         ↳ HTTP {res.status_code}")
            if res.status_code != 200:
                print(f"       Erreur replies Twitter HTTP {res.status_code}")
                if page == 1:
                    return None
                break

            payload = res.json()
            data = payload.get("data", {})
            batch = extract_tweets_from_timeline(data)
            if not batch:
                print("          Fin des reponses")
                break

            for tweet in batch:
                legacy = tweet.get("legacy", {}) or {}
                rest_id = tweet.get("rest_id") or legacy.get("id_str")
                if rest_id == tweet_id:
                    continue
                if rest_id and rest_id in seen_ids:
                    continue
                if rest_id:
                    seen_ids.add(rest_id)
                all_replies.append(tweet)

            print(f"          {len(all_replies)} reponse(s) cumulee(s)")

            cursor_data = data.get("cursor", {})
            cursor = cursor_data.get("bottom") if isinstance(cursor_data, dict) else None
            if not cursor:
                break
            page += 1
            time.sleep(SLEEP_BETWEEN_REQUESTS)

        except Exception as e:
            print(f"       Erreur replies Twitter : {e}")
            if page == 1:
                return None
            break

    return all_replies


def tweet_to_comment_like(tweet):
    legacy = tweet.get("legacy", {}) or {}
    user = (
        tweet.get("core", {}).get("user_results", {})
        .get("result", {}).get("legacy", {})
    ) or {}
    return {
        "id": tweet.get("rest_id") or legacy.get("id_str"),
        "text": legacy.get("full_text"),
        "created_at": legacy.get("created_at"),
        "reply_count": legacy.get("reply_count", 0),
        "favorite_count": legacy.get("favorite_count", 0),
        "retweet_count": legacy.get("retweet_count", 0),
        "author": {
            "name": user.get("name"),
            "screen_name": user.get("screen_name"),
        },
    }


def normalize_tweet(tweet):
    legacy = tweet.get("legacy", {}) or {}
    user = (
        tweet.get("core", {}).get("user_results", {})
        .get("result", {}).get("legacy", {})
    ) or {}
    rest_id = tweet.get("rest_id") or legacy.get("id_str")
    screen_name = user.get("screen_name") or (
        tweet.get("core", {}).get("user_results", {}).get("result", {})
        .get("core", {}).get("screen_name")
    )
    tweet["id"] = rest_id
    tweet["url"] = (
        f"https://x.com/{screen_name}/status/{rest_id}"
        if screen_name and rest_id else None
    )
    # X a déplacé reply_count de legacy vers counts : on lit les deux
    tweet["commentCount"] = (
        legacy.get("reply_count")
        or (tweet.get("counts") or {}).get("reply_count")
        or 0
    )
    dt = get_tweet_date(tweet)
    tweet["creation_time"] = dt.isoformat() if dt else None
    return tweet


# ----------------------------------------------------------------------------
# TIKTOK  (endpoints SociaVault : /scrape/tiktok/videos, /comments, /comment-replies)
# ----------------------------------------------------------------------------
def tiktok_handle_from_url(profile_url):
    m = re.search(r"tiktok\.com/@([^/?#]+)", profile_url or "")
    return m.group(1) if m else None


def _as_list(node):
    """SociaVault renvoie souvent les listes sous forme de dict {"0": ..., "1": ...}."""
    if isinstance(node, dict):
        return list(node.values())
    if isinstance(node, list):
        return node
    return []


def get_tiktok_recent_videos(profile_url):
    handle = tiktok_handle_from_url(profile_url)
    if not handle:
        print("    Handle TikTok introuvable dans l'URL")
        return []
    endpoint = f"{BASE_URL}/scrape/tiktok/videos"
    cutoff = cutoff_24h()
    videos, cursor, page, old_consecutive = [], None, 1, 0
    print(f"    Recherche des vidéos TikTok depuis {cutoff.isoformat()}")

    while page <= MAX_TIKTOK_VIDEO_PAGES:
        params = {"handle": handle, "sort_by": "latest"}
        if cursor:
            params["max_cursor"] = cursor
        try:
            res = api_get(endpoint, params=params, timeout=REQUEST_TIMEOUT)
            if res is None:
                break
            if res.status_code != 200:
                print(f"    Erreur vidéos TikTok HTTP {res.status_code}")
                break
            data = res.json().get("data", {}) or {}
            batch = _as_list(data.get("aweme_list"))
            if not batch:
                print("    Aucune vidéo dans la réponse.")
                break

            page_recent = page_old = 0
            for v in batch:
                try:
                    created = datetime.fromtimestamp(int(v.get("create_time")), timezone.utc)
                except Exception:
                    videos.append(v)          # date illisible : gardée, le filtre 24h tranchera
                    continue
                if created >= cutoff:
                    videos.append(v)
                    page_recent += 1
                    old_consecutive = 0
                elif v.get("is_top"):
                    pass                      # vidéo épinglée ancienne : ignorée, ne stoppe pas
                else:
                    page_old += 1
                    old_consecutive += 1
            print(f"    Page {page} : {page_recent} récent(s), {page_old} ancien(s)")

            if old_consecutive >= MAX_TIKTOK_OLD_CONSECUTIVE:
                print("    Vidéos anciennes consécutives : arrêt de la pagination TikTok.")
                break
            if not data.get("has_more"):
                break
            cursor = data.get("max_cursor")
            if not cursor:
                break
            page += 1
            time.sleep(SLEEP_BETWEEN_REQUESTS)
        except Exception as e:
            print(f"    Erreur TikTok : {e}")
            break
    return videos


def normalize_tiktok_video(video, handle):
    stats = video.get("statistics") or {}
    vid = str(video.get("aweme_id") or "")
    author = (video.get("author") or {}).get("unique_id") or handle
    video["id"] = vid
    video["url"] = f"https://www.tiktok.com/@{author}/video/{vid}" if vid and author else None
    video["commentCount"] = stats.get("comment_count", 0) or 0
    try:
        video["creation_time"] = datetime.fromtimestamp(int(video.get("create_time")), timezone.utc).isoformat()
    except Exception:
        video["creation_time"] = None
    return video


def tiktok_comment_to_like(c):
    user = c.get("user") or {}
    try:
        created = datetime.fromtimestamp(int(c.get("create_time")), timezone.utc).isoformat()
    except Exception:
        created = None
    return {
        "id": c.get("cid"),
        "text": c.get("text"),
        "created_at": created,
        "like_count": c.get("digg_count", 0),
        "reply_count": c.get("reply_comment_total", 0) or 0,
        "author": {"name": user.get("nickname"), "screen_name": user.get("unique_id")},
        "replies": [],
    }


def _tiktok_paginated(endpoint, params, max_pages, label):
    """Lit data.comments + data.cursor / has_more. Retourne None si échec dès la 1re page."""
    items, cursor, page = [], None, 1
    while page <= max_pages:
        if runtime_budget_exceeded():
            print(f"          Budget de temps atteint — arrêt ({label}).")
            break
        p = dict(params)
        if cursor:
            p["cursor"] = cursor
        res = api_get(endpoint, params=p, timeout=REQUEST_TIMEOUT)
        if res is None or res.status_code != 200:
            print(f"          Erreur {label} HTTP {getattr(res, 'status_code', 'réseau')}")
            return None if page == 1 else items
        data = res.json().get("data", {}) or {}
        batch = _as_list(data.get("comments"))
        items.extend(batch)
        if not batch or not data.get("has_more"):
            break
        cursor = data.get("cursor")
        if not cursor:
            break
        page += 1
        time.sleep(SLEEP_BETWEEN_REQUESTS)
    return items


def get_tiktok_comments(video_url):
    raw = _tiktok_paginated(f"{BASE_URL}/scrape/tiktok/comments", {"url": video_url},
                            MAX_TIKTOK_COMMENT_PAGES, "commentaires TikTok")
    if raw is None:
        return None
    comments = [tiktok_comment_to_like(c) for c in raw if str(c.get("reply_id", "0")) in ("0", "None", "")]
    for c in comments:
        if c["reply_count"] >= REPLIES_MIN_COUNT and c["id"]:
            print(f"       {c['reply_count']} réponse(s) annoncée(s) pour le commentaire {c['id']}")
            reps = _tiktok_paginated(f"{BASE_URL}/scrape/tiktok/comment-replies",
                                     {"comment_id": c["id"], "url": video_url},
                                     MAX_TIKTOK_REPLY_PAGES, "réponses TikTok")
            c["replies"] = [tiktok_comment_to_like(r) for r in (reps or [])]
    return comments


def detail_key_for(platform):
    return {"facebook": "post_details", "tiktok": "video_details"}.get(platform, "tweet_details")


def _young_at_capture(post, added_at, hours=6):
    """Vrai si le post avait moins de `hours` h quand il a été mis en pending :
    son compteur de réponses était alors pas encore représentatif."""
    try:
        created = get_post_date(post)
        added = datetime.fromisoformat(added_at)
        return created is not None and (added - created) < timedelta(hours=hours)
    except Exception:
        return False


def fetch_comments_for(platform, post, recheck=False, added_at=None):
    if platform == "facebook":
        return get_all_facebook_comments(get_post_url(post))
    if platform == "tiktok":
        declared = post.get("commentCount") or 0
        if recheck:
            # le compteur date de la capture (souvent quelques heures après la publication) :
            # on revérifie si un commentaire existait déjà ou si la vidéo était toute récente
            if declared < 1 and not _young_at_capture(post, added_at):
                return []
        elif declared < TIKTOK_COMMENTS_MIN_COUNT:
            return []
        return get_tiktok_comments(get_post_url(post))
    if platform in ("twitter", "x"):
        declared_replies = (
            post.get("commentCount")
            or (post.get("counts") or {}).get("reply_count")
            or (post.get("legacy") or {}).get("reply_count")
            or 0
        )
        if recheck:
            # compteur périmé : il date de la 1re capture. On revérifie si une réponse existait
            # déjà ou si le tweet était tout récent à la capture (les réponses arrivent après).
            if declared_replies < 1 and not _young_at_capture(post, added_at):
                return []
        elif declared_replies < TWITTER_REPLIES_MIN_COUNT:
            return []
        tweet_id = post.get("id")
        replies = get_tweet_replies(tweet_id)
        if replies is None:
            return None
        return [tweet_to_comment_like(r) for r in replies]
    return []


def process_item(post, target_name, target_url, platform, pending, target_data):
    post_id = get_post_id(post)
    post_url = get_post_url(post)
    post_date = get_post_date(post)
    country_code = target_data.get("country_code")

    print()
    print(f"    Item : {post_id or 'ID inconnu'}")
    print(f"      URL : {post_url}")
    print(f"      Date : {post_date.isoformat() if post_date else 'inconnue'}")

    if not post_date:
        print("       Date inconnue → ignoré")
        return
    if post_date < cutoff_24h():
        print("       > 24h → ignoré")
        return
    if not post_url:
        print("       Pas d'URL → ignoré")
        return

    skey = seen_key(platform, post)
    if skey in SEEN_POSTS:
        print("       Déjà traité lors d'un run précédent → ignoré (anti-doublon)")
        return

    post["_target_url"] = target_url

    print("       Récupération des commentaires (1ère capture)")
    comments = fetch_comments_for(platform, post)
    if comments is None:
        comments = []
    if runtime_budget_exceeded():
        print("       Budget de temps atteint pendant ce post → non enregistré, il sera refait au job suivant")
        return
    count = len(comments)
    print(f"       {count} commentaire(s)/réponse(s) récupéré(s)")
    detail_key = detail_key_for(platform)

    d_thr = direct_threshold(platform)
    if count > d_thr:
        # Assez de commentaires dès la capture : direct dans le raw JSON, pas de pending.
        target_data["posts_collectes"].append({
            detail_key: post,
            "comments_count": count,
            "comments": comments,
            "recheck_status": "initial_direct"
        })
        print(f"       >{d_thr} commentaires → ajouté directement au raw JSON")
    else:
        # Pas assez de commentaires : en attente d'une vérification UNIQUE au run suivant.
        add_to_pending(pending, post, target_name, platform, target_url, country_code)
        print(f"       ≤{d_thr} commentaires → mis en pending "
              f"(vérification unique au prochain run)")
    SEEN_POSTS[skey] = now_utc().isoformat()
    save_seen()


def get_or_create_target_data(corpus, target_name, platform, target_url, country_code):
    for target in corpus:
        if target.get("target_name") == target_name and target.get("platform") == platform:
            return target
    target_data = {
        "target_name": target_name,
        "platform": platform,
        "target_url": target_url,
        "country_code": country_code,
        "posts_collectes": []
    }
    corpus.append(target_data)
    return target_data


def commit_pending_item_to_corpus(corpus, item, post, comments, current_count, status="final"):
    target_name = item.get("target_name", "Unknown")
    target_url = item.get("target_url") or post.get("_target_url")
    platform = item.get("platform", "facebook")
    country_code = item.get("country_code")
    post["_target_url"] = target_url
    target_data = get_or_create_target_data(corpus, target_name, platform, target_url, country_code)
    detail_key = detail_key_for(platform)
    target_data["posts_collectes"].append({
        detail_key: post,
        "comments_count": current_count,
        "comments": comments,
        "recheck_status": status
    })


def process_pending(pending, corpus):
    """
    Vérification UNIQUE des posts en pending, au run suivant leur capture :
    - Chaque post en pending est vérifié une seule fois (pas d'attente de délai,
      pas de vérifications répétées).
    - Après cette vérification, le post est TOUJOURS retiré du pending, que le
      résultat soit positif ou négatif :
        - > PENDING_LOW_ENGAGEMENT_THRESHOLD commentaires → gardé, ajouté au raw JSON
          (status "recheck_ok").
        - <= PENDING_LOW_ENGAGEMENT_THRESHOLD commentaires → jeté, PAS ajouté au
          raw JSON.
    - Seul un échec réseau laisse le post en pending, pour retenter au run suivant
      (ce n'est pas compté comme la vérification).
    - Sauvegarde incrémentale après chaque item traité.
    """
    if not pending:
        print(" Aucun post en attente de vérification.")
        return

    print()
    print("====================================================")
    print(" VÉRIFICATION UNIQUE DES POSTS EN PENDING")
    print("====================================================")

    for item in list(pending):
        if runtime_budget_exceeded():
            print(" Budget de temps global atteint pendant le traitement du pending — arrêt propre.")
            save_pending(pending)
            save_corpus(corpus)
            return

        post = item.get("post", {})
        post_id = item.get("post_id") or get_post_id(post)
        post_url = item.get("post_url") or get_post_url(post)
        target_name = item.get("target_name", "Unknown")
        platform = item.get("platform", "facebook")

        print()
        print(f" En file : {post_id or post_url}")
        print(f"    Cible : {target_name} ({platform})")
        print(f"    URL : {post_url}")

        if not post_url:
            print("    URL absente → suppression de la file (jeté)")
            remove_from_pending(pending, pending_key(item))
            save_pending(pending)
            continue

        print(f"    Vérification unique ({platform})")
        comments = fetch_comments_for(platform, post, recheck=True, added_at=item.get("added_at"))

        if comments is None:
            print("    Echec reseau au recheck -- on reessaiera au prochain run, "
                  "pas retire du pending (ne compte pas comme la vérification).")
            time.sleep(SLEEP_BETWEEN_REQUESTS)
            continue

        current_count = len(comments)
        print(f"    Commentaires/réponses actuels : {current_count}")

        # Toujours retiré du pending après cette vérification, gardé ou jeté.
        remove_from_pending(pending, pending_key(item))

        k_thr = keep_threshold(platform)
        if current_count > k_thr:
            commit_pending_item_to_corpus(corpus, item, post, comments, current_count, status="recheck_ok")
            print(f"    >{k_thr} commentaires → gardé, ajouté au raw JSON")
        else:
            print(f"    ≤{k_thr} commentaires → jeté (pas dans le raw JSON)")

        save_pending(pending)
        save_corpus(corpus)
        time.sleep(SLEEP_BETWEEN_REQUESTS)


def process_facebook_target(target, pending, corpus):
    name = target.get("name", "Sans nom")
    url = target.get("url")
    country_code = target.get("country_code")

    print()
    print("----------------------------------------------------")
    print(f" FACEBOOK : {name}")
    print(f"   URL : {url}")

    if not url:
        print("    URL Facebook absente")
        return True

    target_data = get_or_create_target_data(corpus, name, "facebook", url, country_code)

    posts = get_facebook_recent_posts(url)
    print(f"\n    {len(posts)} post(s) de moins de 24h.")

    for post in posts:
        if runtime_budget_exceeded():
            print(" Budget de temps global atteint — arrêt propre avant la fin de cette cible.")
            save_pending(pending)
            save_corpus(corpus)
            return False

        process_item(post=post, target_name=name, target_url=url,
                      platform="facebook", pending=pending, target_data=target_data)
        # NOUVEAU : sauvegarde après CHAQUE post, plus seulement en fin de cible
        save_pending(pending)
        save_corpus(corpus)
        time.sleep(SLEEP_BETWEEN_REQUESTS)
    return not runtime_budget_exceeded()


def process_tiktok_target(target, pending, corpus):
    name = target.get("name", "Sans nom")
    url = target.get("url")
    country_code = target.get("country_code")
    print()
    print("----------------------------------------------------")
    print(f" TIKTOK : {name}")
    print(f"   URL : {url}")
    if not url:
        print("    URL TikTok absente")
        return True

    handle = tiktok_handle_from_url(url)
    target_data = get_or_create_target_data(corpus, name, "tiktok", url, country_code)
    raw = get_tiktok_recent_videos(url)
    print(f"\n    {len(raw)} vidéo(s) récupérée(s) (avant filtre 24h).")
    videos = [normalize_tiktok_video(v, handle) for v in raw]
    videos = [v for v in videos if v.get("creation_time")]
    videos.sort(key=lambda v: get_post_date(v) or datetime.min.replace(tzinfo=timezone.utc), reverse=True)

    for video in videos:
        if runtime_budget_exceeded():
            print(" Budget de temps global atteint — arrêt propre avant la fin de cette cible.")
            save_pending(pending)
            save_corpus(corpus)
            return False
        process_item(post=video, target_name=name, target_url=url,
                     platform="tiktok", pending=pending, target_data=target_data)
        save_pending(pending)
        save_corpus(corpus)
        time.sleep(SLEEP_BETWEEN_REQUESTS)
    return not runtime_budget_exceeded()


def process_twitter_target(target, pending, corpus):
    name = target.get("name", "Sans nom")
    url = target.get("url")
    platform = str(target.get("platform", "twitter")).lower()
    country_code = target.get("country_code")
    print()
    print("----------------------------------------------------")
    print(f" TWITTER / X : {name}")
    print(f"   URL : {url}")

    if not url:
        print("    URL Twitter absente")
        return True

    target_data = get_or_create_target_data(corpus, name, platform, url, country_code)

    raw_tweets = get_twitter_recent_tweets(url)
    print(f"\n    {len(raw_tweets)} tweet(s) récupéré(s) au total (avant filtre 24h).")

    tweets = [normalize_tweet(t) for t in raw_tweets]
    tweets = [t for t in tweets if t.get("creation_time")]
    tweets.sort(key=lambda t: get_post_date(t) or datetime.min.replace(tzinfo=timezone.utc), reverse=True)

    for tweet in tweets:
        if runtime_budget_exceeded():
            print(" Budget de temps global atteint — arrêt propre avant la fin de cette cible.")
            save_pending(pending)
            save_corpus(corpus)
            return False

        process_item(post=tweet, target_name=name, target_url=url,
                      platform=platform, pending=pending, target_data=target_data)
        # NOUVEAU : sauvegarde après CHAQUE tweet, plus seulement en fin de cible
        save_pending(pending)
        save_corpus(corpus)
        time.sleep(SLEEP_BETWEEN_REQUESTS)
    return not runtime_budget_exceeded()


def main():
    print()
    print("====================================================")
    print(" SOCIAVAULT COLLECTOR")
    print("====================================================")
    print(f"Fenêtre : dernières {WINDOW_HOURS}h")
    print(f">{INITIAL_DIRECT_THRESHOLD} commentaires à la capture → direct au raw JSON")
    print(f"≤{INITIAL_DIRECT_THRESHOLD} commentaires à la capture → pending, "
          f"vérifié une seule fois au run suivant "
          f"(gardé si >{PENDING_LOW_ENGAGEMENT_THRESHOLD}, jeté sinon)")
    print(f"Budget de temps global : {MAX_RUNTIME_SECONDS / 3600:.1f}h")
    print("====================================================")

    global OUTPUT_JSON, SEEN_POSTS, PENDING_FILE, SEEN_FILE, PROGRESS_FILE
    os.makedirs(DATA_DIR, exist_ok=True)

    if os.path.exists(YAML_PATH):
        targets = load_targets(YAML_PATH)
    else:
        alternative_yaml = os.path.join(DATA_DIR, "targets.yaml")
        targets = load_targets(alternative_yaml) if os.path.exists(alternative_yaml) else []
    print(f"\n {len(targets)} cible(s) trouvée(s).")

    shard_output = None
    if SHARD_MODE:
        # Chaque morceau traite 1 cible sur SHARD_COUNT (répartition stable, pays mélangés) et a
        # ses PROPRES fichiers d'état : les jobs parallèles ne se marchent donc pas dessus dans git.
        old_pending, old_seen = PENDING_FILE, SEEN_FILE
        os.makedirs(SHARD_DIR, exist_ok=True)
        # Attribution STABLE (hash du nom+lien) : ajouter ou retirer une cible dans targets.yaml ne
        # déplace pas les autres d'un morceau à l'autre (sinon leurs posts "déjà vus" seraient perdus).
        import hashlib
        mine = [t for t in targets
                if int(hashlib.md5(target_id(t).encode("utf-8")).hexdigest(), 16) % SHARD_COUNT == SHARD_INDEX]
        my_keys = {(str(t.get("name")), str(t.get("platform", "")).lower()) for t in mine}
        PENDING_FILE = os.path.join(SHARD_DIR, f"pending_{SHARD_INDEX}.json")
        SEEN_FILE = os.path.join(SHARD_DIR, f"seen_{SHARD_INDEX}.json")
        PROGRESS_FILE = os.path.join(SHARD_DIR, f"progress_{SHARD_INDEX}.json")
        shard_output = os.path.join(SHARD_DIR, f"raw_shard{SHARD_INDEX}.json")
        # CHANGEMENT DU NOMBRE DE MORCEAUX (ex. 5 -> 7) : la répartition par hash change, donc la plupart des
        # cibles changent de morceau. On reprend alors l'état de TOUS les anciens morceaux :
        #  - posts déjà vus : l'ensemble complet (anti-doublons conservé) ;
        #  - pending : seulement les posts des cibles de CE morceau.
        import glob
        try:
            with open(os.path.join(SHARD_DIR, f"progress_{SHARD_INDEX}.json"), "r", encoding="utf-8") as f:
                _stamp = json.load(f).get("shard_count")
        except Exception:
            _stamp = None
        _others = [p for p in glob.glob(os.path.join(SHARD_DIR, "seen_*.json"))
                   if os.path.basename(p) != f"seen_{SHARD_INDEX}.json"]
        if _stamp is not None and _stamp != SHARD_COUNT or (_stamp is None and _others):
            print(f" Répartition modifiée ({_stamp} -> {SHARD_COUNT} morceaux) : reprise de l'état de tous les anciens morceaux.")
            _seen_all, _pend_all, _pk = {}, [], set()
            for p in sorted(glob.glob(os.path.join(SHARD_DIR, "seen_*.json"))):
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        d = json.load(f)
                    for k, v in (d.items() if isinstance(d, dict) else []):
                        if k not in _seen_all or str(v) > str(_seen_all[k]):
                            _seen_all[k] = v
                except Exception as e:
                    print(f"   {os.path.basename(p)} illisible ({e})")
            for p in sorted(glob.glob(os.path.join(SHARD_DIR, "pending_*.json"))):
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        d = json.load(f)
                    for it in (d if isinstance(d, list) else []):
                        key = (str(it.get("target_name")), str(it.get("platform", "")).lower())
                        pk = (key, pending_key(it))
                        if key in my_keys and pk not in _pk:
                            _pk.add(pk)
                            _pend_all.append(it)
                except Exception as e:
                    print(f"   {os.path.basename(p)} illisible ({e})")
            with open(os.path.join(SHARD_DIR, f"seen_{SHARD_INDEX}.json"), "w", encoding="utf-8") as f:
                json.dump(_seen_all, f, ensure_ascii=False, indent=1)
            with open(os.path.join(SHARD_DIR, f"pending_{SHARD_INDEX}.json"), "w", encoding="utf-8") as f:
                json.dump(_pend_all, f, ensure_ascii=False, indent=2)
            print(f"   {len(_seen_all)} post(s) déjà vus repris, {len(_pend_all)} post(s) en pending pour ce morceau.")
        # 1er passage : on reprend l'ancien état commun (anti-doublons complet, pending de MES cibles)
        if not os.path.exists(SEEN_FILE) and os.path.exists(old_seen):
            import shutil
            shutil.copy(old_seen, SEEN_FILE)
        if not os.path.exists(PENDING_FILE) and os.path.exists(old_pending):
            try:
                with open(old_pending, "r", encoding="utf-8") as f:
                    old = json.load(f)
                keep = [it for it in old if (str(it.get("target_name")), str(it.get("platform", "")).lower()) in my_keys]
                with open(PENDING_FILE, "w", encoding="utf-8") as f:
                    json.dump(keep, f, ensure_ascii=False, indent=2)
                print(f" Pending repris de l'ancien fichier commun : {len(keep)} post(s) de ce morceau.")
            except Exception as e:
                print(f" Ancien pending illisible ({e}) : on repart sans.")
        targets = mine
        print(f" MODE MORCEAU {SHARD_INDEX + 1}/{SHARD_COUNT} : {len(targets)} cible(s) pour ce job.")

    SEEN_POSTS = load_seen()
    print(f" {len(SEEN_POSTS)} post(s) déjà vus (anti-doublons).")

    # ---- Reprise d'une collecte commencée par un job précédent (même fichier de sortie)
    progress = None if SHARD_MODE else load_progress()
    resume = False
    if progress and not progress.get("complete"):
        started = parse_datetime(progress.get("started_at"))
        out = progress.get("output_file")
        if started and out and os.path.exists(os.path.join(DATA_DIR, out)) \
                and now_utc() - started < timedelta(hours=RESUME_MAX_AGE_HOURS):
            resume = True
    if resume:
        OUTPUT_JSON = os.path.join(DATA_DIR, progress["output_file"])
        with open(OUTPUT_JSON, "r", encoding="utf-8") as f:
            corpus = json.load(f)
        print(f" REPRISE de la collecte du {progress['started_at']} -> {OUTPUT_JSON}")
        print(f"   {len(progress.get('done_targets', []))} cible(s) déjà terminée(s) sur {len(targets)}")
    elif progress and progress.get("complete") and os.environ.get("CHAINED_JOB") == "1" \
            and (parse_datetime(progress.get("started_at")) or now_utc()) > now_utc() - timedelta(hours=RESUME_MAX_AGE_HOURS):
        # job 2 ou 3 de la chaîne : la collecte a déjà été terminée par le job précédent
        print(" Collecte déjà terminée par un job précédent : rien à faire.")
        return
    else:
        OUTPUT_JSON = shard_output or os.path.join(DATA_DIR, f"sociavault_raw{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.json")
        corpus = []
        progress = {"started_at": now_utc().isoformat(), "output_file": os.path.basename(OUTPUT_JSON),
                    "done_targets": [], "pending_done": False, "complete": False}
        print(f" NOUVELLE collecte -> {OUTPUT_JSON}")
    save_progress(progress)

    pending = load_pending()
    print(f"⏳ {len(pending)} post(s) déjà en attente.")

    if not progress.get("pending_done"):
        process_pending(pending, corpus)
        save_pending(pending)
        save_corpus(corpus)
        if not runtime_budget_exceeded():
            progress["pending_done"] = True
            save_progress(progress)

    if runtime_budget_exceeded():
        print(" Budget de temps atteint après le traitement du pending — collecte de nouveaux posts sautée.")
    else:
        for idx, target in enumerate(targets, 1):
            if target_id(target) in progress["done_targets"]:
                continue
            if runtime_budget_exceeded():
                print(" Budget de temps global atteint — arrêt propre avant de traiter les cibles restantes.")
                break

            name = target.get("name", f"Cible {idx}")
            platform = str(target.get("platform", "")).lower()

            print()
            print("----------------------------------------------------")
            print(f" [{idx}/{len(targets)}] {name} ({platform})")

            finished = True
            if platform == "facebook":
                finished = process_facebook_target(target, pending, corpus)
            elif platform in ("twitter", "x"):
                finished = process_twitter_target(target, pending, corpus)
            elif platform == "tiktok":
                finished = process_tiktok_target(target, pending, corpus)
            else:
                print(f" Plateforme ignorée par ce script : {platform}")

            save_pending(pending)
            save_corpus(corpus)
            if finished:
                progress["done_targets"].append(target_id(target))
                save_progress(progress)
            time.sleep(SLEEP_BETWEEN_REQUESTS)

    all_done = all(target_id(t) in progress["done_targets"] for t in targets)
    if all_done and progress.get("pending_done"):
        progress["complete"] = True
        progress["finished_at"] = now_utc().isoformat()
        print(" Toutes les cibles sont traitées : collecte COMPLÈTE.")
    else:
        restantes = len([t for t in targets if target_id(t) not in progress["done_targets"]])
        print(f" Collecte INCOMPLÈTE : {restantes} cible(s) restante(s), à reprendre au job suivant.")
    save_progress(progress)
    save_pending(pending)
    save_corpus(corpus)

    total_posts = sum(len(t.get("posts_collectes", [])) for t in corpus)

    print()
    print("====================================================")
    print(" COLLECTE TERMINÉE")
    print("====================================================")
    print(f" Posts/tweets dans le raw Json : {total_posts}")
    print(f" Posts en attente de revérification : {len(pending)}")
    print(f" Sociavault_raw : {OUTPUT_JSON}")
    print(f" File de revérification : {PENDING_FILE}")
    print("====================================================")


if __name__ == "__main__":
    main()
