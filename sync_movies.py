import json
import re
from pathlib import Path
import datetime
import time
import concurrent.futures
import requests

# ================= CONFIG =================

SOURCE_FILE = Path("output/movies.json")
MASTER_FILE = Path("moviedata.json")

POSTER_BASE = "https://assets-in.bmscdn.com/iedb/movies/images/mobile/listing/xlarge"
LP_BASE     = "https://assets-in.bmscdn.com/iedb/movies/images/mobile/listing/medium"

VALIDATION_DAYS = 30
MAX_WORKERS = 10
REQUEST_TIMEOUT = 10
MAX_RETRIES = 3
BACKOFF_FACTOR = 1

# ================= HELPERS =================

def normalize(title: str):
    t = title.lower()
    t = re.sub(r"\([^)]*\)", "", t)
    t = re.sub(r"[^a-z0-9]+", "", t)
    return t.strip()


def extract_id(url):
    if not url or not isinstance(url, str) or not url.startswith("http"):
        return None
    m = re.search(r'/([^/]+?\.(?:jpg|jpeg|png|webp))$', url, re.I)
    return m.group(1) if m else None


def fix_poster(url, title=None):
    if not url:
        return None
    if title and title.lower() == "dhurandhar the revenge":
        return "/images/d2.jpg"
    pid = extract_id(url)
    return f"{POSTER_BASE}/{pid}" if pid else url


def derive_lp(url):
    pid = extract_id(url)
    return f"{LP_BASE}/{pid}" if pid else None


def is_local(url):
    return isinstance(url, str) and url.startswith("/") and not url.startswith("//")


def score(m):
    s = 0
    if m.get("Poster"):    s += 2
    if m.get("Genres"):    s += 2
    if m.get("Rating"):    s += 1
    if m.get("EventDate"): s += 1
    return s


# ================= LOADING / MIGRATION =================

def load_json(path):
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return None


def load_master(path):
    """Return dict keyed by id. Migrates old array format transparently."""
    data = load_json(path)
    if not data:
        return {}
    if isinstance(data, list):
        out = {}
        for m in data:
            mid = (m.get("DefaultEventCode") or m.get("id")
                   or f"_t_{normalize(m.get('Title',''))}")
            out[mid] = m
        return out
    return data


def get_poster_from_master(m):
    if "p" in m:
        return m["p"]
    np_ = m.get("New Poster")
    if np_:
        return np_
    raw = m.get("Poster")
    if raw:
        return fix_poster(raw, m.get("Title") or m.get("n"))
    return None


# ================= VALIDATION =================

def parse_vd(vd_int: int) -> datetime.date:
    s = str(vd_int)
    if len(s) != 8:
        raise ValueError(f"Invalid vd format: {vd_int}")
    return datetime.date(int(s[4:8]), int(s[2:4]), int(s[0:2]))


def next_vd() -> int:
    return int((datetime.date.today()
                + datetime.timedelta(days=VALIDATION_DAYS)).strftime("%d%m%Y"))


def check_poster(url: str):
    retries = MAX_RETRIES
    backoff = BACKOFF_FACTOR
    for attempt in range(retries):
        try:
            with requests.Session() as session:
                resp = session.head(url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
                if resp.status_code in (405, 501):
                    resp = session.get(url, timeout=REQUEST_TIMEOUT,
                                       allow_redirects=True, stream=True)
                    resp.close()
                if resp.status_code == 200:
                    return (True, None)
                if resp.status_code in (404, 403, 410):
                    return (False, 'http')
                if 500 <= resp.status_code < 600 and attempt < retries - 1:
                    time.sleep(backoff * (2 ** attempt)); continue
                return (False, 'http')
        except (requests.exceptions.Timeout,
                requests.exceptions.ConnectionError):
            if attempt < retries - 1:
                time.sleep(backoff * (2 ** attempt)); continue
            return (False, 'network')
        except Exception:
            if attempt < retries - 1:
                time.sleep(backoff * (2 ** attempt)); continue
            return (False, 'network')
    return (False, 'network')


def validate_movie(movie):
    url = movie.get("Poster")
    if not url:
        return (False, None)
    if is_local(url):
        movie["vd"] = next_vd()
        return (True, None)
    is_valid, failure_type = check_poster(url)
    movie["vd"] = next_vd()
    if is_valid:
        return (True, None)
    movie["Poster"] = None
    return (False, failure_type)


# ================= MAIN =================

def main():
    source = load_json(SOURCE_FILE) or []
    master = load_master(MASTER_FILE)

    merged = {}

    # ---- Load master ----
    for mid, m in master.items():
        title = m.get("n") or m.get("Title")
        if not title:
            continue
        tk = normalize(title)
        if tk in merged:
            continue
        merged[tk] = {
            "id":        None if mid.startswith("_t_") else mid,
            "Title":     title,
            "Poster":    get_poster_from_master(m),
            "lp":        m.get("lp"),
            "Genres":    set(m.get("g") or m.get("Genres") or []),
            "Rating":    m.get("r") or m.get("Rating"),
            "Duration":  m.get("d") or m.get("Duration"),
            "EventDate": m.get("e") or m.get("EventDate"),
            "Languages": set(m.get("l") or m.get("Languages") or []),
            "vd":        m.get("vd"),
        }
        merged[tk]["_score"] = score(merged[tk])

    # ---- Merge source ----
    for m in source:
        title = m.get("Title")
        if not title:
            continue
        tk = normalize(title)
        s = score(m)
        new_id = m.get("DefaultEventCode")
        new_poster = fix_poster(m.get("Poster"), title)

        if tk not in merged:
            merged[tk] = {
                "id":        new_id,
                "Title":     title,
                "Poster":    new_poster,
                "lp":        None,
                "Genres":    set(m.get("Genres") or []),
                "Rating":    m.get("Rating"),
                "Duration":  m.get("Duration"),
                "EventDate": m.get("EventDate"),
                "Languages": set(),
                "_score":    s,
            }
        else:
            cur = merged[tk]
            if s > cur["_score"]:
                cur["Title"]     = title
                cur["Rating"]    = m.get("Rating")
                cur["Duration"]  = m.get("Duration")
                cur["EventDate"] = m.get("EventDate")
                cur["_score"]    = s
            if new_id:
                cur["id"] = new_id
            if not cur.get("Poster") and new_poster:
                cur["Poster"] = new_poster
                cur["vd"] = None
            cur["Genres"].update(m.get("Genres") or [])
            for v in m.get("Variants") or []:
                lang = v.get("Language")
                if lang:
                    cur["Languages"].add(lang)

    # ---- Derive LP from Poster (no network) ----
    for m in merged.values():
        if not m.get("lp") and m.get("Poster"):
            m["lp"] = derive_lp(m["Poster"])

    # ---- Poster validation ----
    movies = list(merged.values())
    total_movies = len(movies)

    tasks = []
    skipped_count = 0
    today = datetime.date.today()

    for movie in movies:
        if not movie.get("Poster"):
            skipped_count += 1
            continue
        vd_raw = movie.get("vd")
        if vd_raw is not None:
            try:
                if today < parse_vd(vd_raw):
                    skipped_count += 1
                    continue
            except ValueError:
                pass
        tasks.append(movie)

    validated_count = len(tasks)
    confirmed = removed_http = removed_network = 0

    try:
        from tqdm import tqdm
        pbar = tqdm(total=validated_count, desc="Validating posters", unit="movie")
    except ImportError:
        pbar = None
        print(f"Validating {validated_count} posters...")

    start_time = time.time()

    if tasks:
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            future_to_movie = {executor.submit(validate_movie, mv): mv for mv in tasks}
            for future in concurrent.futures.as_completed(future_to_movie):
                movie = future_to_movie[future]
                try:
                    success, failure_type = future.result()
                    if success:
                        confirmed += 1
                    elif failure_type == 'http':
                        removed_http += 1
                    else:
                        removed_network += 1
                except Exception:
                    removed_network += 1
                    movie["Poster"] = None
                    movie["vd"] = next_vd()
                if pbar:
                    pbar.update(1)
        if pbar:
            pbar.close()

    elapsed = time.time() - start_time
    print("\n--- Poster Validation Summary ---")
    print(f"Total movies                 : {total_movies}")
    print(f"Skipped (no poster / not due): {skipped_count}")
    print(f"Validated (attempted)        : {validated_count}")
    print(f"Posters confirmed            : {confirmed}")
    print(f"Posters removed (HTTP)       : {removed_http}")
    print(f"Failed validations (network) : {removed_network}")
    print(f"Total execution time         : {elapsed:.2f}s")
    print("--------------------------------\n")

    # ---- Compact output ----
    def compact(m):
        out = {"n": m["Title"]}
        if m.get("Poster"):    out["p"]  = m["Poster"]
        if m.get("lp"):        out["lp"] = m["lp"]
        if m.get("Genres"):    out["g"]  = sorted(m["Genres"])
        if m.get("Rating"):    out["r"]  = m["Rating"]
        if m.get("Duration"):  out["d"]  = m["Duration"]
        if m.get("EventDate"): out["e"]  = m["EventDate"]
        if m.get("Languages"): out["l"]  = sorted(m["Languages"])
        if m.get("vd"):        out["vd"] = m["vd"]
        return out

    output = {}
    for tk, m in merged.items():
        mid = m.get("id") or f"_t_{tk}"
        base, i = mid, 0
        while mid in output:
            i += 1
            mid = f"{base}_{i}"
        output[mid] = compact(m)

    with open(MASTER_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(f"✅ Synced {len(output)} movies")


if __name__ == "__main__":
    main()
