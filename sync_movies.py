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
LP_CACHE_FILE = Path("lp_cache.json")

OLD_POSTER = "https://in.bmscdn.com/events/moviecard/"
NEW_POSTER = "https://assets-in.bmscdn.com/iedb/movies/images/mobile/listing/xlarge/"

VALIDATION_DAYS = 30
MAX_WORKERS = 10
REQUEST_TIMEOUT = 10
MAX_RETRIES = 3
BACKOFF_FACTOR = 1

LP_RETRY_DAYS = 7
LP_WORKERS = 5
LP_TIMEOUT = 15
BMS_MOVIE_PAGE = "https://in.bookmyshow.com/movies/{slug}/{code}"

BMS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

# ================= HELPERS =================

def normalize(title: str):
    t = title.lower()
    t = re.sub(r"\([^)]*\)", "", t)
    t = re.sub(r"[^a-z0-9]+", "", t)
    return t.strip()


def title_slug(title: str) -> str:
    s = title.lower()
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"[^a-z0-9]+", "-", s)
    s = re.sub(r"-+", "-", s).strip("-")
    return s


def fix_poster(url, title=None):
    if not url:
        return None
    if title and title.lower() == "dhurandhar the revenge":
        return "/images/d2.jpg"
    if url.startswith(OLD_POSTER):
        url = url.replace(OLD_POSTER, NEW_POSTER)
    return url


def is_local(url):
    return isinstance(url, str) and url.startswith("/") and not url.startswith("//")


def score(m):
    """Score an internal-format movie (long keys)."""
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
        # Old array format — re-key by id
        out = {}
        for m in data:
            mid = (m.get("DefaultEventCode") or m.get("id")
                   or f"_t_{normalize(m.get('Title',''))}")
            out[mid] = m
        return out
    return data


def get_poster_from_master(m):
    """Extract the best available Poster from either new or legacy master entry."""
    # New format: `p`
    if "p" in m:
        return m["p"]
    # Old format: prefer explicit `New Poster` (already validated/fixed)
    np = m.get("New Poster")
    if np:
        return np
    # Old format: `New Poster` missing or was null → retry with raw Poster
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
    """Validates movie['Poster'] in-place. Nulls it on failure."""
    url = movie.get("Poster")
    if not url:
        return (False, None)

    # Custom local override — always considered valid
    if is_local(url):
        movie["vd"] = next_vd()
        return (True, None)

    is_valid, failure_type = check_poster(url)
    movie["vd"] = next_vd()

    if is_valid:
        return (True, None)

    movie["Poster"] = None
    return (False, failure_type)


# ================= LP RESOLUTION =================

def load_lp_cache():
    if LP_CACHE_FILE.exists():
        try:
            with open(LP_CACHE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_lp_cache(cache):
    with open(LP_CACHE_FILE, "w", encoding="utf-8") as f:
        json.dump(cache, f, indent=2, ensure_ascii=False)


def _lp_cache_usable(entry, code):
    if not entry or entry.get("code") != code:
        return False
    if entry.get("status") == "ok":
        return True
    try:
        resolved = datetime.date.fromisoformat(entry.get("resolved_at", "1970-01-01"))
    except ValueError:
        return False
    return (datetime.date.today() - resolved).days < LP_RETRY_DAYS


def _probe_cdn(title, code):
    slug = title_slug(title)
    code_lc = code.lower()
    bases = (
        "https://assets-in.bmscdn.com/iedb/movies/images/mobile/listing/medium",
        "https://assets-in.bmscdn.com/iedb/movies/images/mobile/listing/xlarge",
    )
    for base in bases:
        url = f"{base}/{slug}-{code_lc}.jpg"
        try:
            r = requests.head(url, headers=BMS_HEADERS,
                              timeout=LP_TIMEOUT, allow_redirects=True)
            if r.status_code == 200:
                return url
        except requests.exceptions.RequestException:
            continue
    return None


def _scrape_movie_page(title, code):
    slug = title_slug(title)
    page_url = BMS_MOVIE_PAGE.format(slug=slug, code=code)
    try:
        r = requests.get(page_url, headers=BMS_HEADERS,
                         timeout=LP_TIMEOUT, allow_redirects=True)
        if r.status_code != 200:
            return None
        html = r.text
        for m in re.finditer(
            r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
            html,
        ):
            u = m.group(1)
            if "listing" in u or "/mobile/" in u:
                return u
        for field in ("EventImageUrl", "LandscapePosterUrl", "MovieImageUrl",
                      "LandscapeImageUrl", "PosterLandscapeUrl"):
            m = re.search(rf'"{field}"\s*:\s*"([^"]+)"', html)
            if m and "bmscdn.com" in m.group(1):
                return m.group(1)
        m = re.search(
            r'https://assets-in\.bmscdn\.com/iedb/movies/images/[^"\\\s]+'
            r'(?:listing|landscape)[^"\\\s]*\.(?:jpg|jpeg|png|webp)',
            html,
        )
        if m:
            return m.group(0)
        return None
    except requests.exceptions.RequestException:
        return None


def resolve_lp(title, code):
    if not title or not code:
        return None, "missing_inputs"
    url = _probe_cdn(title, code)
    if url:
        return url, "cdn"
    url = _scrape_movie_page(title, code)
    if url:
        return url, "page"
    return None, "fail"


def resolve_all_lps(merged, lp_cache):
    tasks = []
    for tk, movie in merged.items():
        code = movie.get("id")
        if not code:
            continue
        cached = lp_cache.get(tk)
        if _lp_cache_usable(cached, code):
            if cached.get("status") == "ok" and cached.get("lp"):
                movie["lp"] = cached["lp"]
            continue
        tasks.append((tk, movie.get("Title"), code))

    if not tasks:
        return

    print(f"Resolving LP for {len(tasks)} movie(s)...")
    start = time.time()
    ok = fail = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=LP_WORKERS) as ex:
        futures = {ex.submit(resolve_lp, t, c): (tk, c)
                   for tk, t, c in tasks}
        for fut in concurrent.futures.as_completed(futures):
            tk, code = futures[fut]
            try:
                url, method = fut.result()
            except Exception:
                url, method = None, "error"

            if url:
                merged[tk]["lp"] = url
                lp_cache[tk] = {"lp": url, "code": code, "method": method,
                                "resolved_at": datetime.date.today().isoformat(),
                                "status": "ok"}
                ok += 1
            else:
                lp_cache[tk] = {"lp": None, "code": code, "method": method,
                                "resolved_at": datetime.date.today().isoformat(),
                                "status": "fail"}
                fail += 1

    save_lp_cache(lp_cache)
    print(f"LP resolved: {ok} ok, {fail} failed in {time.time()-start:.1f}s\n")


# ================= MAIN =================

def main():
    source = load_json(SOURCE_FILE) or []
    master = load_master(MASTER_FILE)
    lp_cache = load_lp_cache()

    merged = {}  # normalize(title) -> internal long-name dict

    # ---- Load master ----
    for mid, m in master.items():
        title = m.get("n") or m.get("Title")
        if not title:
            continue
        tk = normalize(title)
        if tk in merged:            # duplicate title -> keep first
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
        s = score({**m, "Poster": m.get("Poster"), "Genres": m.get("Genres")})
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
                cur["vd"] = None    # force re-validation of new URL
            cur["Genres"].update(m.get("Genres") or [])
            for v in m.get("Variants") or []:
                lang = v.get("Language")
                if lang:
                    cur["Languages"].add(lang)

    # ---- LP resolution ----
    resolve_all_lps(merged, lp_cache)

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

    # ---- Compact output (keyed by id, short field names, no nulls) ----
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
        while mid in output:              # collision safety
            i += 1
            mid = f"{base}_{i}"
        output[mid] = compact(m)

    with open(MASTER_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(f"✅ Synced {len(output)} movies")


if __name__ == "__main__":
    main()
