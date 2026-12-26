import asyncio
import os
import re
import time
from datetime import datetime, timedelta, timezone
import aiohttp
from aiohttp_socks import ProxyConnector

OUTPUT_POOL = "default.bag"
SOURCES_CACHE = "discovered_sources.txt"

# Базовые проверенные источники + к ним агент сам добавит свежие из GitHub Search
SEED_SOURCES = [
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/all.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
]

# Проверочный URL для оценки реальной работоспособности прокси по HTTPS
TEST_URL = "https://huggingface.co/robots.txt"

PROXY_REGEX = re.compile(
    r"(?:(https?|socks4|socks5):\/\/)?(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})",
    re.IGNORECASE,
)

async def discover_github_sources(session):
    """Ищет через GitHub Search API свежие репозитории с прокси за последние 3 дня."""
    found_urls = set(SEED_SOURCES)
    since_date = (datetime.now(timezone.utc) - timedelta(days=3)).strftime("%Y-%m-%d")
    queries = [
        f"free-proxy-list pushed:>{since_date}",
        f"socks5 proxy list pushed:>{since_date}",
        f"http proxy list pushed:>{since_date}",
    ]

    headers = {"Accept": "application/vnd.github+json", "User-Agent": "ProxyScoutAgent"}
    gh_token = os.environ.get("GITHUB_TOKEN")
    if gh_token:
        headers["Authorization"] = f"Bearer {gh_token}"

    api_search = "https://api.github.com/search/repositories"

    for q in queries:
        params = {"q": q, "sort": "updated", "order": "desc", "per_page": 10}
        try:
            async with session.get(api_search, params=params, headers=headers, timeout=15) as resp:
                if resp.status != 200:
                    continue
                data = await resp.json()
                for repo in data.get("items", []):
                    full_name = repo.get("full_name")
                    branch = repo.get("default_branch", "main")
                    if not full_name:
                        continue
                    candidates = [
                        f"https://raw.githubusercontent.com/{full_name}/{branch}/proxies/all/data.txt",
                        f"https://raw.githubusercontent.com/{full_name}/{branch}/proxies/all.txt",
                        f"https://raw.githubusercontent.com/{full_name}/{branch}/working_proxies.txt",
                        f"https://raw.githubusercontent.com/{full_name}/{branch}/socks5.txt",
                        f"https://raw.githubusercontent.com/{full_name}/{branch}/http.txt",
                        f"https://raw.githubusercontent.com/{full_name}/{branch}/proxy.txt",
                    ]
                    for cand_url in candidates:
                        try:
                            async with session.head(cand_url, timeout=6) as h_resp:
                                if h_resp.status == 200:
                                    found_urls.add(cand_url)
                        except Exception:
                            continue
        except Exception as e:
            print(f"[Поиск API] Ошибка запроса '{q}': {e}")

    with open(SOURCES_CACHE, "w", encoding="utf-8") as f:
        for u in sorted(found_urls):
            f.write(u + "\n")
    print(f"[Разведка] Актуальных источников собрано: {len(found_urls)}")
    return list(found_urls)

def parse_proxies(text, default_proto="http"):
    res = set()
    for match in PROXY_REGEX.finditer(text):
        proto = (match.group(1) or default_proto).lower()
        if proto == "https":
            proto = "http"
        ip, port = match.group(2), int(match.group(3))
        if 1 <= port <= 65535:
            res.add(f"{proto}://{ip}:{port}")
    return res

async def check_one(proxy_url, sem):
    async with sem:
        t0 = time.monotonic()
        try:
            conn = ProxyConnector.from_url(proxy_url, rdns=True)
            timeout = aiohttp.ClientTimeout(total=18, connect=10)
            async with aiohttp.ClientSession(connector=conn, timeout=timeout) as sess:
                async with sess.get(TEST_URL) as r:
                    if r.status == 200:
                        lat = int((time.monotonic() - t0) * 1000)
                        return (lat, proxy_url)
        except Exception:
            pass
        return None

async def main():
    async with aiohttp.ClientSession() as sess:
        sources = await discover_github_sources(sess)
        raw_proxies = set()
        for src in sources:
            try:
                default_proto = "socks5" if "socks5" in src.lower() else ("socks4" if "socks4" in src.lower() else "http")
                async with sess.get(src, timeout=15) as resp:
                    if resp.status == 200:
                        txt = await resp.text(errors="ignore")
                        parsed = parse_proxies(txt, default_proto)
                        print(f"  [Источник OK] {src} -> {len(parsed)} адресов")
                        raw_proxies.update(parsed)
            except Exception as e:
                print(f"  [Источник FAIL] {src} -> {e}")

    print(f"\n[Проверка] Всего уникальных кандидатов: {len(raw_proxies)}. Тестирую в облаке...")
    sem = asyncio.Semaphore(350)
    tasks = [asyncio.create_task(check_one(p, sem)) for p in raw_proxies]
    alive = []
    for fut in asyncio.as_completed(tasks):
        res = await fut
        if res:
            alive.append(res)

    alive.sort(key=lambda x: x[0])
    now_ts = int(time.time())
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    with open(OUTPUT_POOL, "w", encoding="utf-8") as f:
        f.write(f"# UPDATED_AT: {now_ts} | {now_str} | COUNT: {len(alive)}\n")
        for lat, p_url in alive:
            f.write(f"{p_url}\n")

    print(f"[Готово] Живых прокси сохранено в {OUTPUT_POOL}: {len(alive)}")

if __name__ == "__main__":
    asyncio.run(main())
