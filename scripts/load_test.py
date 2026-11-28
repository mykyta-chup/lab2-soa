import argparse
import html
import random
import re
import statistics
import threading
import time
from collections import Counter

import httpx

GATEWAY = "http://localhost:8000"
GAME_IDS = list(range(1, 9))


def login(username: str, scope: str | None = None) -> str:
    with httpx.Client(timeout=15) as browser:
        to_keycloak = browser.get(f"{GATEWAY}/auth/login", params={"scope": scope} if scope else None)
        form = browser.get(to_keycloak.headers["location"])
        action = html.unescape(re.search(r'action="([^"]+)"', form.text).group(1))
        cookies = "; ".join(f"{k}={v}" for k, v in browser.cookies.items())
        back = browser.post(action, data={"username": username, "password": f"{username}-pass"},
                            headers={"cookie": cookies})
        session = browser.get(back.headers["location"])
        session.raise_for_status()
        return session.json()["access_token"]


class Token:
    def __init__(self, username: str, ttl: float = 240) -> None:
        self.username, self.ttl = username, ttl
        self.lock = threading.Lock()
        self.value, self.issued = login(username), time.time()

    def header(self) -> dict[str, str]:
        with self.lock:
            if time.time() - self.issued > self.ttl:
                self.value, self.issued = login(self.username), time.time()
            return {"authorization": f"Bearer {self.value}"}


class Stats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.status: Counter[str] = Counter()
        self.latency: list[float] = []
        self.last_trace: dict[str, str] = {}

    def record(self, name: str, response: httpx.Response | None, elapsed: float) -> None:
        with self.lock:
            code = str(response.status_code) if response is not None else "ERR"
            self.status[f"{name} {code}"] += 1
            self.latency.append(elapsed)
            if response is not None and "x-trace-id" in response.headers:
                self.last_trace[name] = response.headers["x-trace-id"]


def call(client: httpx.Client, stats: Stats, name: str, method: str, path: str, **kwargs):
    started = time.perf_counter()
    try:
        response = client.request(method, f"{GATEWAY}{path}", **kwargs)
    except httpx.HTTPError:
        response = None
    stats.record(name, response, time.perf_counter() - started)
    return response


def worker(token: Token, stats: Stats, stop: float, complete_ratio: float) -> None:
    with httpx.Client(timeout=15) as client:
        while time.time() < stop:
            auth = token.header()
            call(client, stats, "catalog", "GET", "/games")
            call(client, stats, "game", "GET", f"/games/{random.choice(GAME_IDS + [404])}")
            call(client, stats, "library", "GET", "/library/me", headers=auth)
            if random.random() < 0.1:
                call(client, stats, "no-token", "GET", "/library/me")

            added = call(client, stats, "add", "POST", "/library/items",
                         json={"game_id": random.choice(GAME_IDS)}, headers=auth)
            if added is not None and added.status_code == 409:
                mine = call(client, stats, "library", "GET", "/library/me", headers=auth)
                for item in (mine.json().get("items", []) if mine is not None else []):
                    if item["status"] != "Completing" and random.random() < 0.3:
                        call(client, stats, "remove", "DELETE", f"/library/items/{item['id']}",
                             headers=auth)
                        break
            if added is not None and added.status_code == 201:
                item_id = added.json()["item"]["id"]
                call(client, stats, "progress", "PATCH", f"/library/items/{item_id}",
                     json={"status": "Playing", "hours_played": round(random.uniform(1, 80), 1)},
                     headers=auth)
                if random.random() < complete_ratio:
                    call(client, stats, "complete", "POST", f"/library/items/{item_id}/complete",
                         json={"rating": random.randint(5, 10)}, headers=auth)
                else:
                    call(client, stats, "remove", "DELETE", f"/library/items/{item_id}",
                         headers=auth)
            time.sleep(random.uniform(0.05, 0.3))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--user", default="player")
    parser.add_argument("--complete-ratio", type=float, default=0.3)
    args = parser.parse_args()

    token = Token(args.user)
    stats = Stats()
    stop = time.time() + args.duration
    threads = [threading.Thread(target=worker, args=(token, stats, stop, args.complete_ratio))
               for _ in range(args.workers)]
    print(f"load: {args.workers} workers for {args.duration}s against {GATEWAY} as '{args.user}'")
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    total = sum(stats.status.values())
    q = statistics.quantiles(stats.latency, n=100)
    print(f"requests: {total}, throughput: {total / args.duration:.1f} req/s")
    print(f"client latency p50={q[49] * 1000:.0f}ms p95={q[94] * 1000:.0f}ms p99={q[98] * 1000:.0f}ms")
    for key, count in sorted(stats.status.items()):
        print(f"  {key:<16} {count}")
    for name, trace_id in sorted(stats.last_trace.items()):
        print(f"  last trace of {name:<9} {trace_id}")


if __name__ == "__main__":
    main()
