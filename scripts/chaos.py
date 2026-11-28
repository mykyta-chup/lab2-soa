import sys

import httpx

from load_test import GATEWAY, login

ADMIN_SCOPES = "openid library:read library:write ratings:read analytics:read ops:admin"


def main() -> None:
    kind, value = sys.argv[1], sys.argv[2]
    auth = {"authorization": f"Bearer {login('admin', ADMIN_SCOPES)}"}
    with httpx.Client(timeout=15) as client:
        if kind == "latency":
            replicas = client.get(f"{GATEWAY}/discovery/library-service").json()["count"]
            reached: set[str] = set()
            for _ in range(replicas * 5):
                r = client.post(f"{GATEWAY}/library/faults", headers=auth,
                                json={"latency_ms": int(value)})
                reached.add(r.headers.get("x-routed-to", "?"))
                print(r.status_code, r.headers.get("x-routed-to"), r.json().get("faults"))
                if len(reached) >= replicas:
                    break
        elif kind == "consumer":
            r = client.post(f"{GATEWAY}/analytics/faults", headers=auth, json={"mode": value})
            print(r.status_code, r.json())
        else:
            raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
