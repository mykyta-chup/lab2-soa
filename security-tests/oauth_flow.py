import html
import re

import httpx

GATEWAY = "http://localhost:8000"


def login(username: str, password: str | None = None, scope: str | None = None) -> dict:
    password = password or f"{username}-pass"
    with httpx.Client(timeout=15) as browser:
        params = {"scope": scope} if scope else None
        to_keycloak = browser.get(f"{GATEWAY}/auth/login", params=params)
        assert to_keycloak.status_code == 302, to_keycloak.text
        form = browser.get(to_keycloak.headers["location"])
        action = html.unescape(re.search(r'action="([^"]+)"', form.text).group(1))
        cookies = "; ".join(f"{name}={value}" for name, value in browser.cookies.items())
        back = browser.post(action, data={"username": username, "password": password},
                            headers={"cookie": cookies})
        assert back.status_code == 302, "login failed"
        callback = back.headers["location"]
        assert callback.startswith(f"{GATEWAY}/auth/callback"), callback
        session = browser.get(callback)
        session.raise_for_status()
        return session.json()


if __name__ == "__main__":
    import json
    import sys

    result = login(sys.argv[1] if len(sys.argv) > 1 else "player")
    result["access_token"] = result["access_token"][:40] + "..."
    result["refresh_token"] = (result.get("refresh_token") or "")[:20] + "..."
    print(json.dumps(result, indent=2, ensure_ascii=False))
