import asyncio
import json
import os
import sys
from typing import Any

from a2a.helpers import new_text_part

from app.a2a_common import fetch_card, send, task_view

PRODUCER_URL = os.getenv("PRODUCER_URL", "http://127.0.0.1:9001")


def show(view: dict[str, Any], indent: str = "") -> None:
    print(f"{indent}task {view.get('task_id', '-')}: {view['state']}")
    if view.get("message"):
        print(f"{indent}  {view['message']}")
    for artifact in view.get("artifacts", []):
        print(f"{indent}  [{artifact['name']}] {artifact['text']}")
        for data in artifact["data"]:
            reports = data.pop("consumer_reports", [])
            print(f"{indent}  {json.dumps(data, ensure_ascii=False, sort_keys=True)}")
            for report in reports:
                print(f"{indent}  consumer report on {report['event']}:")
                show(report, indent + "    ")


async def main() -> None:
    card = await fetch_card(PRODUCER_URL)
    print(f"Agent Card: {card.name} v{card.version}, skills: {', '.join(s.id for s in card.skills)}")
    for text in sys.argv[1:] or [input("You: ")]:
        print(f"\nYou: {text}")
        show(task_view(await send(PRODUCER_URL, [new_text_part(text)])))


if __name__ == "__main__":
    asyncio.run(main())
