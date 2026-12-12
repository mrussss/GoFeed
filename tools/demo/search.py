"""在 Commons 收集候选；只有经选片表明确批准的素材才会下载。"""

import html
import json
import re
import time
from pathlib import Path

import requests

root = Path(".run/demo-materials")
root.mkdir(parents=True, exist_ok=True)
session = requests.Session()
session.headers["User-Agent"] = (
    "GoFeed-Demo/1.0 (https://github.com/mrussss/GoFeed/issues)"
)


def request(url, **args):
    for attempt in range(4):
        time.sleep(1 + attempt * 2)
        try:
            res = session.get(url, timeout=40, **args)
            if res.status_code == 429:
                time.sleep(int(res.headers.get("Retry-After", 60)))
            res.raise_for_status()
            return res
        except requests.RequestException:
            if attempt == 3:
                raise


topics = {
    "pets": "kitten,puppy,cat playing,dog playing",
    "food": "cooking,baking,coffee making,street food",
    "travel": "waterfall,train ride,coast,mountain view",
    "technology": "robot,3D printer,space animation,solar flare",
    "lifestyle": "city timelapse,rain street,tram,night city",
    "sports": "surfing,skateboarding,cycling,skiing",
    "cars": "racing cars,rally car,vintage cars,drifting car",
    "nature": "ocean waves,bird,forest,butterfly",
}


def search(term):
    params = {
        "action": "query",
        "generator": "search",
        "gsrnamespace": 6,
        "gsrsearch": term + " filetype:video",
        "gsrlimit": 50,
        "prop": "imageinfo",
        "iiprop": "url|mime|size|extmetadata|metadata",
        "format": "json",
    }
    for _ in range(2):
        data = request("https://commons.wikimedia.org/w/api.php", params=params).json()
        if "error" in data:
            raise ValueError(data["error"])
        for p in data.get("query", {}).get("pages", {}).values():
            i = p["imageinfo"][0]

            def field(key, i=i):
                return " ".join(
                    html.unescape(
                        re.sub(
                            "<[^>]*>",
                            "",
                            i["extmetadata"].get(key, {}).get("value", ""),
                        )
                    ).split()
                )

            length = next(
                (v["value"] for v in i.get("metadata", []) if v["name"] == "length"), 0
            )
            yield {
                "asset_id": str(p["pageid"]),
                "source_title": p["title"][5:],
                "source_page": i["descriptionurl"],
                "source_download_url": i["url"].split("?")[0],
                "original_author": field("Artist"),
                "license_name": field("LicenseShortName"),
                "license_url": field("LicenseUrl"),
                "description": field("ImageDescription")[:300],
                "size": i["size"],
                "width": i["width"],
                "height": i["height"],
                "duration": float(length),
                "mime": i["mime"],
            }
        if "continue" not in data:
            break
        params.update(data["continue"])


if __name__ == "__main__":
    for terms in zip(*(x.split(",") for x in topics.values())):
        for category, term in zip(topics, terms):
            path = root / (term + ".json")
            if path.exists():
                continue
            try:
                rows = list(search(term))
                path.write_text(json.dumps(rows, ensure_ascii=False))
                print(category, term, len(rows), flush=True)
            except (OSError, ValueError, KeyError, IndexError) as e:
                print(term, str(e)[:160], flush=True)
