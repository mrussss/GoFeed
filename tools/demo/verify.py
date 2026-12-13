"""从站点侧核对导入映射、媒体完整性、署名和实际互动数据。"""

import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

import requests
from profiles import profiles

if not __debug__:
    raise RuntimeError("请关闭 Python 优化模式，以保留素材与导入校验")

root = Path(".run/demo-materials")
state = json.loads((root / "state.json").read_text())
manifest = json.loads((root / "manifest.json").read_text())
web = "http://127.0.0.1:5173"
http = requests.Session()
http.trust_env = False  # 只验证回环地址，避免环境代理转发本机媒体。


def post(path, **data):
    res = http.post(web + "/api/" + path, json=data, timeout=15)
    res.raise_for_status()
    return res.json()


credits = http.get(web + "/credits.json", timeout=15).json()
videos = {}
cursor = {}
while True:
    page = post("feed/listLatest", limit=30, **cursor)
    for v in page["video_list"]:
        if v["id"] in videos:
            raise RuntimeError("分页重复")
        videos[v["id"]] = v
    if not page["has_more"]:
        break
    cursor = {"latest_time": page["next_time"], "id_before": page["next_id_before"]}
stats = Counter()
assert (
    len(manifest)
    == len({a["source_sha256"] for a in manifest})
    == len({a["output_sha256"] for a in manifest})
)
for a in manifest:
    v = state["videos"][a["asset_id"]]
    item = videos[v["video_id"]]
    assert (
        item["author"]["id"] == v["author_id"]
        and item["title"] == a["title"]
        and item["description"] == a["description"]
    )
    assert item["play_url"] == v["play_url"] and item["cover_url"] == v["cover_url"]
    credit = credits[item["play_url"]]
    assert all(
        credit[key] == a[key]
        for key in ("original_author", "source_page", "license_url", "modifications")
    )
    for field, digest in [("play_url", "output_sha256"), ("cover_url", "cover_sha256")]:
        res = http.get(web + item[field], timeout=30)
        res.raise_for_status()
        assert sha256(res.content).hexdigest() == a[digest]
    sample = http.get(
        web + item["play_url"], headers={"Range": "bytes=0-255"}, timeout=15
    )
    assert sample.status_code == 206 and sample.headers["Content-Type"] == "video/mp4"
    stats["likes"] += item["likes_count"]
    stats["comments"] += post("comment/list", video_id=item["id"])["total"]
    stats["videos"] += 1
for index, id in state["accounts"].items():
    user = post("account/getProfile", account_id=id)
    assert user["account"]["bio"] == profiles[int(index)][2]
    assert http.get(web + user["account"]["avatar_url"], timeout=15).ok
    stats["accounts"] += 1
    stats["follows"] += user["vlogger_count"]
print(stats)
print(Counter(a["category"] for a in manifest))
