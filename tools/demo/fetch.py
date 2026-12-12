"""按人工初审的 Commons ID 下载；完成画面复核后再写入正式清单。"""

import datetime
import hashlib
import json
import re
import shutil
import sys

from search import request, root

if not __debug__:
    raise RuntimeError("请关闭 Python 优化模式，以保留素材与导入校验")

raw = root / "raw"
raw.mkdir(exist_ok=True)


def save(p, v):
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(v, ensure_ascii=False, indent=2))
    tmp.replace(p)


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def fetch(a):
    key = a["asset_id"]
    p = raw / key
    if p.exists() and sha(p) == a.get("source_sha256"):
        return
    assert a["original_author"] and a["source_page"].startswith(
        "https://commons.wikimedia.org/wiki/File:"
    )
    assert (
        (a["mime"].startswith("video/") or a["mime"] == "application/ogg")
        and 0 < a["size"] < 45000000
        and shutil.disk_usage(root).free > 500000000
    )
    assert re.fullmatch("CC BY(-SA)? [1-4]\\.0|CC BY(-SA)? 2.5|CC0", a["license_name"])
    assert re.match(
        "https?://creativecommons.org/(licenses/by(-sa)?/|publicdomain/zero/)",
        a["license_url"],
    )
    url = a["source_download_url"]
    assert url.startswith("https://upload.wikimedia.org/wikipedia/commons/")
    a.setdefault("rights_checked_at", datetime.date.today().isoformat())
    tmp = p.with_suffix(".part")
    tmp.write_bytes(request(url).content)
    if tmp.stat().st_size != a["size"]:
        raise ValueError("文件大小不一致")
    digest = sha(tmp)
    if a.get("source_sha256", digest) != digest:
        raise ValueError("下载与已批准的来源不一致")
    a["source_sha256"] = digest
    tmp.replace(p)
    save(raw / (key + ".json"), a)
    print(key, p.stat().st_size, flush=True)


if __name__ == "__main__":
    records = {
        a["asset_id"]: a
        for f in root.glob("*.json")
        if f.stem not in ("manifest", "rejected", "state")
        for a in json.loads(f.read_text())
    }
    for key in sys.argv[1:]:
        try:
            fetch(records[key])
        except (OSError, ValueError, AssertionError, KeyError) as e:
            print(key, repr(e), flush=True)
