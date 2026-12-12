"""本地 Compose 导入。中断时复查作者作品和评论，不直接改业务表。"""

import fcntl
import json
import os
import random
import sys
import time
import uuid
from pathlib import Path

import requests
from fetch import save, sha
from profiles import profiles, root

base = "http://127.0.0.1:8080/"
statefile = root / "state.json"
state = {"accounts": {}, "videos": {}, "actions": {}}
tokens = {}
password = (
    os.getenv("GOFEED_DEMO_PASSWORD") or Path(".run/demo-password").read_text().strip()
)


def post(route, user=None, file=None, **data):
    for attempt in range(4):
        headers = {}
        if user is not None:
            if user not in tokens:
                login = post(
                    "account/login", username=profiles[user][1], password=password
                )
                tokens[user] = login["token"]
                assert login["account_id"] == state["accounts"][str(user)]
            headers = {"Authorization": "Bearer " + tokens[user]}
        opts = (
            {"json": data}
            if not file
            else {"files": {"file": (Path(file).name, Path(file).read_bytes())}}
        )
        res = requests.post(base + route, headers=headers, timeout=45, **opts)
        if res.status_code == 429:
            print("等待限流窗口", route, flush=True)
            time.sleep(62)
            continue
        if res.status_code == 401 and user is not None:
            tokens.pop(user, None)
            continue
        if res.status_code != (202 if route == "like/like" else 200):
            raise RuntimeError((route, res.status_code, res.text[:100]))
        return res.json()
    raise RuntimeError(route)


def persist():
    save(statefile, state)


def account(i):
    return state["accounts"][str(i)]


def setup():
    for i, (_, name, _, _) in enumerate(profiles):
        a = post("account/findByUsername", username=name)
        assert a["bio"].startswith("GoFeed 演示") and a["username"] == name
        if state["accounts"].setdefault(str(i), a["id"]) != a["id"]:
            raise RuntimeError("账号与导入映射不一致")
        persist()
        if not a.get("avatar_url"):
            post("account/uploadAvatar", i, root / "avatars" / f"{i}.png")
    for i in range(13):
        for j in range(12) if i == 12 else [(i + 1) % 12, (i + 3) % 12, (i + 7) % 12]:
            action = f"follow-{i}-{j}"
            if action in state["actions"]:
                continue
            if not post("social/isFollowing", i, vlogger_id=account(j))["is_following"]:
                post("social/follow", i, vlogger_id=account(j))
            state["actions"][action] = True
            persist()
    post("feed/listByFollowing", 12)


def publish(a):
    key = a["asset_id"]
    i = a["creator_key"]
    v = state["videos"].setdefault(key, {"author_id": account(i)})
    assert v["author_id"] == account(i)
    if "video_id" in v:
        row = post("video/getDetail", id=v["video_id"])
        if row["author_id"] != account(i) or row["play_url"] != v["play_url"]:
            raise RuntimeError("实例与导入映射不一致")
        return v["video_id"]
    existing = post("video/listByAuthorID", author_id=account(i))
    if "play_url" not in v and any(row["title"] == a["title"] for row in existing):
        raise RuntimeError("发现同名作品，请先核查或恢复 state.json")
    for kind, route, field in [
        ("video", "uploadVideo", "play_url"),
        ("cover", "uploadCover", "cover_url"),
    ]:
        file = a[kind + "_path"]
        assert (
            sha(Path(file)) == a["output_sha256" if kind == "video" else "cover_sha256"]
        )
        if field not in v:
            v[field] = post("video/" + route, i, file)["url"]
            persist()
    match = next((row for row in existing if row["play_url"] == v["play_url"]), None)
    if not match:
        if v.get("pending"):
            raise RuntimeError("发布结果待核查 " + key)
        v["pending"] = True
        persist()
        match = post(
            "video/publish",
            i,
            title=a["title"],
            description=a["description"],
            play_url=v["play_url"],
            cover_url=v["cover_url"],
        )
    v.pop("pending", None)
    v["video_id"] = match["id"]
    persist()
    print("已发布", key, match["id"], a["title"], flush=True)
    return match["id"]


def engage(a, vid):
    rng = random.Random(a["asset_id"])
    users = [i for i in range(13) if i != a["creator_key"]]
    rng.shuffle(users)
    for i in users[: rng.randint(1, 5)]:
        key = f"like-{vid}-{i}"
        if key in state["actions"]:
            continue
        if not post("like/isLiked", i, video_id=vid)["is_liked"]:
            post(
                "like/like",
                i,
                request_id=str(uuid.uuid5(uuid.NAMESPACE_URL, "gofeed-demo-" + key)),
                video_id=vid,
                desired_liked=True,
            )
        for _ in range(30):
            time.sleep(0.12)
            if post("like/isLiked", i, video_id=vid)["is_liked"]:
                break
        else:
            raise RuntimeError("等待点赞落库 " + key)
        state["actions"][key] = True
        persist()
    for i, content in zip(users[::-1], a.get("comments", [])):
        key = f"comment-{vid}-{i}"
        if key in state["actions"]:
            continue
        page = post("comment/list", video_id=vid)
        if not any(
            c["content"] == content and c["author_id"] == account(i)
            for c in page["items"]
        ):
            if page["has_more"]:
                raise RuntimeError("需核对历史评论")
            post("comment/publish", i, video_id=vid, content=content)
        state["actions"][key] = True
        persist()


if __name__ == "__main__":
    lock = (root / "seed.lock").open("w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if statefile.exists():
        state = json.loads(statefile.read_text())
    approved = json.loads((Path(__file__).parent / "sources.json").read_text())
    setup()
    for a in json.loads((root / "manifest.json").read_text())[
        : int(sys.argv[1]) if len(sys.argv) > 1 else None
    ]:
        if approved[a["asset_id"]]["source_sha256"] != a["source_sha256"]:
            raise ValueError("来源未经批准")
        vid = publish(a)
        engage(a, vid)
        time.sleep(0.2)
    credits = {}
    for a in json.loads((root / "manifest.json").read_text()):
        v = state["videos"].get(a["asset_id"], {})
        if v.get("video_id"):
            credits[v["play_url"]] = {
                field: a[field]
                for field in (
                    "source_title",
                    "source_page",
                    "original_author",
                    "license_name",
                    "license_url",
                    "modifications",
                )
            }
    Path("frontend/public").mkdir(exist_ok=True)
    save(Path("frontend/public/credits.json"), credits)
