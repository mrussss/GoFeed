"""以已核验的选片表为准处理文件，复用磁盘缓存，统一去除音轨。"""

import json
import subprocess
from pathlib import Path

from fetch import fetch, raw, root, save, sha
from profiles import profiles
from review import probe

here = Path(__file__).parent


def convert(key, creator, caption):
    a = approved[key].copy()
    assert sha(raw / key) == a["source_sha256"]
    category = profiles[creator][0]
    folder = root / category
    folder.mkdir(exist_ok=True)
    video = folder / (key + ".mp4")
    cover = folder / (key + ".jpg")
    title, description, tag = caption.split("|")
    tags = [
        {
            "pets": "萌宠",
            "food": "美食",
            "travel": "旅行",
            "nature": "自然",
            "sports": "运动",
            "lifestyle": "城市",
            "cars": "汽车",
            "technology": "科技",
        }[category],
        tag,
    ]
    if not video.exists():
        tmp = video.with_suffix(".part.mp4")
        args = [
            "ffmpeg",
            "-loglevel",
            "error",
            "-y",
            "-i",
            raw / key,
            "-map",
            "0:v:0",
            "-an",
            "-map_metadata",
            "-1",
        ]
        if key == "57204276":
            args += ["-t", "59"]
        args += [
            "-vf",
            "scale='min(1280,iw)':'min(1280,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1",
            "-c:v",
            "libx264",
            "-threads",
            "4",
            "-preset",
            "veryfast",
            "-pix_fmt",
            "yuv420p",
            "-crf",
            "22",
            "-movflags",
            "+faststart",
            tmp,
        ]
        subprocess.run(args, check=True)
        tmp.replace(video)
    if not cover.exists():
        # 手动复核过的焦点与取景时刻优先，其他作品取代表帧。
        at = {
            "202826709": 8,
            "72341149": 13,
            "188211159": 6,
            "132481786": 9,
            "155333920": 2.6,
        }.get(key)
        select = (
            ["-ss", str(at), "-i", video]
            if at
            else ["-i", video, "-vf", "thumbnail=60"]
        )
        tmp = cover.with_suffix(".part.jpg")
        subprocess.run(
            [
                "ffmpeg",
                "-loglevel",
                "error",
                "-y",
                *select,
                "-frames:v",
                "1",
                "-q:v",
                "2",
                tmp,
            ],
            check=True,
        )
        tmp.replace(cover)
    assert 0 < video.stat().st_size < 200 * 1024**2 and cover.stat().st_size
    mod = "去除音轨，等比缩放至长边不超过 1280，转 H.264，抽帧制作封面。"
    if key == "57204276":
        mod += "截取前 59 秒。"
    a.update(
        category=category,
        creator_key=creator,
        title=title,
        description=description + " " + " ".join("#" + t for t in tags),
        tags=tags,
        video_path=str(video),
        cover_path=str(cover),
        output_sha256=sha(video),
        cover_sha256=sha(cover),
        modifications=mod,
        attribution_text=a["source_title"]
        + " · "
        + a["original_author"]
        + " · "
        + a["license_name"],
    )
    return a


def inspect(a):
    source = probe(raw / a["asset_id"])
    a["streams"] = [
        {
            key: v.get(key)
            for key in ("codec_name", "width", "height", "avg_frame_rate", "codec_type")
        }
        for v in source["streams"]
    ]
    dest = probe(a["video_path"])
    v = dest["streams"][0]
    assert (
        v["codec_name"] == "h264"
        and v["pix_fmt"] == "yuv420p"
        and len(dest["streams"]) == 1
    )
    a.update(
        duration=float(dest["format"]["duration"]), width=v["width"], height=v["height"]
    )
    return a


if __name__ == "__main__":
    import sys

    rows = []
    approved = json.loads((here / "sources.json").read_text())
    comments = dict(
        line.split(" ", 1) for line in (here / "comments.txt").read_text().splitlines()
    )
    for line in (here / "selection.txt").read_text().splitlines():
        key, creator, caption = line.split(" ", 2)
        src = approved[key]
        fetch(src)
        if sha(raw / key) != src["source_sha256"]:
            raise ValueError("原始文件已变化，请重新审核 " + key)
        rows.append(convert(key, int(creator), caption))
        rows[-1]["comments"] = comments[key].split("|") if key in comments else []
        print(key, flush=True)
    if "--encode-only" not in sys.argv:
        assert (
            len({a["output_sha256"] for a in rows})
            == len(rows)
            == len({a["source_sha256"] for a in rows})
        )
        save(root / "manifest.json", [inspect(a) for a in rows])
        credits = "# GoFeed 演示影像署名\n\n视频与封面改编沿用各项原许可。虚拟账号仅作演示。\n\n"
        for a in rows:
            credits += f"- {a['asset_id']} [{a['source_title']}]({a['source_page']}) · {a['original_author']} · [{a['license_name']}]({a['license_url']}) · {a['modifications']}\n"
        (root / "credits.md").write_text(credits)
