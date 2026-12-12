"""从原始视频抽三帧，生成供选片与撰写中文文案的联系表。"""

import io
import json
import subprocess
import sys

from fetch import raw, root
from PIL import Image, ImageDraw


def probe(path):
    return json.loads(
        subprocess.check_output(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_streams",
                "-show_format",
                "-of",
                "json",
                path,
            ]
        )
    )


def frame(path, sec):
    return Image.open(
        io.BytesIO(
            subprocess.check_output(
                [
                    "ffmpeg",
                    "-loglevel",
                    "error",
                    "-ss",
                    str(sec),
                    "-i",
                    path,
                    "-frames:v",
                    "1",
                    "-vf",
                    "scale=200:200:force_original_aspect_ratio=decrease",
                    "-f",
                    "image2pipe",
                    "-vcodec",
                    "png",
                    "-",
                ]
            )
        )
    )


if __name__ == "__main__":
    ids = sys.argv[1:] or [
        f.stem for f in sorted(raw.glob("*.json"), key=lambda f: f.stat().st_mtime)
    ]
    out = Image.new("RGB", (1080, ((len(ids) + 2) // 3) * 158), "#212223")
    draw = ImageDraw.Draw(out)
    for j, key in enumerate(ids):
        x, y = j % 3 * 360, j // 3 * 158
        try:
            import re

            report = subprocess.run(
                ["ffmpeg", "-i", raw / key], check=False, capture_output=True, text=True
            ).stderr
            h, m, s = re.search(r"Duration: (\d+):(\d+):([.\d]+)", report).groups()
            duration = int(h) * 3600 + int(m) * 60 + float(s)
            draw.text((x, y), f"{key}    {duration:.1f}s", fill="white", font_size=15)
            for n, t in enumerate([0.12, 0.45, 0.8]):
                im = frame(raw / key, duration * t)
                im.thumbnail((118, 135))
                out.paste(im, (x + n * 120, y + 20))
        except (
            OSError,
            ValueError,
            KeyError,
            subprocess.SubprocessError,
            IndexError,
        ) as e:
            print(key, e)
    out.save(root / "review.jpg", quality=90)
