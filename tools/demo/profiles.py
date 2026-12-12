import json
import math

from PIL import Image, ImageDraw
from search import root

profiles = [
    ("pets", "橘子观察日记", "记录猫咪的好奇心和小脾气。", "ffae60"),
    ("pets", "毛球研究所", "研究毛茸茸的日常。", "cda1ff"),
    ("food", "一口烟火", "看看世界各地的锅里在煮什么。", "ff7863"),
    ("travel", "山海来信", "从山路到海边，收集远方的风景。", "58caba"),
    ("travel", "慢行地图", "车窗、缆车和沿途的风光。", "f9cc56"),
    ("technology", "像素实验室", "拆解机械运动与数字影像里的巧思。", "79a3ff"),
    ("lifestyle", "街角放映室", "留意城市醒来与睡去的时刻。", "e79aca"),
    ("lifestyle", "日常拾光", "收集雨天和街头的光影片段。", "a7d9ff"),
    ("sports", "动能日记", "追着浪花与速度看世界。", "b7de60"),
    ("cars", "公路档案", "老车、赛车场和弯道的瞬间。", "ff8565"),
    ("nature", "林间放映室", "把镜头留给花鸟虫鱼。", "9edc94"),
    ("nature", "海岸观测站", "观察海浪的形状和潮水的颜色。", "54c4ef"),
    ("viewer", "随风看世界", "浏览公开影像，欢迎交流。", "edbd79"),
]


def avatars():
    folder = root / "avatars"
    folder.mkdir(exist_ok=True)
    for i, (_, name, _, color) in enumerate(profiles):
        im = Image.new("RGB", (512, 512), "#" + color)
        d = ImageDraw.Draw(im)
        ink = "#1a2533"
        n = 4 + i % 6
        for j in range(n):
            a = math.tau * (j / n + i / 13)
            x = 256 + 122 * math.cos(a)
            y = 256 + 122 * math.sin(a)
            r = 72 + (i % 3) * 10
            if i % 2:
                d.rounded_rectangle((x - r, y - r, x + r, y + r), 38, ink)
            else:
                d.ellipse((x - r, y - r, x + r, y + r), ink)
        d.ellipse((125, 125, 387, 387), ink)
        for x in (211, 302):
            d.ellipse((x - 17, 217, x + 17, 275), "#" + color)
        d.arc((205, 255, 307, 326), 20, 160, "#" + color, 13)
        im.resize((256, 256), Image.Resampling.LANCZOS).save(folder / f"{i}.png")


if __name__ == "__main__":
    avatars()
    print(
        json.dumps(
            [
                {
                    "name": name,
                    "bio": ("GoFeed 演示创作者 · " if i != 12 else "GoFeed 演示观众 · ")
                    + bio,
                }
                for i, (_, name, bio, _) in enumerate(profiles)
            ],
            ensure_ascii=False,
        )
    )
