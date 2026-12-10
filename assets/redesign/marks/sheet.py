"""The marks' sheet: each mark next to queenmq (light, dark, one colour) and alone at 64, 32, 16 px.
python3 marks.py first; then python3 sheet.py writes out/marks-sheet.png"""
import os, subprocess
from PIL import Image, ImageDraw, ImageFont
import marks

HERE = os.path.dirname(os.path.abspath(__file__))
OUTD = os.path.join(HERE, "out")
PAPER, NIGHT, LABEL, INKT = (246, 242, 234), (21, 19, 17), (122, 115, 107), (17, 17, 17)
FONT = ImageFont.truetype("/System/Library/Fonts/Avenir Next.ttc", 19, index=0)
FONT_B = ImageFont.truetype("/System/Library/Fonts/Avenir Next.ttc", 26, index=2)
ROWS = (("crown", "the crown: band, three prongs, three jewels"),
        ("duck", "the duck: a rubber duck in one pipe, its head the q's ring"),
        ("kernel", "the kernel: the q's ring with a core"))


def png(svg_text, w=None, h=None):
    tmp = os.path.join(OUTD, "_t.svg")
    open(tmp, "w").write(svg_text)
    args = ["rsvg-convert"] + (["-w", str(w)] if w else []) + (["-h", str(h)] if h else []) + [tmp]
    raw = subprocess.run(args, capture_output=True, check=True).stdout
    open(tmp + ".png", "wb").write(raw)
    im = Image.open(tmp + ".png").convert("RGBA")
    os.remove(tmp); os.remove(tmp + ".png")
    return im


W = 1480
sheet = Image.new("RGB", (W, 850), PAPER)
d = ImageDraw.Draw(sheet)
d.text((40, 26), "Marks drawn with the letters' own pen", font=FONT_B, fill=INKT)
d.text((40, 62), "one pipe 24 wide on an x-height of 100, the q's ring, flat cuts, the same gaps  ·  "
       "at the word's own scale, so the strokes match exactly", font=FONT, fill=LABEL)
y = 112
for name, label in ROWS:
    d.text((40, y), label, font=FONT, fill=LABEL)
    y += 32
    x = 40
    hmax = 0
    for dark, acc in ((False, True), (True, True), (False, False)):
        im = png(marks.lockup(name, dark=dark, accent=acc), w=450)
        sheet.paste(im, (x, y), im)
        x += im.width + 20
        hmax = max(hmax, im.height)
    y += hmax + 12
    x = 40
    d.text((x, y + 22), "alone:", font=FONT, fill=LABEL)
    x += 70
    for dark in (False, True):
        for px in (64, 32, 16):
            im = png(marks.alone(name, dark=dark, pad=0.08), w=px)
            sheet.paste(im, (x, y + (64 - px) // 2), im)
            x += px + 12
        x += 16
    y += 64 + 40
sheet.save(os.path.join(OUTD, "marks-sheet.png"))
print(os.path.join(OUTD, "marks-sheet.png"))
