"""The duck-in-the-box proof sheet: the three tiles, real sizes, browser tabs, and next to queenmq.
python3 icon.py first; then python3 icon_sheet.py writes out/icon-sheet.png"""
import os, subprocess
from PIL import Image, ImageDraw, ImageFont
import icon as ic
import marks

HERE = os.path.dirname(os.path.abspath(__file__))
OUTD = os.path.join(HERE, "out")
PAPER, NIGHT, LABEL, INKT = (246, 242, 234), (21, 19, 17), (122, 115, 107), (17, 17, 17)
FONT = ImageFont.truetype("/System/Library/Fonts/Avenir Next.ttc", 19, index=0)
FONT_S = ImageFont.truetype("/System/Library/Fonts/Avenir Next.ttc", 15, index=0)
FONT_B = ImageFont.truetype("/System/Library/Fonts/Avenir Next.ttc", 26, index=2)


def png(svg_text, w=None, h=None):
    tmp = os.path.join(OUTD, "_t.svg")
    open(tmp, "w").write(svg_text)
    args = ["rsvg-convert"] + (["-w", str(w)] if w else []) + (["-h", str(h)] if h else []) + [tmp]
    raw = subprocess.run(args, capture_output=True, check=True).stdout
    open(tmp + ".png", "wb").write(raw)
    im = Image.open(tmp + ".png").convert("RGBA")
    os.remove(tmp); os.remove(tmp + ".png")
    return im


def tile(t, px):
    return png(ic.icon(t, pen=ic.pen_for(px), px=px), w=px)


W = 1400
sheet = Image.new("RGB", (W, 1400), PAPER)
d = ImageDraw.Draw(sheet)
d.text((40, 26), "The duck in the box", font=FONT_B, fill=INKT)
d.text((40, 62), "today's box corners (0.225 of the side)  ·  the letters' pen from 48 px up, a heavier pen at 32 and 16 px",
       font=FONT, fill=LABEL)

# row 1: the three tiles, big, on paper and on night
y = 110
for band, bg in enumerate((PAPER, NIGHT)):
    x0 = 40 + band * 680
    d.rectangle([x0, y, x0 + 640, y + 290], fill=bg if band else (234, 228, 218))
    x = x0 + 30
    for t in ("dark", "light", "yellow"):
        im = tile(t, 180)
        sheet.paste(im, (x, y + 30), im)
        x += 180 + 20
    lab = "on light pages" if band == 0 else "on dark pages"
    d.text((x0 + 30, y + 240), "dark      light      yellow  ·  " + lab, font=FONT, fill=LABEL if band == 0 else (170, 162, 152))

# row 2: real sizes
y = 440
d.text((40, y), "real pixels", font=FONT_B, fill=INKT)
d.text((190, y + 6), "180 (phone), 64, 48, 32, 16 (tab)", font=FONT, fill=LABEL)
for band, (bg, tiles) in enumerate(((PAPER, ("dark", "yellow")), (NIGHT, ("light", "yellow")))):
    by = y + 44 + band * 210
    d.rectangle([40, by, W - 40, by + 195], fill=bg)
    x = 70
    for t in tiles:
        for px in (180, 64, 48, 32, 16):
            im = tile(t, px)
            sheet.paste(im, (x, by + 8 + (180 - px)), im)
            x += px + 18
        x += 50
    zoom = tile(tiles[0], 16).resize((64, 64), Image.NEAREST)
    sheet.paste(zoom, (x, by + 8 + 116), zoom)
    d.text((x + 74, by + 160), "16 px, 4x", font=FONT_S, fill=LABEL)

# row 3: browser tabs
y = 920
d.text((40, y), "in a browser tab", font=FONT_B, fill=INKT)
for i, (bar, tabc, txt, t) in enumerate((((222, 216, 206), (246, 242, 234), INKT, "dark"),
                                        ((32, 30, 28), (52, 49, 46), (230, 225, 216), "light"))):
    x0 = 40 + i * 440
    d.rounded_rectangle([x0, y + 44, x0 + 410, y + 44 + 46], radius=10, fill=bar)
    d.rounded_rectangle([x0 + 8, y + 50, x0 + 250, y + 84], radius=8, fill=tabc)
    fav = tile(t, 16)
    sheet.paste(fav, (x0 + 20, y + 59), fav)
    d.text((x0 + 46, y + 56), "QueenMQ · docs", font=FONT_S, fill=txt)

# row 4: next to the word: the bare duck (the letters' pen) vs the box
y = 1060
d.text((40, y), "next to queenmq", font=FONT_B, fill=INKT)
d.text((290, y + 6), "left: the bare duck, same pen as the letters  ·  right: the box, its pen scaled down with it",
       font=FONT, fill=LABEL)
for i, dark in enumerate((False, True)):
    by = y + 50 + i * 150
    im = png(marks.lockup("duck", dark=dark), w=520)
    sheet.paste(im, (40, by), im)
    im2 = png(ic.box_lockup(dark=dark), w=560)
    sheet.paste(im2, (600, by), im2)

sheet.save(os.path.join(OUTD, "icon-sheet.png"))
print(os.path.join(OUTD, "icon-sheet.png"))
