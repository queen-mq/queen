"""The one-pipe duck in the rounded box (12-10): the app icon, the favicon, the avatar.

The box keeps today's icon's corners (0.225 of the side). The duck is centred on its own box and fills
FILL of the side's width. Two pens, like the sunflower's optical sizes: the letters' 24 from 48 px up,
a heavier one for 16-32 px (same centre lines, so only the stroke grows).
Tiles: dark (night box, paper duck, yellow bill), light (paper box, ink duck, gold bill),
yellow (the homepage's yellow, ink duck and ink bill: a gold bill vanishes on yellow).
python3 icon.py writes out/icon-*.svg; python3 icon_sheet.py builds the proof sheet."""
import os, re
import marks
import sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from marks import f, X, D1
from letters import INK, LIGHT, NIGHT, WHITE, YEL, GOLD

HERE = os.path.dirname(os.path.abspath(__file__))
RX_K = 0.225                      # today's icon corners
FILL = 0.70                       # the duck's width over the box's side
PEN_BIG, PEN_SMALL = 24.0, 36.0
TILES = {"dark": (NIGHT, LIGHT, YEL), "light": (LIGHT, INK, GOLD), "yellow": (YEL, INK, INK)}


def icon(tile="dark", pen=PEN_BIG, px=512, full_bleed=False):
    box, ink, bill = TILES[tile]
    body, (bx, by, bw, bh) = marks.duck(ink, bill, w=pen)
    side = bw / FILL
    cx, cy = bx + bw / 2, by + bh / 2
    vb = (cx - side / 2, cy - side / 2, side, side)
    rx = 0 if full_bleed else RX_K * side
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{" ".join(map(f, vb))}" width="{px}" height="{px}">'
            f'<rect x="{f(vb[0])}" y="{f(vb[1])}" width="{f(side)}" height="{f(side)}" rx="{f(rx)}" fill="{box}"/>'
            f'{body}</svg>')


def pen_for(px):
    return PEN_SMALL if px <= 32 else PEN_BIG


def box_lockup(dark=False, box_h=170.0, gap_frac=0.22, pad=0.45):
    """the box (box_h tall, centred on the x-height's middle) then the word, like the 11-25 logo"""
    tile = "light" if dark else "dark"
    inner = re.search(r"<svg[^>]*>(.*)</svg>", icon(tile), re.S).group(1)
    vbm = re.search(r'viewBox="([^"]+)"', icon(tile)).group(1).split()
    x0, y0, side = float(vbm[0]), float(vbm[1]), float(vbm[2])
    k = box_h / side
    top = -X / 2 - box_h / 2
    g = f'<g transform="translate(0,{f(top)}) scale({k:.5f}) translate({f(-x0)},{f(-y0)})">{inner}</g>'
    word_x = box_h * (1 + gap_frac)
    letters = marks.word_path()
    ink = LIGHT if dark else INK
    y_lo, y_hi = min(top, -X - 1.5), max(top + box_h, D1["D"])
    pp = pad * X
    vb = (-pp, y_lo - pp, word_x + 825 + 2 * pp, y_hi - y_lo + 2 * pp)
    bg = f'<rect x="{f(vb[0])}" y="{f(vb[1])}" width="{f(vb[2])}" height="{f(vb[3])}" fill="{NIGHT if dark else WHITE}"/>'
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{" ".join(map(f, vb))}" '
            f'width="{round(vb[2])}" height="{round(vb[3])}">{bg}{g}'
            f'<g fill="{ink}" transform="translate({f(word_x)},0)">{letters}</g></svg>')


if __name__ == "__main__":
    out = os.path.join(HERE, "out")
    os.makedirs(out, exist_ok=True)
    for t in TILES:
        open(os.path.join(out, f"icon-{t}.svg"), "w").write(icon(t))
        open(os.path.join(out, f"icon-{t}-small.svg"), "w").write(icon(t, pen=PEN_SMALL, px=32))
    open(os.path.join(out, "icon-dark-square.svg"), "w").write(icon("dark", full_bleed=True))
    for dark in (False, True):
        open(os.path.join(out, f"box-lockup-{'dark' if dark else 'light'}.svg"), "w").write(box_lockup(dark))
    print("ok")
