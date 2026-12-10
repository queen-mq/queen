"""Marks drawn with the letters' own pen (12-10): to sit right next to "queenmq" and feel one piece.

Every mark uses the one-pipe rules of src/letters.py at the word's own scale (x-height X = 100):
one stroke 24 wide, rings of outer radius 51.5 (the q's bowl), ends cut flat, round-round gap 8.5.
Three ideas, one per mark:
- crown: the m of "mq" turned upside down, its middle leg raised: the name's crown, from its own letter;
- kernel: the q's ring with a solid core: "a kernel for distributed systems", the q's eye as a seed;
- duck: Queen's first mascot in one stroke: the q's ring is the head, a flat-cut pipe the bill, one pipe
  runs down the neck, round the belly and up into the tail.
python3 marks.py writes out/*.svg (marks alone and next to the word, light and dark)."""
import math, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "src"))
from letters import X, OV, D1, INK, LIGHT, NIGHT, WHITE, YEL, GOLD  # noqa: E402

W = D1["w"]                      # 24: the pipe
RO = X / 2 + OV                  # 51.5: the q's bowl, outside
RC = RO - W / 2                  # 39.5: its centre line
GAP_RR = D1["rr"]                # 8.5: round to round


def f(v):
    s = f"{v:.2f}".rstrip("0").rstrip(".")
    return "0" if s in ("-0", "") else s


def pipe(d, color, cap="butt", w=W):
    return (f'<path d="{d}" fill="none" stroke="{color}" stroke-width="{f(w)}" stroke-linecap="{cap}" '
            f'stroke-linejoin="round"/>')


def ring(cx, cy, color, w=W):
    return f'<circle cx="{f(cx)}" cy="{f(cy)}" r="{f(RC)}" fill="none" stroke="{color}" stroke-width="{f(w)}"/>'


# ---------------------------------------------------------------- the marks, each with its bbox
def crown(ink, accent, band=130.0, tilt=12.0, h_o=84.0, h_m=98.0):
    """a band and three prongs (the outer two leaning out), each topped by a dot (a jewel) one
    round-round gap above its flat cut; the bends are the letters' rounded corners (round joins)"""
    yb = -W / 2                                   # the band's centre line: its underside on the baseline
    t = math.radians(tilt)
    L = (0.0, yb); R = (band, yb)
    Lt = (L[0] - h_o * math.sin(t), yb - h_o * math.cos(t))
    Rt = (R[0] + h_o * math.sin(t), yb - h_o * math.cos(t))
    M0, Mt = (band / 2, yb), (band / 2, yb - h_m)
    d = f"M{f(Lt[0])},{f(Lt[1])} L{f(L[0])},{f(L[1])} L{f(R[0])},{f(R[1])} L{f(Rt[0])},{f(Rt[1])}"
    body = pipe(d, ink) + pipe(f"M{f(M0[0])},{f(M0[1])} L{f(Mt[0])},{f(Mt[1])}", ink)
    rj = W / 2
    k = GAP_RR + rj
    dots = [(Lt[0] - k * math.sin(t), Lt[1] - k * math.cos(t)), (Mt[0], Mt[1] - k),
            (Rt[0] + k * math.sin(t), Rt[1] - k * math.cos(t))]
    body += "".join(f'<circle cx="{f(x)}" cy="{f(y)}" r="{f(rj)}" fill="{accent or ink}"/>' for x, y in dots)
    x0 = min(Lt[0], dots[0][0]) - rj
    x1 = max(Rt[0], dots[2][0]) + rj
    y0 = dots[1][1] - rj
    return body, (x0, y0, x1 - x0, 0 - y0)


def kernel(ink, accent):
    """the q's ring, and inside it a solid core, round-round gap from the ring (ink: a yellow core
    read as a fried egg)"""
    core = RO - W - GAP_RR - 1.5                # 17.5
    cx, cy = RO, -X / 2
    body = ring(cx, cy, ink) + f'<circle cx="{f(cx)}" cy="{f(cy)}" r="{f(core)}" fill="{ink}"/>'
    return body, (0, -X - OV, 2 * RO, 2 * RO)


def duck(ink, accent, cx=30.0, r1=40.0, yc=70.0, belly=70.0, r2=40.0, tail=46.0, tail_deg=25.0,
         bill=30.0, bill_y=6.0, back=True, back_deg=148.0, w=W):
    """a rubber duck in one pipe, facing right: head = the q's ring; from under its front the chest
    goes straight down, turns (radius r1) into a flat belly, turns up again at the back (r2) and
    leaves as the tail, leaning back by tail_deg; the bill = a short flat-cut pipe out of the head"""
    y0 = math.sqrt(RC ** 2 - cx ** 2)                       # where the chest leaves the head's ring
    xb = cx - r1                                            # the belly's front end
    yb = yc + r1                                            # the belly's centre line
    xr = xb - belly                                         # its back end
    rx, ry = xr - r2, yb - r2                               # the back's top, vertical
    t = math.radians(tail_deg)
    tx, ty = rx - tail * math.sin(t), ry - tail * math.cos(t)
    body_d = (f"M{f(cx)},{f(y0)} L{f(cx)},{f(yc)} A{f(r1)},{f(r1)} 0 0 1 {f(xb)},{f(yb)} "
              f"L{f(xr)},{f(yb)} A{f(r2)},{f(r2)} 0 0 1 {f(rx)},{f(ry)} L{f(tx)},{f(ty)}")
    if back:                                                # the back: from the tail tip to the head
        a = math.radians(back_deg)
        body_d += f" L{f(RC * math.cos(a))},{f(RC * math.sin(a))}"
    bill_d = f"M{f(RC)},{f(bill_y)} L{f(RC + w / 2 + bill)},{f(bill_y)}"
    out = pipe(body_d, ink, w=w) + ring(0, 0, ink, w=w) + pipe(bill_d, accent or ink, w=w)
    x0 = min(rx, tx) - w / 2 - 4
    y0b = min(-RC - w / 2, ty - w / 2)
    x1 = RC + w / 2 + bill
    y1 = yb + w / 2
    return out, (x0, y0b, x1 - x0, y1 - y0b)


MARKS = {"crown": crown, "kernel": kernel, "duck": duck}


# ---------------------------------------------------------------- next to the word
def word_path(dark=False):
    src = open(os.path.join(HERE, "..", "logo", "queenmq-wordmark.svg")).read()
    g = re.search(r'<g id="letters"[^>]*>(.*?)</g>', src, re.S).group(1)
    return g


def lockup(name, dark=False, accent=True, gap=1.0, pad=0.45, ground=True):
    # gap: from the mark's right end (the duck's bill tip) to the word, in X. 1.0 since 2026-12-10
    # (her pick over 0.46, 0.75 and 1.25 in the console's bar): at 0.46 the bill, a thick bar aimed
    # at the q's ring, read as stuck to the word; the word's own letters are 0.08 to 0.18 X apart.
    ink = LIGHT if dark else INK
    acc = (YEL if dark else GOLD) if accent else None
    body, (bx, by, bw, bh) = MARKS[name](ink, acc)
    # the mark's middle on the middle between the x-height and the q tails (the word's own middle)
    mid = (-X + D1["D"]) / 2
    dy = mid - (by + bh / 2)
    dx = -bx
    word_x = bw + gap * X
    letters = word_path()
    word_w = 825.0                              # from the wordmark's viewBox (837 less its 2 x 6 pad)
    y_lo, y_hi = min(by + dy, -X - OV), max(by + dy + bh, D1["D"])
    pp = pad * X
    vb = (-pp, y_lo - pp, word_x + word_w + 2 * pp, y_hi - y_lo + 2 * pp)
    bg = (f'<rect x="{f(vb[0])}" y="{f(vb[1])}" width="{f(vb[2])}" height="{f(vb[3])}" '
          f'fill="{NIGHT if dark else WHITE}"/>') if ground else ""
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{" ".join(map(f, vb))}" '
            f'width="{round(vb[2])}" height="{round(vb[3])}">{bg}'
            f'<g transform="translate({f(dx)},{f(dy)})">{body}</g>'
            f'<g fill="{ink}" transform="translate({f(word_x)},0)">{letters}</g></svg>')


def alone(name, dark=False, accent=True, pad=0.2, px=None):
    ink = LIGHT if dark else INK
    acc = (YEL if dark else GOLD) if accent else None
    body, (bx, by, bw, bh) = MARKS[name](ink, acc)
    side = max(bw, bh) * (1 + 2 * pad)
    cx, cy = bx + bw / 2, by + bh / 2
    vb = (cx - side / 2, cy - side / 2, side, side)
    px = px or round(side)
    bg = f'<rect x="{f(vb[0])}" y="{f(vb[1])}" width="{f(side)}" height="{f(side)}" fill="{NIGHT if dark else WHITE}"/>'
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{" ".join(map(f, vb))}" width="{px}" height="{px}">'
            f'{bg}{body}</svg>')


if __name__ == "__main__":
    out = os.path.join(HERE, "out")
    os.makedirs(out, exist_ok=True)
    for n in MARKS:
        for dark in (False, True):
            tag = "dark" if dark else "light"
            open(os.path.join(out, f"{n}-lockup-{tag}.svg"), "w").write(lockup(n, dark))
            open(os.path.join(out, f"{n}-lockup-{tag}-mono.svg"), "w").write(lockup(n, dark, accent=False))
            open(os.path.join(out, f"{n}-{tag}.svg"), "w").write(alone(n, dark))
    print("ok")
