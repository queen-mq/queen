"""The one-pipe duck as FILLED outlines (no strokes), for files that are drawn shape by shape:
the site's inline header icon, which the map's preview image (webdoc/src/pages/og/map.png.ts)
paints with CanvasKit from each <path>'s d and fill alone.

Same geometry as marks.duck(): each straight stretch of the pipe is a rectangle, each bend a ring
sector, the tail's corner a round join (a disc); all in ONE path, every piece turning the same way,
so the nonzero rule draws their union with no seam. The head is the ring (two circles, even-odd);
the bill a rectangle. Ends are flat, as the stroked version's butt caps."""
import math
import marks
from marks import f, RC

DUCK = dict(cx=30.0, r1=40.0, yc=70.0, belly=70.0, r2=40.0, tail=46.0, tail_deg=25.0,
            bill=30.0, bill_y=6.0, back_deg=148.0)


def _area(pts):
    return sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(pts, pts[1:] + pts[:1])) / 2


def _rect(p, q, h):
    dx, dy = q[0] - p[0], q[1] - p[1]
    L = math.hypot(dx, dy)
    nx, ny = -dy / L * h, dx / L * h
    pts = [(p[0] + nx, p[1] + ny), (q[0] + nx, q[1] + ny), (q[0] - nx, q[1] - ny), (p[0] - nx, p[1] - ny)]
    if _area(pts) < 0:
        pts.reverse()
    return "M" + " L".join(f"{f(x)},{f(y)}" for x, y in pts) + " Z"


def _sector(c, r, a0, a1, h):
    """the ring sector round centre c between angles a0 -> a1 (radians, a1 > a0, under 180 deg)"""
    u = lambda a, rr: (c[0] + rr * math.cos(a), c[1] + rr * math.sin(a))
    ro, ri = r + h, r - h
    samp = [u(a0 + (a1 - a0) * k / 16, ro) for k in range(17)] + [u(a1 - (a1 - a0) * k / 16, ri) for k in range(17)]
    if _area(samp) > 0:
        o0, o1, i1, i0 = u(a0, ro), u(a1, ro), u(a1, ri), u(a0, ri)
        return (f"M{f(o0[0])},{f(o0[1])} A{f(ro)},{f(ro)} 0 0 1 {f(o1[0])},{f(o1[1])} "
                f"L{f(i1[0])},{f(i1[1])} A{f(ri)},{f(ri)} 0 0 0 {f(i0[0])},{f(i0[1])} Z")
    o0, o1, i1, i0 = u(a0, ro), u(a1, ro), u(a1, ri), u(a0, ri)
    return (f"M{f(o1[0])},{f(o1[1])} A{f(ro)},{f(ro)} 0 0 0 {f(o0[0])},{f(o0[1])} "
            f"L{f(i0[0])},{f(i0[1])} A{f(ri)},{f(ri)} 0 0 1 {f(i1[0])},{f(i1[1])} Z")


def _disc(c, r):
    return (f"M{f(c[0] + r)},{f(c[1])} A{f(r)},{f(r)} 0 1 1 {f(c[0] - r)},{f(c[1])} "
            f"A{f(r)},{f(r)} 0 1 1 {f(c[0] + r)},{f(c[1])} Z")


def duck_shapes(w, p=DUCK):
    """(body d, head d [even-odd], bill d) in the duck's own units, and its bbox, as marks.duck()"""
    h = w / 2
    cx, r1, yc, belly, r2 = p["cx"], p["r1"], p["yc"], p["belly"], p["r2"]
    y0 = math.sqrt(RC ** 2 - cx ** 2)
    xb, yb = cx - r1, yc + r1
    xr = xb - belly
    rx, ry = xr - r2, yb - r2
    t = math.radians(p["tail_deg"])
    T = (rx - p["tail"] * math.sin(t), ry - p["tail"] * math.cos(t))
    a = math.radians(p["back_deg"])
    B = (RC * math.cos(a), RC * math.sin(a))
    body = " ".join([
        _rect((cx, y0), (cx, yc), h),                                   # the chest
        _sector((cx - r1, yc), r1, 0.0, math.pi / 2, h),                # chest to belly
        _rect((xb, yb), (xr, yb), h),                                   # the belly
        _sector((xr, yb - r2), r2, math.pi / 2, math.pi, h),            # belly to the back's end
        _disc((rx, ry), h),                                             # the back turns into the tail: a corner
        _rect((rx, ry), T, h),                                          # the tail
        _disc(T, h),                                                    # its tip, a round join
        _rect(T, B, h),                                                 # the back, into the head
    ])
    head = _disc((0.0, 0.0), RC + h) + " " + _disc((0.0, 0.0), RC - h)
    by = p["bill_y"]
    bill = _rect((RC, by), (RC + h + p["bill"], by), h)
    _, bbox = marks.duck("#000", None, w=w, **p)
    return body, head, bill, bbox
