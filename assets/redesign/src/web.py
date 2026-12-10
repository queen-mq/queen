"""The site's copies of the logo (webdoc/): the header's two inline SVGs and the browser icons; and
the console's (app/): the word, for its pages and its sign-in page, the duck beside the word for its
bars, and the browser icons.

    python3 assets/redesign/src/web.py   (after make.py and marks/make_set.py, which draw the icons it copies)

The sign-in page (proxy/src/oauth.rs inlines app/public/queen-wordmark.svg) shows the word alone, as
the console does, with no box. Its letters are "currentColor", so one file serves its dark, soft and
light looks.

The header shows the word alone where it fits (her pick, 2026-11-25: the tab above it already shows
the box) and the box alone where it does not. Both are inlined. The word's letters are "currentColor",
so they follow the page's theme. The box is the icon since 2026-12-10: the one-pipe duck (its head is
the q's ring, its body the letters' pipe) in ink on the yellow tile, which reads on light and dark
pages alike (marks/icon.py). It is drawn with the heavier pen made for 16 to 32 px: the header shows it
28 px tall. Every shape is one <path> with its own fill (the duck as filled outlines, marks/outline.py),
no groups, strokes or transforms: the map's preview image (webdoc/src/pages/og/map.png.ts) draws the
box from these attributes alone.

The browser icons, the site's and the console's (and the sign-in page's, which the proxy reads from the
console's build), are the yellow duck's (assets/redesign/favicon-duck/) since 2026-12-10.

The console's top bar and its phone bar show the duck beside the word since 2026-12-10 (her pick after
a mock, over the yellow tile: in the console yellow is the colour of what needs you): the README's
lockup (marks/marks.py lockup()) in the bar's own ink, its bill in the console's yellow."""
import os, re, shutil, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

sys.path.insert(0, os.path.join(HERE, "..", "marks"))

from letters import X, D1, d1_glyph, set_word, f, YEL, INK           # noqa: E402
from headonly import LETTERS                                          # noqa: E402
import outline                                                        # noqa: E402
from icon import FILL, RX_K, PEN_SMALL                                # noqa: E402

ROOT = os.path.abspath(os.path.join(HERE, "..", "..", ".."))


def xform(d, s, tx, ty):
    """apply x' = s*x + tx, y' = s*y + ty to absolute M/L/A/Z path data"""
    out, toks, i = [], re.findall(r"[MLAZ]|-?\d+(?:\.\d+)?(?:e-?\d+)?", d), 0
    while i < len(toks):
        c = toks[i]; i += 1
        if c == "Z":
            out.append("Z"); continue
        if c in "ML":
            while i < len(toks) and toks[i] not in "MLAZ":
                x, y = float(toks[i]), float(toks[i + 1]); i += 2
                out.append(f"{c}{f(s * x + tx)},{f(s * y + ty)}")
            continue
        while i < len(toks) and toks[i] not in "MLAZ":        # A rx ry rot large sweep x y
            rx, ry, rot, la, sw, x, y = toks[i:i + 7]; i += 7
            out.append(f"A{f(s * float(rx))},{f(s * float(ry))} {rot} {la} {sw} {f(s * float(x) + tx)},{f(s * float(y) + ty)}")
    return "".join(out)


def rrect(x, y, w, h, r):
    return (f"M{f(x + r)},{f(y)}L{f(x + w - r)},{f(y)}A{f(r)},{f(r)} 0 0 1 {f(x + w)},{f(y + r)}"
            f"L{f(x + w)},{f(y + h - r)}A{f(r)},{f(r)} 0 0 1 {f(x + w - r)},{f(y + h)}"
            f"L{f(x + r)},{f(y + h)}A{f(r)},{f(r)} 0 0 1 {f(x)},{f(y + h - r)}"
            f"L{f(x)},{f(y + r)}A{f(r)},{f(r)} 0 0 1 {f(x + r)},{f(y)}Z")


def icon_paths(pen=PEN_SMALL):
    """the icon's shapes, back to front, in a box whose corner is at (0, 0): the yellow tile and the
    duck in ink, centred on the tile; returns the shapes and the tile's side"""
    body, head, bill, (bx, by, bw, bh) = outline.duck_shapes(pen)
    side = bw / FILL
    tx, ty = side / 2 - (bx + bw / 2), side / 2 - (by + bh / 2)
    t = lambda d: xform(d, 1.0, tx, ty)
    return [(rrect(0.0, 0.0, side, side, RX_K * side), f'fill="{YEL}"'),
            (t(body), f'fill="{INK}"'),
            (t(head), f'fill="{INK}" fill-rule="evenodd"'),
            (t(bill), f'fill="{INK}"')], side


def svg(view, shapes):
    body = "".join(f'<path {attrs} d="{d}"/>' for d, attrs in shapes)
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{" ".join(f(v) for v in view)}" '
            f'aria-hidden="true" focusable="false">{body}</svg>\n')


def wordmark():
    """the word alone, the middle of its x-height at the middle of the viewBox: a bar that centres
    the SVG centres the letters' body, and the q tails hang below it"""
    p = dict(D1); p.update(LETTERS)
    letters, _, _, end = set_word(d1_glyph, p, text="queenmq", stem_w=0.0)
    mid, half = -X / 2, p["D"] + X / 2
    return svg((0.0, mid - half, end, 2 * half), [(xform(letters, 1.0, 0.0, 0.0), 'fill="currentColor"')])


def icon():
    shapes, side = icon_paths()
    return svg((0.0, 0.0, side, side), shapes)


def console_lockup():
    """the duck beside the word, for the console's bars: the README's lockup (marks.lockup) with the
    ink "currentColor", so it follows the theme, and the bill's class "accent", which the console
    paints its yellow (gold on paper); the bill's own stroke is the yellow, for a reader with no CSS.
    Its box runs as far above the middle of the x-height as below it, as the word's does, so a bar
    that centres the SVG keeps the letters where the word alone has them."""
    import marks
    from letters import LIGHT
    s = marks.lockup("duck", dark=True, pad=0.06, ground=False)
    assert s.count(f'stroke="{YEL}"') == 1, "the bill is the one yellow stroke"
    s = s.replace(f'stroke="{YEL}"', f'class="accent" stroke="{YEL}"').replace(LIGHT, "currentColor")
    vb = re.search(r'viewBox="([^"]+)" width="[^"]+" height="[^"]+"', s)
    x, y, w, h = map(float, vb.group(1).split())
    mid = -X / 2
    half = max(mid - y, y + h - mid)
    return s.replace(vb.group(0), f'viewBox="{f(x)} {f(mid - half)} {f(w)} {f(2 * half)}"')


def main():
    site = lambda *p: os.path.join(ROOT, "webdoc", *p)
    app = lambda *p: os.path.join(ROOT, "app", *p)
    brand = lambda *p: os.path.join(ROOT, "assets", "redesign", *p)
    open(site("src", "assets", "queenmq-wordmark.svg"), "w").write(wordmark())
    open(site("src", "assets", "queenmq-icon.svg"), "w").write(icon())
    for src, dst in (("favicon.svg", "favicon.svg"), ("favicon.ico", "favicon.ico"), ("favicon-32.png", "favicon-32.png"),
                     ("apple-touch-icon.png", "apple-touch-icon.png"), ("icon-512.png", "queen-tile.png")):
        shutil.copyfile(brand("favicon-duck", src), site("public", dst))
    # The console's sidebar, its phone bar and its start show the word as the site's header does
    # (app/src/frame, App.vue). index.html's boot frame has a copy, which test/theme.test.js checks.
    # The sign-in page shows the same file, as one of the proxy's tests checks.
    for dst in (app("src", "assets", "queenmq-wordmark.svg"), app("public", "queen-wordmark.svg")):
        open(dst, "w").write(wordmark())
    # The console's top bar and phone bar: the duck beside the word. index.html's boot frame has a
    # copy, which test/theme.test.js checks.
    open(app("src", "assets", "queenmq-lockup.svg"), "w").write(console_lockup())
    # The console's tab icons, and the placeholder the server commits for a build without the
    # console (server/webapp/dist), which the sign-in page reads its tab icon from.
    for name in ("favicon.svg", "favicon-32.png"):
        for dst in (app("public", name), os.path.join(ROOT, "server", "webapp", "dist", name)):
            shutil.copyfile(brand("favicon-duck", name), dst)


if __name__ == "__main__":
    main()
