"""The yellow duck icon set and the duck + queenmq logo (12-10). Writes NEW files only:
- assets/redesign/favicon-duck/: favicon.svg (heavier pen, for 16-32 px tabs), icon.svg (the letters' pen),
  favicon-16/32/48.png, favicon.ico (16/32/48), apple-touch-icon.png (180, full bleed: iOS rounds it),
  icon-192.png, icon-512.png (rounded, for the web app manifest and as the schema logo)
- assets/redesign/logo/queenmq-duck-logo.svg and -on-dark.svg: the bare duck + queenmq, transparent,
  the duck drawn with the letters' own pen (the README's logo)
Needs rsvg-convert and magick. python3 make_set.py"""
import os, subprocess
import icon as ic
import marks

HERE = os.path.dirname(os.path.abspath(__file__))
SET = os.path.join(HERE, "..", "favicon-duck")
LOGO = os.path.join(HERE, "..", "logo")


def write(path, text):
    open(path, "w").write(text)


def png(svg_path, px, out):
    subprocess.run(["rsvg-convert", "-w", str(px), "-h", str(px), svg_path, "-o", out], check=True)


if __name__ == "__main__":
    os.makedirs(SET, exist_ok=True)
    write(os.path.join(SET, "favicon.svg"), ic.icon("yellow", pen=ic.PEN_SMALL, px=32))
    write(os.path.join(SET, "icon.svg"), ic.icon("yellow", pen=ic.PEN_BIG, px=512))
    tmp = os.path.join(SET, "_t.svg")
    for px in (16, 32, 48, 192, 512):
        write(tmp, ic.icon("yellow", pen=ic.pen_for(px), px=px))
        name = f"favicon-{px}.png" if px <= 48 else f"icon-{px}.png"
        png(tmp, px, os.path.join(SET, name))
    write(tmp, ic.icon("yellow", pen=ic.PEN_BIG, px=180, full_bleed=True))
    png(tmp, 180, os.path.join(SET, "apple-touch-icon.png"))
    os.remove(tmp)
    subprocess.run(["magick"] + [os.path.join(SET, f"favicon-{p}.png") for p in (16, 32, 48)]
                   + [os.path.join(SET, "favicon.ico")], check=True)
    for dark in (False, True):
        name = "queenmq-duck-logo-on-dark.svg" if dark else "queenmq-duck-logo.svg"
        write(os.path.join(LOGO, name), marks.lockup("duck", dark=dark, pad=0.06, ground=False))
    print("ok")
