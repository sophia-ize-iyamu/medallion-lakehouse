"""Paper-style figure helpers, typeset like a LaTeX paper: Computer Modern text (the cmr10, cmb10 and cmtt10 fonts
that ship with matplotlib), thin black lines with sharp corners, booktabs tables and numbered captions. Text is saved
as outlines, so the SVG files look the same on every screen, GitHub included."""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.font_manager import FontProperties  # noqa: E402
from matplotlib.patches import FancyArrowPatch, Polygon, Rectangle  # noqa: E402
from matplotlib.textpath import TextToPath  # noqa: E402

TTF = os.path.join(os.path.dirname(matplotlib.__file__), "mpl-data", "fonts", "ttf")
FONTS = {"r": os.path.join(TTF, "cmr10.ttf"), "b": os.path.join(TTF, "cmb10.ttf"), "t": os.path.join(TTF, "cmtt10.ttf")}
BODY, SMALL, CAPTION = 10.0, 8.6, 9.5      # point sizes: labels, notes, captions
LINE, HEAVY, LIGHT = 0.6, 0.8, 0.5         # line widths: drawing, booktabs top and bottom rules, booktabs mid rule
INK, GREY = "#000000", "#4d4d4d"
plt.rcParams.update({"svg.fonttype": "path", "figure.dpi": 72, "savefig.dpi": 72, "mathtext.fontset": "cm"})
_ttp = TextToPath()
PREVIEW_DIR = os.environ.get("FIGURE_PREVIEW_DIR")   # optional PNG copies for checking by eye


def set_salt(name):
    plt.rcParams["svg.hashsalt"] = name


def fp(style, size):
    return FontProperties(fname=FONTS[style], size=size)


def width(text, style="r", size=BODY):
    """Advance width in points, spaces included."""
    if not text:
        return 0.0
    w = _ttp.get_text_width_height_descent("x" + text + "x", fp(style, size), ismath=False)[0]
    return w - _ttp.get_text_width_height_descent("xx", fp(style, size), ismath=False)[0]


def runs_width(runs, size=BODY):
    return sum(width(t, s, size) for t, s in runs)


class Page:
    """A figure in points, origin at the top left and y growing downwards, like a TikZ picture flipped."""

    def __init__(self, w, h):
        self.w, self.h = w, h
        self.fig = plt.figure(figsize=(w / 72, h / 72))
        self.ax = self.fig.add_axes([0, 0, 1, 1])
        self.ax.set_xlim(0, w)
        self.ax.set_ylim(h, 0)
        self.ax.axis("off")

    def text(self, x, y, runs, size=BODY, align="left", color=INK, backing=False):
        """runs: a string, or a list of (text, style) with style r, b or t. y is the baseline."""
        runs = [(runs, "r")] if isinstance(runs, str) else runs
        total = runs_width(runs, size)
        x0 = x - total / 2 if align == "center" else x - total if align == "right" else x
        if backing:
            self.ax.add_patch(Rectangle((x0 - 2, y - 0.78 * size), total + 4, 1.05 * size, facecolor="white",
                                        edgecolor="none", zorder=2))
        for t, s in runs:
            self.ax.text(x0, y, t, fontproperties=fp(s, size), color=color, va="baseline", ha="left", zorder=3)
            x0 += width(t, s, size)
        return total

    def math(self, x, y, expr, size=BODY, align="left", color=INK):
        """TeX math such as $-0.1$, for symbols cmr10 lacks (minus, times). y is the baseline."""
        w = _ttp.get_text_width_height_descent(expr, FontProperties(size=size), ismath=True)[0]
        x0 = x - w / 2 if align == "center" else x - w if align == "right" else x
        self.ax.text(x0, y, expr, fontsize=size, color=color, va="baseline", ha="left", zorder=3)
        return w

    def box(self, x, y, w, h, dashed=False, lw=LINE, color=INK):
        self.ax.add_patch(Rectangle((x, y), w, h, fill=False, lw=lw, edgecolor=color,
                                    linestyle=(0, (3, 2)) if dashed else "solid", joinstyle="miter"))

    def label_box(self, cx, y, w, h, runs, size=BODY, dashed=False):
        """A box centred on cx with its label centred inside."""
        self.box(cx - w / 2, y, w, h, dashed=dashed)
        self.text(cx, y + h / 2 + 0.33 * size, runs, size, "center")

    def line(self, xs, ys, lw=LINE, dashed=False, color=INK):
        self.ax.plot(xs, ys, color=color, lw=lw, linestyle=(0, (3, 2)) if dashed else "solid",
                     solid_capstyle="butt", dash_capstyle="butt")

    def arrow(self, points, dashed=False, lw=LINE):
        """A polyline ending in a filled arrowhead, like TikZ's -{Stealth}."""
        if len(points) > 2:
            self.line([p[0] for p in points[:-1]], [p[1] for p in points[:-1]], lw=lw, dashed=dashed)
        a, b = points[-2], points[-1]
        self.ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>,head_length=5,head_width=2", mutation_scale=1,
                                          lw=lw, color=INK, shrinkA=0, shrinkB=0,
                                          linestyle=(0, (3, 2)) if dashed else "solid"))

    def diamond(self, cx, cy, w, h):
        self.ax.add_patch(Polygon([(cx, cy - h / 2), (cx + w / 2, cy), (cx, cy + h / 2), (cx - w / 2, cy)],
                                  closed=True, fill=False, lw=LINE, edgecolor=INK, joinstyle="miter"))

    def caption(self, y, label, lines, x=24):
        """A LaTeX-style caption, 'Figure 1:' then the text, wrapped by hand into lines."""
        lead = width(label + " ", "r", CAPTION)
        self.text(x, y, [(label + " ", "r")] + lines[0], CAPTION)
        for i, ln in enumerate(lines[1:], start=1):
            self.text(x + lead, y + i * 12.5, ln, CAPTION)

    def save(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.fig.savefig(path, format="svg", facecolor="white", metadata={"Date": None, "Creator": None})
        if PREVIEW_DIR:
            os.makedirs(PREVIEW_DIR, exist_ok=True)
            self.fig.savefig(os.path.join(PREVIEW_DIR, os.path.basename(path).replace(".svg", ".png")),
                             format="png", dpi=144, facecolor="white")
        plt.close(self.fig)
        return path


def wrap(runs, size, limit):
    """Splits runs into lines no wider than limit points, breaking at spaces in roman text only."""
    words = []
    for text, style in runs:
        if style == "t":
            words.append([(text, style)])
            continue
        parts = text.split(" ")
        for i, part in enumerate(parts):
            if part:
                words.append([(part, style)])
            if i < len(parts) - 1:
                words.append([(" ", style)])
    lines, cur = [], []
    for w in words:
        trial = cur + w
        if runs_width(trial, size) > limit and cur and w != [(" ", "r")]:
            while cur and cur[-1] == (" ", "r"):
                cur.pop()
            lines.append(cur)
            cur = [] if w == [(" ", "r")] else list(w)
        else:
            cur = trial
    while cur and cur[-1] == (" ", "r"):
        cur.pop()
    if cur:
        lines.append(cur)
    return lines


def caption_lines(label, runs, W):
    return wrap(runs, CAPTION, W - 48 - width(label + " ", "r", CAPTION))


def table(path, label, title, head, rows, col_x, W, line_h=12.0, gap=4.0):
    """A booktabs table: caption above, then top rule, header, mid rule, rows and bottom rule. Each cell is a list
    of lines, and each line a list of (text, style) runs."""
    cap = caption_lines(label, title, W)
    heights = [max(len(c) for c in r) for r in rows]
    H = 30 + 12.5 * len(cap) + 22 + sum(line_h * h + gap for h in heights) + 26
    p = Page(W, H)
    p.caption(20, label, cap)
    y = 20 + 12.5 * len(cap) + 4
    p.line([24, W - 24], [y, y], lw=HEAVY)
    y += 14
    for x, h in zip(col_x, head):
        p.text(x, y, [(h, "b")], BODY)
    y += 6
    p.line([24, W - 24], [y, y], lw=LIGHT)
    y += 4
    for r, hgt in zip(rows, heights):
        for x, cell in zip(col_x, r):
            for j, ln in enumerate(cell):
                p.text(x, y + 12 + j * line_h, ln, BODY)
        y += line_h * hgt + gap
    y += 5
    p.line([24, W - 24], [y, y], lw=HEAVY)
    return p.save(path)


def cell(text_or_runs, limit, size=BODY):
    """A table cell: wraps a string or runs to the column width."""
    runs = [(text_or_runs, "r")] if isinstance(text_or_runs, str) else text_or_runs
    return wrap(runs, size, limit)
