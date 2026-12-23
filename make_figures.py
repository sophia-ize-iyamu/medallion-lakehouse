"""Medallion lakehouse: the README's figures and tables, typeset like a LaTeX paper.

Every number and value comes from the JSON files in results/. Labels are Computer Modern (cmr10, cmb10 and
cmtt10, bundled with matplotlib), and text is saved as outlines. Usage: python -X utf8 make_figures.py"""
import json
import math
import os
from pathlib import Path

import paperfig as pf
from matplotlib.patches import Circle, Rectangle
from paperfig import BODY, GREY, HEAVY, INK, LIGHT, LINE, SMALL, Page

ROOT = Path(__file__).resolve().parent
FIG, RES = ROOT / "figures", ROOT / "results"
pf.set_salt("medallion-lakehouse")
NOT_IN_CM = set('"<>\\_{|}')               # cmr10 and cmb10 hold other glyphs in these slots
PALE, MID = "#d9d9d9", "#9a9a9a"
W, TW = 700, 640                           # figure and table widths in points
GITHUB_PX = 880                            # README column width on github.com
WARNINGS = []


def load(name):
    with open(RES / name, encoding="utf-8") as f:
        return json.load(f)


def num(n):
    return f"{n:,}"


def money(v):
    return f"${float(v):,.2f}"


class Fig(Page):
    """A paperfig Page that refuses characters cmr10 lacks and records text boxes to check for overlaps."""

    def __init__(self, w, h, name):
        super().__init__(w, h)
        self.name, self.spans, self.min_size = name, [], 99.0

    def text(self, x, y, runs, size=BODY, align="left", color=INK, backing=False):
        runs = [(runs, "r")] if isinstance(runs, str) else runs
        for t, s in runs:
            if s in ("r", "b") and NOT_IN_CM & set(t):
                raise ValueError(f"{self.name}: {t!r} needs cmtt10")
            if "?" in t:
                raise ValueError(f"{self.name}: no question marks in labels: {t!r}")
            if t.count("$") > 1:
                raise ValueError(f"{self.name}: {t!r} would be read as math")
        total = super().text(x, y, runs, size, align, color, backing)
        x0 = x - total / 2 if align == "center" else x - total if align == "right" else x
        self.spans.append((x0, y - 0.72 * size, x0 + total, y + 0.2 * size, "".join(t for t, _ in runs)))
        self.min_size = min(self.min_size, size)
        return total

    def rect(self, x, y, w, h, fill="white", edge=INK, lw=LIGHT, dashed=False):
        self.ax.add_patch(Rectangle((x, y), w, h, facecolor=fill, edgecolor=edge, lw=lw, joinstyle="miter",
                                    linestyle=(0, (3, 2)) if dashed else "solid", zorder=1.5))

    def circle(self, x, y, r, fill="white", lw=LIGHT, z=4):
        self.ax.add_patch(Circle((x, y), r, facecolor=fill, edgecolor=INK, lw=lw, zorder=z))

    def save(self, path):
        for i, a in enumerate(self.spans):
            if a[0] < 1 or a[2] > self.w - 1 or a[1] < 1 or a[3] > self.h - 1:
                WARNINGS.append(f"{self.name}: text past the edge: {a[4]!r}")
            for b in self.spans[i + 1:]:
                if min(a[2], b[2]) - max(a[0], b[0]) > 0.5 and min(a[3], b[3]) - max(a[1], b[1]) > 0.5:
                    WARNINGS.append(f"{self.name}: text overlaps: {a[4]!r} and {b[4]!r}")
        px = self.min_size * GITHUB_PX / self.w
        print(f"  {self.name}: {self.w:.0f} by {self.h:.0f} pt, smallest text {px:.1f} px at {GITHUB_PX} px wide")
        if px < 9:
            WARNINGS.append(f"{self.name}: smallest text is {px:.1f} px")
        return super().save(str(path))


def caption(p, y, label, runs):
    lines = pf.caption_lines(label, runs, p.w)
    p.caption(y, label, lines)
    return y + 12.5 * len(lines)


def caption_height(label, runs, w):
    return 12.5 * len(pf.caption_lines(label, runs, w))


def marker(p, x, y, label):
    """A numbered circle, like a TikZ node with circle and draw."""
    p.circle(x, y, 5.4, lw=LIGHT, z=2.5)
    p.text(x, y + 2.9, label, 8.6, "center")


def tt(text):
    return [(text, "t")]


def mixed(text):
    """Runs with each word that holds a character cmr10 lacks set in cmtt10."""
    runs = []
    for i, word in enumerate(text.split(" ")):
        sep = " " if i else ""
        style = "t" if NOT_IN_CM & set(word) else "r"
        if sep:
            runs.append((sep, "r"))
        runs.append((word, style))
    return runs


# ---------------------------------------------------------------- figure 1: process flow

def figure1(bronze, silver, gold, run_log):
    st = silver["trips"]
    rules = st["rules"]
    n = {a: sum(1 for r in rules if r["action"] == a) for a in ("fail", "drop", "expect")}
    aggs = [k for k in gold["rows"] if ".agg_" in k]
    cap = [("Process flow. The middle column is 1 run over 1 month of trips, with row counts from that run. Rows "
            "that fail a drop rule are written to the quarantine table, and the run is stopped on a fail rule "
            "violation. The lower "
            "panel is the task graph, defined once in the bundle and run by Databricks Workflows or the local "
            "runner.", "r")]
    cm, bm, bh, pitch = 250, 150, 26, 46
    rows = [24 + pitch * i for i in range(7)]
    nx = cm + bm / 2 + 16
    dag_top = rows[6] + bh + 40
    dag_h = 104
    cap_y = dag_top + dag_h + 30
    p = Fig(W, cap_y + caption_height("Figure 1:", cap, W) + 6, "figure 1")
    main = [
        ("TLC source files", [tt("yellow_tripdata_2024-01.parquet"), tt("taxi_zone_lookup.csv")]),
        ("SHA-256 check", [[("each file matches its hash in the manifest", "r")]]),
        ("Bronze", [[(f"{num(bronze['rows']['bronze.trips_raw'])} trips and "
                      f"{num(bronze['rows']['bronze.zones_raw'])} zones as delivered,", "r")],
                    [("plus file name, SHA-256, batch id and load time", "r")]]),
        ("Quality gates", [[(f"{n['fail']} fail, {n['drop']} drop and {n['expect']} expect rules;", "r")],
                           [("the run is stopped on a fail rule violation", "r")],
                           [(f"{num(st['duplicates_removed'])} exact duplicates removed first", "r")]]),
        ("Silver", [[(f"{num(st['silver_rows'])} trips: typed, conformed,", "r")],
                    [(f"{num(st['reversed_trips_flagged'])} flagged as reversed", "r")]]),
        ("Gold star schema", [[(f"{tt('fact_trip')[0][0]}", "t"), (f" with {num(gold['rows']['gold.fact_trip'])} "
                                                                   "rows and 5 dimensions", "r")]]),
        ("3 aggregates", [[(", ".join(a.split(".agg_")[1] for a in aggs), "t")]]),
    ]
    for i, (label, notes) in enumerate(main):
        if i == 3:
            p.diamond(cm, rows[i] + bh / 2, bm, bh + 12)
            p.text(cm, rows[i] + bh / 2 + 3.3, label, BODY, "center")
        else:
            p.label_box(cm, rows[i], bm, bh, label)
        top = rows[i] + bh / 2 + 3.5 - 5.75 * (len(notes) - 1)
        for k, ln in enumerate(notes):
            p.text(nx, top + 11.5 * k, ln, SMALL, color=GREY)
        if i > 0:
            y0 = rows[i - 1] + bh + (6 if i - 1 == 3 else 0)
            p.arrow([(cm, y0), (cm, rows[i] - (6 if i == 3 else 0))])
    qx, qw = 80, 110
    qy = rows[3]
    p.label_box(qx, qy, qw, bh, "Quarantine", dashed=True)
    p.arrow([(cm - bm / 2, qy + bh / 2), (qx + qw / 2, qy + bh / 2)], dashed=True)
    p.text(qx, qy + bh + 12, f"{num(st['quarantined_rows'])} rows", SMALL, "center", color=GREY)
    p.text(qx, qy + bh + 23.5, [("with ", "r"), ("failed_rules", "t")], SMALL, "center", color=GREY)
    p.text(qx, qy - 8, "drop", SMALL, "center", color=GREY)
    # task graph
    p.line([24, W - 24], [dag_top - 14, dag_top - 14], lw=LIGHT, dashed=True, color=GREY)
    p.text(24, dag_top + 2, [("Orchestration: ", "b"), ("resources/medallion_job.yml", "t")], SMALL)
    secs = {r["task_key"]: r.get("seconds") for r in run_log["tasks"]}
    cols = [["verify_sources"], ["bronze_ingest"], ["profile_bronze", "silver_trips"], ["gold_star"],
            ["lineage_history", "tuning_benchmark"]]
    deps = {"bronze_ingest": ["verify_sources"], "profile_bronze": ["bronze_ingest"],
            "silver_trips": ["bronze_ingest"], "gold_star": ["silver_trips"],
            "lineage_history": ["gold_star"], "tuning_benchmark": ["gold_star"]}
    bw, th, gapx = 112, 22, 21.5
    pos = {}
    for c, keys in enumerate(cols):
        x = 24 + c * (bw + gapx)
        for k, key in enumerate(keys):
            y = dag_top + 26 + (k * 44 if len(keys) == 2 else 22)
            pos[key] = (x, y)
            p.rect(x, y, bw, th, lw=LINE)
            p.text(x + bw / 2, y + th / 2 + 3, tt(key), SMALL, "center")
            if secs.get(key) is not None:
                p.text(x + bw / 2, y + th + 10.5, f"{secs[key]:.0f} s", SMALL, "center", color=GREY)
    for key, ups in deps.items():
        for u in ups:
            (x0, y0), (x1, y1) = pos[u], pos[key]
            a, b_ = (x0 + bw, y0 + th / 2), (x1, y1 + th / 2)
            if abs(a[1] - b_[1]) < 0.1:
                p.arrow([a, b_])
            else:
                mx = (a[0] + b_[0]) / 2
                p.arrow([a, (mx, a[1]), (mx, b_[1]), b_])
    caption(p, cap_y, "Figure 1:", cap)
    return p.save(FIG / "fig1_process.svg")


# ---------------------------------------------------------------- figure 2: 1 row through the layers

def fmt(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return f"{v:g}"
    s = str(v)
    return s[:19] if len(s) >= 19 and s[4:5] == "-" and s[10:11] in (" ", "T") else s


def card(p, x, y, w, title, rows, size=8.0, line=11.0, marks=None, dashed=False):
    """A table row drawn as a card: a title bar, then field and value lines in cmtt10."""
    h = 18 + line * len(rows) + 6
    p.rect(x, y, w, h, lw=LINE, dashed=dashed)
    p.line([x, x + w], [y + 16, y + 16], lw=LIGHT)
    p.text(x + 6, y + 11.5, title, size, color=INK)
    kx = x + 6
    vx = x + 6 + max(pf.width(k, "t", size) for k, _ in rows) + 8
    for i, (k, v) in enumerate(rows):
        yy = y + 16 + line * (i + 1)
        p.text(kx, yy, tt(k), size, color=GREY)
        p.text(vx, yy, tt(fmt(v)), size)
        if marks and k in marks:
            marker(p, x + w + 9, yy - 3, marks[k])
    return h


def figure2(ex, rules):
    c, r = ex["conformed"], ex["reversal"]
    b, s, g = c["bronze"], c["silver"], c["gold_cell"]
    n_drop = sum(1 for x in rules if x["action"] == "drop")
    n_exp = sum(1 for x in rules if x["action"] == "expect")
    bronze_rows = [("VendorID", b["VendorID"]), ("tpep_pickup_datetime", b["tpep_pickup_datetime"]),
                   ("PULocationID", b["PULocationID"]), ("store_and_fwd_flag", b["store_and_fwd_flag"]),
                   ("fare_amount", b["fare_amount"]), ("extra", b["extra"]),
                   ("congestion_surcharge", b["congestion_surcharge"]), ("Airport_fee", b["Airport_fee"]),
                   ("total_amount", b["total_amount"])]
    silver_rows = [("vendor_id", s["vendor_id"]), ("pickup_ts", s["pickup_ts"]),
                   ("pu_location_id", s["pu_location_id"]), ("store_and_fwd", s["store_and_fwd"]),
                   ("fare_amount", s["fare_amount"]), ("extra", s["extra"]),
                   ("congestion_surcharge", s["congestion_surcharge"]), ("airport_fee", s["airport_fee"]),
                   ("total_amount", s["total_amount"]), ("surcharges_in_extra", s["surcharges_in_extra"]),
                   ("dq_warnings", "[]" if not s["dq_warnings"] else ",".join(s["dq_warnings"]))]
    gold_rows = [("date_key", g["date_key"]), ("pu_zone_key", g["pu_zone_key"]), ("zone", g["zone"]),
                 ("trips", g["trips"]), ("revenue", g["revenue"]), ("avg_fare", g["avg_fare"])]
    nb, q, tw = r["bronze_negative"], r["quarantine"], r["silver_twin"]
    neg_rows = [("VendorID", nb["VendorID"]), ("tpep_pickup_datetime", nb["tpep_pickup_datetime"]),
                ("payment_type", nb["payment_type"]), ("total_amount", nb["total_amount"])]
    q_rows = [("total_amount", q["total_amount"]), ("failed_rules", ",".join(q["failed_rules"]))]
    twin_rows = [("pickup_ts", tw["pickup_ts"]), ("total_amount", tw["total_amount"]),
                 ("is_reversed", tw["is_reversed"])]
    x1, x2, x3, cw, cw3 = 24, 262, 505, 210, 160
    cap = [(f"1 trip from {ex['day']} followed from bronze to gold, and 1 reversal pair from the same day. All "
            "values are from the run. Markers: (1) the source names and types are conformed, (2) ", "r"),
           ("extra", "t"), (" included the 2 surcharges, which are also in their own columns, so they're subtracted "
                            f"from it, (3) the row passed all {n_drop} drop rules and {n_exp} expect rules, (4) the "
                            f"trip is 1 of the {num(g['trips'])} trips in this gold cell, (5) the negative row fails "
                            "a drop rule and is written to quarantine, and (6) its positive twin is kept in silver "
                            "with a flag, and it's left out of gold.", "r")]
    top = 34
    h_top = 18 + 11 * len(silver_rows) + 6
    low = top + h_top + 46
    h_low = 18 + 11 * len(neg_rows) + 6
    cap_y = low + max(h_low, 18 + 11 * 2 + 6 + 30 + 18 + 11 * 3 + 6) + 34
    p = Fig(W, cap_y + caption_height("Figure 2:", cap, W) + 6, "figure 2")
    for x, t in ((x1, "Bronze"), (x2, "Silver"), (x3, "Gold")):
        p.text(x, 20, [(t, "b")], BODY)
    card(p, x1, top, cw, [("trips_raw", "t")], bronze_rows)
    card(p, x2, top, cw, [("trips", "t")], silver_rows,
         marks={"pu_location_id": "1", "extra": "2", "dq_warnings": "3"})
    card(p, x3, top, cw3 + 10, [("agg_daily_zone_revenue", "t")], gold_rows, marks={"trips": "4"})
    yb = top + 16 + 11 * 3
    p.arrow([(x1 + cw, yb), (x2 - 2, yb)])
    p.arrow([(x2 + cw + 18, top + 16 + 11 * 4), (x3 - 2, top + 16 + 11 * 4)])
    p.text(x1, low - 12, [("Reversal pair", "b")], BODY)
    card(p, x1, low, cw, [("trips_raw", "t")], neg_rows, marks={"total_amount": "5"})
    hq = card(p, x2, low, cw, [("trips_quarantine", "t")], q_rows, dashed=True)
    y_twin = low + hq + 30
    card(p, x2, y_twin, cw, [("trips", "t"), (", the positive twin", "r")], twin_rows,
         marks={"is_reversed": "6"})
    p.arrow([(x1 + cw, low + 9), (x2 - 2, low + 9)], dashed=True)
    p.text(x3, y_twin + 16 + 11 * 3 - 3, "left out of every aggregate", SMALL, color=GREY)
    p.arrow([(x2 + cw + 18, y_twin + 16 + 11 * 3 - 6), (x3 - 4, y_twin + 16 + 11 * 3 - 6)], dashed=True)
    caption(p, cap_y, "Figure 2:", cap)
    return p.save(FIG / "fig2_row_journey.svg")


# ---------------------------------------------------------------- figure 3: tuning timings

def nice_step(vmax):
    raw = vmax / 5
    mag = 10 ** math.floor(math.log10(raw))
    return next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)


def figure3(tun):
    ex = tun["experiments"]
    vmax = max(max(e["before"]["runs_s"] + e["after"]["runs_s"]) for e in ex)
    step = nice_step(vmax)
    top_v = step * math.ceil(vmax / step)
    cap = [(f"Median of {tun['runs']} timed runs for each query before and after 1 change, on the same local "
            "Spark session. Bars are medians and dots are the single runs. Files read come from Spark's SQL "
            "metrics for the last run. Each pair returned the same rows.", "r")]
    lx, ax0, ax1 = 24, 250, 560
    row_h, bar_h = 58, 13
    top = 30
    ybot = top + row_h * len(ex)
    cap_y = ybot + 50
    p = Fig(W, cap_y + caption_height("Figure 3:", cap, W) + 6, "figure 3")
    sx = (ax1 - ax0) / top_v

    def X(v):
        return ax0 + v * sx

    for i, e in enumerate(ex):
        y = top + row_h * i
        p.text(lx, y + 14, mixed(e["technique"]), BODY)
        p.text(lx, y + 27, tt(e["query"]), SMALL, color=GREY)
        for k, (side, fill) in enumerate((("before", "white"), ("after", MID))):
            d = e[side]
            yb = y + 4 + k * (bar_h + 5)
            p.rect(ax0, yb, d["median_s"] * sx, bar_h, fill=fill, lw=LINE)
            for t in d["runs_s"]:
                p.circle(X(t), yb + bar_h / 2, 1.6, fill=INK, lw=0.3)
            p.text(ax0 - 6, yb + bar_h / 2 + 3, side, SMALL, "right", color=GREY)
            files = d.get("files_read")
            note = f"{d['median_s']:.2f} s" + (f", {files} file{'' if files == 1 else 's'}" if files is not None
                                                else "")
            p.text(X(max(d["runs_s"])) + 6, yb + bar_h / 2 + 3, note, SMALL)
        p.text(W - 24, y + 21, f"{e['speedup']:.2f}x faster" if e["speedup"] >= 1 else
               f"{1 / e['speedup']:.2f}x slower", BODY, "right")
    p.line([ax0, ax1], [ybot, ybot], lw=LIGHT)
    t = 0.0
    while t <= top_v + 1e-9:
        p.line([X(t), X(t)], [ybot, ybot - 3], lw=LIGHT)
        p.text(X(t), ybot + 11, f"{t:g}", SMALL, "center")
        t += step
    p.text((ax0 + ax1) / 2, ybot + 26, "Seconds", SMALL, "center")
    caption(p, cap_y, "Figure 3:", cap)
    return p.save(FIG / "fig3_tuning.svg")


# ---------------------------------------------------------------- booktabs tables

def btable(name, label, title, cols, head, rows, total_rows=0, w=TW, line_h=12.5, gap=3.5):
    """cols: (x, align) pairs; for right-aligned columns x is the right edge. Cells are lists of lines of runs."""
    cap = pf.caption_lines(label, title, w)
    heights = [max(len(c) for c in r) for r in rows]
    body = sum(line_h * h + gap for h in heights) + (6 if total_rows else 0)
    H = 20 + 12.5 * len(cap) + 4 + 20 + 4 + body + 5 + 14
    p = Fig(w, H, label.rstrip(":").lower())
    p.caption(20, label, cap)
    y = 20 + 12.5 * len(cap) + 4
    p.line([24, w - 24], [y, y], lw=HEAVY)
    y += 14
    for (x, al), h in zip(cols, head):
        p.text(x, y, [(h, "b")] if isinstance(h, str) else h, BODY, "right" if al == "r" else "left")
    y += 6
    p.line([24, w - 24], [y, y], lw=LIGHT)
    y += 4
    for i, (r, hgt) in enumerate(zip(rows, heights)):
        if total_rows and i == len(rows) - total_rows:
            y += 2
            p.line([24, w - 24], [y, y], lw=LIGHT)
            y += 4
        for (x, al), cell in zip(cols, r):
            for j, ln in enumerate(cell):
                p.text(x, y + 12 + j * line_h, ln, BODY, "right" if al == "r" else "left")
        y += line_h * hgt + gap
    y += 5
    p.line([24, w - 24], [y, y], lw=HEAVY)
    return p.save(FIG / name)


def c(text, style="r"):
    return [[(str(text), style)]]


def mb(b):
    return f"{b / 1024 / 1024:,.1f}"


def table1(hist, bronze, silver, gold):
    order = ["bronze.trips_raw", "bronze.zones_raw", "silver.trips", "silver.trips_quarantine", "silver.zones",
             "gold.fact_trip", "gold.dim_zone", "gold.dim_date", "gold.dim_payment_type", "gold.dim_vendor",
             "gold.dim_rate_code", "gold.agg_daily_zone_revenue", "gold.agg_hourly_demand",
             "gold.agg_borough_flows"]
    counts = dict(gold["rows"])
    counts["silver.trips"] = silver["trips"]["silver_rows"]
    counts["silver.trips_quarantine"] = silver["trips"]["quarantined_rows"]
    counts["silver.zones"] = silver["zones"]["rows"]
    counts.update(bronze["rows"])
    rows = []
    for t in order:
        h, d = hist[t]["history"], hist[t]["detail"]
        ops = ", ".join(dict.fromkeys(x["operation"] for x in h))
        rows.append([c(t, "t"), c(num(counts.get(t, 0))), c(d["num_files"]), c(mb(d["size_bytes"])),
                     c(len(h)), c(ops)])
    title = [("Rows, files and Delta versions per table after the run. Operations are the distinct Delta "
              "operations in each table's history.", "r")]
    cols = [(30, "l"), (290, "r"), (340, "r"), (395, "r"), (445, "r"), (460, "l")]
    return btable("table1_layers.svg", "Table 1:", title, cols, ["Table", "Rows", "Files", "MB", "Ver.",
                                                                 "Operations"], rows)


def table2(silver):
    rules = silver["trips"]["rules"]
    rows = []
    for r in rules:
        rows.append([c(r["rule"], "t"), c(r["action"], "t"), c(num(r["passed"])), c(num(r["failed"])),
                     c(num(r["dropped"]) if r["action"] == "drop" else "")])
    st = silver["trips"]
    rows.append([c("Quarantined rows", "b"), c(""), c(""), c(""), c(num(st["quarantined_rows"]))])
    title = [(f"Expectations on the {num(st['rows_checked'])} deduplicated silver rows. The run is stopped on any "
              "fail rule violation. A row that fails a drop rule is written to quarantine, and a row that fails an "
              "expect rule is kept with a warning. The last line is a count of distinct rows, since 1 row can fail 2 "
              "drop rules.", "r")]
    cols = [(30, "l"), (220, "l"), (380, "r"), (460, "r"), (560, "r")]
    return btable("table2_quality.svg", "Table 2:", title, cols, ["Rule", "Action", "Passed", "Failed",
                                                                  "Dropped"], rows, total_rows=1)


def table3(profile, silver):
    rc = profile["root_causes"]
    ff, rv, om = rc["flex_fare_nulls"], rc["reversal_rows"], rc["pickup_outside_month"]
    sv = {str(x["VendorID"]): x for x in rc["surcharges_in_extra"]}
    v1, v2 = sv.get("1"), sv.get("2")
    an = {a["anomaly"]: a for a in profile["anomalies"]}
    n = profile["rows"]

    def pct(a, b):
        return f"{100 * a / b:.1f}%" if b else "0%"

    rows = [
        [c("Null passenger count", "r"), c(num(ff["null_passenger_count"])),
         pf.cell(f"All {num(ff['null_and_flex'])} have payment type 0, Flex Fare trip in the dictionary. The same "
                 f"5 columns are null in {num(ff['all_5_null'])} rows, and {num(ff['flex_with_any_set'])} of "
                 f"the {num(ff['flex_rows'])} Flex Fare rows have any of them set.", 300)],
        [c("Total isn't the sum of parts", "r"), c(num(an["total_not_sum_of_parts"]["rows"])),
         pf.cell(f"Vendor 1: {num(v1['full_sum_mismatch'])} of {num(v1['rows'])} rows. "
                 f"{pct(v1['parts_only_match'], v1['rows'])} of vendor 1 rows match the parts without the "
                 f"congestion surcharge and airport fee, so those 2 are inside extra. Vendor 2 matches the full "
                 f"sum in {pct(v2['full_sum_match'], v2['rows'])} of its rows.", 300)],
        [c("Negative total", "r"), c(num(rv["negative_rows"])),
         pf.cell(f"All from vendor 2. {num(rv['with_positive_twin'])} "
                 f"({pct(rv['with_positive_twin'], rv['negative_rows'])}) match a positive row with the same "
                 f"vendor, times and zones. {num(rv['by_payment_type'].get('4', 0))} are disputes, payment "
                 "type 4.", 300)],
        [c("Pickup outside the month", "r"), c(num(an["pickup_outside_month"]["rows"])),
         pf.cell("; ".join(f"vendor {x['vendor']}: {x['rows']} rows, {x['earliest'][:10]} to {x['latest'][:10]}"
                           for x in om) + ".", 300)],
    ]
    for key, label in (("dropoff_before_pickup", "Dropoff before pickup"), ("distance_over_200mi",
                                                                             "Distance over 200 miles"),
                       ("zone_264_or_265", "Zone 264 or 265")):
        a = an[key]
        split = ", ".join(f"vendor {k}: {num(v)}" for k, v in sorted(a["by_vendor"].items()) if v)
        rows.append([c(label, "r"), c(num(a["rows"])), pf.cell(split + ".", 300)])
    title = [(f"Anomalies in the {num(n)} bronze trips and their causes. The first 3 causes are supported by "
              "every row involved or by a vendor split, and each one is handled in silver.", "r")]
    cols = [(30, "l"), (250, "r"), (270, "l")]
    return btable("table3_profile.svg", "Table 3:", title, cols, ["Anomaly", "Rows", "Evidence"], rows)


def table4(tun):
    rows = []
    for e in tun["experiments"]:
        b, a = e["before"], e["after"]
        lay = (f"{b['layout']['num_files']} to {a['layout']['num_files']}" if b["table"] != a["table"]
               else f"{a['layout']['num_files']}, same table")
        rows.append([[mixed(e["technique"])], c(lay), c(f"{b.get('files_read', '')} to {a.get('files_read', '')}"),
                     c(f"{b['median_s']:.2f}"), c(f"{a['median_s']:.2f}"), c(f"{e['speedup']:.2f}x"),
                     c("yes" if e["same_result"] else "no")])
    title = [(f"Tuning results, medians of {tun['runs']} timed runs after 1 untimed run. Table files are the "
              "Delta file counts. Files read are from Spark's SQL metrics. The tables hold the same silver "
              "trips, and OPTIMIZE targets files of ", "r"), (f"{tun['max_file_bytes'] // (1024 * 1024)} MB", "r"),
             (".", "r")]
    cols = [(30, "l"), (190, "l"), (300, "l"), (440, "r"), (500, "r"), (560, "r"), (575, "l")]
    head = ["Change", "Table files", "Files read", "Before s", "After s", "Gain", "Same"]
    return btable("table4_tuning.svg", "Table 4:", title, cols, head, rows)


def table5(lin):
    b2g = lin["bronze_to_gold"]
    table = "gold.agg_daily_zone_revenue"
    edges = {e["output"]: e for e in lin["edges"]}
    rows = []
    for col, roots in b2g.items():
        if not col.startswith(table + "."):
            continue
        name = col.split(".")[-1]
        expr = edges[col]["transformationDescription"]
        src = [r.replace("bronze.", "") for r in roots]
        cell_src = src if len(src) <= 3 else src[:2] + [f"and {len(src) - 2} more key columns"]
        rows.append([c(name, "t"), pf.cell([(expr if len(expr) < 34 else expr[:31] + "...", "t")], 200),
                     [[(s, "t" if not s.startswith("and ") else "r")] for s in cell_src]])
    title = [(f"Column lineage of ", "r"), (table, "t"), (", resolved from the gold column back to bronze through "
                                                           "the edges in ", "r"), ("lineage.json", "t"),
             (". The trips column is a count of trip ids, and a trip id is a hash of all 19 source columns.",
              "r")]
    cols = [(30, "l"), (150, "l"), (380, "l")]
    return btable("table5_lineage.svg", "Table 5:", title, cols, ["Gold column", "Expression",
                                                                  "Bronze columns"], rows)


def main():
    bronze, silver, gold = load("bronze.json"), load("silver.json"), load("gold.json")
    profile, tun, lin = load("profile.json"), load("tuning.json"), load("lineage.json")
    hist, ex, run_log = load("history.json"), load("examples.json"), load("run_log.json")
    print("writing figures")
    figure1(bronze, silver, gold, run_log)
    figure2(ex, silver["trips"]["rules"])
    figure3(tun)
    table1(hist, bronze, silver, gold)
    table2(silver)
    table3(profile, silver)
    table4(tun)
    table5(lin)
    for w_ in WARNINGS:
        print("  WARNING", w_)
    print(f"{len(WARNINGS)} warnings")


if __name__ == "__main__":
    main()
