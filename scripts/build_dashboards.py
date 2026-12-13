"""Generates the four showcase Grafana dashboards (provisioned from docker/grafana/dashboards/):

  bi_carrier_otif.json       Carrier OTIF & Freight Cost Efficiency      (mart.p3_carrier_month)
  bi_excursion_heatmap.json  Cold-Chain Excursion Heatmaps               (mart.p3_zone_* / p3_vehicle_month / p3_excursions)
  bi_inventory_360.json      360-Degree Inventory Intelligence           (mart.ent_*)
  de_observability.json      Data Engineering Observability              (ops.*, Airflow metadata DB)

Every dashboard follows one layout: header -> 4 KPI tiles (value, trend sparkline, context line) ->
2 x 2 charts -> drill-down tables -> definitions. Filters sit in the variable bar; tables link down to
filtered views.

Default time windows are fitted to the data at build time (the simulator keeps moving the clock), so
re-run this after the simulator has advanced a few weeks:

    python scripts/build_dashboards.py            # Grafana picks the files up within ~10 s
"""
import json
import subprocess
from datetime import date, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "docker" / "grafana" / "dashboards"
PG = "pharma_sales_dwh-postgres-1"

# ---------------------------------------------------------------------------------------------- palette
# Aqua brand ramp (user palette) - used for single-measure series and paired measures.
A1, A2, A3, A4, A5 = "#8EF5EC", "#77EBE0", "#41D4CF", "#147884", "#1692BF"
# Categorical slots for entities (carriers, modes, sources, DAGs): aqua-led, validated with the dataviz
# validator on the Grafana dark surface #181B1F (lightness band, chroma, adjacent CVD dE >= 8, normal >= 15).
CAT = ["#26A9A3", "#9887EF", "#D9659A", "#3F86D9", "#6DA84F"]
# Status - reserved for state, always paired with a text label.
GOOD, WARN, BAD, MUTED, INFO = A3, "#E3B26B", "#E8806F", "#8A9A9E", A5
# Sequential heat ramp for "% readings out of range" (one warm hue, dark -> bright = worse).
HEAT = [(None, "#1F2B2D"), (0.01, "#4A3A31"), (1, "#7A4A36"), (3, "#A9583D"), (10, "#D46C4E"), (25, "#F08F6F")]
HEAT_LABELS = ["0", "< 1", "1–3", "3–10", "10–25", "≥ 25"]

STG = {"type": "grafana-postgresql-datasource", "uid": "Staging-Postgres"}
AFM = {"type": "grafana-postgresql-datasource", "uid": "Airflow-Meta"}
UP, DOWN = "▲", "▼"
_id = [0]


def nid():
    _id[0] += 1
    return _id[0]


def q(sql):
    """Scalar from the staging DB (used only to fit default time windows)."""
    r = subprocess.run(["docker", "exec", PG, "psql", "-U", "airflow", "-d", "staging", "-Atc", sql],
                       capture_output=True, text=True, check=True)
    return r.stdout.strip()


def iso(d):
    return f"{d.isoformat()}T00:00:00.000Z"


# ---------------------------------------------------------------------------------------------- panels
def target(sql, fmt="table", ds=STG):
    return {"datasource": ds, "editorMode": "code", "format": fmt, "rawQuery": True, "rawSql": sql.strip(), "refId": "A"}


def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in pairs]}


def fixed(c):
    return {"mode": "fixed", "fixedColor": c}


def header(title, question, extra="", y=0):
    return {"id": nid(), "type": "text", "title": "", "transparent": True, "gridPos": {"x": 0, "y": y, "w": 24, "h": 2},
            "options": {"mode": "html", "content":
                        f"<div style='display:flex;justify-content:space-between;align-items:flex-end;"
                        f"padding:2px 4px 0 12px;border-left:3px solid {A3}'>"
                        f"<div><div style='font-size:19px;font-weight:600;letter-spacing:.2px'>{title}</div>"
                        f"<div style='opacity:.7;font-size:12px;margin-top:2px'>{question}</div></div>"
                        f"<div style='opacity:.75;font-size:11px;text-align:right'>{extra}</div></div>"}}


def heat_legend():
    sw = "".join(f"<span style='display:inline-block;width:14px;height:10px;background:{c};margin:0 3px 0 8px;"
                 f"border-radius:2px;vertical-align:middle'></span>{l}" for (_, c), l in zip(HEAT, HEAT_LABELS))
    return f"Heat scale · % of readings out of range{sw}"


def note(html, y, h=2):
    return {"id": nid(), "type": "text", "title": "", "transparent": True, "gridPos": {"x": 0, "y": y, "w": 24, "h": h},
            "options": {"mode": "html", "content": f"<div style='opacity:.6;font-size:11px;line-height:1.5'>{html}</div>"}}


def kpi(title, sql, x, unit="short", decimals=0, thr=None, color=None, desc="", ds=STG, spark=True, y=2):
    """KPI tile: big value (latest), context line (series name), sparkline (trend over the window)."""
    return {"id": nid(), "type": "stat", "title": title, "description": desc, "datasource": ds,
            "gridPos": {"x": x, "y": y, "w": 6, "h": 5}, "targets": [target(sql, "time_series", ds)],
            "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals, "noValue": "–",
                                         "color": fixed(color) if color else {"mode": "thresholds"},
                                         "thresholds": thr or steps((None, color or A2))}, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "area" if spark else "none", "justifyMode": "center",
                        "orientation": "auto", "textMode": "value_and_name", "wideLayout": False,
                        "showPercentChange": False, "text": {"titleSize": 11, "valueSize": 34}}}


def series(name, color, **kw):
    props = [{"id": "color", "value": fixed(color)}] + [{"id": k, "value": v} for k, v in kw.items()]
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


def by_regex(rx, **kw):
    return {"matcher": {"id": "byRegexp", "options": rx}, "properties": [{"id": k, "value": v} for k, v in kw.items()]}


DASH = {"fill": "dash", "dash": [6, 4]}


def timeseries(title, sql, x, y, w=12, h=8, overrides=(), unit="short", desc="", ds=STG, draw="line", stack=False,
               fill=0, points="auto", decimals=None, soft_max=None, hard_max=None, legend=True, thr=None, span=True,
               thr_style="off", color=A2):
    d = {"unit": unit, "color": fixed(color), "min": 0,
         "custom": {"drawStyle": draw, "lineWidth": 0 if draw == "bars" else 2, "fillOpacity": fill, "gradientMode": "opacity" if fill and draw != "bars" else "none",
                    "showPoints": points, "pointSize": 6, "spanNulls": span, "barAlignment": 0, "lineInterpolation": "linear",
                    "stacking": {"mode": "normal" if stack else "none", "group": "A"},
                    "axisBorderShow": False, "axisCenteredZero": False, "axisPlacement": "auto", "axisLabel": "",
                    "thresholdsStyle": {"mode": thr_style}, "insertNulls": False}}
    if decimals is not None:
        d["decimals"] = decimals
    if soft_max is not None:
        d["custom"]["axisSoftMax"] = soft_max
    if hard_max is not None:
        d["max"] = hard_max
    if thr:
        d["thresholds"] = thr
    return {"id": nid(), "type": "timeseries", "title": title, "description": desc, "datasource": ds,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "time_series", ds)],
            "fieldConfig": {"defaults": d, "overrides": list(overrides)},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": legend},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}


def barchart(title, sql, x, y, w=12, h=8, overrides=(), unit="short", desc="", horizontal=True, stack=False,
             decimals=None, show_value="auto", legend=True, color=A2, thr=None):
    d = {"unit": unit, "color": {"mode": "thresholds"} if thr else fixed(color), "min": 0,
         "custom": {"fillOpacity": 90, "lineWidth": 0, "gradientMode": "none", "axisBorderShow": False,
                    "axisPlacement": "auto", "axisCenteredZero": False}}
    if thr:
        d["thresholds"] = thr
    if decimals is not None:
        d["decimals"] = decimals
    return {"id": nid(), "type": "barchart", "title": title, "description": desc, "datasource": STG,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "table")],
            "fieldConfig": {"defaults": d, "overrides": list(overrides)},
            "options": {"orientation": "horizontal" if horizontal else "vertical", "xTickLabelRotation": 0,
                        "xTickLabelMaxLength": 28, "showValue": show_value, "stacking": "normal" if stack else "none",
                        "groupWidth": 0.72, "barWidth": 0.9, "barRadius": 0.1, "fullHighlight": False,
                        "colorByField": None,
                        "legend": {"displayMode": "list", "placement": "bottom", "showLegend": legend},
                        "tooltip": {"mode": "multi", "sort": "none"}}}


def bargauge(title, sql, x, y, w=12, h=8, overrides=(), unit="short", desc="", thr=None, color=A2, decimals=0,
             mx=None):
    d = {"unit": unit, "decimals": decimals, "min": 0, "color": {"mode": "thresholds"} if thr else fixed(color),
         "thresholds": thr or steps((None, color))}
    if mx is not None:
        d["max"] = mx
    return {"id": nid(), "type": "bargauge", "title": title, "description": desc, "datasource": STG,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "table")],
            "fieldConfig": {"defaults": d, "overrides": list(overrides)},
            "options": {"orientation": "horizontal", "displayMode": "basic", "valueMode": "text", "showUnfilled": True,
                        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": True},
                        "namePlacement": "left", "sizing": "manual", "minVizHeight": 18, "maxVizHeight": 26,
                        "minVizWidth": 8}}


def table(title, sql, x, y, w, h, overrides=(), desc="", ds=STG, sort=None):
    p = {"id": nid(), "type": "table", "title": title, "description": desc, "datasource": ds,
         "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "table", ds)],
         "fieldConfig": {"defaults": {"noValue": "–", "custom": {"align": "auto", "cellOptions": {"type": "auto"},
                                                                 "inspect": False, "filterable": False}},
                         "overrides": list(overrides)},
         "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}}
    if sort:
        p["options"]["sortBy"] = [{"displayName": sort[0], "desc": sort[1]}]
    return p


def col(name, display=None, unit=None, width=None, cells=None, mode="color-text", decimals=None,
        mappings=None, link=None, align=None):
    props = []
    if display:
        props.append({"id": "displayName", "value": display})
    if unit:
        props.append({"id": "unit", "value": unit})
    if decimals is not None:
        props.append({"id": "decimals", "value": decimals})
    if width:
        props.append({"id": "custom.width", "value": width})
    if align:
        props.append({"id": "custom.align", "value": align})
    if cells:
        props += [{"id": "custom.cellOptions", "value": {"type": mode, "mode": "basic"} if mode == "color-background"
                   else {"type": mode}},
                  {"id": "thresholds", "value": cells}, {"id": "color", "value": {"mode": "thresholds"}}]
    if mappings:
        props += [{"id": "mappings", "value": mappings},
                  {"id": "custom.cellOptions", "value": {"type": "color-text"}}]
    if link:
        props.append({"id": "links", "value": [{"title": link[0], "url": link[1], "targetBlank": False}]})
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


def text_colors(pairs):
    return [{"type": "value", "options": {k: {"color": c, "index": i} for i, (k, c) in enumerate(pairs)}}]


def qvar(name, label, sql, ds=STG, multi=True, include_all=True):
    return {"name": name, "label": label, "type": "query", "datasource": ds, "multi": multi, "includeAll": include_all,
            "current": {"selected": True, "text": ["All"], "value": ["$__all"]}, "refresh": 2, "sort": 1,
            "query": sql, "definition": sql, "hide": 0}


def cvar(name, label, options, default):
    opts = [{"text": t, "value": v, "selected": v == default} for t, v in options]
    cur = next(o for o in opts if o["selected"])
    return {"name": name, "label": label, "type": "custom", "hide": 0, "multi": False, "includeAll": False,
            "query": ", ".join(f"{t} : {v}" for t, v in options), "options": opts,
            "current": {"selected": True, "text": cur["text"], "value": cur["value"]}}


SHOWCASE = "showcase"


def dashboard(uid, title, tags, panels, variables, time_from, time_to, refresh="30s"):
    return {"title": title, "uid": uid, "tags": tags + [SHOWCASE], "timezone": "browser", "refresh": refresh,
            "editable": True, "graphTooltip": 1, "schemaVersion": 39, "version": 1, "fiscalYearStartMonth": 0,
            "time": {"from": time_from, "to": time_to},
            "timepicker": {"refresh_intervals": ["10s", "30s", "1m", "5m", "15m"]},
            "links": [{"asDropdown": False, "icon": "dashboard", "includeVars": False, "keepTime": False,
                       "tags": [SHOWCASE], "targetBlank": False, "title": "", "type": "dashboards"}],
            "annotations": {"list": []}, "templating": {"list": variables}, "panels": panels}


def arrow(expr, unit_sql="' pts'", digits=1, money=False):
    """SQL fragment: '▲ 1.2 pts' / '▼ 0.4 pts' for a delta expression (NULL -> 'first month')."""
    val = f"round(abs({expr})::numeric, {digits})"
    if money:
        val = f"'$' || to_char(abs({expr}), 'FM999,999,990{'.' + '0' * digits if digits else ''}')"
    return (f"CASE WHEN {expr} IS NULL THEN 'no prior period' "
            f"WHEN abs({expr}) < {0.5 * 10 ** -digits} THEN 'no change' WHEN {expr} >= 0 THEN '{UP} ' || {val} || {unit_sql} "
            f"ELSE '{DOWN} ' || {val} || {unit_sql} END")


# ================================================================================ 1. Carrier OTIF
CARRIERS = ["BlueLine Healthcare Freight", "Continental Pharma Transport", "MedExpress Air Cargo",
            "NorthStar Medical Logistics", "SecureCold Transport"]
MODES = ["Air", "Multimodal", "Refrigerated road", "Road"]
ENTITY_COLORS = [series(n, CAT[i]) for i, n in enumerate(CARRIERS)] + [series(n, CAT[i]) for i, n in enumerate(MODES)]


def monthly_window(table_sql, min_rows):
    """Default window: the last 12 months that carry real volume (+1 month head-room for the simulator)."""
    last = q(f"SELECT max(m) FROM ({table_sql}) t WHERE n >= {min_rows}")
    first = q(f"SELECT min(m) FROM ({table_sql}) t WHERE n >= {min_rows} AND m > '{last}'::date - interval '12 months'")
    end = date.fromisoformat(last[:10])
    end = date(end.year + (end.month // 12), end.month % 12 + 1, 1)
    return iso(date.fromisoformat(first[:10]) - timedelta(days=14)), iso(end)


def carrier_otif():
    _id[0] = 0
    F = ("$__timeFilter(month_start) AND carrier_name IN (${carrier:singlequote}) "
         "AND transport_mode IN (${mode:singlequote})")
    SRC = f"FROM mart.p3_carrier_month WHERE {F}"
    p = [header("Carrier OTIF &amp; Freight Cost Efficiency",
                "Which carriers deliver on time and in full, what does each successful delivery really cost, and where "
                "should volume move?",
                "Tiles = latest month in the window, with change vs the month before<br>Click a carrier in the scorecard "
                "to filter · click Excursion % to open its cold-chain view")]
    p += [
        kpi("OTIF rate", f"""
            WITH m AS (SELECT month_start::timestamp AS time, 100.0 * sum(otif_shipments) / nullif(sum(shipments), 0) AS v,
                              sum(shipments) AS sh, sum(otif_shipments) AS o {SRC} GROUP BY 1),
            d AS (SELECT *, v - lag(v) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1)
            SELECT time, round(v::numeric, 1) AS value,
                   (SELECT to_char(time, 'Mon YYYY') || ' · ' || {arrow('dv')} || ' · target ${{target}}%' FROM l) AS metric
            FROM d ORDER BY 1""", 0, unit="percent", decimals=1,
            thr=steps((None, BAD), (70, WARN), (80, GOOD)),
            desc="Shipments delivered on time AND in full ÷ all shipments, latest month. Colour: under 70% red, "
                 "70–80% amber, 80%+ on track. Sparkline = monthly OTIF over the window."),
        kpi("Perfect order rate", f"""
            WITH m AS (SELECT month_start::timestamp AS time, 100.0 * sum(perfect_orders) / nullif(sum(shipments), 0) AS v,
                              sum(excursion_shipments) AS ex {SRC} GROUP BY 1),
            d AS (SELECT *, v - lag(v) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1)
            SELECT time, round(v::numeric, 1) AS value,
                   (SELECT {arrow('dv')} || ' · ' || ex || ' excursion shipment(s)' FROM l) AS metric
            FROM d ORDER BY 1""", 6, unit="percent", decimals=1,
            thr=steps((None, BAD), (65, WARN), (75, GOOD)),
            desc="OTIF and no temperature excursion: the delivery the customer actually wanted."),
        kpi("Freight cost per OTIF pack", f"""
            WITH m AS (SELECT month_start::timestamp AS time, sum(freight_cost_usd) / nullif(sum(otif_received_qty), 0) AS v,
                              sum(freight_cost_usd) / nullif(sum(shipped_qty), 0) AS vp {SRC} GROUP BY 1),
            d AS (SELECT *, v - lag(v) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1)
            SELECT time, round(v::numeric, 3) AS value,
                   (SELECT '$' || round(vp::numeric, 3) || ' per shipped pack · ' || {arrow('dv', "''", 3, True)}
                    FROM l) AS metric
            FROM d ORDER BY 1""", 12, unit="currencyUSD", decimals=3, color=A2,
            desc="Freight spend ÷ packs that arrived OTIF. The gap to cost per shipped pack is spend on failed deliveries."),
        kpi("Cold-chain value at risk", f"""
            WITH m AS (SELECT month_start::timestamp AS time, sum(value_at_risk_usd) AS v, sum(excursion_shipments) AS ex,
                              sum(monitored_shipments) AS mon {SRC} GROUP BY 1),
            d AS (SELECT *, v - lag(v) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1)
            SELECT time, round(v::numeric) AS value,
                   (SELECT ex || ' of ' || mon || ' monitored shipments · ' || {arrow('dv', "''", 0, True)} FROM l) AS metric
            FROM d ORDER BY 1""", 18, unit="currencyUSD", decimals=0,
            thr=steps((None, GOOD), (1, WARN), (5000, BAD)),
            desc="Value of goods on shipments that had a temperature excursion, latest month."),
    ]
    split = "${split:raw}"
    p.append(timeseries("OTIF % by ${split:text} · dashed = ${target}% target", f"""
        SELECT month_start::timestamp AS time, {split} AS metric, 100.0 * sum(otif_shipments) / nullif(sum(shipments), 0) AS value
        {SRC} GROUP BY 1, 2
        UNION ALL
        SELECT DISTINCT month_start::timestamp, 'Target', ${{target}}::numeric FROM mart.p3_carrier_month
        WHERE $__timeFilter(month_start)
        ORDER BY 1""", 0, 7, unit="percent", decimals=0, hard_max=100, points="always",
        overrides=ENTITY_COLORS + [series("Target", MUTED, **{"custom.lineStyle": DASH, "custom.lineWidth": 1,
                                                                "custom.showPoints": "never"})],
        desc="Monthly OTIF per carrier (or per transport mode - switch with the 'Split by' filter)."))
    p.append(barchart("Freight cost per pack · shipped vs delivered OTIF", f"""
        SELECT carrier_name AS "Carrier",
               round((sum(freight_cost_usd) / nullif(sum(shipped_qty), 0))::numeric, 3) AS "Per shipped pack",
               round((sum(freight_cost_usd) / nullif(sum(otif_received_qty), 0))::numeric, 3) AS "Per OTIF pack"
        {SRC} GROUP BY 1 ORDER BY 3 DESC""", 12, 7, unit="currencyUSD", decimals=3,
        overrides=[series("Per shipped pack", A4), series("Per OTIF pack", A2)],
        desc="The longer the light bar is than the dark one, the more freight is spent on deliveries that failed OTIF."))
    p.append(timeseries("Shipments per month by ${split:text}", f"""
        SELECT month_start::timestamp AS time, {split} AS metric, sum(shipments) AS value
        {SRC} GROUP BY 1, 2 ORDER BY 1""", 0, 15, draw="bars", stack=True, fill=85, overrides=ENTITY_COLORS,
        desc="Volume allocation: where the shipments went each month."))
    p.append(barchart("Why OTIF is missed · late vs short shipments", f"""
        WITH c AS (SELECT carrier_name, sum(shipments) AS sh, sum(otif_shipments) AS o,
                          sum(on_time_shipments) AS ot, sum(in_full_shipments) AS inf {SRC} GROUP BY 1)
        SELECT carrier_name AS "Carrier",
               (sh - o) - (sh - inf) AS "Late only",
               (sh - o) - (sh - ot) AS "Short only",
               (sh - ot) + (sh - inf) - (sh - o) AS "Late and short"
        FROM c ORDER BY sh - o DESC""", 12, 15, stack=True, show_value="never",
        overrides=[series("Late only", A5), series("Short only", A2), series("Late and short", A4)],
        desc="Shipments that missed OTIF, by cause. Late = after the promised date; short = received less than shipped."))
    LINK_SELF = "/d/bi-carrier-otif/?var-carrier=${__value.raw}&var-mode=$mode&var-split=$split&var-target=$target&${__url_time_range}"
    LINK_EXC = ("/d/bi-excursion-heatmap/?var-carrier=${__data.fields.Carrier}&var-mode=${__data.fields.Mode}"
                "&${__url_time_range}")
    p.append(table("Carrier scorecard · carrier × mode, weakest OTIF first", f"""
        WITH c AS (SELECT carrier_name, transport_mode, sum(shipments) AS sh, sum(otif_shipments) AS o,
                          sum(on_time_shipments) AS ot, sum(in_full_shipments) AS inf, sum(freight_cost_usd) AS fr,
                          sum(shipped_qty) AS qty, sum(otif_received_qty) AS oq, sum(monitored_shipments) AS mon,
                          sum(excursion_shipments) AS ex, sum(value_at_risk_usd) AS var, sum(perfect_orders) AS po
                   {SRC} GROUP BY 1, 2),
        f AS (SELECT sum(o)::numeric / nullif(sum(sh), 0) AS otif, sum(fr)::numeric / nullif(sum(qty), 0) AS fpp,
                     sum(ex)::numeric / nullif(sum(mon), 0) AS exr FROM c)
        SELECT carrier_name AS "Carrier", transport_mode AS "Mode", sh AS "Shipments",
               round((100.0 * o / nullif(sh, 0))::numeric, 1) AS "OTIF %",
               round((100.0 * (o::numeric / nullif(sh, 0) - (SELECT otif FROM f)))::numeric, 1) AS "vs fleet (pts)",
               round((100.0 * ot / nullif(sh, 0))::numeric, 1) AS "On time %",
               round((100.0 * inf / nullif(sh, 0))::numeric, 1) AS "In full %",
               round((fr / nullif(oq, 0))::numeric, 3) AS "Freight / OTIF pack",
               round((100.0 * ex / nullif(mon, 0))::numeric, 1) AS "Excursion %",
               round(var::numeric) AS "Value at risk",
               CASE WHEN sh < 10 THEN 'Too few shipments'
                    WHEN o::numeric / nullif(sh, 0) < (SELECT otif FROM f) - 0.03 AND fr::numeric / nullif(qty, 0) > (SELECT fpp FROM f)
                         THEN 'Renegotiate or replace'
                    WHEN o::numeric / nullif(sh, 0) < (SELECT otif FROM f) - 0.03 THEN 'Performance review'
                    WHEN ex::numeric / nullif(mon, 0) > 1.25 * (SELECT exr FROM f) THEN 'Audit cold chain'
                    WHEN o::numeric / nullif(sh, 0) > (SELECT otif FROM f) + 0.03 THEN 'Shift more volume here'
                    ELSE 'Retain' END AS "Action"
        FROM c ORDER BY "OTIF %" NULLS LAST""", 0, 23, 24, 10, overrides=[
        col("Carrier", width=240, link=("Filter dashboard to this carrier", LINK_SELF)),
        col("Mode", width=150), col("Shipments", width=100),
        col("OTIF %", cells=steps((None, BAD), (70, WARN), (80, GOOD)), decimals=1, width=95),
        col("vs fleet (pts)", cells=steps((None, BAD), (-3, MUTED), (3, GOOD)), decimals=1, width=115),
        col("On time %", decimals=1, width=105), col("In full %", decimals=1, width=100),
        col("Freight / OTIF pack", unit="currencyUSD", decimals=3, width=160),
        col("Excursion %", cells=steps((None, MUTED), (0.01, WARN), (10, BAD)), decimals=1, width=115,
            link=("Open cold-chain view for this carrier", LINK_EXC)),
        col("Value at risk", unit="currencyUSD", decimals=0, width=120),
        col("Action", width=200, mappings=text_colors([("Renegotiate or replace", BAD), ("Performance review", WARN),
                                                        ("Audit cold chain", WARN), ("Shift more volume here", GOOD),
                                                        ("Retain", MUTED), ("Too few shipments", MUTED)])),
    ]))
    p.append(note("OTIF = delivered by the promised date and ≥ the shipped quantity · Perfect order = OTIF with no "
                  "temperature excursion · Freight / OTIF pack = freight spend ÷ packs received OTIF · Actions compare "
                  "each carrier × mode with the fleet over the selected window (±3 pts OTIF, freight above fleet average, "
                  "excursion rate &gt; 1.25× fleet) · Source: mart.p3_carrier_month", 33))
    variables = [
        qvar("carrier", "Carrier", "SELECT DISTINCT carrier_name FROM mart.p3_carrier_month ORDER BY 1"),
        qvar("mode", "Mode", "SELECT DISTINCT transport_mode FROM mart.p3_carrier_month ORDER BY 1"),
        cvar("split", "Split by", [("Carrier", "carrier_name"), ("Mode", "transport_mode")], "carrier_name"),
        cvar("target", "OTIF target %", [(str(v), str(v)) for v in (70, 75, 80, 85, 90, 95)], "80"),
    ]
    t0, t1 = monthly_window("SELECT month_start::date AS m, sum(shipments) AS n FROM mart.p3_carrier_month GROUP BY 1", 30)
    return dashboard("bi-carrier-otif", "Carrier OTIF & Freight Cost Efficiency", ["phase3", "bi"], p, variables, t0, t1)


# ================================================================================ 2. Excursion heatmaps
def excursion_heatmap():
    _id[0] = 0
    ZF = ("wh_id IN (${warehouse:singlequote}) AND zone_type IN (${zone_type:singlequote}) "
          "AND zone_id IN (${zone:singlequote})")
    VF = "carrier_name IN (${carrier:singlequote}) AND transport_mode IN (${mode:singlequote})"
    heat = steps(*HEAT)
    p = [header("Cold-Chain Excursion Heatmaps",
                "Where and when do temperatures leave the safe range (cold rooms and vehicles), which carriers cause it, "
                "and which batches must be quarantined?",
                heat_legend() + "<br>Tiles = latest month with ≥ 200 readings · months with fewer readings are left blank")]
    p += [
        kpi("In-transit breach rate", f"""
            WITH m AS (SELECT month_start::timestamp AS time, 100.0 * sum(temp_breaches) / nullif(sum(readings), 0) AS v,
                              sum(shipments_with_excursion) AS se, sum(shipments_monitored) AS sm
                       FROM mart.p3_vehicle_month WHERE $__timeFilter(month_start) AND {VF}
                       GROUP BY 1 HAVING sum(readings) >= 200),
            d AS (SELECT *, v - lag(v) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1)
            SELECT time, round(v::numeric, 2) AS value,
                   (SELECT to_char(time, 'Mon YYYY') || ' · ' || se || ' of ' || sm || ' shipments hit · ' || {arrow('dv')}
                    FROM l) AS metric
            FROM d ORDER BY 1""", 0, unit="percent", decimals=2, thr=steps((None, GOOD), (2, WARN), (10, BAD)),
            desc="Vehicle sensor readings outside the medicine's temperature range ÷ all vehicle readings."),
        kpi("Cold-room breach rate", f"""
            WITH m AS (SELECT month_start::timestamp AS time, 100.0 * sum(temp_breaches) / nullif(sum(readings), 0) AS v
                       FROM mart.p3_zone_month WHERE $__timeFilter(month_start) AND {ZF}
                       GROUP BY 1 HAVING sum(readings) >= 200),
            d AS (SELECT *, v - lag(v) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1),
            w AS (SELECT zone_id, 100.0 * sum(temp_breaches) / nullif(sum(readings), 0) AS r FROM mart.p3_zone_month
                  WHERE $__timeFilter(month_start) AND {ZF} GROUP BY 1 HAVING sum(readings) >= 50
                  ORDER BY 2 DESC NULLS LAST LIMIT 1)
            SELECT time, round(v::numeric, 2) AS value,
                   (SELECT {arrow('dv')} || coalesce(' · worst zone ' || (SELECT zone_id || ' ' || round(r::numeric, 1) || '%'
                                                                          FROM w), '') FROM l) AS metric
            FROM d ORDER BY 1""", 6, unit="percent", decimals=2, thr=steps((None, GOOD), (1, WARN), (3, BAD)),
            desc="Warehouse zone sensor readings outside the zone's range. Worst zone = highest rate over the window."),
        kpi("Shipments with an excursion", f"""
            WITH m AS (SELECT date_trunc('month', dispatch_date)::timestamp AS time,
                              100.0 * count(*) FILTER (WHERE temp_breach_count > 0) / nullif(count(*), 0) AS v,
                              count(*) FILTER (WHERE temp_breach_count > 0) AS n, count(*) AS tot,
                              coalesce(sum(value_at_risk_usd) FILTER (WHERE temp_breach_count > 0), 0) AS var
                       FROM mart.p3_excursions WHERE $__timeFilter(dispatch_date) AND {VF} GROUP BY 1),
            l AS (SELECT * FROM m ORDER BY time DESC LIMIT 1)
            SELECT time, round(v::numeric, 1) AS value,
                   (SELECT n || ' of ' || tot || ' shipments · $' || to_char(var, 'FM999,999,990') || ' at risk' FROM l) AS metric
            FROM m ORDER BY 1""", 12, unit="percent", decimals=1, thr=steps((None, GOOD), (5, WARN), (15, BAD)),
            desc="Monitored shipments with at least one temperature breach, latest dispatch month."),
        kpi("Hours outside range", f"""
            WITH z AS (SELECT month_start::timestamp AS t, sum(excursion_hours) AS h, sum(readings) AS r
                       FROM mart.p3_zone_month WHERE $__timeFilter(month_start) AND {ZF} GROUP BY 1),
            v AS (SELECT month_start::timestamp AS t, sum(excursion_hours) AS h, sum(readings) AS r
                  FROM mart.p3_vehicle_month WHERE $__timeFilter(month_start) AND {VF} GROUP BY 1),
            m AS (SELECT coalesce(z.t, v.t) AS time, coalesce(z.h, 0) AS zh, coalesce(v.h, 0) AS vh
                  FROM z FULL JOIN v ON v.t = z.t WHERE coalesce(z.r, 0) + coalesce(v.r, 0) >= 200),
            d AS (SELECT *, zh + vh AS tot, (zh + vh) - lag(zh + vh) OVER (ORDER BY time) AS dv FROM m),
            l AS (SELECT * FROM d ORDER BY time DESC LIMIT 1)
            SELECT time, round(tot::numeric, 1) AS value,
                   (SELECT 'rooms ' || round(zh::numeric) || ' h · vehicles ' || round(vh::numeric) || ' h · '
                           || {arrow('dv', "' h'")} FROM l) AS metric
            FROM d ORDER BY 1""", 18, unit="suffix: h", decimals=1, color=A2,
            desc="Estimated hours spent outside the safe range (cold rooms + vehicles), latest month."),
    ]
    blocks = ", ".join(
        f"""round((100.0 * sum(temp_breaches) FILTER (WHERE hour_of_day IN ({h}, {h + 1}))
               / nullif(sum(readings) FILTER (WHERE hour_of_day IN ({h}, {h + 1})), 0))::numeric, 1) AS "{h:02d}h" """
        for h in range(0, 24, 2))
    p.append(table("Cold-room heatmap · zone × 2-hour block of the day (all history)", f"""
        SELECT zone_id AS "Zone", {blocks}
        FROM mart.p3_zone_hour WHERE {ZF}
        GROUP BY zone_id, zone_type ORDER BY 100.0 * sum(temp_breaches) / nullif(sum(readings), 0) DESC NULLS LAST, 1""",
        0, 7, 12, 9, overrides=[col("Zone", width=128)] + [
            by_regex("^\\d\\dh$", **{"custom.width": 58, "custom.cellOptions": {"type": "color-background", "mode": "basic"},
                                           "thresholds": heat, "color": {"mode": "thresholds"}, "decimals": 1,
                                           "custom.align": "center", "unit": "none"})],
        desc="Each cell: % of the zone's sensor readings in that 2-hour block that were outside the zone's range. "
             "Zones sorted worst first."))
    st = {"id": nid(), "type": "state-timeline", "title": "In-transit heatmap · carrier / mode × month",
          "description": "Each cell: % of vehicle readings outside range in that month. Blank = no monitored trips.",
          "datasource": STG, "gridPos": {"x": 12, "y": 7, "w": 12, "h": 9},
          "targets": [target(f"""
              SELECT month_start::timestamp AS time, carrier_name || ' · ' || transport_mode AS metric,
                     round((100.0 * sum(temp_breaches) / nullif(sum(readings), 0))::numeric, 1) AS value
              FROM mart.p3_vehicle_month WHERE $__timeFilter(month_start) AND {VF} GROUP BY 1, 2 ORDER BY 1""",
                              "time_series")],
          "fieldConfig": {"defaults": {"unit": "percent", "decimals": 1, "color": {"mode": "thresholds"},
                                       "thresholds": heat, "custom": {"fillOpacity": 90, "lineWidth": 1}},
                          "overrides": []},
          "options": {"showValue": "auto", "mergeValues": False, "alignValue": "center", "rowHeight": 0.85,
                      "legend": {"showLegend": False}, "tooltip": {"mode": "single", "sort": "none"}}}
    p.append(st)
    p.append(timeseries("Breach rate per month · cold rooms vs in transit", f"""
        WITH z AS (SELECT month_start::timestamp AS time, sum(temp_breaches) AS b, sum(readings) AS r FROM mart.p3_zone_month
                   WHERE $__timeFilter(month_start) AND {ZF} GROUP BY 1),
        v AS (SELECT month_start::timestamp AS time, sum(temp_breaches) AS b, sum(readings) AS r FROM mart.p3_vehicle_month
              WHERE $__timeFilter(month_start) AND {VF} GROUP BY 1)
        SELECT coalesce(z.time, v.time) AS time,
               CASE WHEN z.r >= 200 THEN 100.0 * z.b / z.r END AS "Cold rooms",
               CASE WHEN v.r >= 200 THEN 100.0 * v.b / v.r END AS "In transit"
        FROM z FULL JOIN v ON v.time = z.time ORDER BY 1""", 0, 16, unit="percent", decimals=1, points="always",
        span=False, overrides=[series("Cold rooms", A2), series("In transit", A5)],
        desc="Gaps = months with fewer than 200 sensor readings (not enough to compute a rate)."))
    p.append(bargauge("Breach rate by carrier / mode · ranked", f"""
        SELECT carrier_name || ' · ' || transport_mode AS "Carrier · mode",
               round((100.0 * sum(temp_breaches) / nullif(sum(readings), 0))::numeric, 2) AS "Breach %"
        FROM mart.p3_vehicle_month WHERE $__timeFilter(month_start) AND {VF}
        GROUP BY 1 HAVING sum(readings) >= 200 ORDER BY 2 DESC""", 12, 16, unit="percent", decimals=1, thr=heat,
        desc="Vehicle readings out of range over the window, coloured on the same heat scale."))
    LINK_MED = "/d/bi-inventory-360/?var-medicine=${__value.raw}"
    LINK_CAR = "/d/bi-carrier-otif/?var-carrier=${__value.raw}&${__url_time_range}"
    p.append(table("Excursion alerts & batch trace · worst first", f"""
        SELECT to_char(dispatch_date, 'YYYY-MM-DD') AS "Dispatched", shipment_id AS "Shipment",
               carrier_name AS "Carrier", transport_mode AS "Mode", medicine AS "Medicine",
               production_batch_id AS "Batch", wh_name AS "Destination", temp_breach_count AS "Breach readings",
               round(max_excursion_c::numeric, 1) AS "Max excursion °C", round(excursion_hours::numeric, 1) AS "Hours out",
               round(value_at_risk_usd::numeric) AS "Value at risk",
               CASE WHEN max_excursion_c >= 5 THEN 'Quarantine batch'
                    WHEN max_excursion_c >= 2 THEN 'QA investigation' ELSE 'Monitor' END AS "Action"
        FROM mart.p3_excursions
        WHERE temp_breach_count > 0 AND $__timeFilter(dispatch_date) AND {VF} AND medicine IN (${{medicine:singlequote}})
        ORDER BY max_excursion_c DESC NULLS LAST, value_at_risk_usd DESC LIMIT 200""", 0, 24, 24, 9, overrides=[
        col("Dispatched", width=105), col("Shipment", width=160),
        col("Carrier", width=215, link=("Open carrier scorecard", LINK_CAR)), col("Mode", width=135),
        col("Medicine", width=140, link=("Open stock position in 360° view", LINK_MED)),
        col("Batch", width=160), col("Destination", width=215), col("Breach readings", width=125),
        col("Max excursion °C", cells=steps((None, MUTED), (2, WARN), (5, BAD)), decimals=1, width=135),
        col("Hours out", decimals=1, width=90),
        col("Value at risk", unit="currencyUSD", decimals=0, width=110),
        col("Action", width=150, mappings=text_colors([("Quarantine batch", BAD), ("QA investigation", WARN),
                                                        ("Monitor", MUTED)])),
    ], desc="Monitored shipments with at least one temperature breach. Click a medicine to see its stock position."))
    p.append(note("Breach = sensor reading outside the medicine's (vehicle) or zone's (cold room) temperature range · "
                  "Hours out = time-weighted estimate between readings · Actions: max excursion ≥ 5 °C quarantine the "
                  "batch, ≥ 2 °C QA investigation, otherwise monitor · Zone filters apply to cold-room panels, "
                  "carrier / mode / medicine to in-transit panels · Source: mart.p3_zone_hour, p3_zone_month, "
                  "p3_vehicle_month, p3_excursions", 33))
    variables = [
        qvar("warehouse", "Warehouse", "SELECT DISTINCT wh_id FROM mart.p3_zone_hour ORDER BY 1"),
        qvar("zone_type", "Zone type", "SELECT DISTINCT zone_type FROM mart.p3_zone_hour ORDER BY 1"),
        qvar("zone", "Zone", "SELECT DISTINCT zone_id FROM mart.p3_zone_hour WHERE wh_id IN (${warehouse:singlequote}) "
                             "AND zone_type IN (${zone_type:singlequote}) ORDER BY 1"),
        qvar("carrier", "Carrier", "SELECT DISTINCT carrier_name FROM mart.p3_vehicle_month ORDER BY 1"),
        qvar("mode", "Mode", "SELECT DISTINCT transport_mode FROM mart.p3_vehicle_month ORDER BY 1"),
        qvar("medicine", "Medicine", "SELECT DISTINCT medicine FROM mart.p3_excursions WHERE medicine IS NOT NULL ORDER BY 1"),
    ]
    # same window as the carrier board: months with shipment volume (the IoT feed has a gap in Q1 2026)
    t0, t1 = monthly_window("SELECT month_start::date AS m, sum(shipments) AS n FROM mart.p3_carrier_month GROUP BY 1", 30)
    return dashboard("bi-excursion-heatmap", "Cold-Chain Excursion Heatmaps", ["phase3", "bi"], p, variables, t0, t1)


# ================================================================================ 3. 360 inventory
RISK = [("Cold-chain hold", BAD), ("Stockout risk", BAD), ("Expiry risk", WARN), ("Overstock", INFO),
        ("No movement", MUTED), ("Healthy", GOOD)]
COVER = steps((None, BAD), (14, WARN), (30, GOOD), (120, INFO))


def inventory_360():
    _id[0] = 0
    MED = ("therapeutic_class IN (${tclass:singlequote}) AND cold_chain_flag IN (${cold:singlequote}) "
           "AND med_name IN (${medicine:singlequote})")
    WH = "wh_name IN (${warehouse:singlequote})"
    ND = f"FROM mart.ent_net_day WHERE {MED}"
    POS = f"FROM mart.ent_position WHERE {MED} AND {WH}"
    # days on which every warehouse filed its snapshot; on other days network stock is unknown, not zero
    FULL = ("(SELECT day FROM mart.ent_wh_day WHERE stock_packs > 0 GROUP BY day "
            "HAVING count(*) >= (SELECT count(DISTINCT wh_id) FROM mart.ent_wh_day))")
    p = [header("360° Inventory Intelligence",
                "Where will we run short, lose stock to expiry or ship compromised product, and what do we do first? "
                "Supply · stock · demand · cold-chain risk in one view.",
                "Tiles = latest simulated day · trend over the window<br>Click a warehouse or medicine in the tables "
                "to drill down")]
    p += [
        kpi("Stock on hand", f"""
            WITH d AS (SELECT day::timestamp AS time, sum(stock_packs) AS v {ND} AND $__timeFilter(day) AND day IN {FULL}
                       GROUP BY 1),
            l AS (SELECT time, v, (SELECT v FROM d d2 WHERE d2.time <= d.time - interval '30 days'
                                   ORDER BY d2.time DESC LIMIT 1) AS p
                  FROM d ORDER BY time DESC LIMIT 1),
            sv AS (SELECT sum(stock_value_usd) AS s {POS})
            SELECT time, v AS value,
                   (SELECT '$' || to_char((SELECT s FROM sv) / 1e6, 'FM990.00') || 'M value · '
                           || {arrow('100.0 * (v - p) / nullif(p, 0)', "'%'")} || ' vs 30 d ago' FROM l) AS metric
            FROM d ORDER BY 1""", 0, unit="short", decimals=0, color=A2,
            desc="Packs on hand across the network on the latest day every warehouse reported (value at the selected "
                 "warehouses)."),
        kpi("Days of cover", f"""
            WITH d AS (SELECT day, CASE WHEN day IN {FULL} THEN sum(stock_packs) END AS s, sum(outbound_packs) AS o
                       {ND} GROUP BY 1),
            r AS (SELECT day, s / nullif(avg(o) OVER (ORDER BY day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW), 0) AS v FROM d),
            n AS (SELECT count(*) FILTER (WHERE risk_status = 'Stockout risk') AS so {POS})
            SELECT day::timestamp AS time, round(v::numeric, 1) AS value,
                   (SELECT 'healthy band 30–120 d · ' || so || ' position(s) under 14 d' FROM n) AS metric
            FROM r WHERE $__timeFilter(day) AND v IS NOT NULL ORDER BY 1""", 6, unit="suffix: d", decimals=1, thr=COVER,
            desc="Stock ÷ average daily outbound over the last 30 days. Under 14 d red, 14–30 amber, over 120 overstock."),
        kpi("Supply ÷ demand · 30 d", f"""
            WITH d AS (SELECT day, sum(supply_released_packs) AS s, sum(total_demand_packs) AS dm {ND} GROUP BY 1),
            w AS (SELECT day, sum(s) OVER w AS s30, sum(dm) OVER w AS d30 FROM d
                  WINDOW w AS (ORDER BY day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW)),
            l AS (SELECT * FROM w ORDER BY day DESC LIMIT 1)
            SELECT day::timestamp AS time, round((s30 / nullif(d30, 0))::numeric, 2) AS value,
                   (SELECT 'supply ' || to_char(s30, 'FM999,999,990') || ' · demand ' || to_char(d30, 'FM999,999,990')
                           || ' packs' FROM l) AS metric
            FROM w WHERE $__timeFilter(day) ORDER BY 1""", 12, unit="none", decimals=2,
            thr=steps((None, BAD), (0.8, GOOD), (1.5, WARN)),
            desc="Packs released by manufacturing ÷ packs demanded (pharmacy + hospital), rolling 30 days. Under 0.8 the "
                 "network is eating into stock; over 1.5 it is building excess."),
        kpi("Positions needing action", f"""
            SELECT now() AS time, count(*) FILTER (WHERE risk_status <> 'Healthy') AS value,
                   '$' || to_char(coalesce(sum(near_expiry_value_usd), 0) / 1e3, 'FM999,990') || 'k near expiry · $'
                   || to_char(coalesce(sum(value_at_risk_30d_usd), 0) / 1e3, 'FM999,990') || 'k cold-chain risk' AS metric
            {POS}""", 18, thr=steps((None, GOOD), (1, WARN), (10, BAD)), spark=False,
            desc="Warehouse × medicine positions with a status other than Healthy (see risk register below)."),
    ]
    p.append(timeseries("Supply vs demand · packs per week", f"""
        SELECT date_trunc('week', day)::timestamp AS time, sum(supply_released_packs) AS "Supply released",
               round(sum(total_demand_packs)) AS "Demand"
        {ND} AND $__timeFilter(day) GROUP BY 1 ORDER BY 1""", 0, 7, overrides=[
        series("Supply released", A4, **{"custom.drawStyle": "bars", "custom.fillOpacity": 85, "custom.lineWidth": 0}),
        series("Demand", A2, **{"custom.showPoints": "always"})],
        desc="Bars: packs released by manufacturing. Line: pharmacy packs sold + hospital packs consumed. "
             "Supply arrives in batches, so compare bars with the line over several weeks."))
    p.append(timeseries("Stock on hand vs near-expiry stock · packs per day", f"""
        SELECT day::timestamp AS time,
               CASE WHEN day IN {FULL} THEN sum(stock_packs) END AS "Stock on hand",
               CASE WHEN day IN {FULL} THEN sum(near_expiry_packs) END AS "Near expiry (≤ 90 d)"
        {ND} AND $__timeFilter(day) GROUP BY day ORDER BY 1""", 12, 7, fill=12, points="never", span=False,
        overrides=[series("Stock on hand", A2), series("Near expiry (≤ 90 d)", WARN, **{"custom.fillOpacity": 25})],
        desc="Network closing stock, and the part of it that expires within 90 days. Gaps = days on which not every "
             "warehouse filed a snapshot."))
    risk_cols = ", ".join(f"""count(*) FILTER (WHERE risk_status = '{k}') AS "{k}" """ for k, _ in RISK)
    p.append(bargauge("Positions by risk status · warehouse × medicine", f"SELECT {risk_cols} {POS}", 0, 15,
                      overrides=[series(k, c) for k, c in RISK],
                      desc="Each warehouse × medicine pair gets one status, in priority order: cold-chain hold → stockout "
                           "→ expiry → overstock → no movement → healthy."))
    p.append(bargauge("Days of cover by warehouse · incl. in-transit", f"""
        SELECT wh_name AS "Warehouse",
               round((sum(stock_packs + coalesce(in_transit_packs, 0)) / nullif(sum(avg_daily_outbound), 0))::numeric, 1) AS "Days"
        {POS} GROUP BY 1 ORDER BY 2""", 12, 15, unit="suffix: d", decimals=1, thr=COVER, mx=180,
        desc="(Stock + in-transit) ÷ average daily outbound for the selected medicines. Bar scale capped at 180 d."))
    LINK_WH = "/d/bi-inventory-360/?var-warehouse=${__value.raw}&var-tclass=$tclass&var-cold=$cold&var-medicine=$medicine&${__url_time_range}"
    LINK_MED = "/d/bi-inventory-360/?var-medicine=${__value.raw}&var-warehouse=$warehouse&${__url_time_range}"
    p.append(table("Warehouse 360 · stock, flows, expiry and cold-chain risk per DC (flows = last 30 days)", f"""
        WITH a AS (SELECT max(day) AS d FROM mart.ent_wh_day),
        w AS (SELECT wh_id, wh_name,
                 max(stock_packs) FILTER (WHERE day = (SELECT d FROM a)) AS stock,
                 max(utilisation_pct) FILTER (WHERE day = (SELECT d FROM a)) AS util,
                 sum(inbound_received_packs) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days') AS inbound,
                 sum(outbound_packs) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days') AS outbound,
                 max(near_expiry_value_usd) FILTER (WHERE day = (SELECT d FROM a)) AS nev,
                 sum(expired_packs) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days') AS expired,
                 100.0 * sum(zone_breaches) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days')
                       / nullif(sum(zone_readings) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days'), 0) AS zb,
                 sum(excursion_shipments) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days') AS exc,
                 sum(value_at_risk_usd) FILTER (WHERE day > (SELECT d FROM a) - interval '30 days') AS var
              FROM mart.ent_wh_day WHERE {WH} GROUP BY 1, 2),
        r AS (SELECT wh_name, count(*) FILTER (WHERE risk_status <> 'Healthy') AS n,
                     count(*) FILTER (WHERE risk_status = 'Stockout risk') AS so FROM mart.ent_position GROUP BY 1)
        SELECT w.wh_name AS "Warehouse", w.stock AS "Stock", round(w.util::numeric, 1) AS "Utilisation %",
               w.outbound AS "Outbound 30 d",
               round((w.stock / nullif(w.outbound / 30.0, 0))::numeric, 1) AS "Days of cover",
               round(w.nev::numeric) AS "Near-expiry value", w.expired AS "Expired 30 d",
               round(w.zb::numeric, 2) AS "Cold-room breach %", w.exc AS "Excursions",
               round(w.var::numeric) AS "Value at risk", coalesce(r.n, 0) AS "Positions at risk",
               CASE WHEN w.exc > 0 THEN 'Quarantine excursion lots; QA review'
                    WHEN coalesce(r.so, 0) > 0 THEN 'Expedite / transfer for ' || r.so || ' medicine(s)'
                    WHEN w.util > 85 THEN 'Capacity: rebalance stock'
                    WHEN w.nev > 0 THEN 'FEFO push on near-expiry lots' ELSE 'On track' END AS "Action"
        FROM w LEFT JOIN r ON r.wh_name = w.wh_name ORDER BY "Positions at risk" DESC, 1""", 0, 23, 24, 7, overrides=[
        col("Warehouse", width=230, link=("Filter dashboard to this warehouse", LINK_WH)),
        col("Stock", width=90), col("Outbound 30 d", width=120),
        col("Days of cover", cells=COVER, decimals=1, width=115),
        col("Utilisation %", cells=steps((None, MUTED), (85, WARN), (95, BAD)), decimals=1, width=115),
        col("Cold-room breach %", cells=steps((None, MUTED), (1, WARN), (3, BAD)), decimals=2, width=150),
        col("Value at risk", unit="currencyUSD", cells=steps((None, MUTED), (1, BAD)), width=115),
        col("Near-expiry value", unit="currencyUSD", width=145), col("Expired 30 d", width=110),
        col("Excursions", width=95),
        col("Positions at risk", cells=steps((None, MUTED), (1, WARN), (5, BAD)), width=135),
    ]))
    p.append(table("Risk register · positions that need action, most urgent first", f"""
        SELECT wh_name AS "Warehouse", med_name AS "Medicine", therapeutic_class AS "Class", stock_packs AS "Stock", in_transit_packs AS "In transit",
               avg_daily_outbound AS "Avg daily out", days_of_cover_incl_transit AS "Cover incl. transit (d)",
               near_expiry_packs AS "Near-expiry packs", excursion_shipments_30d AS "Excursions 30 d",
               value_at_risk_30d_usd AS "Value at risk", risk_status AS "Status", recommended_action AS "Action"
        {POS} AND risk_status <> 'Healthy'
        ORDER BY priority, days_of_cover_incl_transit NULLS LAST, value_at_risk_30d_usd DESC LIMIT 200""",
                   0, 30, 24, 10, overrides=[
        col("Warehouse", width=220), col("Medicine", width=150, link=("Filter dashboard to this medicine", LINK_MED)),
        col("Class", width=190), col("Stock", width=80), col("In transit", width=90), col("Avg daily out", decimals=1, width=110),
        col("Cover incl. transit (d)", cells=COVER, decimals=1, width=170), col("Near-expiry packs", width=140),
        col("Excursions 30 d", width=125), col("Value at risk", unit="currencyUSD", width=110),
        col("Status", mappings=text_colors(RISK), width=125),
    ]))
    p.append(note(
        "Constellation: conformed dim_medicine / dim_date / dim_warehouse join 8 facts across the 3 marts by drill-across "
        "(each fact aggregated to medicine × warehouse × day first) · Demand = pharmacy packs sold + hospital packs consumed · "
        "Days of cover = stock ÷ 30-day average outbound · Status priority: cold-chain hold (excursion shipment received in "
        "last 30 d) → stockout (cover incl. in-transit &lt; 14 d) → expiry (≥ 25% of stock within 90 d of expiry) → "
        "overstock (&gt; 120 d) · Medicine filters apply everywhere; Warehouse applies to warehouse and position panels · "
        "Source: mart.ent_* published by dag_11_enterprise_master", 40))
    variables = [
        qvar("warehouse", "Warehouse", "SELECT DISTINCT wh_name FROM mart.ent_wh_day ORDER BY 1"),
        qvar("tclass", "Therapeutic class", "SELECT DISTINCT therapeutic_class FROM mart.ent_med_month ORDER BY 1"),
        qvar("cold", "Cold chain", "SELECT DISTINCT cold_chain_flag FROM mart.ent_med_month ORDER BY 1"),
        qvar("medicine", "Medicine", "SELECT DISTINCT med_name FROM mart.ent_med_month WHERE therapeutic_class IN "
                                     "(${tclass:singlequote}) AND cold_chain_flag IN (${cold:singlequote}) ORDER BY 1"),
    ]
    lo, hi = q("SELECT min(day)::date || ',' || max(day)::date FROM mart.ent_net_day").split(",")
    hi = date.fromisoformat(hi)
    lo = max(date.fromisoformat(lo), hi - timedelta(days=120))
    return dashboard("bi-inventory-360", "360° Inventory Intelligence", ["phase4", "enterprise", "bi"], p, variables,
                     iso(lo), iso(hi + timedelta(days=7)))


# ================================================================================ 4. DE observability
STATUS = [("OK", GOOD), ("IDLE", MUTED), ("WARN", WARN), ("DOWN", BAD), ("STOPPED", MUTED),
          ("success", GOOD), ("running", INFO), ("queued", A2), ("failed", BAD), ("up_for_retry", WARN),
          ("skipped", MUTED), ("BREACH", BAD), ("met", GOOD)]
SOURCE_GROUPS = ["Master data", "Manufacturing & shipments", "Warehouse snapshots", "Sales & hospital demand",
                 "IoT stream"]
MAIN_DAGS = ["dag_02_ingestion", "dag_10_iot_microbatch", "dag_11_enterprise_master"]


def de_observability():
    _id[0] = 0
    DAGF = "dag_id IN (${dag:singlequote})"
    p = [header("Data Engineering Observability",
                "Is every pipeline component healthy right now: 24/7 simulator, batch and stream ingestion, the three "
                "marts, the enterprise constellation and the Airflow DAGs?",
                "Wall-clock time · default last 3 hours · refresh 30 s<br>Click a DAG in the table to open it in Airflow")]
    p += [
        kpi("Components needing attention", """
            SELECT now() AS time, count(*) FILTER (WHERE status IN ('WARN', 'DOWN')) AS value,
                   count(*) FILTER (WHERE status IN ('OK', 'IDLE')) || ' of ' || count(*) || ' healthy'
                   || coalesce(' · ' || string_agg(component || ' ' || status, ', ') FILTER (WHERE status IN ('WARN', 'DOWN')),
                               '') AS metric
            FROM ops.v_component_health""", 0, thr=steps((None, GOOD), (1, WARN), (3, BAD)), spark=False,
            desc="Monitored components (table below) in WARN or DOWN state."),
        kpi("DAG run success", f"""
            WITH r AS (SELECT start_date, state FROM dag_run
                       WHERE {DAGF} AND $__timeFilter(start_date) AND state IN ('success', 'failed')),
            c AS (SELECT start_date AS time,
                         100.0 * count(*) FILTER (WHERE state = 'success') OVER w / count(*) OVER w AS v FROM r
                  WINDOW w AS (ORDER BY start_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)),
            t AS (SELECT count(*) AS n, count(*) FILTER (WHERE state = 'failed') AS f FROM r),
            k AS (SELECT count(*) AS k FROM task_instance WHERE {DAGF} AND $__timeFilter(start_date) AND try_number > 1)
            SELECT time, round(v::numeric, 1) AS value,
                   (SELECT n || ' runs · ' || f || ' failed · ' FROM t) || (SELECT k FROM k) || ' task retries' AS metric
            FROM c ORDER BY 1""", 6, unit="percent", decimals=1, ds=AFM,
            thr=steps((None, BAD), (95, WARN), (99, GOOD)),
            desc="Successful ÷ finished runs of the selected DAGs in the window (sparkline = cumulative rate)."),
        kpi("Master DAG duration", """
            WITH r AS (SELECT end_ts AS time, duration_sec AS v, sla_sec, sla_met FROM ops.pipeline_run_log
                       WHERE dag_id = 'dag_11_enterprise_master' AND $__timeFilter(end_ts))
            SELECT time, round(v::numeric) AS value,
                   (SELECT 'SLA ' || max(sla_sec)::int || ' s · p95 ' || round(percentile_cont(0.95) WITHIN GROUP (ORDER BY v)::numeric)
                           || ' s · ' || count(*) FILTER (WHERE sla_met) || ' of ' || count(*) || ' within SLA' FROM r) AS metric
            FROM r ORDER BY 1""", 12, unit="suffix: s", thr=steps((None, GOOD), (360, WARN), (480, BAD)),
            desc="Wall-clock duration of the latest dag_11 run; sparkline = every run in the window."),
        kpi("Enterprise data freshness", """
            WITH r AS (SELECT end_ts AS time, freshness_lag_min AS v FROM ops.pipeline_run_log
                       WHERE dag_id = 'dag_11_enterprise_master' AND $__timeFilter(end_ts)),
            ing AS (SELECT coalesce(sum(rows_loaded), 0) AS n FROM ops.batch_ingestion_log
                    WHERE end_ts > now() - interval '1 hour' AND status = 'SUCCESS'),
            st AS (SELECT coalesce(sum(rows_loaded), 0) AS n FROM ops.iot_validation_log WHERE processed_at > now() - interval '1 hour'),
            clk AS (SELECT to_char(sim_clock, 'YYYY-MM-DD') AS c FROM ops.sim_heartbeat WHERE stream = 'clock')
            SELECT time, round(v::numeric, 1) AS value,
                   to_char((SELECT n FROM ing) + (SELECT n FROM st), 'FM999,999,990') || ' rows in last hour · sim clock '
                   || coalesce((SELECT c FROM clk), 'stopped') AS metric
            FROM r ORDER BY 1""", 18, unit="m", decimals=1, thr=steps((None, GOOD), (15, WARN), (30, BAD)),
            desc="Minutes between the newest staged data and the enterprise publish, measured at each master run."),
    ]
    p.append(timeseries("Rows ingested per 5 min · by source", """
        SELECT $__timeGroupAlias(end_ts, '5m'),
               CASE WHEN source_name LIKE '01%' THEN 'Master data'
                    WHEN source_name LIKE '02%' OR source_name LIKE '03%' THEN 'Manufacturing & shipments'
                    WHEN source_name LIKE '04%' THEN 'Warehouse snapshots'
                    WHEN source_name LIKE '05%' OR source_name LIKE '06%' THEN 'Sales & hospital demand'
                    ELSE 'IoT stream' END AS metric, sum(rows_loaded) AS value
        FROM ops.batch_ingestion_log
        WHERE $__timeFilter(end_ts) AND status = 'SUCCESS' AND source_name IN (${source:singlequote})
          AND source_name NOT LIKE '07%'
        GROUP BY 1, 2
        UNION ALL
        SELECT $__timeGroupAlias(processed_at, '5m'), 'IoT stream', sum(rows_loaded) FROM ops.iot_validation_log
        WHERE $__timeFilter(processed_at) AND '07_iot_streaming_data' IN (${source:singlequote}) GROUP BY 1
        ORDER BY 1""", 0, 7, draw="bars", stack=True, fill=85,
        overrides=[series(n, CAT[i]) for i, n in enumerate(SOURCE_GROUPS)],
        desc="Batch files loaded by dag_02 and IoT micro-batches loaded by dag_10."))
    p.append(timeseries("DAG run duration · dashed = 480 s master SLA", f"""
        SELECT start_date AS time, dag_id AS metric, extract(epoch FROM end_date - start_date) AS value
        FROM dag_run WHERE {DAGF} AND $__timeFilter(start_date) AND end_date IS NOT NULL AND state = 'success'
        ORDER BY 1""", 12, 7, unit="s", ds=AFM, points="always", decimals=0, soft_max=520,
        thr=steps((None, "transparent"), (480, BAD)), thr_style="dashed",
        overrides=[series(n, CAT[i]) for i, n in enumerate(MAIN_DAGS)],
        desc="Each point = one successful run. The master run must finish within 8 minutes."))
    p.append(timeseries("IoT stream · event-to-load latency (5-min average)", """
        SELECT $__timeGroupAlias(processed_at, '5m'),
               round((sum(avg_latency_sec * rows_loaded) / nullif(sum(rows_loaded), 0))::numeric, 1) AS "Latency (s)"
        FROM ops.iot_validation_log WHERE $__timeFilter(processed_at) AND rows_loaded > 0 GROUP BY 1 ORDER BY 1""", 0, 15,
        unit="suffix: s", decimals=0, fill=12, points="never", legend=False, span=False,
        desc="Seconds from the sensor event time to the reading being loaded into staging (lower is better). "
             "Readings wait in the feed while the master DAG owns the warehouse."))
    p.append(timeseries("Airflow task outcomes per 15 min", f"""
        WITH t AS (SELECT coalesce(end_date, start_date) AS ts, state, try_number FROM task_instance
                   WHERE {DAGF} AND state IN ('success', 'skipped', 'failed', 'up_for_retry', 'upstream_failed'))
        SELECT $__timeGroupAlias(ts, '15m'),
               CASE WHEN state = 'up_for_retry' OR (state = 'success' AND try_number > 1) THEN 'retried'
                    ELSE state END AS metric, count(*) AS value
        FROM t WHERE $__timeFilter(ts) GROUP BY 1, 2 ORDER BY 1""", 12, 15, ds=AFM, draw="bars", stack=True, fill=85,
        overrides=[series("success", GOOD), series("skipped", MUTED), series("retried", WARN), series("failed", BAD),
                   series("upstream_failed", BAD)],
        desc="Task instances of the selected DAGs. Skipped = short-circuited because no new data arrived."))
    p.append(table("Component health", """
        SELECT layer AS "Layer", component AS "Component", status AS "Status",
               to_char(last_activity, 'MM-DD HH24:MI:SS') AS "Last activity", detail AS "Detail"
        FROM ops.v_component_health ORDER BY ord, component""", 0, 23, 12, 10, overrides=[
        col("Status", mappings=text_colors(STATUS), width=70), col("Layer", width=100),
        col("Component", width=220), col("Last activity", width=115)]))
    AIRFLOW = "http://localhost:8080/dags/${__value.raw}/grid"
    p.append(table("Airflow DAGs · scheduled or run in the window", f"""
        WITH r AS (SELECT dag_id, state, start_date, end_date FROM dag_run WHERE $__timeFilter(start_date)),
        l AS (SELECT DISTINCT ON (dag_id) dag_id, state, start_date FROM dag_run ORDER BY dag_id, start_date DESC NULLS LAST)
        SELECT d.dag_id AS "DAG", CASE WHEN d.is_paused THEN 'paused' ELSE 'active' END AS "Schedule",
               count(r.*) AS "Runs", count(r.*) FILTER (WHERE r.state = 'success') AS "OK",
               count(r.*) FILTER (WHERE r.state = 'failed') AS "Failed",
               round(avg(extract(epoch FROM r.end_date - r.start_date)) FILTER (WHERE r.state = 'success')::numeric) AS "Avg s",
               l.state AS "Last state", to_char(l.start_date, 'MM-DD HH24:MI') AS "Last run"
        FROM dag d LEFT JOIN r ON r.dag_id = d.dag_id LEFT JOIN l ON l.dag_id = d.dag_id
        WHERE d.is_active AND d.dag_id IN (${{dag:singlequote}})
        GROUP BY d.dag_id, d.is_paused, l.state, l.start_date
        HAVING count(r.*) > 0 OR max(d.schedule_interval) NOT IN ('null', '"None"')
        ORDER BY "Runs" DESC, 1""", 12, 23, 12, 10, ds=AFM,
                   overrides=[col("DAG", width=200, link=("Open in Airflow", AIRFLOW)), col("Schedule", width=80),
                              col("Runs", width=60), col("OK", width=55), col("Failed", width=65), col("Avg s", width=65),
                              col("Last state", width=85), col("Last run", width=95),
                              col("Last state", mappings=text_colors(STATUS)),
                              col("Failed", cells=steps((None, MUTED), (1, BAD))),
                              col("Schedule", mappings=text_colors([("active", GOOD), ("paused", MUTED)]))]))
    p.append(table("Master DAG · retries, failures and task-SLA breaches", """
        SELECT to_char(logged_at, 'MM-DD HH24:MI:SS') AS "When", task_id AS "Task", try_number AS "Try",
               state AS "State", round(duration_sec::numeric, 1) AS "Seconds",
               CASE WHEN sla_breached THEN 'BREACH' ELSE 'met' END AS "Task SLA", left(error_msg, 140) AS "Error"
        FROM ops.pipeline_task_log WHERE $__timeFilter(logged_at)
          AND (state <> 'success' OR sla_breached OR try_number > 1 OR task_id LIKE 'enterprise.%')
        ORDER BY logged_at DESC LIMIT 200""", 0, 33, 12, 9, overrides=[
        col("When", width=110), col("Task", width=215), col("Try", width=45),
        col("State", mappings=text_colors(STATUS), width=85), col("Seconds", width=80),
        col("Task SLA", mappings=text_colors(STATUS), width=85)],
        desc="Every non-successful attempt, every retry and every SLA breach, plus the enterprise build steps."))
    p.append(table("Multi-fact query optimisation · drill-across aggregates vs raw facts", """
        SELECT replace(substr(query_name, 4), '_', ' ') AS "Query", left(query_name, 2) AS "Id",
               max(avg_ms) FILTER (WHERE variant = 'base') AS "Raw facts (ms)",
               max(avg_ms) FILTER (WHERE variant = 'opt') AS "Optimised (ms)",
               round((max(avg_ms) FILTER (WHERE variant = 'base') / nullif(max(avg_ms) FILTER (WHERE variant = 'opt'), 0))::numeric, 1) AS "Speed-up ×",
               max(runs) AS "Runs"
        FROM ops.v_query_summary WHERE query_name LIKE 'E%' GROUP BY query_name ORDER BY 2""", 12, 33, 12, 9, overrides=[
        col("Query", width=270), col("Id", width=45), col("Raw facts (ms)", decimals=1, width=120),
        col("Optimised (ms)", decimals=1, width=120),
        col("Speed-up ×", cells=steps((None, MUTED), (2, A2), (10, GOOD)), decimals=1, width=100)],
        desc="Average latency of the benchmark queries E1–E4 (both variants return identical results)."))
    p.append(note("Health rules: simulator thread DOWN after 2 min without heartbeat · mart WARN / DOWN at 15 / 30 min behind "
                  "its newest staged data · stream WARN when &gt; 2% of the last hour's readings were rejected · master DAG "
                  "WARN when a run exceeds the 480 s SLA · task SLA 120 s (sensors excluded) · retries 3 with exponential "
                  "back-off from 20 s · Sources: ops.*, Airflow metadata DB", 42))
    variables = [
        qvar("dag", "DAG", "SELECT dag_id FROM dag WHERE is_active AND NOT is_paused ORDER BY 1", ds=AFM),
        qvar("source", "Ingestion source", "SELECT DISTINCT source_name FROM ops.batch_ingestion_log ORDER BY 1"),
    ]
    return dashboard("de-observability", "Data Engineering Observability", ["phase4", "data-engineering", "ops"], p,
                     variables, "now-3h", "now")


if __name__ == "__main__":
    for name, build in (("bi_carrier_otif.json", carrier_otif), ("bi_excursion_heatmap.json", excursion_heatmap),
                        ("bi_inventory_360.json", inventory_360), ("de_observability.json", de_observability)):
        d = build()
        (OUT / name).write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8", newline="\n")
        print(f"wrote {name:28s} {len(d['panels']):2d} panels  window {d['time']['from'][:10]} -> {d['time']['to'][:10]}")
