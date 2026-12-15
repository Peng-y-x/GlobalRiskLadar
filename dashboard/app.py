"""Global Risk Radar • Dashboard."""
from datetime import date, timedelta
from html import escape
from pathlib import Path
import sys
import os

import streamlit as st

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
from grr.serving.reader import FixtureReader, Reader, Selection
from charts import graphic, heatmap, palette, short, trend

st.set_page_config(page_title="Global Risk Radar", page_icon="🌐", layout="wide")
st.html(HERE / "style.css")
VIEWS = ["Trends", "H3 heatmap", "Asset ranking", "Drivers", "Alert feed"]
NAMES = {"fixture:port": "Baltimore area", "fixture:choke": "Pacific dateline"}
KINDS = {"All": "All assets", "port": "Port", "chokepoint": "Chokepoint"}


@st.cache_resource(show_spinner="Preparing the local validation and scoring fixtures…")
def reader() -> Reader:
    return FixtureReader()


@st.cache_resource(max_entries=3, show_spinner="Verifying Parquet snapshot…")
def offline(folder):
    from grr.serving.adapters import ParquetReader
    return ParquetReader(folder)


@st.cache_data(max_entries=32, ttl=300, show_spinner=False)
def selection(backend, query, _source):
    return _source.read(query)


@st.cache_data(max_entries=12, ttl=300, show_spinner=False)
def examples(backend, release, model, _source):
    return _source.drivers(release, model)


def header(release, backend):
    radar = graphic('''<svg width="45" height="45" viewBox="-24 -24 48 48" fill="none" stroke="#77e4d5" stroke-width="2">
       <circle r="21"/><circle r="13"/><circle r="4" fill="#77e4d5"/><path d="M0 0L15-15"/>
       <circle cx="-10" cy="8" r="3" fill="white" stroke="none"/>
      </svg>''', "", "radar")
    rings = graphic('''<svg class="rings" width="280" height="280" viewBox="-140 -140 280 280" fill="none" stroke="#8fd7f4">
      <circle r="48"/><circle r="83"/><circle r="125"/><path d="M-140 0H140M0-140V140M0 0L96-80"/>
      <circle cx="60" cy="-50" r="5" fill="#cbffff"/><circle cx="-40" cy="26" r="4" fill="#cbffff"/>
     </svg>''', "", "rings")
    st.html(f"""
    <div class="hero">
     {rings}
     <div class="bar">
      {radar}
      <div><strong>Global Risk Radar</strong><small>Maritime exposure &amp; traffic · Daily UTC</small></div>
     </div>
     <aside><span>SYNTHETIC FIXTURE</span><small>{escape(release[:20])} · {backend}</small></aside>
    </div>""")


def fmt(num, digits=1):
    return "—" if num is None else f"{num:.{digits}f}"


def metrics(*items):
    st.html('<div class="strip">' + "".join(
        f'<div><label>{label}</label><b>{value}</b><small>{detail}</small></div>'
        for label, value, detail in items) + '</div>')


def legend(items):
    return '<div class="legend">' + "".join(
        f'<span><i style="background:{color}"></i>{label}</span>' for color, label in items
    ) + "</div>"


def tag(state):
    style = "" if state in ("Available", "Matched") else "warn"
    return f'<span class="tag {style}">{escape(state)}</span>'


def support(row):
    return f'{row.get("observed_cells", 0)} / {row.get("mapped_cells", 0)} cells'


def open_trace(aid):
    st.session_state["trace_asset"] = aid
    st.session_state["views"] = "Trends"


def ranking(data, query):
    st.html(f'<div class="bar"><div class="head">Asset exposure</div>'
            f'<div class="note">Snapshot · {query.end} UTC · Change from previous day</div></div>')
    for row in data["ranking"]:
        aid = row["asset_id"]
        asset = data["assets"][aid]
        delta = row["delta"]
        with st.container(border=True):
            st.html(f'<div class="bar"><div class="head">{"#" + str(row["rank"]) if row["rank"] else "Unranked"}'
                    f' &nbsp; {NAMES[aid]} · {KINDS[asset["kind"]]}</div>{tag(row["state"])}</div>')
            metrics(("Exposure", fmt(row["score"]), "Daily index"),
                    ("Change", "—" if delta is None else f"{delta:+.1f}", "Index points"),
                    ("Support", support(row), fmt(100 * row.get("coverage", 0)) + "% of weight"),
                    ("Threshold", fmt(row["threshold"]), "Asset-specific p98"))
            st.caption(f'Source as of {row.get("source_available_at") or "unknown"} · {aid}')
            st.button(f"Open {NAMES[aid]} trend →", key="go_" + aid, on_click=open_trace, args=(aid,))
    st.caption("Assets with missing or insufficient support are unranked. A dash means unknown.")


def show_trend(data, aid, row):
    trace = data["series"][aid]
    alerts = [a for a in data["alerts"] if a["asset_id"] == aid]
    events = [d for d in data["disruptions"] if d["asset_id"] == aid]
    scores = [t for t in trace if t["score"] is not None]
    peak = max(scores, key=lambda t: t["score"], default=None)
    counts = [t["traffic"] for t in trace if t["traffic"] is not None]
    matched = [a["match"] for a in alerts if a["match"]]
    match = matched[0] if matched else None
    metrics(("Peak exposure", fmt(peak["score"]) if peak else "—",
             "First on " + short(peak["day"]) if peak else row["state"]),
            ("Eligible days", f"{len(scores)} / {len(trace)}", "Daily exposure support"),
            ("Traffic minimum", fmt(min(counts) if counts else None, 0), f"{len(counts)} observed days"),
            ("Matched lead", str(match["lead_days"]) + " days" if match else "—",
             "To " + short(match["onset"]) + " onset" if match else "No match in selection"))
    key = legend([("#305bcc", "Exposure"), ("#ba600f", "Daily threshold"), ("#4da9a0", "Traffic")])
    markers = []
    for a in alerts:
        markers.append(("#305bcc", "A · Alert available " + short(a["alert_available_at"][:10])))
    for e in events:
        for label, field, color in [("O · Onset", "onset", "#933d67"), ("C · Confirmed", "confirmation", "#09847d")]:
            if trace[0]["day"] <= e[field] <= trace[-1]["day"]:
                markers.append((color, label + " " + short(e[field])))
    st.html(f"""<div class="card"><div class="bar"><div class="head">{NAMES[aid]} · Daily trend</div>{key}</div>
       <div class="plot">{graphic(trend(trace, alerts, events), "Exposure and traffic by UTC day")}</div>
       {legend(markers) if markers else '<div class="note">No episode markers in this window.</div>'}</div>""")
    if not scores:
        st.warning(f'{row["state"]} · {support(row)} at window end. Exposure is unknown. Traffic remains visible.')
    if len(counts) < len(trace):
        st.warning("Missing traffic is marked with a question mark. Zero counts are observed stops.")
    if match:
        st.caption("Lead uses the alert’s availability date, not its feature day. Matches use the full fixture retrospectively.")
    with st.expander("Inspect daily observations"):
        st.dataframe([dict(day=t["day"], source_utc=t["source_available_at"], exposure=t["score"], threshold=t["threshold"],
                           traffic=t["traffic"], support=t["state"], label_eligible=(t["label"] or {}).get("eligible"),
                           qualifying=(t["label"] or {}).get("qualifying")) for t in trace], hide_index=True)


def show_map(data, aid, row):
    cells = data["maps"][aid]
    asset = data["assets"][aid]
    svg = heatmap(asset, cells)
    if svg:
        area = "Maryland, US" if asset["kind"] == "port" else "Equatorial Pacific · International Date Line"
        key = legend([(palette(v), label) for v, label in zip((0, 25, 50, 75), ("0–<25", "25–<50", "50–<75", "75–100"))]
                     + [("#d3dce6", "Missing"), ("#132643", "Asset")])
        st.html(f"""<div class="card path"><div>{graphic(svg, "Local H3 cell scores")}</div><div>
          <div class="eyebrow">H3 resolution 4 · {row["day"]} UTC</div>
          <div class="head">{NAMES[aid]}</div>
          <div class="note">{area} · {asset["lat"]}°, {asset["lon"]}°</div>
          <div class="rule"></div>{key}<div class="rule"></div>
          <div class="bar"><b>{support(row)}</b>{tag(row["state"])}</div>
          <div class="track">Asset exposure <b>{fmt(row["score"])}</b></div>
          <p class="note">Each hexagon shows its own eligible cell score. Asset eligibility also depends on the total observed weight.</p>
          </div></div>""")
    else:
        st.warning("Geometry unavailable. Use the cell table below.")
    with st.expander("Inspect H3 cells", expanded=not svg):
        st.dataframe([{k: r[k] for k in ("cell_id", "score", "weight", "distance_km")} for r in cells],
                     hide_index=True)


def feed(data):
    rows = data["alerts"]
    st.html(f'<div class="bar"><div class="head">Alert episodes</div><span class="note">'
            f'{len(rows)} total · Filtered by availability in UTC</span></div>')
    if not rows:
        st.info("No alerts became available in this selection. Try March 2024 with ports included.")
    for a in rows:
        match = a["match"]
        finding = f'{match["lead_days"]} days before {match["onset"]} onset' if match else "No early match"
        with st.container(border=True):
            st.html(f'<div class="bar"><div class="head">{NAMES[a["asset_id"]]} · {finding}</div>'
                    f'{tag(a["state"].capitalize())}</div>')
            st.caption(f'{a["episode_id"]} · Available {a["alert_available_at"][:16].replace("T", " ")} UTC'
                       f' · Feature date {a["feature_day"]} · Closed {a["closed"] or "unknown"}')
            metrics(("Exposure", fmt(a["score"]), "On feature day"),
                    ("Threshold", fmt(a["threshold"]), "Daily p98"),
                    ("Coverage", f'{100*a["coverage"]:.1f}%', "Observed weight"),
                    ("Lead", str(match["lead_days"]) + " days" if match else "—", "Retrospective match"))
            st.button("Open asset trend →", key="alert_" + a["episode_id"] + a["asset_id"],
                      on_click=open_trace, args=(a["asset_id"],))
    st.caption("One row per synthetic episode. Closures and matches use full follow-up. No live alerts are issued.")


def drivers(source, backend):
    st.caption("Independent B08 country examples · The 2024 asset fixture supplies no component breakdown.")
    left, right = st.columns(2)
    country = left.selectbox("Country", ["GB", "US", "FR", "DE"],
                             format_func={"GB": "United Kingdom", "US": "United States",
                                          "FR": "France", "DE": "Germany"}.get)
    model = right.selectbox("Model variant", ["core", "gkg"], format_func={"core": "Core", "gkg": "Core + GKG"}.get)
    rows = examples(backend, source.metadata["release"], model, source)
    row = next((r for r in rows if r["region_id"] == country), None)
    if not row:
        st.info("No driver rows available.")
        return
    metrics(("Country index", fmt(row["score"], 2), row["feature_day"]),
            ("Pre-sigmoid mean", fmt(row["u"], 2), "Sum of contributions"),
            ("Country threshold", fmt(row["threshold"]), "Reference only"),
            ("Prior scores", f'{row["threshold_valid_days"]} / 365', "300 required for p98"))
    if row["missing_components"]:
        st.warning("Missing " + ", ".join(row["missing_components"]) + ". The score is withheld.")
    names = dict(V="Conflict volume", S="Severity", T="Negative tone", P="Persistence", G="GKG theme share")
    s = row["support"]
    counts = dict(V=f'{s["event_count"]} events', S=f'{s["severity_document_count"]} documents',
                  T=f'{s["tone_document_count"]} documents', P="7 days", G=f'{s["gkg_article_count"]} articles')
    st.html('<div class="head">Pre-sigmoid contributions</div>')
    st.dataframe([{"Component": d["component"] + " · " + names[d["component"]],
                   "Raw": d["current_raw"], "Z score": d["z_value"],
                   "Contribution": d["contribution_to_u"], "Support": counts[d["component"]],
                   "Valid baseline days": d["valid_baseline_days"]} for d in row["drivers"]], hide_index=True)
    with st.expander("Component definitions & baseline identifiers"):
        st.write("V measures the share of conflict events. S weights inverted Goldstein severity by document counts. "
                 "T reverses average document tone. P counts days with volume z above 2 over seven days. "
                 "G is the share of relevant GKG articles in the synthetic example.")
        st.caption("B07 · grr.baseline_reference.v1.b07.proposed · B08 synthetic inputs")
        st.dataframe([{"Component": d["component"], "Baseline ID": d["baseline_id"]} for d in row["drivers"]], hide_index=True)
    day = date.fromisoformat(row["feature_day"])
    st.caption(f'Baseline {day-timedelta(days=90)} through {day-timedelta(days=1)} UTC · 60 valid days required. '
               f'As of {row["as_of_cutoff"]} · {row["model_version"]} · Formal alerts disabled.')
    st.caption("Each term is its z score divided by the number of required components. The index is 100 × sigmoid of their sum.")


def render(source, backend):
    meta = source.metadata
    header(meta["release"], backend)
    view = st.segmented_control("Views", VIEWS, default=VIEWS[0], required=True,
                                key="views", label_visibility="collapsed", width="stretch")
    if view == "Drivers":
        # Preserve the asset controls while Streamlit hides their widgets.
        for key in ("kind", "dates", "eligible", "trace_asset"):
            if key in st.session_state:
                st.session_state[key] = st.session_state[key]
        drivers(source, backend)
    else:
        focused = view in ("Trends", "H3 heatmap")
        cols = st.columns([1, 1.6, 1, 1.25, 1.1] if focused else [1, 1.65, 1, 1.1], vertical_alignment="bottom")
        kind = cols[0].selectbox("Asset type", list(KINDS), format_func=KINDS.get, key="kind")
        dates = cols[1].date_input("Date range · UTC", [date(2024, 3, 1), date(2024, 3, 31)],
                                   min_value=date.fromisoformat(meta["start"]),
                                   max_value=date.fromisoformat(meta["stop"])-timedelta(days=1), key="dates")
        variant = cols[2].selectbox("Model variant", meta["variants"], format_func=lambda v: v.replace("_", " ").title())
        eligible = cols[-1].toggle("Eligible only", key="eligible", help="Require exposure support on the last selected day.")
        if len(dates) != 2 or dates[0] > dates[1]:
            st.info("Select a start and end day.")
            return
        query = Selection(meta["release"], *dates, variant, kind, eligible)
        data = selection(backend, query, source)
        if not data["assets"]:
            st.info("No assets match these filters. Turn off Eligible only to include low-support assets.")
            return
        if focused:
            options = sorted(data["assets"], key=NAMES.get)
            if st.session_state.get("trace_asset") not in options:
                st.session_state["trace_asset"] = options[0]
            aid = cols[3].selectbox("Asset", options, key="trace_asset", format_func=NAMES.get)
            row = next(r for r in data["ranking"] if r["asset_id"] == aid)
            if view == "Trends":
                show_trend(data, aid, row)
            else:
                show_map(data, aid, row)
            with st.expander("Exposure calculation & contributing cells"):
                st.write("Daily exposure uses distance weights that decay over 50 km. Each observed weight is divided by the sum of observed weights. The table shows up to five leading cells on the final day.")
                if row["state"] == "Available":
                    lookup = {c["cell_id"]: c for c in data["maps"][aid]}
                    st.dataframe([{"H3 cell": c["cell_id"], "Score": lookup[c["cell_id"]]["score"],
                                   "Distance (km)": lookup[c["cell_id"]]["distance_km"],
                                   "Index points": c["weighted_score"] / row["observed_weight"]}
                                  for c in row["contributors"]], hide_index=True)
                else:
                    st.caption("No eligible exposure to explain.")
            st.caption(f'Source as of {row.get("source_available_at") or "unknown"} · {row["state"]} · {support(row)}')
        elif view == "Asset ranking":
            ranking(data, query)
        else:
            feed(data)
    with st.expander("Method & fixture provenance"):
        st.write("All examples are synthetic. Scores are relative indexes from 0 to 100, not disruption probabilities. "
                 "This is a historical snapshot with retrospective labels, not a live service.")
        st.write("The 2024 validation fixture has two asset locations. H3 cells within 150 km are weighted by distance. "
                 "Exposure needs at least two scored cells and 20% of weight. Daily thresholds use the prior 365 days "
                 "and require 300 valid scores. Intraday signals are provisional and cannot trigger daily alerts.")
        st.write("Stale means the source predates the selected UTC day. Unknown values are excluded from ranks. "
                 "Drivers use a separate synthetic B08 score history. Source articles are unavailable in these fixtures.")
        st.code(meta["release"])
        if "source_id" in meta:
            st.caption(f'Source {meta["source_id"]} · Code {meta["code_version"]} · Models {", ".join(meta["models"])}')



def main():
    mode = os.getenv("GRR_BACKEND", "fixture")
    if mode == "historical_postgres":
        from postgres_history import panel
        panel()
        return
    if mode == "historical":
        validation_path = os.getenv("GRR_VALIDATION_ARCHIVE")
        if validation_path:
            from sensitivity import archive_path, display as calibration
            from validation_handoff import display, snapshot

            datasets = ["Regional scores", "Asset validation"]
            if archive_path().is_file():
                datasets.append("Calibration sensitivity")
            dataset = st.segmented_control("Historical dataset", datasets,
                                           default="Regional scores", required=True)
            if dataset == "Asset validation":
                display(validation_path)
                return
            if dataset == "Calibration sensitivity":
                from zipfile import BadZipFile

                try:
                    stat = Path(validation_path).stat()
                    data = snapshot(validation_path, stat.st_mtime_ns, stat.st_size)
                except (OSError, ValueError, KeyError, BadZipFile):
                    st.error("Could not verify the asset handoff for calibration.")
                    return
                calibration(data["assets"], data["traffic"])
                return
        from historical_sample import display
        path = os.getenv("GRR_HISTORICAL_ARCHIVE")
        if path:
            display(path)
        else:
            st.error("Set GRR_HISTORICAL_ARCHIVE to the verified March 25 archive.")
        return
    if mode == "fixture":
        render(reader(), "Local fixture")
        return
    if mode not in ("postgres", "parquet"):
        st.error("Choose fixture, parquet, postgres, historical_postgres or historical as GRR_BACKEND.")
        return
    import psycopg
    from grr.serving.adapters import database_reader
    folder = os.getenv("GRR_OFFLINE_BUNDLE")
    if mode == "postgres":
        if not st.session_state.pop("offline_retry", False):
            try:
                with database_reader(os.getenv("GRR_READER_DSN")) as source:
                    render(source, "PostgreSQL")
                return
            except (psycopg.Error, ValueError, KeyError):
                # Restart the entire page before rendering another release.
                st.session_state["offline_retry"] = True
                st.rerun()
        st.warning("PostgreSQL unavailable or incompatible. Offline data may be stale. The next interaction retries the database.")
    if not folder:
        st.error("No approved offline bundle configured. Set GRR_OFFLINE_BUNDLE to a verified D02 folder.")
        return
    try:
        source = offline(str(Path(folder).resolve()))
    except (OSError, ValueError, KeyError):
        st.error("Offline verification failed. Check the release folder, manifest and Parquet checksums.")
        return
    render(source, "Offline Parquet")


main()
