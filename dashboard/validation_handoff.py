"""Asset-level view for Person 3's verified retrospective."""
from datetime import date, timedelta
from pathlib import Path
from zipfile import BadZipFile

import altair as alt
import pandas as pd
import streamlit as st

from grr.serving.validation_handoff import load_handoff


@st.cache_data(max_entries=1, show_spinner="Verifying the Core retrospective…")
def snapshot(path, mtime, size):
    return load_handoff(path)


def display(path=None, *, data=None):
    st.title("Historical asset validation")
    st.caption("2024 UTC · Person 3 Core retrospective · Draft methodology")
    if data is None:
        try:
            stat = Path(path).stat()
            data = snapshot(path, stat.st_mtime_ns, stat.st_size)
        except (OSError, ValueError, KeyError, BadZipFile) as exc:
            st.error(f"Could not verify Person 3’s handoff. {exc}")
            return
    summary = data["summary"]
    cols = st.columns(3)
    cols[0].metric("Cohort assets", summary["cohort_assets"])
    cols[1].metric("Supported exposure days", summary["primary_exposure_eligible_days"])
    cols[2].metric("Eligible threshold days", summary["primary_threshold_eligible_days"])
    view = st.radio("Asset view", ["Rankings", "Traffic & exposure", "Alert feed"], horizontal=True)

    if view == "Rankings":
        day = st.date_input("UTC day", date(2024, 3, 25), min_value=date(2024, 1, 1), max_value=date(2024, 12, 31))
        result = []
        for aid, asset in data["assets"].items():
            row = data["exposure"][aid, day.isoformat()]
            result.append({"Asset": asset["name"], "Type": asset["kind"], "Exposure": row["score"],
                           "Observed cells": row["observed_cells"], "Mapped weight (%)": 100 * row["coverage"],
                           "Support": row["support_status"].replace("_", " ")})
        ordered = sorted(result, key=lambda r: (r["Exposure"] is None, -(r["Exposure"] or 0), r["Asset"]))
        for i, row in enumerate(ordered, 1):
            row["Rank"] = i if row["Exposure"] is not None else None
        if not any(row["Rank"] for row in ordered):
            st.info("No asset has sufficient score coverage for this day.")
        st.dataframe(ordered, column_order=["Rank", "Asset", "Type", "Exposure", "Observed cells",
                                            "Mapped weight (%)", "Support"], hide_index=True)
    elif view == "Traffic & exposure":
        assets = data["assets"]
        options = sorted(assets, key=lambda aid: assets[aid]["name"])
        default = next((i for i, aid in enumerate(options) if "Singapore" in assets[aid]["name"]), 0)
        aid = st.selectbox("Asset", options, index=default, format_func=lambda aid: assets[aid]["name"])
        start = date(2024, 1, 1)
        daily = []
        for offset in range(366):
            day = (start + timedelta(days=offset)).isoformat()
            x = data["exposure"][aid, day]
            traffic = data["traffic"].get((aid, day), {})
            label = data["labels"].get((aid, day), {})
            daily.append({"day": day, "traffic": traffic.get("value"), "unit": traffic.get("unit"),
                          "exposure": x["score"], "threshold": x["threshold"],
                          "support": x["support_status"], "observed_cells": x["observed_cells"],
                          "traffic_label_eligible": label.get("eligible"),
                          "input_cutoff": x["source_available_at"]})
        frame = pd.DataFrame(daily)
        unit = next((r["unit"] for r in daily if r["unit"]), "count per day")
        episodes = [e for e in data["disruptions"] if e["asset_id"] == aid]
        onsets = pd.DataFrame({"day": [e["onset"] for e in episodes]})
        for field, title in (("traffic", f"PortWatch traffic ({unit})"), ("exposure", "Core exposure (0–100)")):
            x = alt.X("day:T", title="UTC day", scale=alt.Scale(type="utc", domain=[alt.DateTime(year=2024, month=1, date=1, utc=True), alt.DateTime(year=2024, month=12, date=31, utc=True)]))
            plot = alt.Chart(frame).mark_point(filled=True, size=20).encode(
                x=x, y=alt.Y(f"{field}:Q", title=title,
                             scale=alt.Scale(domain=[0, 100]) if field == "exposure" else alt.Scale(zero=True)),
                tooltip=["day:T", f"{field}:Q"],
            )
            if not onsets.empty:
                plot += alt.Chart(onsets).mark_rule(color="#ad3760").encode(x=x, tooltip=["day:T"])
            st.altair_chart(plot.properties(height=190))
        st.caption("Vertical lines mark independently detected traffic disruption onsets. Blank days have unavailable values.")
        if episodes:
            st.dataframe(episodes, hide_index=True)
        with st.expander("Daily observations"):
            st.dataframe(frame, hide_index=True)
    else:
        st.metric("Reference alert episodes", summary["reference_alerts"])
        st.info("No Core reference alert episodes. The threshold requires 300 valid prior exposure days. "
                f"The largest available history was {summary['max_prior_valid_days_2024']} days.")
        st.write(f'{summary["disruptions_2024"]} independently labeled traffic disruptions. '
                 f'{summary["evaluable_disruptions"]} had sufficient history for lead-time evaluation.')
        st.caption("Recall, false-alert fraction and lead time are unavailable. Formal alerts are disabled.")
    with st.expander("Release provenance"):
        st.caption("Frozen 48-asset primary cohort. Source timestamps are retrospective input cutoffs.")
        st.code(data["manifest_sha"])
