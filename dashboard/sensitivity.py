"""Read Person 3's verified retrospective archive in place."""
import os
from hashlib import sha256
import json
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import altair as alt
import pandas as pd
import streamlit as st

ARCHIVE_SHA = "20f9c0f17c11d36f3986705b0e128c7a56ab53aeda49c6d7a34960d068017806"
SUMMARY_SHA = "07df83f3ecae7e46e1160e78a89549c63bdf9a74ac5b906921195f2d63217b4b"
MODELS = {"core": "Core", "drop_V": "Core without V", "drop_S": "Core without S",
          "drop_T": "Core without T", "drop_P": "Core without P", "count_rank": "Count rank",
          "neighborhood_count": "Neighborhood count"}
DAYS = (300, 180, 120, 90, 60)
DEFAULT_PATH = Path.home() / "Downloads/GRR_Person3_Calibration_300_to_60_Dashboard_Handoff.zip"


def archive_path():
    return Path(os.getenv("GRR_SENSITIVITY_ARCHIVE", str(DEFAULT_PATH)))


@st.cache_data(max_entries=2)
def summaries(path, mtime, size):
    with open(path, "rb") as stream:
        if sha256(stream.read()).hexdigest() != ARCHIVE_SHA:
            raise ValueError("Unexpected sensitivity archive checksum")
    with ZipFile(path) as archive:
        raw = archive.read("results/summary.json")
        if sha256(raw).hexdigest() != SUMMARY_SHA:
            raise ValueError("Summary differs from the merged handoff")
    result = {(r["variant"], r["min_prior_days"]): r for r in json.loads(raw)["results"]}
    if set(result) != {(model, days) for model in MODELS for days in DAYS}:
        raise ValueError("Missing calibration configurations")
    return result


def read_partition(path, model, days):
    folder = f"dashboard/{model}/prior_{days}/"
    with ZipFile(path) as archive:
        manifest = json.loads(archive.read(folder + "manifest.json"))
        if (manifest["variant"], manifest["min_prior_days"], manifest["formal_alerts_enabled"]) != (model, days, False):
            raise ValueError("Unexpected calibration configuration")
        files = {}
        for name, expected in manifest["output_sha256"].items():
            raw = archive.read(folder + name)
            if sha256(raw).hexdigest() != expected:
                raise ValueError(f"Checksum mismatch in {name}")
            if name in manifest["row_counts"] and raw.count(b"\n") != manifest["row_counts"][name]:
                raise ValueError(f"Row count mismatch in {name}")
            files[name] = raw
    return files


@st.cache_data(max_entries=2, show_spinner="Loading selected model and history requirement…")
def observations(path, mtime, size, model, days, expected):
    files = read_partition(path, model, days)
    if json.loads(files["summary.json"]) != expected:
        raise ValueError("Partition summary differs from reported metrics")

    def rows(name):
        return [json.loads(line) for line in files[name + ".jsonl"].splitlines()]

    daily = [r for r in rows("exposure") if r["day"].startswith("2024-")]
    if (len({(r["asset_id"], r["day"]) for r in daily}) != 17568 or len(daily) != 17568
            or any(r["formal_alerts_enabled"] for r in daily)
            or sum(r["joint_eligible"] for r in daily) != expected["joint_days"]):
        raise ValueError("Daily records differ from the retrospective")
    alerts = rows("reference_alerts")
    earlier = rows("matched_preperiod_alerts")
    matches = rows("matches")
    if len(alerts) != expected["reference_alerts"] or len(matches) != expected["matches"]:
        raise ValueError("Alert counts differ from the retrospective")
    return daily, alerts, earlier, matches


def display(assets, traffic):
    st.title("Calibration sensitivity")
    st.caption("2024 retrospective · Core with 300 prior days is the primary experiment. Other settings are exploratory. Formal alerts are disabled.")
    path = archive_path()
    try:
        stat = path.stat()
        identity = (str(path), stat.st_mtime_ns, stat.st_size)
        results = summaries(*identity)
        model = st.selectbox("Scoring model", MODELS, format_func=MODELS.get)
        days = st.selectbox("Minimum valid prior days", DAYS)
        result = results[model, days]
        daily, alerts, earlier, matches = observations(*identity, model, days, result)
    except (OSError, BadZipFile, ValueError, KeyError):
        st.error("Could not verify the calibration handoff. Check GRR_SENSITIVITY_ARCHIVE.")
        return

    cols = st.columns(4)
    for col, label, field in zip(cols, ("Eligible asset-days", "Reference alerts", "Evaluable disruptions", "Matched disruptions"),
                                ("joint_days", "reference_alerts", "evaluable_disruptions", "matches")):
        col.metric(label, result[field])
    st.caption("Eligibility requires a numeric exposure, a calibrated threshold and an eligible traffic label. The cohort contains 17,568 asset-days.")
    with st.expander("Compare history requirements"):
        st.dataframe([{"Prior days": n, "Exposure days": r["exposure_days"], "Threshold days": r["threshold_days"],
                       "Eligible asset-days": r["joint_days"], "Reference alerts": r["reference_alerts"],
                       "Evaluable disruptions": r["evaluable_disruptions"], "Matches": r["matches"]}
                      for n in DAYS for r in [results[model, n]]], hide_index=True)
    options = sorted(assets, key=lambda aid: (assets[aid]["name"] != "Singapore", assets[aid]["name"]))
    aid = st.selectbox("Asset to inspect", options, format_func=lambda key: assets[key]["name"])
    frame = pd.DataFrame([{"Day": r["day"], "Exposure": r["score"], "P98 threshold": r["threshold"],
                           "Valid prior days": r["threshold_valid_days"], "Status": r["support_status"]}
                          for r in daily if r["asset_id"] == aid])
    unit = {"neighborhood_count": "Event count", "count_rank": "Empirical rank (0–100)"}.get(model, "Exposure score (0–100)")
    plot = alt.Chart(frame.melt(id_vars="Day", value_vars=["Exposure", "P98 threshold"],
                                var_name="Series", value_name="Value")).mark_point(filled=True, size=18)
    st.altair_chart(plot.encode(x="Day:T", y=alt.Y("Value:Q", title=unit), color="Series:N",
                                tooltip=["Day:T", "Series:N", "Value:Q"]))
    traffic_rows = [{"Day": day, "Traffic": row.get("value"), "Unit": row.get("unit")}
                    for (asset, day), row in traffic.items() if asset == aid]
    if traffic_rows:
        st.altair_chart(alt.Chart(pd.DataFrame(traffic_rows)).mark_point(filled=True, size=18).encode(
            x="Day:T", y=alt.Y("Traffic:Q", title="PortWatch traffic"), tooltip=["Day:T", "Traffic:Q", "Unit:N"]))
    with st.expander("Daily exposure and threshold records"):
        st.dataframe(frame, hide_index=True)
    with st.expander("Reference alerts and matches"):
        if alerts:
            st.dataframe(alerts, hide_index=True)
        else:
            st.info("No reference alert episodes for this configuration.")
        if matches:
            st.dataframe(matches, hide_index=True)
        if earlier:
            st.caption("Matches can use alerts from before 2024. Those alerts are excluded from the 2024 alert count.")
            st.dataframe(earlier, hide_index=True)
