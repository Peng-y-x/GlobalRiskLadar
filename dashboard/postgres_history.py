"""A polling view of the current frozen release. No synthetic fallback."""
from datetime import datetime, timezone
import os

import psycopg
import streamlit as st

from grr.serving.historical_db import current, read
from historical_sample import display as regions
from validation_handoff import display as assets


@st.cache_resource(max_entries=2, show_spinner="Checking the published historical data…")
def cached_snapshot(release, _dsn):
    # Content-addressed immutable rows. Views never mutate these shared objects.
    return read(_dsn, release)


@st.fragment(run_every="30s")
def panel():
    dsn = os.getenv("GRR_READER_DSN")
    st.button("Refresh now")
    try:
        release, published = current(dsn)
        groups, data = cached_snapshot(release, dsn)
        st.session_state["last_history"] = (release, published)
        st.session_state["history_checked"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    except (psycopg.Error, ValueError, KeyError):
        if "last_history" not in st.session_state:
            st.error("No verified PostgreSQL snapshot available. Retrying every 30 seconds.")
            return
        release, published = st.session_state["last_history"]
        try:
            groups, data = cached_snapshot(release, dsn)
        except (psycopg.Error, ValueError, KeyError):
            st.error("Previous snapshot unavailable. Retrying every 30 seconds.")
            return
        st.warning("Database refresh failed. Showing the last verified historical snapshot.")
    st.caption(f"PostgreSQL · Historical data only · Last successful check {st.session_state['history_checked']} · Checks every 30 seconds")
    with st.expander("Database release"):
        st.write("Loaded into PostgreSQL at", published.astimezone(timezone.utc).isoformat())
        st.code(release)
    from sensitivity import archive_path, display as calibration

    options = ["Regional scores", "Asset validation"]
    if archive_path().is_file():
        options.append("Calibration sensitivity")
    dataset = st.segmented_control("Historical dataset", options,
                                   default="Regional scores", required=True)
    if dataset == "Calibration sensitivity":
        calibration(data["assets"], data["traffic"])
    elif dataset == "Asset validation":
        assets(data=data)
    else:
        regions(groups=groups)
