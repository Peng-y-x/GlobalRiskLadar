"""Regional map and score inspection for the verified March 25 sample."""
import csv
from functools import cache
import json
from pathlib import Path
import tarfile

import h3
import numpy as np
import streamlit as st

from charts import graphic, palette
from grr.serving.historical_sample import ARCHIVE_SHA, DAY, RELEASE_SHA, load_sample


@st.cache_data(max_entries=2, show_spinner="Verifying historical scores…")
def snapshot(path, modified_ns, size):
    return load_sample(path)


@cache
def world_land():
    return Path(__file__).with_name("world_land.svg").read_text(encoding="utf-8")


@cache
def country_names():
    path = Path(__file__).with_name("country_names.json")
    return json.loads(path.read_text(encoding="utf-8"))["names_by_code"]


@cache
def cell_center(cell):
    return h3.cell_to_latlng(cell)


def cell_location(cell):
    lat, lon = cell_center(cell)
    return f"{abs(lat):.2f}° {'N' if lat >= 0 else 'S'}, {abs(lon):.2f}° {'E' if lon >= 0 else 'W'}"


def unit_vectors(latitudes, longitudes):
    lat = np.radians(latitudes)
    lon = np.radians(longitudes)
    return np.stack((np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)), axis=-1)


@cache
def populated_places():
    # Natural Earth 1:10m Populated Places (simple), v5.1.2, public domain.
    path = Path(__file__).with_name("populated_places.tsv")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = csv.reader(stream, delimiter="\t")
        next(rows)
        names, latitudes, longitudes = zip(*rows)
    coordinates = np.column_stack((latitudes, longitudes)).astype(float)
    return names, coordinates, unit_vectors(*coordinates.T)


@cache
def nearest_place(cell):
    center = cell_center(cell)
    names, coordinates, vectors = populated_places()
    # The largest dot product gives the shortest great-circle distance.
    index = np.einsum("ij,j->i", vectors, unit_vectors(*center)).argmax()
    distance = h3.great_circle_distance(center, tuple(coordinates[index]), unit="km")
    return names[index], distance


def map_image(rows, selected=None):
    """Draw land and scored H3 cells in the same longitude/latitude projection."""
    svg = ['<svg viewBox="0 0 960 480" role="img">',
           '<rect width="960" height="480" fill="#eef3f8"/>', world_land()]
    for lon in range(-150, 180, 30):
        x = (lon + 180) * 8 / 3
        svg.append(f'<path d="M{x} 0v480" stroke="#ccd8e6"/>')
        svg.append(f'<text x="{x+4}" y="469">{lon}°</text>')
    for lat in range(-60, 90, 30):
        y = (90 - lat) * 8 / 3
        svg.append(f'<path d="M0 {y}h960" stroke="#ccd8e6"/>')
        svg.append(f'<text x="6" y="{y-5}">{lat}°</text>')
    for row in rows:
        if row["score"] is None:
            continue
        cell = row["region_id"]
        _, center = cell_center(cell)
        boundary = h3.cell_to_boundary(cell)
        for shift in (-360, 0, 360):
            points = [((center + (lon-center+180) % 360 - 180 + shift + 180) * 8 / 3, (90-lat) * 8 / 3)
                      for lat, lon in boundary]
            if max(x for x, _ in points) < 0 or min(x for x, _ in points) > 960:
                continue
            geometry = " ".join(f"{x:.2f},{y:.2f}" for x, y in points)
            svg.append(f'<polygon points="{geometry}" fill="{palette(row["score"])}" '
                       f'stroke="{palette(row["score"])}" stroke-width="1"/>')
    if selected:
        lat, lon = cell_center(selected)
        y = (90 - lat) * 8 / 3
        for shift in (-960, 0, 960):
            x = (lon + 180) * 8 / 3 + shift
            if -10 <= x <= 970:
                svg.append(f'<circle class="selected-cell" cx="{x:.2f}" cy="{y:.2f}" r="8" '
                           'fill="none" stroke="white" stroke-width="5"/>'
                           f'<circle cx="{x:.2f}" cy="{y:.2f}" r="8" '
                           'fill="none" stroke="#162940" stroke-width="2"/>')
    alt = "World map of H3 cells"
    if selected:
        alt += f", selected cell at {cell_location(selected)}"
    return graphic("".join(svg) + "</svg>", alt)


def display(path=None, *, groups=None):
    st.title("Historical regional risk")
    st.caption(f"March 25, 2024 UTC · Verified Dataproc export · Draft methodology")
    if groups is None:
        try:
            stat = Path(path).stat()
            groups = snapshot(path, stat.st_mtime_ns, stat.st_size)
        except (OSError, ValueError, KeyError, tarfile.TarError):
            st.error("Could not verify the March 25 score archive. Check the file path and checksum.")
            return

    view = st.radio("Region type", ("H3 cells", "Countries"), horizontal=True)
    variant = st.selectbox("Model variant", ("core", "gkg"), format_func={"core": "Core", "gkg": "GKG"}.get)
    kind = "cell" if view == "H3 cells" else "country"
    rows = groups[variant, kind]
    numeric = [r for r in rows if r["score"] is not None]
    cols = st.columns(3)
    cols[0].metric("Numeric scores", len(numeric))
    cols[1].metric("Unavailable scores", len(rows) - len(numeric))
    cols[2].metric("Numeric thresholds", sum(r["threshold"] is not None for r in rows))
    if not numeric:
        st.info("This variant has no numeric scores in the export.")
    st.caption("Scores are relative anomaly indexes. Thresholds are unavailable for this date and formal alerts are disabled.")
    include_missing = st.checkbox("Include unavailable scores", value=not numeric)
    visible = rows if include_missing else numeric
    visible = sorted(visible, key=lambda r: (r["score"] is None, -(r["score"] or 0), r["region_id"]))
    names = country_names() if kind == "country" else {}

    def region_label(region_id):
        if kind == "cell":
            place, distance = nearest_place(region_id)
            return f"{place} · {distance:,.1f} km · {cell_location(region_id)}"
        name = names.get(region_id)
        return f"{name} ({region_id})" if name else region_id

    selected = None
    if visible:
        selected = st.selectbox("Find a cell on the map" if kind == "cell" else "Inspect region",
                                [r["region_id"] for r in visible], format_func=region_label)
    if kind == "cell" and (numeric or selected):
        st.html(map_image(numeric, selected))
        if numeric:
            st.html(" ".join(f'<span style="color:{palette(value)}">■</span> {value}–{value+25}'
                             for value in (0, 25, 50, 75)))
        st.caption("The ring marks the cell center. Distances are measured from that center to the nearest "
                   "city or town in Natural Earth. Colored cells have scores.")

    table = []
    for r in visible:
        region_id = r["region_id"]
        if kind == "cell":
            place, distance = nearest_place(region_id)
            record = {"Nearest place": place, "Distance (km)": round(distance, 1)}
        else:
            record = {"Region": region_label(region_id)}
        record.update({"Score": r["score"], "Threshold": r["threshold"], "Status": r["score_status"],
                       "Documents": r["document_count"], "Prior valid days": r["threshold_valid_days"]})
        if kind == "cell":
            record.update({"Cell center": cell_location(region_id), "H3 cell ID": region_id})
        table.append(record)
    st.dataframe(table, hide_index=True)
    if selected:
        row = next(r for r in visible if r["region_id"] == selected)
        st.table([{"Component": name, "Contribution before sigmoid": value}
                  for name, value in zip(row["required_components"], row["contributions"], strict=True)])
        known = row["known"]
        st.caption(f'Model {row["model_version"]} · Input knowledge bound {known} UTC · '
                   f'{row["event_count"]} events · {row["document_count"]} documents')
        if row["quality_reasons"]:
            st.text(", ".join(row["quality_reasons"]))
    with st.expander("Release provenance"):
        st.write(f"Feature day {DAY} · Calendar-day extract from Person 2’s verified scores")
        st.code(RELEASE_SHA)
        st.caption(f"Archive SHA-256 {ARCHIVE_SHA}")
