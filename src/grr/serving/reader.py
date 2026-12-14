"""D01 bounded selections. Dates are inclusive UTC days unless labeled otherwise."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from typing import Protocol

import pyarrow as pa
import pyarrow.parquet as pq

DAY = timedelta(days=1)


@dataclass(frozen=True)
class Selection:
    release: str
    start: date
    end: date
    variant: str
    kind: str = "All"
    eligible_only: bool = False


class Reader(Protocol):
    metadata: dict

    def read(self, query: Selection) -> dict: ...
    def drivers(self, release: str, variant: str) -> list[dict]: ...


def status(row, day):
    if not row:
        return "Missing"
    if row.get("grain", "daily") != "daily" or row.get("provisional"):
        return "Provisional"
    if row.get("reason") == "insufficient_support":
        return "Low support"
    if row["score"] is None or not row["eligible"] or not row["source_available_at"]:
        return "Missing"
    stamp = datetime.fromisoformat(row["source_available_at"]).astimezone(timezone.utc)
    return "Stale" if stamp.date() < day else "Available"


def rank(rows):
    ordered = sorted(rows, key=lambda r: (r["score"] is None, -(r["score"] or 0), r["asset_id"]))
    return [dict(r, rank=i if r["score"] is not None else None)
            for i, r in enumerate(ordered, 1)]


def episodes(rows):
    unique = {}
    for row in sorted(rows, key=lambda r: r["alert_available_at"]):
        key = row["asset_id"], row["variant"], row["episode_id"]
        first = unique.setdefault(key, dict(row))
        if row["closed"]:
            first["closed"] = row["closed"]
    return list(reversed(unique.values()))


class SnapshotReader:
    def _rows(self, name, filters=None):
        raise NotImplementedError

    def _check(self, release):
        if release != self.metadata["release"]:
            raise ValueError("Unknown release")

    def drivers(self, release, variant):
        self._check(release)
        return self._rows("drivers", [("variant", "=", variant)])

    def read(self, query):
        self._check(query.release)
        start, end = query.start.isoformat(), query.end.isoformat()
        if not self.metadata["start"] <= start <= end < self.metadata["stop"]:
            raise ValueError("Choose a range within the evaluation year")
        if query.variant not in self.metadata["variants"]:
            raise ValueError("Unknown asset model")
        variant = [("variant", "=", query.variant)]
        window = [("day", ">=", start), ("day", "<=", end)]
        exposure = {(r["asset_id"], r["day"]): r for r in self._rows(
            "exposure", variant + [("day", ">=", (query.start - DAY).isoformat()), ("day", "<=", end)])}
        assets, ranking, series, maps = {}, [], {}, {}
        cells = {r["cell_id"]: r for r in self._rows("scores", variant + [("day", "=", end)])}
        for asset in self._rows("assets"):
            aid = asset["asset_id"]
            if query.kind not in ("All", asset["kind"]):
                continue
            row = exposure.get((aid, end))
            state = status(row, query.end)
            if query.eligible_only and state != "Available":
                continue
            assets[aid] = asset
            by_asset = [("asset_id", "=", aid)]
            traffic = {r["day"]: r["value"] for r in self._rows("traffic", by_asset + window)}
            labels = {r["day"]: r for r in self._rows("labels_daily", by_asset + window)}
            trace = []
            for offset in range((query.end - query.start).days + 1):
                d = query.start + offset * DAY
                day = d.isoformat()
                x = exposure.get((aid, day))
                condition = status(x, d)
                trace.append(dict(day=day, state=condition, traffic=traffic.get(day),
                                  source_available_at=(x or {}).get("source_available_at"),
                                  label=labels.get(day), score=x["score"] if condition == "Available" else None,
                                  threshold=x.get("threshold") if x and condition != "Provisional" else None))
            series[aid] = trace
            prior = exposure.get((aid, (query.end - DAY).isoformat()))
            delta = None
            if state == "Available" and status(prior, query.end - DAY) == "Available":
                delta = row["score"] - prior["score"]
            ranking.append({**(row or {}), **trace[-1], "asset_id": aid, "delta": delta})
            maps[aid] = []
            for cell in self._rows("asset_cells", by_asset):
                c = cells.get(cell["cell_id"])
                value = c["score"] if status(c, query.end) == "Available" else None
                maps[aid].append(dict(cell, score=value))
        events = [d for d in self._rows("disruptions") if d["asset_id"] in assets
                  and d["onset"] <= end and d["confirmation"] >= start]
        alerts = []
        matches = {(m["asset_id"], m["episode_id"]): m for m in self._rows("matches", variant)}
        states = {(m["asset_id"], m["episode_id"]): m["state"]
                  for m in self._rows("alert_match_states", variant)}
        for a in episodes(self._rows("alerts", variant)):
            aid = a["asset_id"]
            if aid not in assets or not start <= a["alert_available_at"][:10] <= end:
                continue
            x = exposure.get((aid, a["feature_day"]))
            if x is None:  # Late publication can refer to an earlier feature day.
                x, = self._rows("exposure", variant + [("asset_id", "=", aid), ("day", "=", a["feature_day"])])
            key = aid, a["episode_id"]
            alerts.append(dict(a, threshold=x["threshold"], coverage=x["coverage"],
                               score=x["score"], match=matches.get(key), state=states.get(key)))
        return dict(assets=assets, ranking=rank(ranking), series=series, maps=maps,
                    alerts=alerts, disruptions=events)


class FixtureReader(SnapshotReader):
    def __init__(self):
        from .fixtures import build
        self.metadata, self.tables = build()

    def _rows(self, name, filters=None):
        return pq.read_table(pa.BufferReader(self.tables[name]), filters=filters).to_pylist()
