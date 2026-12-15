"""Offline SVGs. Plot coordinates are derived only from the selected fixture rows."""
from datetime import date
from math import cos, radians
from html import escape

BLUE = "#305bcc"
TEAL = "#09847d"
AMBER = "#ba600f"


def short(day):
    return date.fromisoformat(day).strftime("%b %d")


def trend(trace, alerts, events):
    width = 1030
    dx = width / max(1, len(trace) - 1)
    xs = {r["day"]: 52 + (i * dx if len(trace) > 1 else width / 2)
          for i, r in enumerate(trace)}
    lines = ['<svg viewBox="0 0 1134 315" width="100%" role="img" '
             'aria-label="Daily exposure, threshold and traffic on aligned UTC dates">']
    add = lines.append
    for top, title in [(27, "EXPOSURE  /  100"), (185, "TRAFFIC  /  COUNT")]:
        add(f'<text x="52" y="{top-10}" class="axis-name">{title}</text>')
        for tick in (0, 50, 100):
            y = top + 100 - tick
            add(f'<path d="M52 {y}h1030" stroke="#e2e7ee"/>'
                f'<text x="26" y="{y+4}" text-anchor="end">{tick}</text>')
    step = max(1, round((len(trace)-1) / 6))
    for i, row in enumerate(trace):
        x = xs[row["day"]]
        if i % step == 0:
            add(f'<text x="{x}" y="308" text-anchor="middle">{short(row["day"])}</text>')
        count = row["traffic"]
        if count is not None:
            w = min(dx * .76, 38)
            add(f'<rect x="{x-w/2}" y="{285-count}" width="{w}" height="{count}" '
                f'rx="1" fill="#4da9a0"><title>{row["day"]} · {count}</title></rect>')
        else:
            add(f'<text x="{x}" y="268" text-anchor="middle">?</text>')
    for key, color in [("score", BLUE), ("threshold", AMBER)]:
        previous = None
        for r in trace:
            value = r[key]
            if value is None:
                previous = None
                continue
            x, y = xs[r["day"]], 127 - value
            if previous:
                dash = 'stroke-dasharray="5 4"' if key == "threshold" else ""
                weight = 2 if key == "threshold" else 3
                add(f'<line x1="{previous[0]}" y1="{previous[1]}" x2="{x}" y2="{y}" '
                    f'stroke="{color}" stroke-width="{weight}" {dash}/>')
            if key == "score" or len(trace) == 1:
                add(f'<circle cx="{x}" cy="{y}" r="{3.6 if len(trace)<60 else 1.6}" fill="{color}">'
                    f'<title>{r["day"]} · {key} {value:.1f}</title></circle>')
            previous = (x, y)
    markers = [(a["alert_available_at"][:10], "A", BLUE) for a in alerts]
    for e in events:
        markers.extend([(e["onset"], "O", "#933d67"), (e["confirmation"], "C", TEAL)])
    last_marker = -100
    for day, symbol, color in sorted(markers):
        if day in xs:
            x = xs[day]
            # Stagger nearby onset and confirmation markers on long ranges.
            y = 168 if x - last_marker < 23 else 144
            last_marker = x
            add(f'<path d="M{x} 24V285" stroke="{color}" stroke-dasharray="3 4"/>'
                f'<circle cx="{x}" cy="{y}" r="11" fill="{color}"/>'
                f'<text x="{x}" y="{y+4}" class="marker" text-anchor="middle">{symbol}</text>')
    return "".join(lines) + "</svg>"


def heatmap(asset, cells):
    """Local equirectangular projection, unwrapped around each asset at the dateline."""
    if not cells or any(not c.get("boundary") for c in cells):
        return None
    def project(lat, lon):
        dx = (lon - asset["lon"] + 180) % 360 - 180
        return 300 + 110 * dx * cos(radians(asset["lat"])), 188 - 110 * (lat - asset["lat"])

    pieces = ['<svg viewBox="0 0 600 376" width="100%" role="img" aria-label="Local H3 coverage">',
              '<rect width="600" height="376" fill="#f2f6fa" rx="12"/>']
    for i in range(0, 601, 50):
        pieces.append(f'<path d="M{i} 0v376 M0 {i}h600" stroke="#e1e8f0"/>')
    for cell in cells:
        points = " ".join("%.2f,%.2f" % project(*p) for p in cell["boundary"])
        score = cell["score"]
        color = "#d3dce6" if score is None else palette(score)
        caption = "Missing" if score is None else f"{score:.1f}"
        pieces.append(f'<polygon points="{points}" fill="{color}" stroke="white" stroke-width="1.6">'
                      f'<title>{escape(cell["cell_id"])} · {caption}</title></polygon>')
    return "".join(pieces) + """
        <circle cx="300" cy="188" r="8" fill="#132643" stroke="white" stroke-width="3"/>
        <path d="M550 49l7 -16 7 16 -7 -4z" fill="#132643"/><text x="552" y="28">N</text>
        <path d="M22 335v6h99v-6" stroke="#132643" fill="none"/>
        <text x="22" y="358">100 km</text></svg>"""


def palette(score):
    return ("#78c9be", "#279997", "#4167b6", "#643c91")[min(int(score // 25), 3)]


def graphic(svg, alt, css_class=""):
    """Keep the SVG self-contained inside an image for Streamlit's HTML sanitizer."""
    from base64 import b64encode
    svg = svg.replace("<svg ", '<svg xmlns="http://www.w3.org/2000/svg" ', 1)
    styles = """<style>
    text {fill:#52677c;font:13px sans-serif}
    .axis-name {font-size:11px;letter-spacing:1.25px;font-weight:bold}
    .marker {font:bold 12px sans-serif;fill:white}
    </style>"""
    payload = b64encode(svg.replace("</svg>", styles + "</svg>").encode()).decode()
    return f'<img class="{css_class}" alt="{escape(alt)}" src="data:image/svg+xml;base64,{payload}">'
