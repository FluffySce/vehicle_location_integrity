"""Generate the R3GE architecture SVG and export a 3080 × 2020 PNG with ImageMagick."""

from html import escape
from pathlib import Path
import subprocess

OUT = Path(__file__).resolve().parent
WIDTH, HEIGHT = 1540, 1010
VIOLET, LIME, MUTED = "#8B5CF6", "#BEF264", "#A1A1AA"
INK = "#F5F3FA"
parts = [
    f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" '
    f'viewBox="0 0 {WIDTH} {HEIGHT}" role="img" aria-labelledby="title description">',
    '<title id="title">R3GE Integrity system architecture</title>',
    '<desc id="description">The Condense simulator sends triggers to enrichment. Enriched '
    'observations feed independent physics and ML engines. Their outputs join in fusion before '
    'the dashboard connector consumes them. A separate simulation truth stream feeds offline '
    'evaluation. The recorded subset is served to the public Vercel replay, and local live '
    'viewing consumes fusion Kafka events directly.</desc>',
    '<defs>',
]
for name, color in (("stream", VIOLET), ("truth", LIME), ("offline", MUTED)):
    parts.append(f'<marker id="{name}" viewBox="0 0 12 12" refX="9" refY="6" '
                 f'markerWidth="8" markerHeight="8" orient="auto">'
                 f'<path d="M1 1 L10 6 L1 11" fill="none" stroke="{color}" '
                 'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></marker>')
parts.append('</defs>')


def box(x, y, w, h, fill, stroke="none", radius=12):
    parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{radius}" '
                 f'fill="{fill}" stroke="{stroke}"/>')


def text(x, y, value, *, size=16, fill=INK, weight=400, align="start",
         family="DejaVu Sans"):
    parts.append(f'<text x="{x}" y="{y}" fill="{fill}" font-size="{size}" '
                 f'font-family="{family}" font-weight="{weight}" text-anchor="{align}">'
                 f'{escape(value)}</text>')


def connection(path, kind="stream"):
    color = {"stream": VIOLET, "offline": MUTED, "truth": LIME}[kind]
    dashed = ' stroke-dasharray="6 6"' if kind != "stream" else ""
    parts.append(f'<path d="{path}" fill="none" stroke="{color}" stroke-width="2.5" '
                 f'stroke-linejoin="round" stroke-linecap="round"{dashed} marker-end="url(#{kind})"/>')


def topic(x, y, name, color="#C4B0FF"):
    w = round(len(name) * 7.5 + 16)
    box(x-w/2, y-15, w, 23, "#17141D", radius=5)
    text(x, y, name, size=12, fill=color, align="middle", family="DejaVu Sans Mono")


def node(x, y, w, title, desc, accent=VIOLET):
    box(x, y, w, 76, "#191919", "#3B3642")
    box(x+13, y+16, 3, 43, accent, radius=1)
    text(x+25, y+32, title, size=14, weight=700)
    text(x+25, y+54, desc, size=12, fill=MUTED)


box(0, 0, WIDTH, HEIGHT, "#0D0D0D", radius=0)
text(50, 49, "R3GE INTEGRITY", size=15, fill=LIME, weight=700)
text(50, 91, "From telemetry to an integrity decision", size=36, weight=700)
text(52, 119, "Deployment, simulation reference and public replay", size=16, fill=MUTED)
for x, kind, label in ((888, "stream", "Operational Kafka"), (1090, "truth", "Simulation truth"), (1280, "offline", "Offline / static")):
    connection(f"M{x} 93 h34", kind)
    text(x+44, 98, label, size=13, fill=MUTED)

box(48, 146, 1444, 482, "#121113", "#483A63", radius=18)
text(76, 178, "CONDENSE  /  LIVE PROCESSING", size=16, fill="#CCB9FF", weight=700)
text(1462, 178, "Managed Kafka · independently deployed connectors", size=14, fill=MUTED, align="end")

connection("M276 306 H333")
connection("M547 306 H604 V247 H655")
connection("M547 306 H604 V384 H655")
connection("M885 247 H957 V286 H1022")
connection("M885 384 H957 V325 H1022")
connection("M1212 305 H1270")
connection("M1245 305 V644 H1450 V701")
connection("M439 341 V526 H545", "truth")
connection("M660 565 V637 H531 V690 H575 V702", "truth")
connection("M902 613 V701", "offline")
connection("M746 783 V855", "offline")
connection("M942 896 H1123", "offline")

node(79, 265, 197, "Telematics Simulator", "Native Condense source")
node(337, 265, 210, "Telemetry enrichment", "Synthetic motion and faults")
node(661, 209, 224, "Physics localization", "Motion and GPS integrity")
node(661, 346, 224, "ML anomaly detection", "Causal sensor models")
node(1026, 265, 186, "Evidence fusion", "Join, score and select")
node(1274, 265, 191, "Dashboard output", "Fusion output connector")
node(550, 488, 253, "Simulation ground truth", "True positions and injected faults", LIME)

topic(305, 246, "r3ge_vehicle_telematics")
topic(596, 443, "r3ge_enriched_telemetry")
topic(952, 225, "r3ge_physics_results")
topic(952, 413, "r3ge_ml_results")
topic(1242, 246, "r3ge_fusion_results")
topic(457, 492, "r3ge_ground_truth", LIME)
box(824, 550, 337, 62, "#1B1920", "#3B3642")
text(841, 575, "Kafka retention window", size=14, weight=700)
text(841, 596, "Read-only capture of all six topics", size=12, fill=MUTED)

text(79, 671, "OFFLINE DEVELOPMENT", size=13, fill=MUTED, weight=700)
text(550, 671, "EVALUATION AND RECORDED REPLAY", size=13, fill=MUTED, weight=700)
text(1128, 671, "LIVE VIEWING AND PUBLIC DEMO", size=13, fill=MUTED, weight=700)
node(79, 706, 390, "Offline ML training and calibration",
     "Normal synthetic windows fit the versioned model", MUTED)
text(103, 804, "Labeled development splits calibrate thresholds.", size=12, fill=MUTED)
text(103, 826, "The artifact is packaged with the ML engine.", size=12, fill=MUTED)
node(550, 707, 392, "Offline experimental evaluation",
     "Join captured outputs with simulation ground truth", LIME)
node(1130, 706, 335, "Local live dashboard", "FastAPI + React · consumes fusion Kafka", VIOLET)
node(550, 858, 392, "Sanitized recorded session",
     "600 original fusion events with matched simulation truth", MUTED)
node(1130, 858, 335, "Public Vercel replay",
     "Static assets and browser playback", LIME)
text(79, 970, "Simulation ground truth is reserved for evaluation. Deployed inference consumes sensor observations.", size=14, fill=MUTED)

parts.append("</svg>")
svg = OUT / "r3ge-architecture.svg"
svg.write_text("\n".join(parts) + "\n", encoding="utf-8")
subprocess.run(["magick", "-density", "192", str(svg), "-strip", str(svg.with_suffix(".png"))], check=True)
