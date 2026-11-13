"""Generate docs/figures/architecture.svg, the animated README diagram.

Edit this script, then run `poetry run python scripts/build_architecture.py`; do not edit the SVG
by hand. Kafka is drawn as one log bus with a lane per topic. Dots animate with SMIL, which
plays inside an <img> on GitHub; prefers-reduced-motion hides them.
"""

from __future__ import annotations

from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "docs" / "figures" / "architecture.svg"
DUR = 9.0
EPS = 0.004

LANES = {"transactions.v1": 256, "labels.v1": 282, "decisions.v1": 308, "alerts.v1": 334, "dlq.v1": 360}
T, L, D, A, Q = LANES.values()
TOP = 178  # bottom edge of the top row of cards
CH_TOP = 436  # top edge of the ClickHouse card

CSS = """
.bg{fill:#ffffff}
.card{fill:#ffffff;stroke:#d0d7de;stroke-width:1.2}
.chip{fill:#f6f8fa;stroke:#d8dee4}
.bus{fill:#f6f8fa;stroke:#d0d7de;stroke-width:1.2}
.lane{stroke:#c9d1d9;stroke-width:2;stroke-dasharray:2 7;fill:none;animation:flow 1.2s linear infinite}
.lname{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;fill:#57606a}
.h{fill:#1f2328;font-size:15px;font-weight:600}
.t{fill:#424a53;font-size:12.5px}
.s{fill:#6e7781;font-size:11.5px}
.title{fill:#1f2328;font-size:19px;font-weight:700}
.sub{fill:#6e7781;font-size:12.5px}
.wire{fill:none;stroke-width:2}
.dec{stroke:#0969da}.ana{stroke:#1a7f37}.lab{stroke:#bf8700}.alt{stroke:#cf222e}.dlq{stroke:#8c959f}
.lab.wire{stroke-dasharray:6 4}.dlq.wire{stroke-dasharray:3 3}
circle.joint.dec,.m-dec{fill:#0969da}circle.joint.ana,.m-ana{fill:#1a7f37}
circle.joint.lab,.m-lab{fill:#bf8700}circle.joint.alt,.m-alt{fill:#cf222e}
circle.joint.dlq,.m-dlq{fill:#8c959f}
.dot{stroke:#ffffff;stroke-width:2}
.dot.dec{fill:#0969da}.dot.gw{fill:#54aeff}.dot.lab{fill:#d4a72c}.dot.alt{fill:#cf222e}
.dot.ana{fill:#1a7f37}
.pulse{fill:none;stroke-width:3}
.pulse.dec{stroke:#0969da}.pulse.ana{stroke:#1a7f37}.pulse.lab{stroke:#bf8700}
.k-ana{fill:#1a7f37}.k-lab{fill:#9a6700}
.tag{font-size:11.5px;font-weight:600}
@keyframes flow{to{stroke-dashoffset:-18}}
@media (prefers-color-scheme:dark){
.bg{fill:#0d1117}.card{fill:#161b22;stroke:#30363d}.chip{fill:#1c2128;stroke:#30363d}
.bus{fill:#11161d;stroke:#30363d}.lane{stroke:#30363d}.lname{fill:#8b949e}
.h,.title{fill:#e6edf3}.t{fill:#c9d1d9}.s,.sub{fill:#8b949e}
.dec{stroke:#4493f8}.ana{stroke:#3fb950}.lab{stroke:#d29922}.alt{stroke:#f85149}
circle.joint.dec,.m-dec,.dot.dec{fill:#4493f8}circle.joint.ana,.m-ana,.dot.ana{fill:#3fb950}
circle.joint.lab,.m-lab{fill:#d29922}.dot.lab{fill:#e3b341}
circle.joint.alt,.m-alt,.dot.alt{fill:#f85149}
.dot.gw{fill:#79c0ff}.dot{stroke:#0d1117}
.pulse.dec{stroke:#4493f8}.pulse.ana{stroke:#3fb950}.pulse.lab{stroke:#d29922}
.k-ana{fill:#3fb950}.k-lab{fill:#d29922}
}
@media (prefers-reduced-motion:reduce){.dot,.pulse{display:none}.lane{animation:none}}
"""


def path(*points: tuple[int, int]) -> str:
    return "M" + " L".join(f"{x},{y}" for x, y in points)


def dot(cls: str, route: str, start: float, end: float, r: float = 7.5) -> str:
    """A dot that travels `route` between fractions `start` and `end` of the loop."""
    vis = f"0;{start};{start + EPS};{end};{end + EPS};1"
    return (
        f'<circle class="dot {cls}" r="{r}" opacity="0">'
        f'<animateMotion dur="{DUR}s" repeatCount="indefinite" path="{route}" '
        f'keyPoints="0;0;1;1" keyTimes="0;{start};{end};1" calcMode="linear"/>'
        f'<animate attributeName="opacity" dur="{DUR}s" repeatCount="indefinite" '
        f'values="0;0;1;1;0;0" keyTimes="{vis}"/></circle>'
    )


def pulse(x: int, y: int, w: int, h: int, cls: str, start: float, end: float, rx: int = 10) -> str:
    mid = (start + end) / 2
    return (
        f'<rect class="pulse {cls}" x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" opacity="0">'
        f'<animate attributeName="opacity" dur="{DUR}s" repeatCount="indefinite" '
        f'values="0;0;1;0;0" keyTimes="0;{start};{mid};{end};1"/></rect>'
    )


def wire(cls: str, x: int, lane_y: int, up: bool = False) -> str:
    """Vertical link between the top row and a topic lane; `up` means the service reads."""
    a, b = (lane_y, TOP) if up else (TOP, lane_y)
    return (
        f'<path class="wire {cls}" d="M{x},{a} L{x},{b}" marker-end="url(#a-{cls})"/>'
        f'<circle class="joint {cls}" cx="{x}" cy="{lane_y}" r="3.5"/>'
    )


def card(x: int, y: int, w: int, h: int, title: str, lines: list[tuple[str, str]]) -> list[str]:
    out = [f'<rect class="card" x="{x}" y="{y}" width="{w}" height="{h}" rx="12"/>']
    out.append(f'<text class="h" x="{x + 18}" y="{y + 28}">{title}</text>')
    for i, (cls, text) in enumerate(lines):
        out.append(f'<text class="{cls}" x="{x + 18}" y="{y + 50 + i * 19}">{text}</text>')
    return out


def build() -> str:
    markers = "".join(
        f'<marker id="a-{c}" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" '
        f'markerHeight="7" orient="auto-start-reverse"><path class="m-{c}" d="M0,0 L10,5 L0,10 z"/></marker>'
        for c in ("dec", "ana", "lab", "alt", "dlq")
    )
    o = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1040 580" width="1040" height="580" '
        'font-family="-apple-system,\'Segoe UI\',Helvetica,Arial,sans-serif" role="img" '
        'aria-labelledby="t d">',
        '<title id="t">Fraud pipeline architecture</title>',
        '<desc id="d">Kafka is the shared log. The generator and the gateway write transactions. '
        "The Flink job reads transactions and delayed labels, scores each card with rules and an "
        "online model, and writes decisions, alerts and dead letters. The gateway reads its "
        "decisions back. ClickHouse ingests every topic and Grafana queries it.</desc>",
        f"<style>{CSS}</style><defs>{markers}</defs>",
        '<rect class="bg" width="1040" height="580"/>',
        '<text class="title" x="28" y="34">Real-time fraud detection</text>',
        '<text class="sub" x="28" y="54">Kappa architecture: one log in Kafka, one streaming job, '
        "no batch layer</text>",
    ]

    o += card(28, 72, 190, 106, "Generator", [("t", "Sparkov card replay"), ("s", "card numbers hashed")])
    o += card(240, 72, 200, 106, "Gateway", [("t", "50 probes/s"), ("s", "waits 200 ms, then fails open")])
    o.append('<rect class="card" x="480" y="72" width="390" height="106" rx="12"/>')
    o.append('<text class="h" x="498" y="96">Flink job</text>')
    o.append('<text class="s" x="572" y="96">state keyed by card, checkpoint every 10 s</text>')
    chips = [
        ("Rules", "velocity, travel,", "blacklist"),
        ("Model", "logistic regression,", "learns online"),
        ("decide()", "approve, review", "or decline"),
    ]
    for i, (name, l1, l2) in enumerate(chips):
        x = 494 + i * 124
        o.append(f'<rect class="chip" x="{x}" y="106" width="114" height="60" rx="8"/>')
        o.append(f'<text class="t" x="{x + 10}" y="124">{name}</text>')
        o.append(f'<text class="s" x="{x + 10}" y="141">{l1}</text>')
        o.append(f'<text class="s" x="{x + 10}" y="156">{l2}</text>')

    o.append('<rect class="bus" x="28" y="222" width="984" height="156" rx="14"/>')
    o.append('<text class="h" x="996" y="243" text-anchor="end">Kafka</text>')
    for name, y in LANES.items():
        o.append(f'<line class="lane" x1="70" y1="{y}" x2="884" y2="{y}"/>')
        o.append(f'<text class="lname" x="996" y="{y + 4}" text-anchor="end">{name}</text>')

    o += [
        wire("dec", 100, T),
        wire("lab", 146, L),
        wire("dec", 300, T),
        wire("dec", 380, D, up=True),
        wire("dec", 530, T, up=True),
        wire("lab", 660, L, up=True),
        wire("dec", 790, D),
        wire("alt", 820, A),
        wire("dlq", 850, Q),
        '<text class="tag k-lab" x="154" y="206">7 days later</text>',
    ]

    o += card(
        400,
        CH_TOP,
        330,
        110,
        "ClickHouse",
        [
            ("t", "Kafka engines, then views, then tables"),
            ("s", "duplicates collapse on transaction_id"),
            ("s", "latency views for E1 and E2"),
        ],
    )
    o.append(
        f'<path class="wire ana" d="M565,378 L565,{CH_TOP - 2}" marker-end="url(#a-ana)" stroke-width="3"/>'
    )
    o.append('<text class="tag k-ana" x="576" y="412">all 5 topics</text>')
    o += card(800, 448, 212, 86, "Grafana", [("t", "live dashboard"), ("s", "refresh every 1 to 2 s")])
    o.append('<path class="wire ana" d="M730,491 L798,491" marker-end="url(#a-ana)"/>')

    legend = [
        ("dec", "Decision path: p95 under 200 ms up to 1,000 events/s", ""),
        ("lab", "Delayed label: the model learns 7 days after the fact", "6 4"),
        ("ana", "Analytics path: about 1 s from event to dashboard", ""),
    ]
    for i, (c, text, dash) in enumerate(legend):
        y = 456 + i * 30
        o.append(f'<line class="wire {c}" x1="30" y1="{y}" x2="62" y2="{y}" stroke-dasharray="{dash}"/>')
        o.append(f'<text class="s" x="72" y="{y + 4}">{text}</text>')

    # One loop: a transaction is decided, its decision reaches the dashboard, a gateway probe
    # makes its round trip, and an older transaction's label reaches the model.
    o += [
        pulse(494, 106, 114, 60, "dec", 0.24, 0.32, 8),
        pulse(618, 106, 114, 60, "dec", 0.28, 0.36, 8),
        pulse(742, 106, 114, 60, "dec", 0.32, 0.40, 8),
        pulse(400, CH_TOP, 330, 110, "ana", 0.62, 0.72, 12),
        pulse(800, 448, 212, 86, "ana", 0.74, 0.84, 12),
        pulse(618, 106, 114, 60, "lab", 0.90, 0.98, 8),
        dot("dec", path((100, TOP - 4), (100, T), (530, T), (530, TOP - 4)), 0.02, 0.24),
        dot("dec", path((790, TOP - 4), (790, D), (565, D), (565, CH_TOP - 4)), 0.40, 0.62),
        dot("alt", path((820, TOP - 4), (820, A)), 0.40, 0.50, r=5.5),
        dot("ana", path((730, 491), (796, 491)), 0.72, 0.76),
        dot("gw", path((300, TOP - 4), (300, T), (530, T), (530, TOP - 4)), 0.06, 0.24, r=6.5),
        dot("gw", path((790, TOP - 4), (790, D), (380, D), (380, TOP - 4)), 0.40, 0.60, r=6.5),
        dot("lab", path((146, TOP - 4), (146, L), (660, L), (660, TOP - 4)), 0.55, 0.90),
        "</svg>",
    ]
    return "\n".join(o) + "\n"


if __name__ == "__main__":
    OUT.write_text(build())
    print(f"wrote {OUT}")
