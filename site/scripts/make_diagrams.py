"""Generate the SVG data-flow diagrams for the Antora docs site.

Usage (from site/):
    python3 scripts/make_diagrams.py        # writes to modules/ROOT/images/
    npm run export-diagrams                 # then refresh the PNG exports
"""

import argparse
from dataclasses import dataclass
from pathlib import Path
from xml.sax.saxutils import escape

IMAGES_DIR = Path(__file__).resolve().parent.parent / "modules" / "ROOT" / "images"

SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif"
MONO = "SFMono-Regular, Menlo, Consolas, 'Liberation Mono', monospace"

INK = "#1F2430"
BODY = "#3B4252"
MUTED = "#5B6475"
ARROW = "#3B4252"


@dataclass(frozen=True)
class Kind:
    fill: str
    stroke: str
    title: str
    label: str


NEO4J = Kind("#EEF6FF", "#018BFF", "#0A5BA8", "Neo4j via remote_query()")
DELTA = Kind("#EAF7F8", "#0B8A9A", "#06646F", "Delta Lake table")
SPARK = Kind("#FFF4F2", "#FF3621", "#B8260F", "Spark SQL in Databricks")
RESULT = Kind("#F5F6F8", "#5B6475", INK, "Result")

# style -> (font family, size, weight, color, is_kind_colored)
STYLES = {
    "title": (SANS, 15, 700, INK, True),
    "codetitle": (MONO, 14, 700, INK, True),
    "body": (SANS, 13, 400, BODY, False),
    "code": (MONO, 12.5, 400, BODY, False),
    "muted": (SANS, 12, 400, MUTED, False),
}
LINE = 19


class Svg:
    def __init__(self, width: int, height: int, title: str, desc: str) -> None:
        self.width = width
        self.height = height
        self.parts: list[str] = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
            f'width="{width}" height="{height}" role="img" '
            f'aria-labelledby="title desc" font-family="{SANS}">',
            f'  <title id="title">{escape(title)}</title>',
            f'  <desc id="desc">{escape(desc)}</desc>',
            "  <defs>",
            '    <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" '
            'markerWidth="8" markerHeight="8" orient="auto-start-reverse">',
            f'      <path d="M0,0 L10,5 L0,10 z" fill="{ARROW}"/>',
            "    </marker>",
            "  </defs>",
            f'  <rect x="0" y="0" width="{width}" height="{height}" rx="16" '
            'fill="#FFFFFF"/>',
        ]

    def add(self, line: str) -> None:
        self.parts.append(f"  {line}")

    def comment(self, text: str) -> None:
        self.parts.append("")
        self.add(f"<!-- {text} -->")

    def text(
        self,
        x: float,
        y: float,
        value: str,
        style: str = "body",
        anchor: str = "middle",
        color: str | None = None,
        size: float | None = None,
    ) -> None:
        family, default_size, weight, default_color, _ = STYLES[style]
        fam = "" if family == SANS else f' font-family="{MONO}"'
        wt = "" if weight == 400 else f' font-weight="{weight}"'
        self.add(
            f'<text x="{x:g}" y="{y:g}" text-anchor="{anchor}"{fam} '
            f'font-size="{size or default_size:g}"{wt} '
            f'fill="{color or default_color}">{escape(value)}</text>'
        )

    def header(self, title: str, subtitle: str) -> None:
        mid = self.width / 2
        self.add(
            f'<text x="{mid:g}" y="44" text-anchor="middle" font-size="22" '
            f'font-weight="700" fill="{INK}">{escape(title)}</text>'
        )
        self.text(mid, 70, subtitle, "body", color=MUTED, size=14)

    def card(
        self,
        x: float,
        y: float,
        w: float,
        h: float,
        kind: Kind,
        lines: list[tuple[str, str]],
        dashed: bool = False,
    ) -> None:
        dash = ' stroke-dasharray="6 4"' if dashed else ""
        self.add(
            f'<rect x="{x:g}" y="{y:g}" width="{w:g}" height="{h:g}" rx="10" '
            f'fill="{kind.fill}" stroke="{kind.stroke}" stroke-width="2"{dash}/>'
        )
        first = y + h / 2 - len(lines) * LINE / 2 + 14
        for i, (value, style) in enumerate(lines):
            colored = STYLES[style][4]
            self.text(
                x + w / 2,
                first + i * LINE,
                value,
                style,
                color=kind.title if colored else None,
            )

    def path(self, points: list[tuple[float, float]], head: bool = True) -> None:
        d = " ".join(
            f"{'M' if i == 0 else 'L'}{px:g} {py:g}" for i, (px, py) in enumerate(points)
        )
        marker = ' marker-end="url(#arrow)"' if head else ""
        self.add(
            f'<path d="{d}" fill="none" stroke="{ARROW}" stroke-width="2" '
            f'stroke-linejoin="round"{marker}/>'
        )

    def bus(
        self, x_src: float, ys: list[float], bus_x: float, x_dst: float, y_dst: float
    ) -> None:
        """Merge several horizontal feeds into one arrow."""
        for y in ys:
            self.path([(x_src, y), (bus_x, y)], head=False)
        top, bottom = min([*ys, y_dst]), max([*ys, y_dst])
        self.path([(bus_x, top), (bus_x, bottom)], head=False)
        self.path([(bus_x, y_dst), (x_dst - 2, y_dst)])

    def legend(self, y: float, kinds: list[Kind]) -> None:
        widths = [len(k.label) * 7 + 44 for k in kinds]
        x = (self.width - sum(widths)) / 2
        for kind, w in zip(kinds, widths):
            self.add(
                f'<rect x="{x:g}" y="{y - 11:g}" width="16" height="14" rx="3" '
                f'fill="{kind.fill}" stroke="{kind.stroke}" stroke-width="1.5"/>'
            )
            self.text(x + 24, y, kind.label, "muted", anchor="start")
            x += w

    def render(self) -> str:
        return "\n".join([*self.parts, "</svg>", ""])


def verify_flow() -> Svg:
    s = Svg(
        1000,
        390,
        "Query 1: Verify data sources",
        "Spark SQL counts rows in each Delta Lake table and, through remote_query() "
        "on the Neo4j UC connection, counts nodes per label in Neo4j.",
    )
    s.header("Verify data sources", "Confirm both sides answer before federating")
    s.comment("Spark SQL")
    s.card(30, 152, 200, 100, SPARK, [("Spark SQL", "title"), ("Databricks notebook", "muted")])
    s.comment("Delta row")
    s.card(
        300, 100, 320, 84, DELTA,
        [("Delta Lake tables", "title"), ("aircraft, systems, sensors, sensor_readings", "muted")],
    )
    s.card(690, 100, 280, 84, RESULT, [("SELECT COUNT(*)", "codetitle"), ("from each table", "muted")])
    s.comment("Neo4j row")
    s.card(
        300, 220, 320, 84, NEO4J,
        [("Neo4j UC connection", "title"), ("remote_query('neo4j_connection', ...)", "code")],
    )
    s.card(690, 220, 280, 84, RESULT, [("SELECT COUNT(*)", "codetitle"), ("per node label", "muted")])
    s.comment("Arrows")
    s.path([(232, 182), (265, 182), (265, 142), (298, 142)])
    s.path([(232, 222), (265, 222), (265, 262), (298, 262)])
    s.path([(622, 142), (688, 142)])
    s.path([(622, 262), (688, 262)])
    s.legend(352, [SPARK, DELTA, NEO4J, RESULT])
    return s


def fleet_summary_flow() -> Svg:
    s = Svg(
        1000,
        600,
        "Query 2: Fleet summary data flow",
        "Four remote_query() counts from Neo4j and one sensor aggregate from Delta "
        "are combined with CROSS JOIN into a single summary row.",
    )
    s.header("Fleet summary", "Four graph counts and one sensor aggregate in a single SQL statement")
    sources = [
        (NEO4J, "Maintenance events", "COUNT(*) FROM MaintenanceEvent"),
        (NEO4J, "Critical events", "WHERE severity = 'CRITICAL'"),
        (NEO4J, "Flights", "COUNT(*) FROM Flight"),
        (NEO4J, "Flight to airport links", "Flight → DEPARTS_FROM → Airport"),
        (DELTA, "Sensor averages", "sensor_readings JOIN sensors"),
    ]
    s.comment("Sources")
    ys = []
    for i, (kind, title, code) in enumerate(sources):
        y = 96 + i * 86
        s.card(30, y, 300, 72, kind, [(title, "title"), (code, "code")])
        ys.append(y + 36)
    mid = (ys[0] + ys[-1]) / 2
    s.comment("CROSS JOIN")
    s.card(
        430, mid - 55, 210, 110, SPARK,
        [("Spark SQL", "title"), ("CROSS JOIN", "code"), ("Five single-row results", "muted")],
    )
    s.comment("Result")
    s.card(
        710, mid - 55, 260, 110, RESULT,
        [("One summary row", "title"), ("Graph counts from Neo4j", "body"),
         ("Sensor averages from Delta", "body")],
    )
    s.comment("Arrows")
    s.bus(332, ys, 380, 430, mid)
    s.path([(642, mid), (708, mid)])
    s.legend(560, [NEO4J, DELTA, SPARK, RESULT])
    return s


# Column layout shared by the per-aircraft join diagrams (queries 3 to 5).
SRC_X, SRC_W = 30, 260
CTE_X, CTE_W = 350, 250
BUS_X = 635
JOIN_X, JOIN_W = 670, 190
RES_X, RES_W = 930, 180
ROW_H, ROW_GAP, TOP = 84, 20, 112


def join_rows(
    s: Svg,
    rows: list[tuple[Kind, list[tuple[str, str]], list[tuple[str, str]]]],
    join_lines: list[tuple[str, str]],
    result_lines: list[tuple[str, str]],
) -> float:
    """Draw source -> CTE rows feeding one join and one result. Returns bottom y."""
    s.comment("Column labels")
    for x, w, label in [
        (SRC_X, SRC_W, "SOURCE"),
        (CTE_X, CTE_W, "CTE IN SPARK SQL"),
        (JOIN_X, JOIN_W, "JOIN"),
        (RES_X, RES_W, "OUTPUT"),
    ]:
        s.add(
            f'<text x="{x + w / 2:g}" y="{TOP - 10}" text-anchor="middle" '
            f'font-size="11" font-weight="700" letter-spacing="1" '
            f'fill="{MUTED}">{label}</text>'
        )
    ys = []
    for i, (kind, src, cte) in enumerate(rows):
        y = TOP + i * (ROW_H + ROW_GAP)
        s.comment(f"Row {i + 1}")
        s.card(SRC_X, y, SRC_W, ROW_H, kind, src)
        s.card(CTE_X, y, CTE_W, ROW_H, SPARK, cte)
        s.path([(SRC_X + SRC_W + 2, y + ROW_H / 2), (CTE_X - 2, y + ROW_H / 2)])
        ys.append(y + ROW_H / 2)
    mid = (ys[0] + ys[-1]) / 2
    s.comment("Join and result")
    s.card(JOIN_X, mid - 50, JOIN_W, 100, SPARK, join_lines)
    s.card(RES_X, mid - 50, RES_W, 100, RESULT, result_lines)
    s.bus(CTE_X + CTE_W + 2, ys, BUS_X, JOIN_X, mid)
    s.path([(JOIN_X + JOIN_W + 2, mid), (RES_X - 2, mid)])
    return ys[-1] + ROW_H / 2


SENSOR_SRC = [("sensor_readings", "codetitle"), ("joined with sensors, systems", "muted")]
AIRCRAFT_SRC = [("aircraft", "codetitle"), ("Delta reference table", "muted")]
AIRCRAFT_CTE = [("aircraft_ref", "codetitle"), ("Tail number, model, operator", "body")]


def sensor_maintenance_flow() -> Svg:
    s = Svg(
        1140,
        472,
        "Query 3: Sensor health and maintenance correlation data flow",
        "Maintenance counts grouped in Neo4j through remote_query() and sensor health "
        "aggregated from Delta tables are LEFT JOINed to the aircraft table on aircraftId.",
    )
    s.header(
        "Sensor health + maintenance correlation",
        "Graph maintenance counts and Delta sensor health, joined per aircraft",
    )
    bottom = join_rows(
        s,
        [
            (
                NEO4J,
                [("MaintenanceEvent", "codetitle"), ("remote_query()", "code"),
                 ("COUNT(*) by aircraft and severity", "muted")],
                [("maintenance_summary", "codetitle"), ("Total, critical, major, minor", "body")],
            ),
            (
                DELTA,
                SENSOR_SRC,
                [("sensor_health", "codetitle"), ("AVG and MAX of EGT, vibration", "body"),
                 ("GROUP BY aircraftId", "code")],
            ),
            (DELTA, AIRCRAFT_SRC, AIRCRAFT_CTE),
        ],
        [("LEFT JOIN", "title"), ("ON aircraftId", "code")],
        [("One row per", "title"), ("aircraft", "title"), ("Maintenance + sensors", "muted")],
    )
    s.legend(bottom + 50, [NEO4J, DELTA, SPARK, RESULT])
    return s


def flight_ops_flow() -> Svg:
    s = Svg(
        1140,
        472,
        "Query 4: Flight operations and engine performance data flow",
        "Flight activity grouped in Neo4j through remote_query() and engine sensor "
        "averages from Delta are joined to the aircraft table on aircraftId.",
    )
    s.header(
        "Flight operations + engine performance",
        "Aircraft utilization from the graph next to engine health from Delta",
    )
    bottom = join_rows(
        s,
        [
            (
                NEO4J,
                [("Flight", "codetitle"), ("remote_query()", "code"),
                 ("Flights, origins, destinations", "muted")],
                [("flight_activity", "codetitle"), ("Grouped by aircraftId", "body"),
                 ("inside Neo4j", "muted")],
            ),
            (
                DELTA,
                SENSOR_SRC,
                [("engine_health", "codetitle"), ("Engine systems only", "body"),
                 ("AVG EGT, fuel flow, N1 speed", "muted")],
            ),
            (DELTA, AIRCRAFT_SRC, AIRCRAFT_CTE),
        ],
        [("JOIN", "title"), ("ON aircraftId", "code"), ("Sorted by flights", "muted")],
        [("Flight ops +", "title"), ("engine health", "title"), ("One row per aircraft", "muted")],
    )
    s.legend(bottom + 50, [NEO4J, DELTA, SPARK, RESULT])
    return s


def fleet_health_flow() -> Svg:
    s = Svg(
        1140,
        742,
        "Query 5: Fleet health dashboard data flow",
        "Maintenance and flight aggregates from Neo4j through remote_query() and sensor "
        "statistics from Delta are LEFT JOINed to the aircraft table on aircraftId. A "
        "separate remote_query() counts Flight to Airport connections fleet-wide.",
    )
    s.header(
        "Fleet health dashboard",
        "Two graph aggregates and Delta sensor statistics in one per-aircraft view",
    )
    bottom = join_rows(
        s,
        [
            (
                NEO4J,
                [("MaintenanceEvent", "codetitle"), ("remote_query()", "code"),
                 ("COUNT(*) by aircraft and severity", "muted")],
                [("maint", "codetitle"), ("Events and critical events", "body")],
            ),
            (
                NEO4J,
                [("Flight", "codetitle"), ("remote_query()", "code"),
                 ("COUNT(*) by aircraft", "muted")],
                [("flights", "codetitle"), ("Flight count per aircraft", "body")],
            ),
            (
                DELTA,
                SENSOR_SRC,
                [("sensor_stats", "codetitle"), ("AVG EGT, vibration, fuel flow", "body"),
                 ("and reading count", "muted")],
            ),
            (DELTA, AIRCRAFT_SRC, AIRCRAFT_CTE),
        ],
        [("LEFT JOIN", "title"), ("ON aircraftId", "code"), ("Sorted by critical events", "muted")],
        [("Fleet health", "title"), ("dashboard", "title"), ("One row per aircraft", "muted")],
    )
    top = bottom + 30
    s.comment("Separate fleet-wide metric")
    s.add(
        f'<line x1="30" y1="{top:g}" x2="1110" y2="{top:g}" stroke="#D5D9E0" '
        'stroke-width="1.5" stroke-dasharray="6 4"/>'
    )
    s.add(
        f'<text x="{SRC_X:g}" y="{top + 26:g}" font-size="11" font-weight="700" '
        f'letter-spacing="1" fill="{MUTED}">SEPARATE FLEET-WIDE METRIC</text>'
    )
    y = top + 40
    s.card(
        SRC_X, y, SRC_W, ROW_H, NEO4J,
        [("Flight → Airport", "title"), ("COUNT(*) via DEPARTS_FROM", "code"),
         ("remote_query()", "muted")],
    )
    s.card(
        CTE_X, y, CTE_W, ROW_H, RESULT,
        [("Graph traversal count", "title"), ("800 connections", "body")],
    )
    s.path([(SRC_X + SRC_W + 2, y + ROW_H / 2), (CTE_X - 2, y + ROW_H / 2)])
    s.legend(y + ROW_H + 50, [NEO4J, DELTA, SPARK, RESULT])
    return s


def architecture_overview() -> Svg:
    s = Svg(
        1000,
        660,
        "Federated lakehouse architecture",
        "The Databricks Spark SQL engine federates one query across Delta Lake tables "
        "and the Neo4j knowledge graph, reached through the Neo4j UC Connector.",
    )
    s.header("Federated lakehouse architecture", "One SQL engine, two specialized data stores")
    s.comment("Spark SQL engine")
    s.card(
        30, 96, 940, 76, SPARK,
        [("Databricks Spark SQL engine", "title"),
         ("Federated query layer, governed by Unity Catalog", "body")],
    )
    s.path([(258, 174), (258, 222)])
    s.text(268, 203, "SQL", "muted", anchor="start")
    s.path([(742, 174), (742, 222)])
    s.text(752, 203, "SQL translated to Cypher", "muted", anchor="start")

    panels = [
        (
            30, DELTA, "Delta Lake", "Tables registered in Unity Catalog",
            [("sensor_readings", "172,800 rows"), ("sensors", "160 rows"),
             ("systems", "80 rows"), ("aircraft", "20 rows")],
            ["Time-series analytics", "Statistical aggregates", "Sensor trend analysis"],
        ),
        (
            515, NEO4J, "Neo4j knowledge graph", "Federated JDBC through the Neo4j UC Connector",
            [("MaintenanceEvent", "maintenance history"), ("Flight", "flight operations"),
             ("Component", "component topology"), ("Airport", "route relationships"),
             ("Delay", "delay events")],
            ["Relationship traversals", "Maintenance correlation", "Flight and route topology"],
        ),
    ]
    for x, kind, title, sub, items, best in panels:
        w = 455
        s.comment(title)
        s.add(
            f'<rect x="{x}" y="224" width="{w}" height="380" rx="14" fill="{kind.fill}" '
            f'stroke="{kind.stroke}" stroke-width="2"/>'
        )
        s.text(x + w / 2, 258, title, "title", color=kind.title, size=17)
        s.text(x + w / 2, 280, sub, "muted")
        s.add(
            f'<rect x="{x + 24}" y="298" width="{w - 48}" height="160" rx="10" '
            f'fill="#FFFFFF" stroke="{kind.stroke}" stroke-opacity="0.45" stroke-width="1.5"/>'
        )
        step = 150 / (len(items) + 1)
        for i, (name, note) in enumerate(items, start=1):
            y = 298 + 5 + i * step + 4
            s.text(x + 48, y, name, "code", anchor="start", color=INK, size=13)
            s.text(x + w - 48, y, note, "body", anchor="end", color=MUTED)
        s.text(x + 24, 492, "Best for", "title", anchor="start", color=kind.title, size=14)
        for i, item in enumerate(best):
            y = 520 + i * 24
            s.add(f'<circle cx="{x + 30}" cy="{y - 4.5}" r="3" fill="{kind.stroke}"/>')
            s.text(x + 42, y, item, "body", anchor="start", color=BODY)
    s.text(
        500, 636,
        "Each store answers the part of the query it handles best. Spark joins the results.",
        "body", color=BODY, size=14,
    )
    return s


DIAGRAMS = {
    "01-verify-data-flow": verify_flow,
    "02-fleet-summary-flow": fleet_summary_flow,
    "03-sensor-maintenance-flow": sensor_maintenance_flow,
    "04-flight-ops-flow": flight_ops_flow,
    "05-fleet-health-flow": fleet_health_flow,
    "architecture-overview": architecture_overview,
}


def main(out_dir: Path) -> None:
    for name, build in DIAGRAMS.items():
        (out_dir / f"{name}.svg").write_text(build().render(), encoding="utf-8")
        print(f"wrote {name}.svg")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "out_dir",
        nargs="?",
        type=Path,
        default=IMAGES_DIR,
        help=f"output directory (default: {IMAGES_DIR})",
    )
    main(parser.parse_args().out_dir)
