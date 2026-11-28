import os
import requests
import plotly.graph_objects as go
from dash import Dash, dcc, html, dash_table
from dash.dependencies import Input, Output

API_URL = os.getenv("API_URL", "http://fastapi-backend:8000")
TURBINES = ["T101", "T102", "T103"]
COLORS = {"T101": "#00d4ff", "T102": "#00ff9d", "T103": "#ffb703"}

app = Dash(__name__, title="Wind Farm SCADA & Analytics")

CARD_STYLE = {
    "backgroundColor": "#161b22",
    "border": "1px solid #30363d",
    "borderRadius": "8px",
    "padding": "16px",
    "flex": "1",
    "minWidth": "210px",
}

INPUT_STYLE = {
    "backgroundColor": "#0d1117",
    "color": "#e6edf3",
    "border": "1px solid #30363d",
    "borderRadius": "6px",
    "padding": "6px 10px",
}

app.layout = html.Div(
    style={
        "backgroundColor": "#0d1117",
        "color": "#e6edf3",
        "fontFamily": "Segoe UI, Roboto, sans-serif",
        "minHeight": "100vh",
        "padding": "24px",
    },
    children=[
        # Top Header
        html.Div(
            style={"display": "flex", "justifyContent": "space-between", "alignItems": "center", "marginBottom": "16px"},
            children=[
                html.Div([
                    html.H1("Wind Farm Real-Time & Historical SCADA Monitor", style={"margin": 0, "fontSize": "24px"}),
                    html.Span("PyFlink Tumbling Windows • Cumulative Energy Tracking • Flexible Time Controls", style={"color": "#8b949e", "fontSize": "13px"}),
                ]),
                html.Div(id="live-status-badge", style={"color": "#3fb950", "fontWeight": "bold"}),
            ],
        ),

        # Interactive Control Panel
        html.Div(
            style={
                **CARD_STYLE,
                "display": "flex",
                "flexWrap": "wrap",
                "gap": "16px",
                "alignItems": "flex-end",
                "marginBottom": "20px",
            },
            children=[
                html.Div([
                    html.Label("Time Horizon Mode", style={"display": "block", "fontSize": "12px", "color": "#8b949e", "marginBottom": "4px"}),
                    dcc.Dropdown(
                        id="mode-selector",
                        options=[
                            {"label": "Live Stream (Real-Time)", "value": "live"},
                            {"label": "Since Beginning of Production", "value": "since_start"},
                            {"label": "Custom Period (Start -> End)", "value": "custom"},
                        ],
                        value="live",
                        clearable=False,
                        style={"width": "240px", "color": "#000"},
                    ),
                ]),
                html.Div([
                    html.Label("Turbine Scope", style={"display": "block", "fontSize": "12px", "color": "#8b949e", "marginBottom": "4px"}),
                    dcc.Dropdown(
                        id="turbine-selector",
                        options=[
                            {"label": "All Turbines (Farm)", "value": "ALL"},
                            {"label": "Turbine T101", "value": "T101"},
                            {"label": "Turbine T102", "value": "T102"},
                            {"label": "Turbine T103", "value": "T103"},
                        ],
                        value="ALL",
                        clearable=False,
                        style={"width": "190px", "color": "#000"},
                    ),
                ]),
                html.Div([
                    html.Label("Start Time (YYYY-MM-DD HH:MM:SS)", style={"display": "block", "fontSize": "12px", "color": "#8b949e", "marginBottom": "4px"}),
                    dcc.Input(id="start-time-input", type="text", placeholder="2026-11-19 19:00:00", style={**INPUT_STYLE, "width": "190px"}),
                ]),
                html.Div([
                    html.Label("End Time (YYYY-MM-DD HH:MM:SS)", style={"display": "block", "fontSize": "12px", "color": "#8b949e", "marginBottom": "4px"}),
                    dcc.Input(id="end-time-input", type="text", placeholder="2026-11-19 20:00:00", style={**INPUT_STYLE, "width": "190px"}),
                ]),
                html.Div([
                    html.Label("Auto-Refresh", style={"display": "block", "fontSize": "12px", "color": "#8b949e", "marginBottom": "4px"}),
                    dcc.RadioItems(
                        id="refresh-toggle",
                        options=[
                            {"label": " Active (1.5s)", "value": "ON"},
                            {"label": " Paused", "value": "OFF"},
                        ],
                        value="ON",
                        inline=True,
                        style={"padding": "6px 0"},
                    ),
                ]),
            ],
        ),

        # KPI Cards Row (Includes Cumulative Energy Exported Since Start)
        html.Div(
            style={"display": "flex", "gap": "16px", "flexWrap": "wrap", "marginBottom": "20px"},
            children=[
                html.Div(style={**CARD_STYLE, "borderColor": "#ffb703"}, children=[
                    html.Div("Énergie Totale Exportée (Depuis Début)", style={"color": "#ffb703", "fontSize": "13px", "fontWeight": "bold"}),
                    html.H2(id="kpi-cumulative-energy", children="-- kWh", style={"margin": "8px 0 4px 0", "color": "#ffffff"}),
                    html.Div(id="kpi-time-span", children="Since start of production", style={"color": "#8b949e", "fontSize": "11px"}),
                ]),
                html.Div(style=CARD_STYLE, children=[
                    html.Div("Current Active Power", style={"color": "#8b949e", "fontSize": "13px"}),
                    html.H2(id="kpi-live-power", children="-- kW", style={"margin": "8px 0 4px 0", "color": "#00d4ff"}),
                    html.Div(id="kpi-avg-wind", children="Avg Wind: -- m/s", style={"color": "#8b949e", "fontSize": "11px"}),
                ]),
                html.Div(style=CARD_STYLE, children=[
                    html.Div("1-Min Capacity Factor (Flink Window)", style={"color": "#8b949e", "fontSize": "13px"}),
                    html.H2(id="kpi-capacity-factor", children="-- %", style={"margin": "8px 0 4px 0", "color": "#00ff9d"}),
                    html.Div("Rated Max: 2,068.89 kW / turbine", style={"color": "#8b949e", "fontSize": "11px"}),
                ]),
                html.Div(style=CARD_STYLE, children=[
                    html.Div("Total Cleaned Records Archived", style={"color": "#8b949e", "fontSize": "13px"}),
                    html.H2(id="kpi-total-samples", children="0", style={"margin": "8px 0 4px 0", "color": "#e6edf3"}),
                    html.Div(id="kpi-warnings-total", children="Flink Anomalies Fixed: 0", style={"color": "#f85149", "fontSize": "11px"}),
                ]),
            ],
        ),

        # Primary Time-Series Charts
        html.Div(
            style={"display": "grid", "gridTemplateColumns": "1fr 1fr", "gap": "16px", "marginBottom": "20px"},
            children=[
                html.Div(style=CARD_STYLE, children=[dcc.Graph(id="power-chart", config={"displayModeBar": True})]),
                html.Div(style=CARD_STYLE, children=[dcc.Graph(id="wind-chart", config={"displayModeBar": True})]),
            ],
        ),

        # Secondary Analytics Row: 1-Min Windowed Capacity Factor + Cumulative Energy Breakdown
        html.Div(
            style={"display": "grid", "gridTemplateColumns": "1fr 1fr", "gap": "16px", "marginBottom": "20px"},
            children=[
                html.Div(style=CARD_STYLE, children=[dcc.Graph(id="capacity-window-chart", config={"displayModeBar": False})]),
                html.Div(style=CARD_STYLE, children=[dcc.Graph(id="energy-bar-chart", config={"displayModeBar": False})]),
            ],
        ),

        # Audit Table
        html.Div(
            style=CARD_STYLE,
            children=[
                html.H3("Recent Flink Imputations & Clamped Negative Power Events", style={"marginTop": 0, "fontSize": "16px"}),
                dash_table.DataTable(
                    id="anomaly-table",
                    columns=[
                        {"name": "Event Time", "id": "event_time"},
                        {"name": "Turbine", "id": "turbine_id"},
                        {"name": "Row #", "id": "row_id"},
                        {"name": "Wind (m/s)", "id": "wind_speed_ms"},
                        {"name": "Cleaned Power (kW)", "id": "power_kw"},
                        {"name": "Flink Action", "id": "flags_str"},
                    ],
                    style_header={"backgroundColor": "#21262d", "color": "#e6edf3", "fontWeight": "bold", "border": "1px solid #30363d"},
                    style_cell={"backgroundColor": "#0d1117", "color": "#c9d1d9", "border": "1px solid #30363d", "padding": "8px", "textAlign": "left"},
                    page_size=6,
                ),
            ],
        ),

        dcc.Interval(id="refresh-timer", interval=1500, n_intervals=0),
    ],
)


def style_fig(fig, title, y_label):
    fig.update_layout(
        title={"text": title, "font": {"size": 15, "color": "#e6edf3"}},
        paper_bgcolor="#161b22",
        plot_bgcolor="#0d1117",
        font={"color": "#8b949e"},
        margin={"l": 48, "r": 20, "t": 42, "b": 36},
        xaxis={"showgrid": False},
        yaxis={"title": y_label, "gridcolor": "#21262d"},
        legend={"orientation": "h", "y": 1.12, "x": 1, "xanchor": "right"},
        height=310,
    )
    return fig


@app.callback(
    Output("refresh-timer", "disabled"),
    Input("refresh-toggle", "value"),
)
def toggle_refresh(val):
    return val == "OFF"


@app.callback(
    [
        Output("live-status-badge", "children"),
        Output("kpi-cumulative-energy", "children"),
        Output("kpi-time-span", "children"),
        Output("kpi-live-power", "children"),
        Output("kpi-avg-wind", "children"),
        Output("kpi-capacity-factor", "children"),
        Output("kpi-total-samples", "children"),
        Output("kpi-warnings-total", "children"),
        Output("power-chart", "figure"),
        Output("wind-chart", "figure"),
        Output("capacity-window-chart", "figure"),
        Output("energy-bar-chart", "figure"),
        Output("anomaly-table", "data"),
    ],
    [
        Input("refresh-timer", "n_intervals"),
        Input("mode-selector", "value"),
        Input("turbine-selector", "value"),
        Input("start-time-input", "value"),
        Input("end-time-input", "value"),
    ],
)
def update_all(_, mode, turbine_scope, start_time, end_time):
    try:
        params_common = {"turbine_id": turbine_scope}
        if mode == "custom":
            if start_time:
                params_common["start_time"] = start_time.strip()
            if end_time:
                params_common["end_time"] = end_time.strip()

        # 1. Cumulative Energy & Summary KPIs (Since Beginning or Selected Period)
        cum = requests.get(f"{API_URL}/api/summary/cumulative", params=params_common, timeout=2.5).json()
        total_energy = cum.get("farm_total_energy_kwh", 0.0)
        total_samples = cum.get("farm_total_samples", 0)
        total_warnings = cum.get("farm_warnings", 0)
        per_turbine_stats = cum.get("per_turbine", [])

        first_times = [t["first_seen"] for t in per_turbine_stats if t.get("first_seen")]
        span_text = f"Since {min(first_times)}" if first_times else "Waiting for data..."

        # 2. Live Snapshot for current instantaneous power
        latest = requests.get(f"{API_URL}/api/realtime/latest", timeout=1.5).json()
        target_tids = TURBINES if turbine_scope == "ALL" else [turbine_scope]
        live_power = sum((latest.get(t) or {}).get("power_kw", 0.0) for t in target_tids)
        winds = [(latest.get(t) or {}).get("wind_speed_ms", 0.0) for t in target_tids if latest.get(t)]
        avg_wind = sum(winds) / len(winds) if winds else 0.0

        # 3. Time-Series Data (Live vs Since Start vs Custom)
        ts_params = {**params_common, "mode": mode, "max_points": 350}
        ts_resp = requests.get(f"{API_URL}/api/query/telemetry", params=ts_params, timeout=3.0).json()
        series_map = ts_resp.get("series", {})

        power_fig = go.Figure()
        wind_fig = go.Figure()
        for tid, recs in series_map.items():
            if not recs:
                continue
            power_fig.add_trace(go.Scatter(
                x=[r["event_time"] for r in recs],
                y=[r["power_kw"] for r in recs],
                mode="lines",
                name=tid,
                line={"color": COLORS.get(tid, "#00d4ff"), "width": 2},
            ))
            wind_fig.add_trace(go.Scatter(
                x=[r["event_time"] for r in recs],
                y=[r["wind_speed_ms"] for r in recs],
                mode="lines",
                name=tid,
                line={"color": COLORS.get(tid, "#00ff9d"), "width": 2},
            ))

        style_fig(power_fig, f"Active Power Output ({mode.replace('_', ' ').title()})", "kW")
        style_fig(wind_fig, f"Wind Speed Profile ({mode.replace('_', ' ').title()})", "m/s")

        # 4. 1-Minute Tumbling Window Capacity Factor Chart
        agg_resp = requests.get(f"{API_URL}/api/aggregations/1m", params={"turbine_id": turbine_scope, "limit": 30}, timeout=2.0).json()
        agg_recs = agg_resp.get("records", [])

        cap_fig = go.Figure()
        latest_cf_vals = []
        for tid in target_tids:
            t_aggs = [a for a in agg_recs if a["turbine_id"] == tid]
            if t_aggs:
                latest_cf_vals.append(t_aggs[-1]["capacity_factor_pct"])
                cap_fig.add_trace(go.Scatter(
                    x=[a["window_end"] for a in t_aggs],
                    y=[a["capacity_factor_pct"] for a in t_aggs],
                    mode="lines+markers",
                    name=tid,
                    line={"color": COLORS.get(tid, "#00ff9d"), "width": 2},
                ))
        style_fig(cap_fig, "1-Min Tumbling Window: Capacity Factor (%)", "Capacity Factor (%)")
        avg_cf = sum(latest_cf_vals) / len(latest_cf_vals) if latest_cf_vals else 0.0

        # 5. Cumulative Energy Exported Bar Chart by Turbine
        bar_fig = go.Figure()
        if per_turbine_stats:
            bar_fig.add_trace(go.Bar(
                x=[t["_id"] for t in per_turbine_stats],
                y=[round(t["total_energy_kwh"], 2) for t in per_turbine_stats],
                marker_color=[COLORS.get(t["_id"], "#ffb703") for t in per_turbine_stats],
                text=[f"{t['total_energy_kwh']:,.1f} kWh" for t in per_turbine_stats],
                textposition="auto",
            ))
        style_fig(bar_fig, "Énergie Totale Exportée par Éolienne (kWh)", "Total Energy (kWh)")

        # 6. Anomalies Table
        anom_resp = requests.get(f"{API_URL}/api/anomalies?limit=12", timeout=1.5).json()
        anomalies = anom_resp.get("anomalies", [])
        for row in anomalies:
            row["flags_str"] = ", ".join(row.get("cleaning_flags", []))

        energy_display = f"{total_energy / 1000:,.2f} MWh" if total_energy >= 10000 else f"{total_energy:,.2f} kWh"
        badge = f"● MODE: {mode.upper()}"

        return (
            badge,
            energy_display,
            span_text,
            f"{live_power:,.1f} kW",
            f"Avg Wind: {avg_wind:.2f} m/s",
            f"{avg_cf:.1f} %",
            f"{total_samples:,}",
            f"Flink Anomalies Fixed: {total_warnings:,}",
            power_fig,
            wind_fig,
            cap_fig,
            bar_fig,
            anomalies,
        )
    except Exception as exc:
        empty = style_fig(go.Figure(), "Waiting for stream...", "")
        return (f"● ERROR: {exc}", "-- kWh", "", "-- kW", "", "-- %", "0", "", empty, empty, empty, empty, [])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)