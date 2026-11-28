import os
import sys
import time
from pathlib import Path
import pandas as pd
from sqlalchemy import create_engine, text
import dash
from dash import dcc, html, Input, Output
import plotly.graph_objects as go


def get_db_engine():
    db_host = os.environ.get("DB_HOST", "postgres")
    db_port = os.environ.get("DB_PORT", "5432")
    db_name = os.environ.get("DB_NAME", "ts")
    db_user = os.environ.get("DB_USER", "airflow")
    
    # Try reading password from file first
    pass_file = os.environ.get("DB_PASS_FILE", "/run/secrets/db_password")
    db_pass = "db-password"
    if os.path.exists(pass_file):
        try:
            with open(pass_file, "r", encoding="utf-8") as f:
                db_pass = f.read().strip()
        except Exception:
            pass
    elif os.environ.get("DB_PASSWORD"):
        db_pass = os.environ.get("DB_PASSWORD")
    
    conn_url = f"postgresql+psycopg2://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}"
    return create_engine(conn_url)


engine = get_db_engine()


def load_data():
    """Load all necessary tables from postgres."""
    for attempt in range(10):
        try:
            with engine.connect() as conn:
                df_series = pd.read_sql(
                    "SELECT series_label, period_order, period, value FROM series_long ORDER BY series_label, period_order",
                    conn
                )
                df_forecasts = pd.read_sql(
                    "SELECT series_label, step, model_used, horizon, value FROM forecasts ORDER BY series_label, step",
                    conn
                )
                df_rolling = pd.read_sql(
                    'SELECT series_label, period_order, "window", value FROM rolling_means ORDER BY series_label, "window", period_order',
                    conn
                )
                df_stat = pd.read_sql(
                    "SELECT series_label, statistic, p_value, is_stationary FROM stationarity",
                    conn
                )
                return df_series, df_forecasts, df_rolling, df_stat
        except Exception as e:
            print(f"Waiting for database connection (attempt {attempt+1}/10): {e}")
            time.sleep(2)
    return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()


app = dash.Dash(__name__, title="Росстат — Аналитика временных рядов (Plotly)")
server = app.server

# Styling constants
CARD_STYLE = {
    "backgroundColor": "#ffffff",
    "borderRadius": "8px",
    "padding": "12px 18px",
    "boxShadow": "0 1px 4px rgba(0,0,0,0.06)",
    "marginBottom": "14px",
    "border": "1px solid #e2e8f0"
}

STAT_BOX_STYLE = {
    "backgroundColor": "#f8fafc",
    "borderRadius": "8px",
    "padding": "10px 14px",
    "textAlign": "center",
    "border": "1px solid #e2e8f0",
    "flex": "1",
    "margin": "0 6px"
}


def build_layout():
    df_series, df_forecasts, df_rolling, df_stat = load_data()
    
    if df_series.empty:
        options = []
        default_val = None
    else:
        labels = sorted(df_series["series_label"].unique())
        options = [{"label": lbl, "value": lbl} for lbl in labels]
        default_val = "Инвестиции в основной капитал - всего" if "Инвестиции в основной капитал - всего" in labels else labels[0]

    return html.Div(
        style={"backgroundColor": "#f1f5f9", "minHeight": "100vh", "padding": "24px", "fontFamily": "'Segoe UI', Arial, sans-serif"},
        children=[
            # Header
            html.Div(
                style=CARD_STYLE,
                children=[
                    html.Div(
                        style={"display": "flex", "justifyContent": "space-between", "alignItems": "center"},
                        children=[
                            html.Div([
                                html.H1("📊 Сервис визуализации временных рядов Росстат", style={"margin": "0 0 6px 0", "fontSize": "24px", "color": "#0f172a"}),
                                html.P("ETL-пайплайн Apache Airflow | Инвестиции в основной капитал в РФ (1995–2025 гг.)", style={"margin": "0", "color": "#64748b", "fontSize": "14px"}),
                            ]),
                            html.Div(
                                style={"textAlign": "right"},
                                children=[
                                    html.Span("● PostgreSQL: ts", style={"backgroundColor": "#dcfce7", "color": "#166534", "padding": "4px 10px", "borderRadius": "20px", "fontSize": "12px", "fontWeight": "bold", "marginRight": "8px"}),
                                    html.Span("Docker Service: Plotly/Dash", style={"backgroundColor": "#e0e7ff", "color": "#3730a3", "padding": "4px 10px", "borderRadius": "20px", "fontSize": "12px", "fontWeight": "bold"})
                                ]
                            )
                        ]
                    )
                ]
            ),
            
            # Tabs
            dcc.Tabs(
                id="main-tabs",
                value="tab-detail",
                style={"marginBottom": "16px"},
                children=[
                    dcc.Tab(label="Детальный анализ ряда и прогноз", value="tab-detail", style={"fontWeight": "bold"}),
                    dcc.Tab(label="Сравнение ключевых источников финансирования", value="tab-compare", style={"fontWeight": "bold"}),
                ]
            ),
            
            # Content container
            html.Div(id="tab-content")
        ]
    )


app.layout = build_layout


@app.callback(
    Output("tab-content", "children"),
    Input("main-tabs", "value")
)
def render_tab_content(tab_name):
    df_series, df_forecasts, df_rolling, df_stat = load_data()
    
    if df_series.empty:
        return html.Div(
            style=CARD_STYLE,
            children=[
                html.H3("⚠️ База данных ts пуста или подключение еще не установлено.", style={"color": "#b91c1c"}),
                html.P("Убедитесь, что даги ts_migrations и rosstat_ts_etl успешно выполнены в Airflow.")
            ]
        )
    
    labels = sorted(df_series["series_label"].unique())
    default_val = "Инвестиции в основной капитал - всего" if "Инвестиции в основной капитал - всего" in labels else labels[0]
    
    if tab_name == "tab-detail":
        return html.Div([
            # Controls card
            html.Div(
                style=CARD_STYLE,
                children=[
                    html.Label("Выберите показатель (временной ряд):", style={"fontWeight": "bold", "color": "#334155", "marginBottom": "8px", "display": "block"}),
                    dcc.Dropdown(
                        id="series-dropdown",
                        options=[{"label": l, "value": l} for l in labels],
                        value=default_val,
                        clearable=False,
                        style={"width": "100%", "marginBottom": "12px"}
                    ),
                    html.Div(
                        style={"display": "flex", "gap": "20px", "alignItems": "center"},
                        children=[
                            dcc.Checklist(
                                id="options-checklist",
                                options=[
                                    {"label": " Отображать прогноз модели (Holt / SES)", "value": "forecast"},
                                    {"label": " Отображать скользящее среднее (3 года)", "value": "rolling"}
                                ],
                                value=["forecast", "rolling"],
                                inline=True,
                                style={"fontSize": "14px", "color": "#334155"}
                            )
                        ]
                    )
                ]
            ),
            
            # Stat KPI row
            html.Div(id="kpi-row", style={"display": "flex", "marginBottom": "20px"}),
            
            # Plot card
            html.Div(
                style=CARD_STYLE,
                children=[
                    dcc.Graph(id="detail-graph", config={"responsive": True, "displayModeBar": True})
                ]
            )
        ])
    else:
        # Comparison tab
        return html.Div([
            html.Div(
                style=CARD_STYLE,
                children=[
                    html.P("На графике представлено сопоставление общего объема инвестиций в основной капитал и ключевых составляющих: собственные средства, привлеченные средства, бюджетные источники и банковские кредиты.", style={"color": "#475569", "margin": "0 0 12px 0"}),
                    dcc.Checklist(
                        id="compare-options",
                        options=[
                            {"label": " Отображать прогнозные линии (12 лет вперед)", "value": "show_forecasts"}
                        ],
                        value=["show_forecasts"],
                        inline=True,
                        style={"fontSize": "14px", "color": "#334155"}
                    )
                ]
            ),
            html.Div(
                style=CARD_STYLE,
                children=[
                    dcc.Graph(id="compare-graph", config={"responsive": True, "displayModeBar": True})
                ]
            )
        ])


@app.callback(
    [Output("detail-graph", "figure"),
     Output("kpi-row", "children")],
    [Input("series-dropdown", "value"),
     Input("options-checklist", "value")]
)
def update_detail_graph(selected_series, options):
    df_series, df_forecasts, df_rolling, df_stat = load_data()
    
    if not selected_series or df_series.empty:
        return go.Figure(), []
    
    # Filter historical
    s_hist = df_series[df_series["series_label"] == selected_series].sort_values("period_order")
    
    fig = go.Figure()
    
    # Historical trace
    fig.add_trace(go.Scatter(
        x=s_hist["period"],
        y=s_hist["value"],
        mode="lines+markers",
        name="История (Росстат)",
        line=dict(color="#2563eb", width=3),
        marker=dict(size=6, color="#1d4ed8"),
        hovertemplate="<b>Год:</b> %{x}<br><b>Значение:</b> %{y:,.2f}<extra></extra>"
    ))
    
    last_year = int(s_hist["period"].iloc[-1]) if not s_hist.empty and s_hist["period"].iloc[-1].isdigit() else 2025
    last_val = s_hist["value"].iloc[-1] if not s_hist.empty else 0.0
    
    # Rolling trace
    if "rolling" in options and not df_rolling.empty:
        s_roll = df_rolling[(df_rolling["series_label"] == selected_series) & (df_rolling["window"] == 3)].sort_values("period_order")
        if not s_roll.empty:
            merged_roll = pd.merge(s_hist[["period_order", "period"]], s_roll, on="period_order")
            fig.add_trace(go.Scatter(
                x=merged_roll["period"],
                y=merged_roll["value"],
                mode="lines",
                name="Скользящее среднее (3 года)",
                line=dict(color="#10b981", width=2, dash="dot"),
                hovertemplate="<b>Год:</b> %{x}<br><b>Скользящее (w=3):</b> %{y:,.2f}<extra></extra>"
            ))
            
    # Forecast trace
    model_name = "N/A"
    forecast_step1 = "N/A"
    if not df_forecasts.empty:
        s_fc = df_forecasts[df_forecasts["series_label"] == selected_series].sort_values("step")
        if not s_fc.empty:
            model_name = s_fc["model_used"].iloc[0].upper()
            forecast_step1 = f"{s_fc['value'].iloc[0]:,.1f}"
            if "forecast" in options:
                fc_x = [str(last_year)] + [str(last_year + step) for step in s_fc["step"]]
                fc_y = [last_val] + list(s_fc["value"])
                
                fig.add_trace(go.Scatter(
                    x=fc_x,
                    y=fc_y,
                    mode="lines+markers",
                    name=f"Прогноз ({model_name})",
                    line=dict(color="#f97316", width=2.5, dash="dash"),
                    marker=dict(size=6, symbol="diamond", color="#ea580c"),
                    hovertemplate="<b>Год:</b> %{x}<br><b>Прогноз:</b> %{y:,.2f}<extra></extra>"
                ))
    
    # Stationarity info
    is_stat = "Неизвестно"
    p_val_str = "—"
    if not df_stat.empty:
        row_stat = df_stat[df_stat["series_label"] == selected_series]
        if not row_stat.empty:
            stat_bool = row_stat["is_stationary"].iloc[0]
            p_val = row_stat["p_value"].iloc[0]
            is_stat = "Стационарен" if stat_bool else "Нестационарен"
            p_val_str = f"{p_val:.4f}" if pd.notnull(p_val) else "N/A"
            
    fig.update_layout(
        title=dict(
            text=f"<b>Динамика показателя:</b> {selected_series}",
            font=dict(size=16, color="#0f172a"),
            x=0.01,
            y=0.98
        ),
        xaxis=dict(title="Год", gridcolor="#e2e8f0", showgrid=True),
        yaxis=dict(title="Значение (млрд руб. / %)", gridcolor="#e2e8f0", showgrid=True),
        plot_bgcolor="#ffffff",
        paper_bgcolor="#ffffff",
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.03,
            xanchor="right",
            x=1,
            bgcolor="rgba(255,255,255,0.8)"
        ),
        hovermode="x unified",
        margin=dict(l=40, r=40, t=75, b=40),
        height=480
    )
    
    kpi_cards = [
        html.Div(style=STAT_BOX_STYLE, children=[
            html.Div("Последнее факт. значение (2025)", style={"color": "#64748b", "fontSize": "12px", "marginBottom": "4px"}),
            html.Div(f"{last_val:,.1f}", style={"fontSize": "20px", "fontWeight": "bold", "color": "#0f172a"})
        ]),
        html.Div(style=STAT_BOX_STYLE, children=[
            html.Div("Прогноз на 2026 (Шаг 1)", style={"color": "#64748b", "fontSize": "12px", "marginBottom": "4px"}),
            html.Div(forecast_step1, style={"fontSize": "20px", "fontWeight": "bold", "color": "#ea580c"})
        ]),
        html.Div(style=STAT_BOX_STYLE, children=[
            html.Div("Модель прогнозирования", style={"color": "#64748b", "fontSize": "12px", "marginBottom": "4px"}),
            html.Div(model_name, style={"fontSize": "20px", "fontWeight": "bold", "color": "#2563eb"})
        ]),
        html.Div(style=STAT_BOX_STYLE, children=[
            html.Div(f"ADF тест (p-value: {p_val_str})", style={"color": "#64748b", "fontSize": "12px", "marginBottom": "4px"}),
            html.Div(is_stat, style={"fontSize": "20px", "fontWeight": "bold", "color": "#16a34a" if is_stat == "Стационарен" else "#dc2626"})
        ]),
    ]
    
    return fig, kpi_cards


@app.callback(
    Output("compare-graph", "figure"),
    Input("compare-options", "value")
)
def update_compare_graph(options):
    df_series, df_forecasts, _, _ = load_data()
    fig = go.Figure()
    
    key_series = [
        ("Инвестиции в основной капитал - всего", "#2563eb"),
        ("Инвестиции в основной капитал — привлеченные средства", "#f97316"),
        ("Инвестиции в основной капитал — собственные средства", "#10b981"),
        ("привлеченные средства — бюджетные средства", "#8b5cf6"),
        ("привлеченные средства — кредиты банков", "#ec4899")
    ]
    
    show_fc = options and "show_forecasts" in options
    
    for label, color in key_series:
        s_data = df_series[df_series["series_label"] == label].sort_values("period_order")
        if not s_data.empty:
            fig.add_trace(go.Scatter(
                x=s_data["period"],
                y=s_data["value"],
                mode="lines+markers",
                name=label,
                line=dict(color=color, width=2.5),
                marker=dict(size=5)
            ))
            
            if show_fc and not df_forecasts.empty:
                s_fc = df_forecasts[df_forecasts["series_label"] == label].sort_values("step")
                if not s_fc.empty:
                    last_year = int(s_data["period"].iloc[-1]) if s_data["period"].iloc[-1].isdigit() else 2025
                    last_val = s_data["value"].iloc[-1]
                    fc_x = [str(last_year)] + [str(last_year + step) for step in s_fc["step"]]
                    fc_y = [last_val] + list(s_fc["value"])
                    fig.add_trace(go.Scatter(
                        x=fc_x,
                        y=fc_y,
                        mode="lines",
                        name=f"{label} (прогноз)",
                        line=dict(color=color, width=2, dash="dash"),
                        showlegend=False
                    ))
                    
    fig.update_layout(
        title="<b>Сравнение источников финансирования инвестиций в РФ (1995–2025 + Прогноз)</b>",
        title_font={"size": 17, "color": "#0f172a"},
        xaxis=dict(title="Год", gridcolor="#e2e8f0", showgrid=True),
        yaxis=dict(title="Млрд рублей", gridcolor="#e2e8f0", showgrid=True),
        plot_bgcolor="#ffffff",
        paper_bgcolor="#ffffff",
        hovermode="x unified",
        margin=dict(l=40, r=40, t=60, b=40),
        height=540,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="center", x=0.5)
    )
    return fig


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
