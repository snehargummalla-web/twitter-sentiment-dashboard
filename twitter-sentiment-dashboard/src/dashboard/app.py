"""
app.py — Plotly Dash real-time sentiment dashboard
Reads from Redis every 5 seconds, renders 4 panels.
Run: python src/dashboard/app.py  →  http://localhost:8050
"""
import json
import redis
import plotly.graph_objects as go
from dash import Dash, dcc, html, Input, Output, callback

REDIS = redis.Redis(host="localhost", port=6379, decode_responses=True)
app   = Dash(__name__, title="Live Sentiment Dashboard")

app.layout = html.Div([
    html.H1("Real-Time Sentiment Dashboard", style={"textAlign":"center","fontFamily":"monospace"}),
    dcc.Interval(id="refresh", interval=5000, n_intervals=0),
    html.Div(id="stats-bar",   style={"display":"flex","gap":"1rem","justifyContent":"center","margin":"1rem 0"}),
    html.Div([
        dcc.Graph(id="donut-chart",  style={"flex":"1"}),
        dcc.Graph(id="trend-chart",  style={"flex":"2"}),
    ], style={"display":"flex","gap":"1rem"}),
    dcc.Graph(id="hashtag-chart"),
    html.Div(id="tweet-feed"),
])

@callback(
    Output("stats-bar","children"),
    Output("donut-chart","figure"),
    Output("trend-chart","figure"),
    Output("hashtag-chart","figure"),
    Output("tweet-feed","children"),
    Input("refresh","n_intervals"),
)
def update(_):
    raw = REDIS.get("dashboard:latest")
    if not raw:
        empty = go.Figure()
        return [], empty, empty, empty, []
    d = json.loads(raw)

    stats = [
        html.Div([html.H2(str(d["total"])),         html.P("tweets/window")],                           style={"textAlign":"center"}),
        html.Div([html.H2(f"{d['positive_pct']}%"), html.P("positive", style={"color":"green"})],       style={"textAlign":"center"}),
        html.Div([html.H2(f"{100-d['positive_pct']:.1f}%"), html.P("negative", style={"color":"red"})], style={"textAlign":"center"}),
    ]

    donut = go.Figure(go.Pie(labels=["Positive","Negative"],
        values=[d["positive"],d["negative"]], hole=0.5,
        marker_colors=["#2ecc71","#e74c3c"]))
    donut.update_layout(title="Sentiment Split", margin=dict(t=40,b=0))

    history = [json.loads(h) for h in reversed(REDIS.lrange("dashboard:history",0,359))]
    trend = go.Figure(go.Scatter(
        x=[h["timestamp"] for h in history],
        y=[h["positive_pct"] for h in history],
        mode="lines", line={"color":"#3498db","width":2}))
    trend.update_layout(title="Positive % — 30 min", yaxis={"range":[0,100]}, margin=dict(t=40,b=0))

    tags = d.get("top_hashtags",[])
    hbar = go.Figure(go.Bar(x=[t[1] for t in tags], y=[f"#{t[0]}" for t in tags],
        orientation="h", marker_color="#9b59b6"))
    hbar.update_layout(title="Top Hashtags", margin=dict(t=40))

    feed = []
    for t in d.get("top_positive",[])[:3]:
        feed.append(html.Div(f"+ {t['text'][:120]}", style={"padding":"4px","color":"green"}))
    for t in d.get("top_negative",[])[:3]:
        feed.append(html.Div(f"- {t['text'][:120]}", style={"padding":"4px","color":"red"}))

    return stats, donut, trend, hbar, feed

if __name__ == "__main__":
    app.run(debug=False, host="0.0.0.0", port=8050)
