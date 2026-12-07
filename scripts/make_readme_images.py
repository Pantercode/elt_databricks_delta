"""Gera as imagens do README a partir das tabelas gold, consultadas via SQL Statement API.

Uso:
    python scripts/make_readme_images.py --warehouse-id <id> [--catalog bikes_lakehouse]
    (requer `databricks` no PATH, ou DATABRICKS_CLI_PATH)
"""
import argparse
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs" / "img"
INK, MUTED, GRID = "#1f2937", "#6b7280", "#e5e7eb"
BLUE, ORANGE, RED, GRAY = "#2563eb", "#ea580c", "#dc2626", "#9ca3af"


def cli(*args: str) -> dict:
    exe = os.environ.get("DATABRICKS_CLI_PATH", "databricks")
    out = subprocess.run([exe, *args], check=True, capture_output=True, text=True, encoding="utf-8").stdout
    return json.loads(out)


def sql(warehouse: str, statement: str) -> pd.DataFrame:
    body = {"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"}
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(body, f)
    r = cli("api", "post", "/api/2.0/sql/statements", "--json", f"@{f.name}")
    os.unlink(f.name)
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = cli("api", "get", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(r["status"].get("error", r["status"]))
    cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
    df = pd.DataFrame(r["result"].get("data_array", []), columns=cols)
    for c in df.columns:
        converted = pd.to_numeric(df[c], errors="coerce")
        if converted.notna().sum() == df[c].notna().sum():
            df[c] = converted
    return df


def style(ax, title: str, subtitle: str = "") -> None:
    ax.set_title(title, loc="left", fontsize=13, color=INK, fontweight="bold", pad=22 if subtitle else 10)
    if subtitle:
        ax.text(0, 1.02, subtitle, transform=ax.transAxes, fontsize=9.5, color=MUTED)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9)
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)


def save(fig, name: str) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / name, dpi=160, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("ok", OUT / name)


def daily(wh: str, cat: str) -> None:
    df = sql(wh, f"SELECT date, rides, precip_mm FROM {cat}.gold.daily_kpis ORDER BY date")
    df["date"] = pd.to_datetime(df["date"])
    rainy = df["precip_mm"] >= 5
    fig, ax = plt.subplots(figsize=(11, 4))
    ax.bar(df["date"], df["rides"], color=[BLUE if not r else ORANGE for r in rainy], width=0.8)
    style(ax, "Viagens por dia, Citi Bike NYC", "Laranja: dias com 5 mm ou mais de chuva (Open-Meteo)")
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1000:.0f} mil"))
    save(fig, "daily_rides_rain.png")


def hourly_profile(wh: str, cat: str) -> None:
    df = sql(wh, f"""
        SELECT hour_of_day, is_weekend, avg(departures) AS dep
        FROM {cat}.ml.station_hour_features GROUP BY ALL ORDER BY hour_of_day""")
    fig, ax = plt.subplots(figsize=(9, 4))
    for wk, color, label in ((0, BLUE, "dia útil"), (1, ORANGE, "fim de semana")):
        d = df[df["is_weekend"] == wk]
        ax.plot(d["hour_of_day"], d["dep"], color=color, lw=2.2)
        ax.text(d["hour_of_day"].iloc[-1] + 0.3, d["dep"].iloc[-1], label, color=color, fontsize=9.5, va="center")
    style(ax, "Partidas médias por estação e hora", "Picos de deslocamento casa-trabalho em dias úteis; curva suave no fim de semana")
    ax.set_xticks(range(0, 24, 3))
    ax.set_xlabel("hora do dia", color=MUTED)
    save(fig, "hourly_profile.png")


def rebalancing_map(wh: str, cat: str) -> None:
    df = sql(wh, f"SELECT lat, lon, risk, abs(suggested_move) AS move FROM {cat}.gold.rebalancing_recommendations")
    fig, ax = plt.subplots(figsize=(7, 9))
    colors = {"OK": GRAY, "RISCO_VAZIA": RED, "RISCO_CHEIA": BLUE}
    labels = {"OK": "OK", "RISCO_VAZIA": "vai esvaziar", "RISCO_CHEIA": "vai lotar"}
    for risk in ("OK", "RISCO_CHEIA", "RISCO_VAZIA"):
        d = df[df["risk"] == risk]
        size = 6 if risk == "OK" else 12 + d["move"].astype(float) * 2.5
        ax.scatter(d["lon"], d["lat"], s=size, c=colors[risk], alpha=0.35 if risk == "OK" else 0.85, lw=0,
                   label=f"{labels[risk]} ({len(d)})")
    style(ax, "Rebalanceamento: próximas 3 horas", "Estado ao vivo (GBFS) + previsão dos modelos @champion")
    ax.grid(False)
    ax.set_xticks([])
    ax.set_yticks([])
    ax.set_aspect(1.32)
    ax.legend(frameon=False, loc="upper left", fontsize=9)
    save(fig, "rebalancing_map.png")


def metrics_chart(metrics: dict) -> None:
    labels = list(metrics)
    base = [metrics[k]["baseline"] for k in labels]
    model = [metrics[k]["model"] for k in labels]
    fig, ax = plt.subplots(figsize=(7, 3.6))
    x = range(len(labels))
    ax.bar([i - 0.18 for i in x], base, width=0.34, color=GRAY, label="baseline (perfil histórico)")
    ax.bar([i + 0.18 for i in x], model, width=0.34, color=BLUE, label="HistGradientBoosting Poisson")
    for i in x:
        ax.text(i - 0.18, base[i], f"{base[i]:.3f}", ha="center", va="bottom", fontsize=9, color=MUTED)
        ax.text(i + 0.18, model[i], f"{model[i]:.3f}", ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_xticks(list(x), [f"{k}\n(-{100 * (1 - metrics[k]['model'] / metrics[k]['baseline']):.0f}% MAE)" for k in labels])
    style(ax, "MAE no período de teste (bikes por estação-hora)", "Menor é melhor")
    ax.legend(frameon=False, fontsize=9, loc="upper right")
    save(fig, "model_vs_baseline.png")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--warehouse-id", required=True)
    p.add_argument("--catalog", default="bikes_lakehouse")
    p.add_argument("--metrics", help='JSON {"departures": {"baseline": x, "model": y}, ...}')
    a = p.parse_args()
    daily(a.warehouse_id, a.catalog)
    hourly_profile(a.warehouse_id, a.catalog)
    rebalancing_map(a.warehouse_id, a.catalog)
    if a.metrics:
        metrics_chart(json.loads(a.metrics))


if __name__ == "__main__":
    main()
