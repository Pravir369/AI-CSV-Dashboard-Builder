import io
import json
import uuid
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import requests
from fastapi import UploadFile

BASE_DIR = Path(__file__).resolve().parents[2]
JOBS_DIR = BASE_DIR / "data" / "dashboard_jobs"
JOBS_DIR.mkdir(parents=True, exist_ok=True)
OLLAMA_URL = "http://localhost:11434/api/generate"
OLLAMA_MODEL = "qwen2.5:3b"


def _safe_filename(name: str) -> str:
    keep = "".join(ch for ch in name if ch.isalnum() or ch in ("-", "_", "."))
    return keep or "dataset.csv"


def _read_csv_best_effort(raw: bytes) -> pd.DataFrame:
    attempts = [
        ("utf-8", ","),
        ("utf-8-sig", ","),
        ("cp1252", ","),
        ("latin-1", ","),
        ("utf-8", ";"),
        ("utf-8-sig", ";"),
        ("cp1252", ";"),
        ("latin-1", ";"),
    ]
    errors: List[str] = []
    for encoding, sep in attempts:
        try:
            return pd.read_csv(io.BytesIO(raw), encoding=encoding, sep=sep)
        except Exception as exc:
            errors.append(f"{encoding}/{sep}: {exc}")

    # Final permissive fallback for badly encoded files.
    try:
        text = raw.decode("latin-1", errors="replace")
        return pd.read_csv(io.StringIO(text))
    except Exception as exc:
        errors.append(f"latin-1-replace: {exc}")
        raise ValueError(f"Could not parse CSV. Tried multiple encodings and separators. Last errors: {' | '.join(errors[:4])}") from exc


def _detect_date_col(df: pd.DataFrame) -> Optional[str]:
    for col in df.columns:
        sample = df[col].astype(str).head(200)
        parsed = pd.to_datetime(sample, errors="coerce")
        valid_ratio = parsed.notna().mean()
        if valid_ratio >= 0.7:
            return col
    return None


def _intent_label_from_columns(columns: List[str]) -> str:
    intent_keywords = {
        "sales": ["sales", "revenue", "order", "invoice", "customer", "sku", "qty", "quantity", "product", "gmv"],
        "marketing": ["campaign", "click", "impression", "ctr", "cpc", "cpm", "lead", "funnel", "traffic", "ad"],
        "finance": ["expense", "cost", "profit", "margin", "payment", "cash", "ar", "ap", "balance"],
        "operations": ["inventory", "stock", "shipment", "delivery", "fulfillment", "sla", "turnaround", "ticket"],
    }
    scores = {k: 0 for k in intent_keywords}
    col_text = " ".join(columns).lower()
    for intent, words in intent_keywords.items():
        for word in words:
            if word in col_text:
                scores[intent] += 1
    winner = max(scores, key=lambda k: scores[k])
    return winner if scores[winner] > 0 else "general_business"


def _infer_intent_with_ai(columns: List[str], sample_rows: List[Dict[str, Any]], fallback_intent: str) -> Dict[str, Any]:
    prompt = (
        "You are a dashboard strategist for small businesses.\n"
        "Infer dataset intent and prioritize metrics for executive dashboarding.\n"
        "Respond in strict JSON with keys: intent, title, objective, important_metric_hints (array), audience.\n\n"
        f"Columns: {json.dumps(columns)}\n"
        f"Sample rows: {json.dumps(sample_rows, default=str)}\n"
    )
    try:
        response = requests.post(
            OLLAMA_URL,
            json={"model": OLLAMA_MODEL, "prompt": prompt, "stream": False, "options": {"temperature": 0.1, "num_predict": 220}},
            timeout=12,
        )
        response.raise_for_status()
        text = response.json().get("response", "")
        s = text.find("{")
        e = text.rfind("}")
        if s != -1 and e != -1 and e > s:
            parsed = json.loads(text[s : e + 1])
            if isinstance(parsed, dict):
                return {
                    "intent": str(parsed.get("intent") or fallback_intent),
                    "title": str(parsed.get("title") or "AI Business Dashboard"),
                    "objective": str(parsed.get("objective") or "Track the most meaningful metrics and trends."),
                    "important_metric_hints": [str(x).lower() for x in parsed.get("important_metric_hints", []) if str(x).strip()],
                    "audience": str(parsed.get("audience") or "Small business owner"),
                }
    except Exception:
        pass
    return {
        "intent": fallback_intent,
        "title": f"{fallback_intent.replace('_', ' ').title()} Dashboard",
        "objective": "Monitor key business health, growth, and operational risks.",
        "important_metric_hints": [],
        "audience": "Small business owner",
    }


def _score_numeric_metrics(
    df: pd.DataFrame,
    numeric_cols: List[str],
    intent: str,
    ai_hints: List[str],
) -> List[str]:
    intent_pref = {
        "sales": ["revenue", "sales", "orders", "profit", "customers", "quantity"],
        "marketing": ["leads", "clicks", "impressions", "ctr", "conversion", "spend"],
        "finance": ["profit", "margin", "cost", "expense", "cash", "balance", "revenue"],
        "operations": ["inventory", "tickets", "delivery", "fulfillment", "turnaround", "cost"],
        "general_business": ["revenue", "sales", "profit", "orders", "cost", "expense", "customers"],
    }
    pref = intent_pref.get(intent, intent_pref["general_business"])
    scored: List[tuple[str, float]] = []
    for col in numeric_cols:
        s = pd.to_numeric(df[col], errors="coerce")
        non_null = float(s.notna().mean())
        if non_null < 0.35:
            continue
        mean = float(s.mean() or 0.0)
        std = float(s.std() or 0.0)
        cv = abs(std / mean) if abs(mean) > 1e-9 else 0.0
        uniqueness = min(1.0, float(s.nunique(dropna=True)) / max(1.0, len(s)))
        name = col.lower()
        keyword_boost = 0.0
        for idx, key in enumerate(pref):
            if key in name:
                keyword_boost += max(0.1, 1.1 - idx * 0.08)
        if any(h in name for h in ai_hints):
            keyword_boost += 0.9
        score = (non_null * 1.2) + min(1.2, cv) + (uniqueness * 0.5) + keyword_boost
        scored.append((col, score))
    scored.sort(key=lambda x: x[1], reverse=True)
    ranked = [c for c, _ in scored]
    return ranked[:3] if ranked else numeric_cols[:1]


def _choose_segment_col(df: pd.DataFrame, category_cols: List[str]) -> Optional[str]:
    if not category_cols:
        return None
    pref_keys = ["region", "location", "state", "city", "category", "channel", "source", "product", "customer", "store"]
    scored: List[tuple[str, float]] = []
    for col in category_cols:
        non_null = float(df[col].notna().mean())
        cardinality = int(df[col].nunique(dropna=True))
        if cardinality < 2 or cardinality > 50:
            continue
        name = col.lower()
        bonus = 0.0
        for idx, key in enumerate(pref_keys):
            if key in name:
                bonus += max(0.1, 1.0 - idx * 0.08)
        score = non_null + bonus + (0.4 if 3 <= cardinality <= 20 else 0.0)
        scored.append((col, score))
    if not scored:
        return category_cols[0]
    scored.sort(key=lambda x: x[1], reverse=True)
    return scored[0][0]


def _trend_for_metric(df: pd.DataFrame, date_col: Optional[str], metric: str) -> pd.DataFrame:
    if date_col:
        trend_df = (
            df.groupby(df[date_col].dt.date, as_index=False)[metric]
            .sum()
            .rename(columns={date_col: "date", metric: "value"})
        )
        trend_df["date"] = trend_df["date"].astype(str)
        return trend_df
    return pd.DataFrame({"date": [f"row_{i+1}" for i in range(min(len(df), 200))], "value": df[metric].head(200).astype(float)})


def _anomalies_for_trend(metric_name: str, trend_df: pd.DataFrame) -> List[Dict[str, Any]]:
    values = trend_df["value"].astype(float).tolist()
    anomalies: List[Dict[str, Any]] = []
    if len(values) < 8:
        return anomalies
    mean = float(pd.Series(values[:-1]).mean())
    std = float(pd.Series(values[:-1]).std() or 1.0)
    latest = float(values[-1])
    z = (latest - mean) / (std if std > 1e-9 else 1.0)
    if abs(z) < 2.2:
        return anomalies
    anomalies.append(
        {
            "date": trend_df["date"].iloc[-1],
            "metric": metric_name,
            "z_score": round(z, 3),
            "severity": "high" if abs(z) >= 3.2 else "medium",
            "why": f"Latest {metric_name} moved {((latest - mean) / max(1.0, abs(mean))) * 100:.1f}% from baseline.",
        }
    )
    return anomalies


def _business_insights(
    primary_metric: str,
    primary_trend: pd.DataFrame,
    segment_df: pd.DataFrame,
    anomalies: List[Dict[str, Any]],
) -> List[str]:
    insights: List[str] = []
    values = primary_trend["value"].astype(float).tolist()
    if len(values) >= 2:
        growth = ((values[-1] - values[0]) / max(1.0, abs(values[0]))) * 100
        insights.append(f"{primary_metric} changed by {growth:.1f}% over the selected period.")
    if len(segment_df) > 0:
        top = segment_df.iloc[0]
        insights.append(f"Top segment is {top['segment']} with {float(top['value']):,.1f} {primary_metric}.")
    if anomalies:
        insights.append(f"{len(anomalies)} anomaly signal(s) detected; review recent spikes/drops before making decisions.")
    if not insights:
        insights.append("Stable data with no major outliers detected. Focus on segment-level optimization opportunities.")
    return insights[:4]


def _build_dashboard_html(payload: Dict[str, Any]) -> str:
    data_json = json.dumps(payload)
    return f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>AI Dashboard Pack</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <style>
    :root {{
      --bg: #081122;
      --card: #111f38;
      --line: #1f3357;
      --text: #eaf2ff;
      --muted: #9fb4d9;
      --c1: #38bdf8;
      --c2: #a78bfa;
      --c3: #34d399;
      --c4: #fbbf24;
      --c5: #fb7185;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: Inter, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      color: var(--text);
      background:
        radial-gradient(1200px 700px at 80% -10%, rgba(56,189,248,.15), transparent 65%),
        radial-gradient(800px 700px at -10% 110%, rgba(167,139,250,.18), transparent 65%),
        var(--bg);
    }}
    .wrap {{ max-width: 1200px; margin: 0 auto; padding: 22px; display: grid; gap: 14px; }}
    .top {{ display: flex; justify-content: space-between; gap: 12px; align-items: end; flex-wrap: wrap; }}
    .title {{ font-size: 28px; font-weight: 800; letter-spacing: -.02em; }}
    .sub {{ color: var(--muted); }}
    .controls {{
      display: flex; gap: 8px; align-items: center; flex-wrap: wrap;
      border: 1px solid var(--line); border-radius: 12px; padding: 10px; background: rgba(17,31,56,.75);
    }}
    select, button {{
      border-radius: 10px; border: 1px solid var(--line); background: #0d1930; color: var(--text); padding: 8px 10px;
    }}
    button {{ cursor: pointer; }}
    .chips {{ display: flex; gap: 8px; flex-wrap: wrap; }}
    .chip {{
      border: 1px solid var(--line); border-radius: 999px; padding: 6px 10px; background: rgba(17,31,56,.7); cursor: pointer;
    }}
    .grid4 {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 10px; }}
    .card {{
      border: 1px solid var(--line); border-radius: 14px; background: linear-gradient(180deg, rgba(17,31,56,.95), rgba(10,19,35,.9));
      padding: 12px;
    }}
    .kpi-label {{ color: var(--muted); font-size: 12px; }}
    .kpi-value {{ font-size: 24px; font-weight: 800; margin-top: 6px; }}
    .grid2 {{ display: grid; grid-template-columns: 1.3fr 1fr; gap: 10px; }}
    h3 {{ margin: 0 0 8px; font-size: 15px; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th, td {{ text-align: left; padding: 8px 6px; border-bottom: 1px solid var(--line); font-size: 13px; }}
    th {{ color: var(--muted); font-weight: 600; }}
    @media (max-width: 1020px) {{
      .grid4 {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
      .grid2 {{ grid-template-columns: 1fr; }}
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="top">
      <div>
        <div class="title">AI Dashboard Pack</div>
        <div class="sub">Generated from uploaded CSV with interactive filters, charts, and anomaly highlights.</div>
      </div>
      <div class="controls">
        <label>Filter segment:</label>
        <select id="segmentSelect"></select>
        <button id="resetBtn">Reset</button>
      </div>
    </div>

    <div class="chips" id="segmentChips"></div>

    <section class="card">
      <h3 id="intentTitle"></h3>
      <div class="sub" id="intentObjective"></div>
      <div class="sub" id="audienceTag" style="margin-top:6px;"></div>
    </section>

    <section class="grid4" id="kpis"></section>

    <section class="grid2">
      <div class="card">
        <h3>Trend</h3>
        <canvas id="trendChart" height="120"></canvas>
      </div>
      <div class="card">
        <h3>Segment Contribution</h3>
        <canvas id="segmentChart" height="120"></canvas>
      </div>
    </section>

    <section class="grid2">
      <div class="card">
        <h3>Metric Mix (Latest)</h3>
        <canvas id="mixChart" height="120"></canvas>
      </div>
      <div class="card">
        <h3>Business Insights</h3>
        <ul id="insightList"></ul>
      </div>
    </section>

    <section class="grid2">
      <div class="card">
        <h3>Anomalies</h3>
        <table>
          <thead><tr><th>Date</th><th>Metric</th><th>Z-score</th><th>Severity</th><th>Why</th></tr></thead>
          <tbody id="anomalyBody"></tbody>
        </table>
      </div>
      <div class="card">
        <h3>Top Segment Rows</h3>
        <table>
          <thead><tr><th>Segment</th><th>Value</th></tr></thead>
          <tbody id="segmentBody"></tbody>
        </table>
      </div>
    </section>
  </div>

  <script>
    const payload = {data_json};
    const segments = payload.segmentOptions || ["All"];
    let selectedSegment = "All";
    let trendChart;
    let segmentChart;
    let mixChart;

    function fmt(n) {{
      if (n === null || n === undefined || Number.isNaN(Number(n))) return "-";
      return new Intl.NumberFormat("en-US", {{ maximumFractionDigits: 2 }}).format(Number(n));
    }}

    function segmentRows() {{
      if (selectedSegment === "All") return payload.segmentRows || [];
      return (payload.segmentRows || []).filter((r) => r.segment === selectedSegment);
    }}

    function trendRows() {{
      if (selectedSegment === "All") return payload.trendRows || [];
      return (payload.trendBySegment || {{}})[selectedSegment] || [];
    }}

    function renderKPIs() {{
      const root = document.getElementById("kpis");
      const rows = trendRows();
      const latest = rows.length ? rows[rows.length - 1].value : 0;
      const total = rows.reduce((acc, r) => acc + Number(r.value || 0), 0);
      const avg = rows.length ? total / rows.length : 0;
      const growth = rows.length > 1 ? ((latest - Number(rows[0].value || 0)) / Math.max(1, Number(rows[0].value || 0))) * 100 : 0;
      const cards = [
        ["Rows", payload.totalRows],
        ["Latest Value", fmt(latest)],
        ["Average", fmt(avg)],
        ["Growth %", `${{fmt(growth)}}%`]
      ];
      root.innerHTML = cards.map(([k,v]) => `<div class="card"><div class="kpi-label">${{k}}</div><div class="kpi-value">${{v}}</div></div>`).join("");
    }}

    function renderTrendChart() {{
      const rows = trendRows();
      const labels = rows.map((r) => r.date);
      const values = rows.map((r) => Number(r.value || 0));
      if (trendChart) trendChart.destroy();
      trendChart = new Chart(document.getElementById("trendChart"), {{
        type: "line",
        data: {{
          labels,
          datasets: [{{
            label: payload.primaryMetric,
            data: values,
            borderColor: "#38bdf8",
            backgroundColor: "rgba(56,189,248,.18)",
            fill: true,
            tension: .28
          }}].concat((payload.secondaryMetricSeries || []).slice(0,1).map((series) => ({{
            label: series.metric,
            data: (series.rows || []).map((r) => Number(r.value || 0)),
            borderColor: "#a78bfa",
            backgroundColor: "rgba(167,139,250,.14)",
            fill: false,
            tension: .25
          }})))
        }},
        options: {{
          plugins: {{ legend: {{ labels: {{ color: "#eaf2ff" }} }} }},
          scales: {{
            x: {{ ticks: {{ color: "#9fb4d9" }}, grid: {{ color: "rgba(159,180,217,.12)" }} }},
            y: {{ ticks: {{ color: "#9fb4d9" }}, grid: {{ color: "rgba(159,180,217,.12)" }} }}
          }}
        }}
      }});
    }}

    function renderSegmentChart() {{
      const rows = selectedSegment === "All" ? (payload.segmentRows || []).slice(0, 10) : segmentRows();
      if (segmentChart) segmentChart.destroy();
      segmentChart = new Chart(document.getElementById("segmentChart"), {{
        type: "bar",
        data: {{
          labels: rows.map((r) => r.segment),
          datasets: [{{
            label: payload.primaryMetric,
            data: rows.map((r) => Number(r.value || 0)),
            backgroundColor: ["#38bdf8","#a78bfa","#34d399","#fbbf24","#fb7185","#60a5fa","#f472b6","#22d3ee","#4ade80","#f59e0b"]
          }}]
        }},
        options: {{
          plugins: {{ legend: {{ labels: {{ color: "#eaf2ff" }} }} }},
          scales: {{
            x: {{ ticks: {{ color: "#9fb4d9" }}, grid: {{ display: false }} }},
            y: {{ ticks: {{ color: "#9fb4d9" }}, grid: {{ color: "rgba(159,180,217,.12)" }} }}
          }}
        }}
      }});
    }}

    function renderMixChart() {{
      const mix = payload.metricMixLatest || [];
      if (mixChart) mixChart.destroy();
      mixChart = new Chart(document.getElementById("mixChart"), {{
        type: "doughnut",
        data: {{
          labels: mix.map((m) => m.metric),
          datasets: [{{
            data: mix.map((m) => Number(m.value || 0)),
            backgroundColor: ["#38bdf8","#a78bfa","#34d399","#fbbf24","#fb7185"]
          }}]
        }},
        options: {{
          plugins: {{ legend: {{ labels: {{ color: "#eaf2ff" }} }} }},
        }}
      }});
    }}

    function renderTables() {{
      const anomalyBody = document.getElementById("anomalyBody");
      const anomalies = (payload.anomalies || []).slice(0, 25);
      anomalyBody.innerHTML = anomalies.map((a) =>
        `<tr><td>${{a.date}}</td><td>${{a.metric}}</td><td>${{fmt(a.z_score)}}</td><td>${{a.severity}}</td><td>${{a.why}}</td></tr>`
      ).join("") || `<tr><td colspan="5">No anomalies detected.</td></tr>`;

      const segmentBody = document.getElementById("segmentBody");
      const seg = segmentRows().slice(0, 20);
      segmentBody.innerHTML = seg.map((r) =>
        `<tr><td>${{r.segment}}</td><td>${{fmt(r.value)}}</td></tr>`
      ).join("") || `<tr><td colspan="2">No segment rows.</td></tr>`;
    }}

    function renderIntentAndInsights() {{
      document.getElementById("intentTitle").textContent = payload.intentTitle || "Business Dashboard";
      document.getElementById("intentObjective").textContent = payload.intentObjective || "";
      document.getElementById("audienceTag").textContent = `Audience: ${{payload.audience || "Business Owner"}}`;
      const list = document.getElementById("insightList");
      const insights = payload.insights || [];
      list.innerHTML = insights.map((ins) => `<li>${{ins}}</li>`).join("") || "<li>No insights generated.</li>";
    }}

    function rerender() {{
      renderIntentAndInsights();
      renderKPIs();
      renderTrendChart();
      renderSegmentChart();
      renderMixChart();
      renderTables();
    }}

    function mountFilters() {{
      const select = document.getElementById("segmentSelect");
      select.innerHTML = segments.map((s) => `<option value="${{s}}">${{s}}</option>`).join("");
      select.value = selectedSegment;
      select.addEventListener("change", (e) => {{
        selectedSegment = e.target.value;
        rerender();
      }});
      document.getElementById("resetBtn").addEventListener("click", () => {{
        selectedSegment = "All";
        select.value = selectedSegment;
        rerender();
      }});
      document.getElementById("segmentChips").innerHTML = segments.slice(0, 10).map((s) =>
        `<button class="chip" data-seg="${{s}}">${{s}}</button>`
      ).join("");
      document.querySelectorAll(".chip").forEach((el) => {{
        el.addEventListener("click", () => {{
          selectedSegment = el.getAttribute("data-seg");
          select.value = selectedSegment;
          rerender();
        }});
      }});
    }}

    mountFilters();
    rerender();
  </script>
</body>
</html>
"""


async def create_dashboard_job(upload: UploadFile) -> Dict[str, Any]:
    name = _safe_filename(upload.filename or "dataset.csv")
    raw = await upload.read()
    if not raw:
        raise ValueError("Uploaded CSV is empty.")

    try:
        df = _read_csv_best_effort(raw)
    except Exception as exc:
        raise ValueError(f"Could not parse CSV: {exc}") from exc

    if df.empty or len(df.columns) < 2:
        raise ValueError("CSV must contain at least 2 columns and 1 data row.")

    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].astype(str).str.strip()

    numeric_cols = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    date_col = _detect_date_col(df)
    if date_col:
        df[date_col] = pd.to_datetime(df[date_col], errors="coerce")
        df = df[df[date_col].notna()].copy()

    if not numeric_cols:
        # Coerce possible numeric strings
        for c in df.columns:
            if c == date_col:
                continue
            coerced = pd.to_numeric(df[c], errors="coerce")
            if coerced.notna().mean() > 0.75:
                df[c] = coerced
        numeric_cols = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]

    if not numeric_cols:
        raise ValueError("No numeric metric columns detected. Include at least one numeric column.")

    category_cols = [c for c in df.columns if c != date_col and c not in numeric_cols]
    category_cols = [c for c in category_cols if 1 < df[c].nunique(dropna=True) <= 40]

    fallback_intent = _intent_label_from_columns([str(c) for c in df.columns])
    ai_intent = _infer_intent_with_ai([str(c) for c in df.columns], df.head(5).to_dict(orient="records"), fallback_intent)
    intent = ai_intent["intent"].lower().strip().replace(" ", "_")
    ranked_metrics = _score_numeric_metrics(df, numeric_cols, intent, ai_intent.get("important_metric_hints", []))
    primary_metric = ranked_metrics[0]
    secondary_metrics = ranked_metrics[1:3]
    segment_col = _choose_segment_col(df, category_cols)

    trend_df = _trend_for_metric(df, date_col, primary_metric)
    secondary_series = [{"metric": metric, "rows": _trend_for_metric(df, date_col, metric).to_dict(orient="records")} for metric in secondary_metrics]

    if segment_col:
        segment_df = (
            df.groupby(segment_col, as_index=False)[primary_metric]
            .sum()
            .rename(columns={segment_col: "segment", primary_metric: "value"})
            .sort_values("value", ascending=False)
        )
    else:
        segment_df = pd.DataFrame({"segment": ["All Data"], "value": [float(pd.to_numeric(df[primary_metric], errors="coerce").sum())]})

    # Trend by segment for interactive filters
    trend_by_segment: Dict[str, List[Dict[str, Any]]] = {}
    segment_options = ["All"]
    if segment_col and date_col:
        top_segments = segment_df["segment"].head(8).astype(str).tolist()
        segment_options.extend(top_segments)
        for seg in top_segments:
            part = df[df[segment_col].astype(str) == seg]
            seg_trend = (
                part.groupby(part[date_col].dt.date, as_index=False)[primary_metric]
                .sum()
                .rename(columns={date_col: "date", primary_metric: "value"})
            )
            seg_trend["date"] = seg_trend["date"].astype(str)
            trend_by_segment[seg] = seg_trend.to_dict(orient="records")
    elif segment_col:
        segment_options.extend(segment_df["segment"].head(8).astype(str).tolist())

    anomalies: List[Dict[str, Any]] = _anomalies_for_trend(primary_metric, trend_df)
    for metric in secondary_metrics:
        anomalies.extend(_anomalies_for_trend(metric, _trend_for_metric(df, date_col, metric)))

    kpis = pd.DataFrame(
        [
            {"kpi": "total_rows", "value": int(len(df))},
            {"kpi": "intent", "value": intent},
            {"kpi": "primary_metric", "value": primary_metric},
            {"kpi": "latest_value", "value": float(trend_df['value'].iloc[-1]) if len(trend_df) else 0.0},
            {"kpi": "mean_value", "value": float(trend_df['value'].mean()) if len(trend_df) else 0.0},
        ]
    )
    insights = _business_insights(primary_metric, trend_df, segment_df, anomalies)
    metric_mix_latest = []
    for metric in ranked_metrics[:4]:
        metric_trend = _trend_for_metric(df, date_col, metric)
        latest_value = float(metric_trend["value"].iloc[-1]) if len(metric_trend) else 0.0
        metric_mix_latest.append({"metric": metric, "value": latest_value})

    metric_trends_df = pd.DataFrame()
    if date_col:
        metric_trends_df = df.groupby(df[date_col].dt.date, as_index=False)[ranked_metrics[:3]].sum()
        metric_trends_df = metric_trends_df.rename(columns={date_col: "date"})
        metric_trends_df["date"] = metric_trends_df["date"].astype(str)
    else:
        metric_trends_df = df[ranked_metrics[:3]].head(200).copy()
        metric_trends_df.insert(0, "date", [f"row_{i+1}" for i in range(len(metric_trends_df))])

    job_id = uuid.uuid4().hex[:12]
    job_dir = JOBS_DIR / job_id
    job_dir.mkdir(parents=True, exist_ok=True)

    (job_dir / "uploaded_source.csv").write_bytes(raw)
    df.to_csv(job_dir / "cleaned_data.csv", index=False)
    trend_df.to_csv(job_dir / "time_series.csv", index=False)
    metric_trends_df.to_csv(job_dir / "metric_trends.csv", index=False)
    segment_df.to_csv(job_dir / "segment_breakdown.csv", index=False)
    pd.DataFrame(anomalies).to_csv(job_dir / "anomalies.csv", index=False)
    kpis.to_csv(job_dir / "kpi_summary.csv", index=False)
    pd.DataFrame([{"intent": intent, "title": ai_intent["title"], "objective": ai_intent["objective"], "audience": ai_intent["audience"]}]).to_csv(
        job_dir / "intent_summary.csv", index=False
    )
    pd.DataFrame([{"insight": line} for line in insights]).to_csv(job_dir / "insights.csv", index=False)
    pd.DataFrame(
        [
            {"chart": "primary_trend_line", "source_csv": "time_series.csv", "excel_visual": "Line chart"},
            {"chart": "multi_metric_trends", "source_csv": "metric_trends.csv", "excel_visual": "Multi-series line chart"},
            {"chart": "segment_breakdown", "source_csv": "segment_breakdown.csv", "excel_visual": "Clustered bar chart"},
            {"chart": "metric_mix", "source_csv": "kpi_summary.csv", "excel_visual": "Donut chart"},
            {"chart": "anomalies", "source_csv": "anomalies.csv", "excel_visual": "Conditional format table"},
        ]
    ).to_csv(job_dir / "chart_instructions.csv", index=False)

    html_payload = {
        "intent": intent,
        "intentTitle": ai_intent["title"],
        "intentObjective": ai_intent["objective"],
        "audience": ai_intent["audience"],
        "primaryMetric": primary_metric,
        "totalRows": int(len(df)),
        "trendRows": trend_df.to_dict(orient="records"),
        "secondaryMetricSeries": secondary_series,
        "segmentRows": segment_df.head(30).to_dict(orient="records"),
        "trendBySegment": trend_by_segment,
        "segmentOptions": segment_options,
        "metricMixLatest": metric_mix_latest,
        "insights": insights,
        "anomalies": anomalies,
    }
    (job_dir / "dashboard.html").write_text(_build_dashboard_html(html_payload), encoding="utf-8")

    zip_path = job_dir / "dashboard_pack.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
        for file_name in [
            "dashboard.html",
            "cleaned_data.csv",
            "kpi_summary.csv",
            "time_series.csv",
            "metric_trends.csv",
            "segment_breakdown.csv",
            "anomalies.csv",
            "intent_summary.csv",
            "insights.csv",
            "chart_instructions.csv",
        ]:
            zipf.write(job_dir / file_name, arcname=file_name)

    return {
        "job_id": job_id,
        "uploaded_file": name,
        "primary_metric": primary_metric,
        "intent": intent,
        "intent_title": ai_intent["title"],
        "intent_objective": ai_intent["objective"],
        "audience": ai_intent["audience"],
        "selected_metrics": ranked_metrics[:3],
        "date_column": date_col,
        "segment_column": segment_col,
        "numeric_columns": numeric_cols,
        "category_columns": category_cols,
        "rows": int(len(df)),
        "files": [
            "dashboard.html",
            "cleaned_data.csv",
            "kpi_summary.csv",
            "time_series.csv",
            "metric_trends.csv",
            "segment_breakdown.csv",
            "anomalies.csv",
            "intent_summary.csv",
            "insights.csv",
            "chart_instructions.csv",
            "dashboard_pack.zip",
        ],
    }


def resolve_job_file(job_id: str, file_name: str) -> Path:
    if not job_id or "/" in job_id or ".." in job_id:
        raise FileNotFoundError("Invalid job id")
    safe_name = _safe_filename(file_name)
    path = JOBS_DIR / job_id / safe_name
    if not path.exists():
        raise FileNotFoundError("File not found")
    return path
