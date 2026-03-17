# AI CSV Dashboard Builder

An AI-powered B2B analytics tool that converts raw CSV files into executive-ready dashboards and Excel-ready analytics packs.

Built as a practical internal product concept for **Excelerate Analytics** to help small and mid-sized businesses turn operational data into decision-ready visuals in minutes.

---

## Product Overview

Most SMB teams live in spreadsheets but still need polished analytics for client reviews, sales meetings, and weekly operations.  
This platform solves that workflow end-to-end:

1. Upload any CSV export from business tools.
2. Infer the dataset intent (sales, marketing, finance, operations, etc.).
3. Select the most meaningful KPIs automatically.
4. Generate a colorful interactive dashboard with charts, filters, and anomaly callouts.
5. Export a complete analytics bundle for Excel and stakeholder sharing.

---

## Why This Project Stands Out

- **Real business utility**: designed for day-to-day B2B analytics delivery, not a toy demo.
- **Intent-aware analytics**: AI identifies what the dataset is about before choosing metrics.
- **Executive-friendly outputs**: visual dashboard + CSV pack + chart instructions.
- **Small-business focus**: highlights growth, segment contribution, risks, and trend shifts.
- **Portfolio strength**: productized full-stack app with thoughtful UX and data engineering logic.

---

## Core Features

- CSV upload with robust parsing (encoding and separator fallbacks)
- AI-assisted dataset intent inference
- Smart KPI prioritization based on intent + data signal quality
- Automated dashboard generation with:
  - KPI cards
  - trend charts
  - segment breakdowns
  - metric mix visual
  - anomaly table
  - interactive segment filters
- Exportable dashboard package:
  - `dashboard.html`
  - `cleaned_data.csv`
  - `kpi_summary.csv`
  - `time_series.csv`
  - `metric_trends.csv`
  - `segment_breakdown.csv`
  - `anomalies.csv`
  - `intent_summary.csv`
  - `insights.csv`
  - `chart_instructions.csv`
  - `dashboard_pack.zip`

---

## Architecture (High Level)

`CSV Upload -> Parsing & Profiling -> Intent Inference -> KPI Selection -> Dashboard + CSV Artifact Generation -> Preview + Download APIs`

---

## Tech Stack

- **Backend:** FastAPI, Pandas
- **Frontend:** React, TypeScript, Vite
- **Visualization:** Chart.js (rendered in generated dashboard HTML)
- **AI Layer:** Local model-assisted intent/metric guidance (Ollama-compatible)

---

## Run Locally

### Backend

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

### Frontend

```bash
cd frontend
npm install
npm run dev
```

Open the app at `http://localhost:5173` (or the next free Vite port).

---

## API Endpoints

- `GET /api/health`
- `POST /api/dashboard-builder/upload`
- `GET /api/dashboard-builder/preview/{job_id}`
- `GET /api/dashboard-builder/download/{job_id}`

---

## Demo Workflow

1. Upload a CSV.
2. Click **Build Dashboard**.
3. Open **Live Preview**.
4. Download **ZIP Pack** and open CSVs in Excel.

---

## Portfolio Context

This project demonstrates my ability to:

- translate ambiguous business reporting needs into productized software,
- blend AI reasoning with deterministic analytics logic,
- design clean, user-friendly interfaces for non-technical stakeholders,
- build full-stack systems that produce immediately usable business outputs.

