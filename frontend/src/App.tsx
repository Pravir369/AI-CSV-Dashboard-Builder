import { useMemo, useState } from "react";
import { buildDashboardFromCsv, downloadUrl, previewUrl, type DashboardBuildResult } from "./api";

export default function App() {
  const [file, setFile] = useState<File | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState<DashboardBuildResult | null>(null);

  const canBuild = !!file && !busy;

  const previewHref = useMemo(() => (result ? previewUrl(result.preview_url) : ""), [result]);
  const downloadHref = useMemo(() => (result ? downloadUrl(result.download_url) : ""), [result]);

  const onBuild = async () => {
    if (!file) return;
    setBusy(true);
    setError("");
    try {
      const out = await buildDashboardFromCsv(file);
      setResult(out);
    } catch (e: any) {
      setError(e.message || "Could not build dashboard.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="page">
      <main className="main">
        <header className="top">
          <div className="hero">
            <h1>AI CSV Dashboard Builder</h1>
            <p>Upload any CSV and get a colorful interactive dashboard with charts, filters, and an Excel-ready analytics pack.</p>
          </div>
        </header>

        <section className="card panel uploader">
          <div className="uploader-left">
            <h2>1) Upload your CSV</h2>
            <input
              type="file"
              accept=".csv,text/csv"
              onChange={(e) => setFile(e.target.files?.[0] || null)}
            />
            <div className="muted small">{file ? `Selected: ${file.name}` : "No file selected yet."}</div>
          </div>
          <div className="uploader-right">
            <h2>2) Generate dashboard pack</h2>
            <button className="btn btn-primary" disabled={!canBuild} onClick={onBuild}>
              {busy ? "Generating..." : "Build Dashboard"}
            </button>
            {error && <div className="flash error">{error}</div>}
          </div>
        </section>

        {result && (
          <>
            <section className="stats">
              <div className="card stat">
                <div className="label">Rows Processed</div>
                <div className="value">{result.rows}</div>
              </div>
              <div className="card stat">
                <div className="label">Detected Intent</div>
                <div className="value">{result.intent_title || result.intent || "General Business"}</div>
              </div>
              <div className="card stat">
                <div className="label">Primary Metric</div>
                <div className="value">{result.primary_metric}</div>
              </div>
              <div className="card stat">
                <div className="label">Date Column</div>
                <div className="value">{result.date_column || "None"}</div>
              </div>
            </section>

            <section className="card panel actions">
              <h2>3) Open and download</h2>
              <div className="actions-row">
                <a className="btn btn-primary" href={previewHref} target="_blank" rel="noreferrer">Open Interactive Dashboard</a>
                <a className="btn btn-secondary" href={downloadHref}>Download ZIP (HTML + CSV pack)</a>
              </div>
              <div className="muted small">
                Use `dashboard.html` for colorful charts/filters and the CSV files for Excel pivots/charts.
              </div>
              {result.intent_objective && <div className="muted small">Objective: {result.intent_objective}</div>}
              {result.audience && <div className="muted small">Audience: {result.audience}</div>}
            </section>

            <section className="grid">
              <div className="card panel">
                <h2>Detected Schema</h2>
                <div className="muted small">Selected dashboard metrics: {result.selected_metrics?.join(", ") || result.primary_metric}</div>
                <div className="muted small">Segment column: {result.segment_column || "None"}</div>
                <div className="muted small">Numeric columns: {result.numeric_columns.join(", ") || "none"}</div>
                <div className="muted small">Category columns: {result.category_columns.join(", ") || "none"}</div>
                <div className="muted small">Generated files: {result.files.join(", ")}</div>
              </div>
              <div className="card panel">
                <h2>Live Preview</h2>
                <iframe title="dashboard-preview" src={previewHref} className="preview-frame" />
              </div>
            </section>
          </>
        )}
      </main>
    </div>
  );
}
