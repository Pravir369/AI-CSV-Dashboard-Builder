const API = import.meta.env.VITE_API_URL || "";

export interface DashboardBuildResult {
  job_id: string;
  uploaded_file: string;
  intent?: string;
  intent_title?: string;
  intent_objective?: string;
  audience?: string;
  primary_metric: string;
  selected_metrics?: string[];
  date_column?: string | null;
  segment_column?: string | null;
  numeric_columns: string[];
  category_columns: string[];
  rows: number;
  files: string[];
  download_url: string;
  preview_url: string;
}

function withApi(path: string): string {
  if (!API) return path;
  return `${API}${path}`;
}

async function parseJsonOrThrow<T>(r: Response, fallback: string): Promise<T> {
  if (!r.ok) {
    let detail = fallback;
    try {
      const payload = await r.json();
      detail = payload?.detail || fallback;
    } catch {
      // no-op
    }
    throw new Error(detail);
  }
  return r.json();
}

export async function buildDashboardFromCsv(file: File): Promise<DashboardBuildResult> {
  const form = new FormData();
  form.append("file", file);
  const r = await fetch(withApi("/api/dashboard-builder/upload"), {
    method: "POST",
    body: form
  });
  return parseJsonOrThrow<DashboardBuildResult>(r, "Dashboard generation failed");
}

export function downloadUrl(path: string): string {
  return withApi(path);
}

export function previewUrl(path: string): string {
  return withApi(path);
}
