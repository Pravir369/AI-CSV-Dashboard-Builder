from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

from .csv_dashboard import create_dashboard_job, resolve_job_file

app = FastAPI(title="AI CSV Dashboard Builder")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/health")
def health():
    return {"status": "ok", "product": "AI CSV Dashboard Builder"}


@app.post("/api/dashboard-builder/upload")
async def upload_csv(file: UploadFile = File(...)):
    if not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Please upload a .csv file.")
    try:
        out = await create_dashboard_job(file)
        job_id = out["job_id"]
        out["download_url"] = f"/api/dashboard-builder/download/{job_id}"
        out["preview_url"] = f"/api/dashboard-builder/preview/{job_id}"
        return out
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Dashboard generation failed: {exc}") from exc


@app.get("/api/dashboard-builder/download/{job_id}")
def download_pack(job_id: str):
    try:
        path = resolve_job_file(job_id, "dashboard_pack.zip")
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Dashboard pack not found")
    return FileResponse(path=path, media_type="application/zip", filename=f"dashboard-pack-{job_id}.zip")


@app.get("/api/dashboard-builder/preview/{job_id}")
def preview_dashboard(job_id: str):
    try:
        path = resolve_job_file(job_id, "dashboard.html")
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Dashboard preview not found")
    # Return inline HTML so iframe preview renders directly.
    return FileResponse(path=path, media_type="text/html")
