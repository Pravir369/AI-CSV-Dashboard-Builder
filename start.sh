#!/usr/bin/env bash
set -e

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
BACKEND_DIR="$ROOT_DIR/backend"
FRONTEND_DIR="$ROOT_DIR/frontend"

echo "Starting Agentic Data Engineer..."

cd "$BACKEND_DIR"
if [ ! -d ".venv" ]; then
  python3 -m venv .venv
fi
source .venv/bin/activate
pip install -r requirements.txt >/dev/null
python -m uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload &
BACK_PID=$!

cd "$FRONTEND_DIR"
npm install >/dev/null
npm run dev &
FRONT_PID=$!

echo "Backend:  http://localhost:8000"
echo "Frontend: http://localhost:5173"
echo ""
echo "Tip: run 'ollama serve' and pull qwen2.5:3b for best incident analysis."

trap "kill $BACK_PID $FRONT_PID 2>/dev/null; exit" INT TERM
wait
