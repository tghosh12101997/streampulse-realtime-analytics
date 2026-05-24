from fastapi import APIRouter

from services.backend_api.app.db.clickhouse import get_client

router = APIRouter()


@router.get("/health")
def health():
    client = get_client()
    result = client.query("SELECT 1").result_rows[0][0]
    return {"status": "ok", "clickhouse": result == 1}
