from pydantic import BaseModel
from fastapi import APIRouter

from services.backend_api.app.services.privacy import register_deletion_request

router = APIRouter()


class DeletionRequest(BaseModel):
    user_id: str
    reason: str = "user_request"


@router.post("/gdpr/delete-user")
def delete_user(payload: DeletionRequest):
    result = register_deletion_request(payload.user_id, payload.reason)
    return {
        "status": "accepted",
        "message": "Deletion request registered. Downstream analytics models exclude this pseudonymized user.",
        **result,
    }
