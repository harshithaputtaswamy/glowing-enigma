from typing import Annotated

from fastapi import APIRouter, Depends, status

from app.api.dependencies import get_call_query_service, get_webhook_service
from app.api.schemas import (
    CallStateResponse,
    HealthResponse,
    WebhookAcceptedResponse,
    WebhookEventRequest,
)
from app.services.call_query_service import CallQueryService
from app.services.webhook_service import WebhookService

router = APIRouter()


@router.post(
    "/webhooks/calls",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=WebhookAcceptedResponse,
    tags=["Webhooks"],
)
async def ingest_call_webhook(
    payload: WebhookEventRequest,
    service: Annotated[WebhookService, Depends(get_webhook_service)],
) -> WebhookAcceptedResponse:
    """Validate and enqueue a telephony call status webhook event."""
    stream_id = await service.ingest_event(payload.to_domain())
    return WebhookAcceptedResponse(
        accepted=True,
        event_id=payload.event_id,
        call_id=payload.call_id,
        stream_id=stream_id,
    )


@router.get(
    "/calls/{call_id}",
    status_code=status.HTTP_200_OK,
    response_model=CallStateResponse,
    tags=["Calls"],
)
async def get_call_state(
    call_id: str,
    service: Annotated[CallQueryService, Depends(get_call_query_service)],
) -> CallStateResponse:
    """Fetch the current projected state of a call by call_id."""
    state = await service.get_call(call_id)
    return CallStateResponse.from_domain(state)


@router.get(
    "/health",
    status_code=status.HTTP_200_OK,
    response_model=HealthResponse,
    tags=["Health"],
)
async def health_check(
    service: Annotated[CallQueryService, Depends(get_call_query_service)],
) -> HealthResponse:
    """Verify PostgreSQL and Redis Streams connectivity."""
    await service.check_health()
    return HealthResponse()
