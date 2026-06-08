"""Helpers copied/adapted from the databricks/app-templates → agent-langgraph
template (agent_server/utils.py).

The key piece for this migration is ``get_user_workspace_client()``: it builds a
``WorkspaceClient`` from the end user's forwarded OAuth token
(``x-forwarded-access-token``) so the agent's tools run with the REQUESTING
USER's identity (on-behalf-of-user / OBO), not the app's service principal.
``process_agent_astream_events`` reproduces the source agent's dual stream-mode
behavior (token deltas + per-node updates) on top of an async LangGraph stream.
"""
import json
import logging
from typing import Any, AsyncGenerator, AsyncIterator, Optional

from databricks.sdk import WorkspaceClient
# langchain_core.messages works across langchain 0.3.x/1.x (the template's
# `langchain.messages` only exists in langchain 1.x); use the stable path so it
# matches the agent's pinned stack.
from langchain_core.messages import AIMessageChunk, ToolMessage
from mlflow.genai.agent_server import get_request_headers
from mlflow.types.responses import (
    ResponsesAgentRequest,
    ResponsesAgentStreamEvent,
    create_text_delta,
    output_to_responses_items_stream,
)


def get_session_id(request: ResponsesAgentRequest) -> str | None:
    if request.context and request.context.conversation_id:
        return request.context.conversation_id
    if request.custom_inputs and isinstance(request.custom_inputs, dict):
        return request.custom_inputs.get("session_id")
    return None


def get_user_workspace_client() -> WorkspaceClient:
    """Build a WorkspaceClient for the REQUESTING USER (on-behalf-of-user auth).

    Two delivery paths:
      1. Direct user -> app: Databricks Apps inject the user's downscoped OAuth
         token as the ``x-forwarded-access-token`` header.
      2. App -> app (our frontend AppKit calling this backend): the platform does
         NOT inject ``x-forwarded-access-token`` for a relayed call, and it
         strips reserved ``x-forwarded-*``/``Authorization`` headers — so the
         frontend relays the user's token on a CUSTOM header
         (``x-remessa-user-token``), which the proxy forwards untouched, and we
         build the client from it directly. The relayed token must carry scopes
         that are a superset of this app's user_api_scopes (the frontend mirrors
         them). Trust note: only the app SP can reach this endpoint, so the
         custom header is trusted from the frontend.

    MUST be called INSIDE the request handler, never at import/startup, because
    the token only exists per-request.
    """
    raw = get_request_headers() or {}
    headers = {str(k).lower(): v for k, v in dict(raw).items()}
    token = headers.get("x-forwarded-access-token") or headers.get("x-remessa-user-token")
    return WorkspaceClient(token=token, auth_type="pat")


def get_databricks_host_from_env() -> Optional[str]:
    try:
        w = WorkspaceClient()
        return w.config.host
    except Exception as e:
        logging.exception(f"Error getting databricks host from env: {e}")
        return None


async def process_agent_astream_events(
    async_stream: AsyncIterator[Any],
) -> AsyncGenerator[ResponsesAgentStreamEvent, None]:
    """Process a LangGraph async stream (``stream_mode=["updates", "messages"]``)
    into Responses API stream events.

    Mirrors the source agent's dual-mode logic so the app still gets:
      - ``messages``: token-level ``AIMessageChunk`` deltas ->
        ``response.output_text.delta`` events (incremental answer rendering).
      - ``updates``: completed message/tool items per graph node ->
        ``response.output_item.done`` frames (tool-call timeline + the final
        recorded message that the non-streaming ``@invoke`` path collects).
    """
    async for event in async_stream:
        if event[0] == "updates":
            for node_data in event[1].values():
                if len(node_data.get("messages", [])) > 0:
                    for msg in node_data["messages"]:
                        if isinstance(msg, ToolMessage) and not isinstance(msg.content, str):
                            msg.content = json.dumps(msg.content)
                    for item in output_to_responses_items_stream(node_data["messages"]):
                        yield item
        elif event[0] == "messages":
            try:
                chunk = event[1][0]
                if isinstance(chunk, AIMessageChunk) and (content := chunk.content):
                    text = content if isinstance(content, str) else ""
                    if text:
                        yield ResponsesAgentStreamEvent(
                            **create_text_delta(delta=text, item_id=chunk.id)
                        )
            except Exception as e:
                logging.exception(f"Error processing agent stream event: {e}")
