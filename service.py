from sqlalchemy.orm import Session, aliased
from database import SessionLocal
from sqlalchemy import and_, or_
from typing import *
from loguru import logger
from fastapi import Request, UploadFile, HTTPException, status
from fastapi.responses import RedirectResponse, StreamingResponse
import models, schemas
import boto3
import jwt
from datetime import datetime, timezone, date, time
import requests
import math
import os
import json
import random
import asyncio
from pathlib import Path
from dotenv import load_dotenv
from agents import (
    Agent,
    Runner,
    RunConfig,
    ModelSettings,
    InputGuardrail,
    OutputGuardrail,
)
import agent_session_store as store
from resources import ResourceManager

import aio_pika
import uuid
from fastapi import WebSocket, WebSocketDisconnect
from ws_connection_manager import ws_connection_manager
from starlette.websockets import WebSocketState


load_dotenv()


def convert_to_datetime(date_string):
    if isinstance(date_string, datetime):
        return date_string
    if date_string is None:
        return datetime.now()
    if not date_string.strip():
        return datetime.now()
    if "T" in date_string:
        try:
            return datetime.fromisoformat(date_string.replace("Z", "+00:00"))
        except ValueError:
            date_part = date_string.split("T")[0]
            try:
                return datetime.strptime(date_part, "%Y-%m-%d")
            except ValueError:
                return datetime.now()
    else:
        # Try to determine format based on first segment
        parts = date_string.split("-")
        if len(parts[0]) == 4:
            # Likely YYYY-MM-DD format
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        # Try DD-MM-YYYY format
        try:
            return datetime.strptime(date_string, "%d-%m-%Y")
        except ValueError:
            return datetime.now()

        # Fallback: try YYYY-MM-DD if not already tried
        if len(parts[0]) != 4:
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        return datetime.now()


class SessionStoreAdapter:

    def load_session(self, session_id: str) -> dict:
        return store.load_session_memory(session_id)

    def save_session(self, session_id: str, data: dict) -> None:
        store.save_session_memory(session_id, data)


_memory_adapter = SessionStoreAdapter()


async def agent_create_session(body: str):
    """Start a new chat session."""
    meta = store.create_session(title=body, session_id=body)
    return meta


async def agent_get_history(session_id: str):
    """Return the human-readable message history for a session."""
    if not store.get_session(session_id):
        raise HTTPException(404, "Session not found")
    messages = store.get_chat_history(session_id)
    return {"session_id": session_id, "messages": messages}


async def _agent_generate_title(
    first_message: str, run_config: RunConfig, agent: Agent
) -> str:
    """Ask the LLM for a short 4-word session title from the first user message."""
    try:
        result = await asyncio.wait_for(
            Runner.run(
                agent,
                f"Give a 4-word title (no quotes, no punctuation) that summarises this message: {first_message[:300]}",
                run_config=run_config,
            ),
            timeout=15,
        )
        title = str(result.final_output).strip()[:60]
        return title if title else first_message[:40]
    except Exception:
        return first_message[:40]


async def post_users(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostUsers,
):
    email: str = raw_data.email
    password: str = raw_data.password
    phone: str = raw_data.phone
    created_at: str = convert_to_datetime(raw_data.created_at)

    record_to_be_added = {
        "email": email,
        "phone": phone,
        "password": password,
        "created_at": created_at,
    }
    new_users = models.Users(**record_to_be_added)
    db.add(new_users)
    db.commit()
    db.refresh(new_users)
    users_inserted_record = new_users.to_dict()

    # Job Create - push payload to queue (credentials from resource or env)
    import os
    import json
    import logging

    logger = logging.getLogger(__name__)
    try:

        _queue_env_prefix = "QUEUE_resource_queue_8ded41d307824869bf270c161c28d73e_"
        if os.getenv(_queue_env_prefix + "HOST"):
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Using queue credentials from env for resource_id='resource_queue_8ded41d307824869bf270c161c28d73e'"
            )
            mq_host = os.getenv(_queue_env_prefix + "HOST")
            mq_port = int(os.getenv(_queue_env_prefix + "PORT", "5672"))
            mq_username = os.getenv(_queue_env_prefix + "USERNAME", "guest")
            mq_password = os.getenv(_queue_env_prefix + "PASSWORD", "guest")
            mq_vhost = os.getenv(_queue_env_prefix + "VHOST", "/")
            mq_ssl = os.getenv(_queue_env_prefix + "SSL", "false").lower() == "true"
        else:
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Fetching queue credentials for resource_id='resource_queue_8ded41d307824869bf270c161c28d73e'"
            )
            mq_resource_info = resources.get_resource_by_alias(
                "resource_queue_8ded41d307824869bf270c161c28d73e"
            )
            mq_credentials = mq_resource_info["credentials"]
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Resource info: is_platform_provisioned={mq_resource_info.get('is_platform_provisioned')}"
            )
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Credentials keys present: {list(mq_credentials.keys()) if mq_credentials else 'NO_CREDENTIALS'}"
            )
            if not mq_credentials or not mq_credentials.get("host"):
                raise RuntimeError(
                    "Missing queue credentials for resource_id='resource_queue_8ded41d307824869bf270c161c28d73e'"
                )
            mq_host = mq_credentials["host"]
            mq_port = int(mq_credentials.get("port", 5672))
            mq_username = mq_credentials.get(
                "username", mq_credentials.get("user", "guest")
            )
            mq_password = mq_credentials.get("password", "guest")
            mq_vhost = mq_credentials.get("vhost", "/")
            mq_ssl = mq_credentials.get("ssl", False)
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Using credentials: host={mq_host}, port={mq_port}, username={mq_username}, vhost={mq_vhost}, ssl={mq_ssl}"
        )

        # Use amqps:// protocol for SSL connections
        mq_protocol = "amqps" if mq_ssl else "amqp"
        # Strip leading slash from vhost (CloudAMQP vhosts like '/pcrbjpql' should become 'pcrbjpql')
        import urllib.parse

        mq_vhost_clean = mq_vhost.lstrip("/") if mq_vhost else ""
        mq_vhost_encoded = urllib.parse.quote(mq_vhost_clean, safe="")
        mq_url = f"{mq_protocol}://{mq_username}:{mq_password}@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        mq_url_masked = (
            f"{mq_protocol}://{mq_username}:***@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        )
        logger.info(f"[JOB_QUEUE_RUNTIME] Connecting to: {mq_url_masked}")
        import aio_pika
        import ssl as ssl_module

        # Create SSL context for amqps:// connections
        if mq_ssl:
            ssl_context = ssl_module.create_default_context()
            # For production, you should verify certificates. For CloudAMQP and similar services, default context works.
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Using SSL/TLS connection with certificate verification"
            )
            mq_connection = await aio_pika.connect_robust(
                mq_url, ssl_context=ssl_context
            )
        else:
            mq_connection = await aio_pika.connect_robust(mq_url)
        async with mq_connection:
            mq_channel = await mq_connection.channel()
            mq_queue = await mq_channel.declare_queue(
                "queue_resource_queue_8ded41d307824869bf270c161c28d73e", durable=True
            )
            # Payload: built from payloadFields with correct types, or single form param (legacy)

            payload_value = {"email": email, "password": password, "phone": phone}

            await mq_channel.default_exchange.publish(
                aio_pika.Message(
                    json.dumps(payload_value).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="queue_resource_queue_8ded41d307824869bf270c161c28d73e",
            )
        test1 = {
            "success": True,
            "job_name": "test1234",
            "queue": "queue_resource_queue_8ded41d307824869bf270c161c28d73e",
        }
    except Exception as e:
        test1 = {
            "success": False,
            "error": str(e),
            "job_name": "test1234",
            "queue": "queue_resource_queue_8ded41d307824869bf270c161c28d73e",
        }

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"test1": test1, "users_inserted_record": users_inserted_record},
    }
    return res


async def websocket_ws_test(websocket: WebSocket):
    client_id = str(uuid.uuid4())

    _origin = websocket.headers.get("origin", "")
    if _origin not in ["http://localhost"]:
        await websocket.close(code=1008)
        return
    await ws_connection_manager.connect(websocket, client_id)
    try:
        # on_connect

        joiningmsg = "someone joined :" + " " + client_id

        await ws_connection_manager.broadcast(joiningmsg, send_method="send_text")
        # on_message
        while True:

            msgreturn = await ws_connection_manager.receive_text(client_id)

            msgrecievews = (
                "this is the message" + " " + msgreturn + " " + "by" + " " + client_id
            )

            await websocket.send_text("got your mesage brooo")

            await ws_connection_manager.broadcast(msgrecievews, send_method="send_text")
    except WebSocketDisconnect:
        pass
    finally:
        ws_connection_manager.disconnect(client_id)

    res = {}
    return res
