"""Starlette ASGI controller for the Cloud Support Portal (``retcon-portal-controller``).

Exposes:
- ``GET /health`` (unauthenticated probe)
- ``/api/desk/*`` (authenticated via web proxy OIDC SA; supervisor routes also
  require ``X-Retcon-Portal-Role: supervisor``)
- ``/internal/work/{work_id}/*`` (authenticated via worker OIDC SA)
- ``POST /internal/reconcile`` (authenticated via scheduler OIDC SA)
- ``POST /internal/seed`` (authenticated via deployment-restricted seed caller
  allowlist; permitted while ``intake_enabled=false``; never exposed via desk proxy)

Dispatches newly created ``portal.TaskOutbox`` entries to Cloud Tasks (or a
no-op enqueuer when ``PORTAL_TASKS_QUEUE`` is unset) immediately after commit.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator, Collection, Sequence
from typing import Any, Protocol

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from retcon_demo.portal.auth import (
    ForbiddenCallerError,
    UnauthenticatedError,
    verify_caller,
)
from retcon_demo.portal.config import ControllerConfig
from retcon_demo.portal.store import OutboxItem, PortalError, PortalStore

logger = logging.getLogger("retcon_demo.portal.controller")


class TaskEnqueuer(Protocol):
    """Dispatches a single outbox work item to the worker execution queue."""

    def enqueue(self, item: OutboxItem) -> None: ...


class NoopTaskEnqueuer:
    """No-op enqueuer used for local runs or when ``PORTAL_TASKS_QUEUE`` is unset."""

    def __init__(self) -> None:
        self.enqueued: list[OutboxItem] = []

    def enqueue(self, item: OutboxItem) -> None:
        self.enqueued.append(item)


class CloudTasksEnqueuer:
    """Enqueues HTTP POST worker tasks to Google Cloud Tasks with OIDC authentication."""

    def __init__(
        self,
        *,
        queue_path: str,
        worker_url: str,
        service_account_email: str,
        client: Any = None,
    ) -> None:
        if not queue_path:
            raise ValueError("queue_path is required for CloudTasksEnqueuer")
        if not worker_url:
            raise ValueError("worker_url is required for CloudTasksEnqueuer")
        self.queue_path = queue_path.rstrip("/")
        self.worker_url = worker_url.rstrip("/")
        self.service_account_email = service_account_email.strip()
        if client is not None:
            self._client = client
        else:
            from google.cloud import tasks_v2

            self._client = tasks_v2.CloudTasksClient()

    def enqueue(self, item: OutboxItem) -> None:
        from google.api_core import exceptions as gcp_exceptions
        from google.cloud import tasks_v2
        from google.protobuf import timestamp_pb2

        body = json.dumps({"work_id": item.work_id}).encode("utf-8")
        http_request: dict[str, Any] = {
            "http_method": tasks_v2.HttpMethod.POST,
            "url": f"{self.worker_url}/tasks/execute",
            "headers": {"Content-Type": "application/json"},
            "body": body,
        }
        if self.service_account_email:
            http_request["oidc_token"] = {
                "service_account_email": self.service_account_email,
                "audience": self.worker_url,
            }
        task: dict[str, Any] = {
            "name": f"{self.queue_path}/tasks/{item.task_name}",
            "http_request": http_request,
        }
        if item.schedule_at is not None:
            ts = timestamp_pb2.Timestamp()
            ts.FromDatetime(item.schedule_at)
            task["schedule_time"] = ts

        try:
            self._client.create_task(parent=self.queue_path, task=task)
        except gcp_exceptions.AlreadyExists:
            # Explicit task name deduplication: treat AlreadyExists as success.
            return


def build_enqueuer(config: ControllerConfig) -> TaskEnqueuer:
    if config.tasks_queue and config.worker_url:
        return CloudTasksEnqueuer(
            queue_path=config.tasks_queue,
            worker_url=config.worker_url,
            service_account_email=config.tasks_sa,
        )
    return NoopTaskEnqueuer()


def flush_outbox(store: PortalStore, enqueuer: TaskEnqueuer, items: Sequence[OutboxItem]) -> int:
    """Dispatch outbox items and update ``portal.TaskOutbox`` status (best-effort)."""
    dispatched = 0
    for item in items:
        try:
            enqueuer.enqueue(item)
        except Exception:
            logger.exception("Failed enqueuing outbox %s for work %s", item.outbox_id, item.work_id)
            try:
                store.mark_outbox_failed(item.outbox_id)
            except Exception:
                logger.exception("Failed marking outbox %s as failed", item.outbox_id)
            continue
        try:
            store.mark_outbox_dispatched(item.outbox_id)
        except Exception:
            logger.exception("Failed marking outbox %s as dispatched", item.outbox_id)
        dispatched += 1
    return dispatched


def _parse_bool_param(val: str | None, default: bool = False) -> bool:
    if val is None or val == "":
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int_param(val: str | None, default: int) -> int:
    if val is None or val == "":
        return default
    try:
        return int(val, 10)
    except ValueError:
        return default


async def _read_json_body(request: Request, *, required: bool = False) -> dict[str, Any]:
    raw = await request.body()
    if not raw:
        if required:
            raise ValueError("Request body is required")
        return {}
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Invalid JSON request body") from exc
    if not isinstance(parsed, dict):
        raise ValueError("JSON request body must be an object")  # noqa: TRY004
    return parsed


def _error_response(status_code: int, message: str, code: str = "ERROR") -> JSONResponse:
    return JSONResponse({"error": message, "code": code}, status_code=status_code)


def create_controller_app(
    config: ControllerConfig,
    *,
    store: Any | None = None,
    enqueuer: TaskEnqueuer | None = None,
) -> Starlette:
    """Create the Starlette ASGI application for ``retcon-portal-controller``."""
    owns_store = store is None
    portal_store: Any = store if store is not None else PortalStore(config)
    task_enqueuer: TaskEnqueuer = enqueuer if enqueuer is not None else build_enqueuer(config)

    @contextlib.asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owns_store and hasattr(portal_store, "close"):
                portal_store.close()

    def _check_auth(request: Request, allowed: Collection[str]) -> JSONResponse | None:
        try:
            verify_caller(request.headers, auth_mode=config.auth_mode, allowed_emails=allowed)
        except UnauthenticatedError as exc:
            return _error_response(401, str(exc), "UNAUTHENTICATED")
        except ForbiddenCallerError as exc:
            return _error_response(403, str(exc), "FORBIDDEN")
        return None

    def _staff_context(request: Request) -> tuple[str, str]:
        user = (request.headers.get("X-Retcon-Portal-User") or "").strip()
        role = (request.headers.get("X-Retcon-Portal-Role") or "").strip().lower()
        if config.auth_mode == "none":
            if not user:
                user = "local-staff@example.test"
            if not role:
                role = "supervisor"
        else:
            if not user:
                user = "unknown"
            if role not in {"staff", "supervisor"}:
                role = "staff"
        return user, role

    def _check_staff(
        request: Request, *, supervisor_only: bool = False
    ) -> tuple[str, str, JSONResponse | None]:
        err = _check_auth(request, config.allowed_web_sas)
        if err is not None:
            return "", "", err
        user, role = _staff_context(request)
        if supervisor_only and role != "supervisor":
            return user, role, _error_response(403, "supervisor role required", "FORBIDDEN")
        return user, role, None

    async def _run_sync(fn: Any, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.to_thread(fn, *args, **kwargs)

    async def _flush_async(items: Sequence[OutboxItem]) -> None:
        if not items:
            return
        await asyncio.to_thread(flush_outbox, portal_store, task_enqueuer, items)

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    async def health(_request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    # ------------------------------------------------------------------
    # Staff / desk routes
    # ------------------------------------------------------------------

    async def desk_overview(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        try:
            data = await _run_sync(portal_store.get_overview, actor=user)
            return JSONResponse(data)
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_list_cases(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        q = request.query_params
        try:
            data = await _run_sync(
                portal_store.list_cases,
                queue=q.get("queue", "all"),
                search=q.get("search", ""),
                run_id=q.get("run_id") or None,
                include_archived=_parse_bool_param(q.get("include_archived"), False),
                actor=user,
                limit=_parse_int_param(q.get("limit"), 50),
                cursor=q.get("cursor") or None,
            )
            return JSONResponse(data)
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_create_case(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        try:
            body = await _read_json_body(request, required=True)
            order_id = str(body.get("order_id") or "")
            issue = str(body.get("issue") or body.get("issue_type") or "")
            message = str(body.get("body") or body.get("message") or "")
            idem = request.headers.get("Idempotency-Key")
            data, outbox, status_code = await _run_sync(
                portal_store.create_ondemand_case,
                order_id=order_id,
                issue=issue,
                body=message,
                actor=user,
                idempotency_key=idem,
            )
            await _flush_async(outbox)
            return JSONResponse(data, status_code=status_code)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_get_case(request: Request) -> JSONResponse:
        _, _, err = _check_staff(request)
        if err:
            return err
        case_id = request.path_params["case_id"]
        try:
            data = await _run_sync(portal_store.get_case, case_id)
            return JSONResponse(data)
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    def _extract_version(body: dict[str, Any]) -> int:
        raw = body.get("version")
        if raw is None:
            raw = body.get("expected_version")
        if raw is None or isinstance(raw, bool):
            raise ValueError("version is required")
        return int(raw)

    async def desk_take_over(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        case_id = request.path_params["case_id"]
        try:
            body = await _read_json_body(request, required=True)
            version = _extract_version(body)
            data = await _run_sync(
                portal_store.take_over_case, case_id, actor=user, expected_version=version
            )
            return JSONResponse(data)
        except (ValueError, TypeError) as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_release_case(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        case_id = request.path_params["case_id"]
        try:
            body = await _read_json_body(request, required=True)
            version = _extract_version(body)
            requeue = bool(body.get("requeue", False))
            idem = request.headers.get("Idempotency-Key")
            data, outbox = await _run_sync(
                portal_store.release_case,
                case_id,
                actor=user,
                expected_version=version,
                requeue=requeue,
                idempotency_key=idem,
            )
            await _flush_async(outbox)
            return JSONResponse(data)
        except (ValueError, TypeError) as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_add_note(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        case_id = request.path_params["case_id"]
        try:
            body = await _read_json_body(request, required=True)
            version = _extract_version(body)
            text = str(body.get("body") or "")
            visibility = str(body.get("visibility") or "thread")
            idem = request.headers.get("Idempotency-Key")
            data = await _run_sync(
                portal_store.add_human_note,
                case_id,
                actor=user,
                body=text,
                expected_version=version,
                visibility=visibility,
                idempotency_key=idem,
            )
            return JSONResponse(data, status_code=201)
        except (ValueError, TypeError) as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_resolve_case(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request)
        if err:
            return err
        case_id = request.path_params["case_id"]
        try:
            body = await _read_json_body(request, required=True)
            version = _extract_version(body)
            resolution = str(body.get("resolution") or body.get("body") or "")
            idem = request.headers.get("Idempotency-Key")
            data = await _run_sync(
                portal_store.resolve_case,
                case_id,
                actor=user,
                resolution=resolution,
                expected_version=version,
                idempotency_key=idem,
            )
            return JSONResponse(data)
        except (ValueError, TypeError) as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_list_agents(request: Request) -> JSONResponse:
        _, _, err = _check_staff(request)
        if err:
            return err
        data = await _run_sync(portal_store.list_agents)
        return JSONResponse(data)

    async def desk_list_activity(request: Request) -> JSONResponse:
        _, _, err = _check_staff(request)
        if err:
            return err
        q = request.query_params
        try:
            data = await _run_sync(
                portal_store.list_activity,
                after_ts=q.get("after_ts") or None,
                after_id=q.get("after_id") or None,
                limit=_parse_int_param(q.get("limit"), 50),
            )
            return JSONResponse(data)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def desk_list_runs(request: Request) -> JSONResponse:
        _, _, err = _check_staff(request)
        if err:
            return err
        include_archived = _parse_bool_param(request.query_params.get("include_archived"), False)
        data = await _run_sync(portal_store.list_runs, include_archived=include_archived)
        return JSONResponse(data)

    async def desk_list_orders(request: Request) -> JSONResponse:
        _, _, err = _check_staff(request)
        if err:
            return err
        limit = _parse_int_param(request.query_params.get("limit"), 50)
        data = await _run_sync(portal_store.list_orders, limit=limit)
        return JSONResponse(data)

    # ------------------------------------------------------------------
    # Supervisor-only run routes
    # ------------------------------------------------------------------

    async def desk_start_run(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request, supervisor_only=True)
        if err:
            return err
        try:
            body = await _read_json_body(request, required=True)
            mode = str(body.get("mode") or "")
            raw_dur = body.get("duration_seconds")
            duration = (
                int(raw_dur) if raw_dur is not None and not isinstance(raw_dur, bool) else None
            )
            idem = request.headers.get("Idempotency-Key")
            data, outbox, status_code = await _run_sync(
                portal_store.start_run,
                mode=mode,
                duration_seconds=duration,
                actor=user,
                idempotency_key=idem,
            )
            await _flush_async(outbox)
            return JSONResponse(data, status_code=status_code)
        except (ValueError, TypeError) as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_stop_run(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request, supervisor_only=True)
        if err:
            return err
        run_id = request.path_params["run_id"]
        try:
            data = await _run_sync(portal_store.stop_run, run_id, actor=user)
            return JSONResponse(data)
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_archive_run(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request, supervisor_only=True)
        if err:
            return err
        run_id = request.path_params["run_id"]
        try:
            body = await _read_json_body(request, required=False)
            archived = bool(body.get("archived", True))
            data = await _run_sync(portal_store.archive_run, run_id, actor=user, archived=archived)
            return JSONResponse(data)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_human_overlap(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request, supervisor_only=True)
        if err:
            return err
        run_id = request.path_params["run_id"]
        idem = request.headers.get("Idempotency-Key")
        try:
            data = await _run_sync(
                portal_store.trigger_human_overlap,
                run_id,
                actor=user,
                idempotency_key=idem,
            )
            return JSONResponse(data)
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    async def desk_release_paused(request: Request) -> JSONResponse:
        user, _, err = _check_staff(request, supervisor_only=True)
        if err:
            return err
        run_id = request.path_params["run_id"]
        try:
            data, outbox = await _run_sync(portal_store.release_paused_work, run_id, actor=user)
            await _flush_async(outbox)
            return JSONResponse(data)
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    # ------------------------------------------------------------------
    # Worker internal routes
    # ------------------------------------------------------------------

    async def internal_claim(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=False)
            worker_instance = str(body.get("worker_instance") or "worker")
            res = await _run_sync(portal_store.claim_work, work_id, worker_instance)
            status = (
                429
                if res.get("action") == "retry_later" and res.get("reason") == "slots_full"
                else 200
            )
            return JSONResponse(res, status_code=status)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_heartbeat(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.heartbeat, work_id, str(body.get("lease_token") or "")
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_bind_turn(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.bind_turn,
                work_id,
                str(body.get("lease_token") or ""),
                str(body.get("turn_id") or ""),
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_reserve_model(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.reserve_model_attempt,
                work_id,
                str(body.get("lease_token") or ""),
                str(body.get("kind") or "generate"),
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_record_usage(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.record_usage,
                work_id,
                str(body.get("lease_token") or ""),
                input_tokens=int(body.get("input_tokens") or 0),
                output_tokens=int(body.get("output_tokens") or 0),
                throttled=bool(body.get("throttled", False)),
                failed=bool(body.get("failed", False)),
            )
            return JSONResponse(res)
        except (ValueError, TypeError) as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_assert_active(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.assert_active, work_id, str(body.get("lease_token") or "")
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_mark_committing(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.mark_committing,
                work_id,
                str(body.get("lease_token") or ""),
                str(body.get("turn_id") or ""),
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_pause(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.pause_work,
                work_id,
                str(body.get("lease_token") or ""),
                str(body.get("turn_id") or ""),
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_finish(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            meta = body.get("meta")
            res, outbox = await _run_sync(
                portal_store.finish_work,
                work_id,
                str(body.get("lease_token") or ""),
                step_id=str(body.get("step_id") or ""),
                outcome=str(body.get("outcome") or "ok"),
                meta=meta if isinstance(meta, dict) else {},
            )
            await _flush_async(outbox)
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_fail(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res, outbox = await _run_sync(
                portal_store.fail_work,
                work_id,
                str(body.get("lease_token") or ""),
                error=str(body.get("error") or ""),
                retryable=bool(body.get("retryable", False)),
                throttled=bool(body.get("throttled", False)),
            )
            await _flush_async(outbox)
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    async def internal_quarantined(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_worker_sas)
        if err:
            return err
        work_id = request.path_params["work_id"]
        try:
            body = await _read_json_body(request, required=True)
            res = await _run_sync(
                portal_store.mark_quarantined,
                work_id,
                str(body.get("lease_token") or ""),
                reason=str(body.get("reason") or "quarantined"),
            )
            return JSONResponse(res)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")

    # ------------------------------------------------------------------
    # Scheduler internal routes
    # ------------------------------------------------------------------

    async def internal_reconcile(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_scheduler_sas)
        if err:
            return err
        summary, outbox = await _run_sync(portal_store.reconcile)
        dispatched = await asyncio.to_thread(flush_outbox, portal_store, task_enqueuer, outbox)
        summary["dispatched_outbox"] = dispatched
        return JSONResponse(summary)

    async def internal_seed(request: Request) -> JSONResponse:
        err = _check_auth(request, config.allowed_seed_callers)
        if err:
            return err
        try:
            body = await _read_json_body(request, required=False)
            raw_enable = body.get("enable_intake", False)
            if not isinstance(raw_enable, bool):
                return _error_response(400, "enable_intake must be a boolean", "BAD_REQUEST")
            data = await _run_sync(portal_store.seed_base_store, enable_intake=raw_enable)
            return JSONResponse(data, status_code=200)
        except ValueError as exc:
            return _error_response(400, str(exc), "BAD_REQUEST")
        except PortalError as exc:
            return _error_response(exc.status_code, str(exc), exc.code)

    return Starlette(
        routes=[
            Route("/health", health, methods=["GET"]),
            # Desk / staff
            Route("/api/desk/overview", desk_overview, methods=["GET"]),
            Route("/api/desk/cases", desk_list_cases, methods=["GET"]),
            Route("/api/desk/cases", desk_create_case, methods=["POST"]),
            Route("/api/desk/cases/{case_id}", desk_get_case, methods=["GET"]),
            Route("/api/desk/cases/{case_id}/take-over", desk_take_over, methods=["POST"]),
            Route("/api/desk/cases/{case_id}/release", desk_release_case, methods=["POST"]),
            Route("/api/desk/cases/{case_id}/notes", desk_add_note, methods=["POST"]),
            Route("/api/desk/cases/{case_id}/resolve", desk_resolve_case, methods=["POST"]),
            Route("/api/desk/agents", desk_list_agents, methods=["GET"]),
            Route("/api/desk/activity", desk_list_activity, methods=["GET"]),
            Route("/api/desk/runs", desk_list_runs, methods=["GET"]),
            Route("/api/desk/orders", desk_list_orders, methods=["GET"]),
            # Supervisor-only run controls
            Route("/api/desk/runs", desk_start_run, methods=["POST"]),
            Route("/api/desk/runs/{run_id}/stop", desk_stop_run, methods=["POST"]),
            Route("/api/desk/runs/{run_id}/archive", desk_archive_run, methods=["POST"]),
            Route("/api/desk/runs/{run_id}/human-overlap", desk_human_overlap, methods=["POST"]),
            Route("/api/desk/runs/{run_id}/release-paused", desk_release_paused, methods=["POST"]),
            # Worker internal
            Route("/internal/work/{work_id}/claim", internal_claim, methods=["POST"]),
            Route("/internal/work/{work_id}/heartbeat", internal_heartbeat, methods=["POST"]),
            Route("/internal/work/{work_id}/bind-turn", internal_bind_turn, methods=["POST"]),
            Route(
                "/internal/work/{work_id}/reserve-model", internal_reserve_model, methods=["POST"]
            ),
            Route("/internal/work/{work_id}/record-usage", internal_record_usage, methods=["POST"]),
            Route(
                "/internal/work/{work_id}/assert-active", internal_assert_active, methods=["POST"]
            ),
            Route(
                "/internal/work/{work_id}/mark-committing",
                internal_mark_committing,
                methods=["POST"],
            ),
            Route("/internal/work/{work_id}/pause", internal_pause, methods=["POST"]),
            Route("/internal/work/{work_id}/finish", internal_finish, methods=["POST"]),
            Route("/internal/work/{work_id}/fail", internal_fail, methods=["POST"]),
            Route("/internal/work/{work_id}/quarantined", internal_quarantined, methods=["POST"]),
            # Scheduler & deployment internal
            Route("/internal/reconcile", internal_reconcile, methods=["POST"]),
            Route("/internal/seed", internal_seed, methods=["POST"]),
        ],
        lifespan=lifespan,
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = ControllerConfig.from_env()
    app = create_controller_app(config)
    uvicorn.run(app, host=config.host, port=config.port)


if __name__ == "__main__":
    main()
