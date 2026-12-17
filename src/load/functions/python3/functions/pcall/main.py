import json
import os
import re
import socket
import struct
import uuid
from concurrent.futures import ThreadPoolExecutor
from time import time

import grpc
import iluvatar_rpc_pb2
import iluvatar_rpc_pb2_grpc

DEFAULT_PORT = int(os.environ.get("ILUVATAR_WORKER_PORT", "8079"))
DEFAULT_VERSION = "0.0.1"
MAX_GRPC_MSG_BYTES = 64 * 1024 * 1024

cold = True
_CHANNELS: dict[str, grpc.Channel] = {}


def _in_container() -> bool:
    return os.path.exists("/.dockerenv") or os.path.exists("/iluvatar")


def _detect_default_gateway() -> str | None:
    try:
        with open("/proc/net/route", "r", encoding="utf-8") as route_file:
            for line in route_file.readlines()[1:]:
                fields = line.strip().split()
                if len(fields) >= 3 and fields[1] == "00000000":
                    gw_int = int(fields[2], 16)
                    ip = socket.inet_ntoa(struct.pack("=L", gw_int))
                    if ip != "0.0.0.0":
                        return ip
    except OSError:
        pass
    return None


def _default_worker_addr() -> str:
    env_addr = os.environ.get("ILUVATAR_WORKER_ADDR")
    if env_addr:
        return env_addr
    if _in_container():
        host = _detect_default_gateway() or "172.17.0.1"
    else:
        host = "127.0.0.1"
    return f"{host}:{DEFAULT_PORT}"


def _resolve_addr(args: dict) -> str:
    explicit = args.get("worker_addr") or args.get("controller_addr") or args.get("addr")
    if explicit:
        addr = str(explicit).strip()
        if ":" not in addr:
            port = args.get("worker_port") or args.get("port") or DEFAULT_PORT
            return f"{addr}:{port}"
        return addr

    host = args.get("worker_host") or args.get("host")
    port = args.get("worker_port") or args.get("port")
    if host or port:
        base_host, base_port = _default_worker_addr().rsplit(":", 1)
        return f"{host or base_host}:{port or base_port}"

    return _default_worker_addr()


def _get_stub(addr: str, target: str):
    channel = _CHANNELS.get(addr)
    if channel is None:
        channel = grpc.insecure_channel(
            addr,
            options=[
                ("grpc.max_send_message_length", MAX_GRPC_MSG_BYTES),
                ("grpc.max_receive_message_length", MAX_GRPC_MSG_BYTES),
            ],
        )
        _CHANNELS[addr] = channel
    if target == "controller":
        return iluvatar_rpc_pb2_grpc.IluvatarControllerStub(channel)
    return iluvatar_rpc_pb2_grpc.IluvatarWorkerStub(channel)


def _as_bool(val, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in ("1", "true", "yes", "y")


def _serialize_child_args(raw_args) -> str:
    if raw_args is None or raw_args == "":
        return "{}"
    if isinstance(raw_args, dict):
        return json.dumps(raw_args)
    if isinstance(raw_args, str):
        text = raw_args.strip()
        if not text:
            return "{}"
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return json.dumps(parsed)
        except json.JSONDecodeError:
            pass
        # Support flat key=value[,key2=value2] strings from CLI / trace metadata CSV
        if "=" in text:
            kv = {}
            for pair in re.split(r"[,&]", text):
                pair = pair.strip()
                if not pair:
                    continue
                if "=" not in pair:
                    raise ValueError(f"Invalid key=value child argument '{pair}' in '{text}'")
                k, v = pair.split("=", 1)
                kv[k.strip()] = v.strip()
            return json.dumps(kv)
        return text
    return json.dumps(raw_args)


def _extract_func_name(entry: dict) -> str | None:
    return (
        entry.get("func_name")
        or entry.get("func-name")
        or entry.get("function_name")
        or entry.get("name")
        or entry.get("target")
    )


def _extract_func_version(entry: dict, default_version: str) -> str:
    ver = (
        entry.get("func_version")
        or entry.get("func-version")
        or entry.get("function_version")
        or entry.get("version")
    )
    return str(ver) if ver is not None else default_version


def _extract_child_args(entry: dict, fallback_json_args: str) -> str:
    for key in ("func_args", "func-args", "json_args", "args"):
        if key in entry and entry[key] is not None:
            return _serialize_child_args(entry[key])
    return fallback_json_args


def _build_call_plan(args: dict) -> list[dict]:
    default_version = _extract_func_version(args, DEFAULT_VERSION)
    default_json_args = _serialize_child_args(
        args.get("func_args") if "func_args" in args else args.get("func-args")
    )

    # Mode 1: Explicit heterogeneous list in 'calls'
    raw_calls = args.get("calls")
    if raw_calls is not None:
        if isinstance(raw_calls, str):
            raw_calls = json.loads(raw_calls)
        if not isinstance(raw_calls, list) or not raw_calls:
            raise ValueError("'calls' must be a non-empty list of call specifications")

        plan: list[dict] = []
        for idx, item in enumerate(raw_calls):
            if isinstance(item, str):
                fname = item.strip()
                if not fname:
                    raise ValueError(f"Empty function name at calls[{idx}]")
                plan.append(
                    {
                        "func_name": fname,
                        "func_version": default_version,
                        "json_args": default_json_args,
                    }
                )
            elif isinstance(item, dict):
                fname = _extract_func_name(item)
                if not fname:
                    raise ValueError(f"Missing 'func_name' at calls[{idx}]")
                fver = _extract_func_version(item, default_version)
                fargs = _extract_child_args(item, default_json_args)
                repeat = int(item.get("n", item.get("count", 1)))
                if repeat < 1:
                    raise ValueError(f"'n' at calls[{idx}] must be >= 1, got {repeat}")
                for _ in range(repeat):
                    plan.append(
                        {
                            "func_name": str(fname),
                            "func_version": fver,
                            "json_args": fargs,
                        }
                    )
            else:
                raise ValueError(f"Unsupported entry at calls[{idx}]: {type(item).__name__}")
        return plan

    # Mode 2: List of function names in 'funcs' / 'func_names' (optionally cycled to length 'n')
    raw_funcs = args.get("funcs") or args.get("func_names") or args.get("func-names")
    if raw_funcs is not None:
        if isinstance(raw_funcs, str):
            stripped = raw_funcs.strip()
            if stripped.startswith("["):
                parsed_funcs = json.loads(stripped)
            else:
                parsed_funcs = [f.strip() for f in re.split(r"[,|]", stripped) if f.strip()]
        elif isinstance(raw_funcs, list):
            parsed_funcs = [str(f).strip() for f in raw_funcs if str(f).strip()]
        else:
            raise ValueError("'funcs' must be a list or comma/'|'-separated string of function names")

        if not parsed_funcs:
            raise ValueError("'funcs' must contain at least one function name")

        raw_n = args.get("n", args.get("count"))
        total_n = int(raw_n) if raw_n is not None else len(parsed_funcs)
        if total_n < 1:
            raise ValueError(f"'n' must be >= 1, got {total_n}")

        return [
            {
                "func_name": parsed_funcs[i % len(parsed_funcs)],
                "func_version": default_version,
                "json_args": default_json_args,
            }
            for i in range(total_n)
        ]

    # Mode 3: Homogeneous fan-out ('func_name' invoked 'n' times in parallel)
    func_name = _extract_func_name(args)
    if not func_name:
        raise ValueError(
            "Missing target specification: provide 'func_name' (+ optional 'n'), 'funcs', or 'calls'"
        )

    total_n = int(args.get("n", args.get("count", 1)))
    if total_n < 1:
        raise ValueError(f"'n' must be >= 1, got {total_n}")

    return [
        {
            "func_name": str(func_name),
            "func_version": default_version,
            "json_args": default_json_args,
        }
        for _ in range(total_n)
    ]


def _invoke_once(
    stub,
    spec: dict,
    parent_tid: str,
    idx: int,
    timeout_s: float | None,
    include_results: bool,
) -> dict:
    child_tid = f"{parent_tid}-c{idx}"
    t0 = time()
    req = iluvatar_rpc_pb2.InvokeRequest(
        function_name=spec["func_name"],
        function_version=spec["func_version"],
        json_args=spec["json_args"],
        transaction_id=child_tid,
    )
    try:
        resp = stub.invoke(req, timeout=timeout_s)
        entry = {
            "idx": idx,
            "func_name": spec["func_name"],
            "func_version": spec["func_version"],
            "transaction_id": child_tid,
            "success": resp.success,
            "duration_us": resp.duration_us,
            "container_state": iluvatar_rpc_pb2.ContainerState.Name(resp.container_state),
            "rpc_wall_ms": (time() - t0) * 1000.0,
        }
        if include_results:
            entry["json_result"] = resp.json_result
        return entry
    except grpc.RpcError as exc:
        return {
            "idx": idx,
            "func_name": spec["func_name"],
            "func_version": spec["func_version"],
            "transaction_id": child_tid,
            "success": False,
            "error": f"{exc.code().name}: {exc.details()}",
            "rpc_wall_ms": (time() - t0) * 1000.0,
        }
    except Exception as exc:
        return {
            "idx": idx,
            "func_name": spec["func_name"],
            "func_version": spec["func_version"],
            "transaction_id": child_tid,
            "success": False,
            "error": str(exc),
            "rpc_wall_ms": (time() - t0) * 1000.0,
        }


def main(args: dict) -> dict:
    global cold
    was_cold = cold
    cold = False
    start = time()

    args = args or {}
    plan = _build_call_plan(args)
    total_n = len(plan)

    target = str(args.get("rpc_target", "controller" if "controller_addr" in args else "worker")).lower()
    if target not in ("worker", "controller"):
        raise ValueError(f"'rpc_target' must be 'worker' or 'controller', got '{target}'")

    addr = _resolve_addr(args)
    timeout_s = float(args["timeout_s"]) if args.get("timeout_s") is not None else None
    include_results = _as_bool(args.get("include_results"), default=False)
    fail_on_error = _as_bool(args.get("fail_on_error"), default=False)
    parent_tid = str(args.get("parent_tid") or f"pcall-{uuid.uuid4().hex[:12]}")

    stub = _get_stub(addr, target)

    with ThreadPoolExecutor(max_workers=total_n) as pool:
        futures = [
            pool.submit(_invoke_once, stub, spec, parent_tid, idx, timeout_s, include_results)
            for idx, spec in enumerate(plan)
        ]
        # Block until all n parallel child invocations complete
        children = [f.result() for f in futures]

    succeeded = sum(1 for c in children if c.get("success"))
    failed = total_n - succeeded
    end = time()

    if fail_on_error and failed > 0:
        raise RuntimeError(f"pcall had {failed}/{total_n} failed child invocations (parent_tid={parent_tid})")

    unique_funcs = list(dict.fromkeys(spec["func_name"] for spec in plan))
    return {
        "body": {
            "n": total_n,
            "func_name": unique_funcs[0] if len(unique_funcs) == 1 else None,
            "funcs": unique_funcs,
            "worker_addr": addr,
            "parent_tid": parent_tid,
            "succeeded": succeeded,
            "failed": failed,
            "all_succeeded": failed == 0,
            "cold": was_cold,
            "start": start,
            "end": end,
            "latency": end - start,
            "children": children,
        }
    }
