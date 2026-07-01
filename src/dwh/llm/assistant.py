from __future__ import annotations

import inspect
import json
from typing import Any, Callable, Iterator

import requests

from dwh.config import settings
from dwh.llm import tools

SYSTEM_PROMPT = (
    "You are Acme's financial data-warehouse assistant. Answer ONLY using the "
    "provided tools and the data they return. Do not invent numbers or assets. "
    "If the data is not available, say so. Asset and data-source ids come from "
    "list_assets / list_data_sources. Dates are YYYY-MM-DD."
)

_PY_TO_JSON = {"str": "string", "int": "integer", "float": "number", "bool": "boolean"}


def _tool_schema(fn: Callable) -> dict[str, Any]:
    sig = inspect.signature(fn)
    props: dict[str, Any] = {}
    required: list[str] = []
    for name, param in sig.parameters.items():
        ann = getattr(param.annotation, "__name__", "str")
        props[name] = {"type": _PY_TO_JSON.get(ann, "string")}
        if param.default is inspect.Parameter.empty:
            required.append(name)
    return {
        "type": "function",
        "function": {
            "name": fn.__name__,
            "description": (fn.__doc__ or "").strip(),
            "parameters": {"type": "object", "properties": props, "required": required},
        },
    }


class Assistant:
    def __init__(self, model: str | None = None) -> None:
        self.model = model or settings.ollama_model
        self.registry = {fn.__name__: fn for fn in tools.TOOLS}
        self.schemas = [_tool_schema(fn) for fn in tools.TOOLS]

    def _headers(self) -> dict:
        headers = {}
        if settings.ollama_api_key:
            headers["Authorization"] = f"Bearer {settings.ollama_api_key}"
        return headers

    def _chat(self, messages: list[dict]) -> dict:
        resp = requests.post(
            f"{settings.ollama_host}/api/chat",
            headers=self._headers(),
            json={"model": self.model, "messages": messages, "tools": self.schemas, "stream": False},
            timeout=120,
        )
        resp.raise_for_status()
        return resp.json()

    def _chat_stream(self, messages: list[dict]) -> Iterator[dict]:
        # streamed chat: yields each partial message chunk from ollama.
        # tools are still offered so the model can choose to call one instead
        # of answering, in which case the chunks carry tool_calls.
        resp = requests.post(
            f"{settings.ollama_host}/api/chat",
            headers=self._headers(),
            json={"model": self.model, "messages": messages, "tools": self.schemas, "stream": True},
            timeout=120,
            stream=True,
        )
        resp.raise_for_status()
        for line in resp.iter_lines():
            if line:
                yield json.loads(line)

    def _run_tool(self, name: str, args: dict) -> Any:
        fn = self.registry.get(name)
        if not fn:
            return {"error": f"unknown tool {name}"}
        try:
            return fn(**args)
        except Exception as exc:
            return {"error": str(exc)}

    def ask(
        self,
        question: str,
        max_steps: int = 6,
        on_event: Callable[[dict], None] | None = None,
    ) -> str:
        # tool-call loop: model plans, we execute tools, feed results back.
        # on_event, if given, is called with progress events so callers can
        # show feedback / spill tokens as they arrive. event shapes:
        #   {"type": "tool_call", "name": str, "args": dict}
        #   {"type": "tool_result", "name": str, "result": Any}
        #   {"type": "token", "text": str}     # streamed final answer
        emit = on_event or (lambda _event: None)
        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": question},
        ]
        for _ in range(max_steps):
            # stream this turn; the model either streams a final answer or
            # emits tool_calls (which ollama sends without token deltas).
            content_parts: list[str] = []
            calls: list[dict] = []
            for chunk in self._chat_stream(messages):
                msg = chunk.get("message", {})
                if msg.get("tool_calls"):
                    calls = msg["tool_calls"]
                piece = msg.get("content") or ""
                if piece:
                    content_parts.append(piece)
                    emit({"type": "token", "text": piece})

            content = "".join(content_parts)
            if not calls:
                return content

            messages.append({"role": "assistant", "content": content, "tool_calls": calls})
            for call in calls:
                fn = call["function"]
                args = fn.get("arguments") or {}
                if isinstance(args, str):
                    args = json.loads(args or "{}")
                emit({"type": "tool_call", "name": fn["name"], "args": args})
                result = self._run_tool(fn["name"], args)
                emit({"type": "tool_result", "name": fn["name"], "result": result})
                messages.append(
                    {"role": "tool", "name": fn["name"], "content": json.dumps(result, default=str)}
                )
        return "reached step limit before a final answer"
