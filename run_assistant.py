"""chat with the warehouse assistant (ollama cloud + warehouse tools).

usage:
  python run_assistant.py "which assets do you have?"
  python run_assistant.py            # interactive prompt
"""

from __future__ import annotations

import sys

import _bootstrap  # noqa: F401

from dwh.llm.assistant import Assistant


def _make_reporter():
    # prints tool activity + streams answer tokens as they arrive.
    # tool feedback goes to stderr so piping stdout still yields a clean answer.
    def report(event: dict) -> None:
        kind = event["type"]
        if kind == "tool_call":
            print(f"\r… calling {event['name']}({event['args']})", file=sys.stderr, flush=True)
        elif kind == "token":
            print(event["text"], end="", flush=True)

    return report


def ask(assistant: Assistant, question: str) -> None:
    assistant.ask(question, on_event=_make_reporter())
    print()  # newline after the streamed answer


def main() -> None:
    assistant = Assistant()
    if len(sys.argv) > 1:
        ask(assistant, " ".join(sys.argv[1:]))
        return
    print("ask the warehouse (ctrl-c to quit)")
    try:
        while True:
            q = input("> ").strip()
            if q:
                ask(assistant, q)
    except (KeyboardInterrupt, EOFError):
        print()


if __name__ == "__main__":
    main()
