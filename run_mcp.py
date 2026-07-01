"""run the mcp server (stdio) exposing warehouse tools to an llm host."""

import _bootstrap  # noqa: F401

from dwh.llm.mcp_server import main

if __name__ == "__main__":
    main()
