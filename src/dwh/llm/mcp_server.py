from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from dwh.llm import tools

# mcp server exposing the warehouse capabilities as tools (stdio transport)
mcp = FastMCP("acme-dwh")

for _tool in tools.TOOLS:
    mcp.tool()(_tool)


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
