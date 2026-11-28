"""
IndiMeteo MCP Server Entrypoint.

Usage:
  Local stdio (Claude Desktop / Cursor):
    python server.py

  Remote SSE (Render / Cloud / Web):
    PORT=8000 python server.py
"""

import os
import sys

# Add src to Python path
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

from aqi_pipeline.mcp_server import main

if __name__ == "__main__":
    main()
