import _bootstrap  # noqa: F401

from dwh.api import create_app
from dwh.config import settings

app = create_app()

if __name__ == "__main__":
    app.run(host=settings.api_host, port=settings.api_port, debug=True)
