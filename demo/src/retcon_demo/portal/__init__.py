"""Cloud Support Portal (M10) backend, worker, sink, and bootstrap package.

Keep this package initializer free of Spanner/retcon imports so worker and sink
processes (which hold zero Spanner IAM) can import submodules cleanly.
"""

from __future__ import annotations
