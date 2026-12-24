"""Small helpers shared by the web API blueprints."""

from __future__ import annotations

import gzip

from flask import Response, request


def gzip_json(response: Response) -> Response:
    """after_request hook: gzip JSON responses over 2 KB when the browser accepts it."""
    if (response.direct_passthrough or response.status_code != 200 or response.headers.get("Content-Encoding")
            or response.mimetype != "application/json"
            or "gzip" not in request.headers.get("Accept-Encoding", "").lower()):
        return response
    body = response.get_data()
    if len(body) < 2048:
        return response
    response.set_data(gzip.compress(body, compresslevel=5))
    response.headers["Content-Encoding"] = "gzip"
    response.headers["Content-Length"] = str(len(response.get_data()))
    response.headers.add("Vary", "Accept-Encoding")
    return response


def json_safe(value):
    """numpy / pandas scalars (and NaN) -> plain JSON values, recursively."""
    import math

    import numpy as np
    import pandas as pd

    if isinstance(value, dict):
        return {k: json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, pd.Timestamp):
        return str(value.date())
    return value
