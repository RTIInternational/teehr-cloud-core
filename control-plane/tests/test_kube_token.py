"""The Kubernetes client sends the service-account token as it is now, not as it was
at startup (the kubelet rotates it hourly)."""

import httpx

from src.kube import TokenFileAuth


def test_each_request_reads_the_current_token(tmp_path):
    token = tmp_path / "token"
    token.write_text("first\n")
    seen = []

    def handler(request):
        seen.append(request.headers["Authorization"])
        return httpx.Response(200, json={})

    client = httpx.Client(
        auth=TokenFileAuth(token), transport=httpx.MockTransport(handler)
    )
    client.get("https://kube/apis")
    token.write_text("rotated\n")
    client.get("https://kube/apis")

    assert seen == ["Bearer first", "Bearer rotated"]
