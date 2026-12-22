# The hosted MCP server (ADR-0024 phase 2): the teehr SDK's `teehr mcp --http`, at a pinned
# commit. It holds no credentials: each request signs in as its caller.
FROM python:3.12-slim

ARG TEEHR_VERSION

RUN pip install --no-cache-dir \
        "teehr[mcp] @ https://github.com/RTIInternational/teehr/archive/${TEEHR_VERSION}.zip" \
    && teehr --help > /dev/null

RUN useradd --uid 10001 --create-home teehr
USER 10001
EXPOSE 8000
CMD ["teehr", "mcp", "--http"]
