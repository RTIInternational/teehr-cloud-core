# Gridded Repo Contract

Moved to teehr-icechunk: [`spec/gridded-repo-contract.md`](https://github.com/RTIInternational/teehr-icechunk/blob/main/spec/gridded-repo-contract.md),
versioned with the package that writes and reads the repos (ADR-0021).

xpublish-api (`xpublish-api/src/provider.py`) and `jupyterhub-docker/icechunk_access` read repos with the package's
reader, `teehr_icechunk.read`, pinned by SHA in `xpublish-api/pyproject.toml` and `Dockerfile.jupyter-driver`.
