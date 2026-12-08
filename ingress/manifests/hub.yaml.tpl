# hub.<host>: TLS ends here, in the platform's namespace (its certificate is
# here). With JupyterHub in its own namespace (var.jupyterNamespace), the routes
# are a second HTTPProxy there, included from this one.
apiVersion: projectcontour.io/v1
kind: HTTPProxy
metadata:
  name: jupyterhub-httpproxy
  namespace: ${environment.namespace}
spec:
  virtualhost:
    fqdn: hub.${var.hostname}
    tls:
      secretName: hub.${var.hostname}-tls
${if (var.jupyterNamespace || "") == ""}
  routes:
  - conditions:
    - prefix: /
    services:
    - name: proxy-public
      port: 80
    enableWebsockets: true
${else}
  includes:
  - name: jupyterhub-routes
    namespace: ${var.jupyterNamespace}
---
apiVersion: projectcontour.io/v1
kind: HTTPProxy
metadata:
  name: jupyterhub-routes
  namespace: ${var.jupyterNamespace}
spec:
  routes:
  - conditions:
    - prefix: /
    services:
    - name: proxy-public
      port: 80
    enableWebsockets: true
${endif}
