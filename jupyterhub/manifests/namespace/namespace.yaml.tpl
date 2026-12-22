# JupyterHub's own namespace (var.jupyterNamespace): user servers and the Spark
# executors they start run apart from the platform's services and secrets.
apiVersion: v1
kind: Namespace
metadata:
  name: ${var.jupyterNamespace}
  labels:
    app.kubernetes.io/part-of: ${environment.namespace}
    teehr.io/role: jupyter
