# Notebooks start Spark executors (legacy teehr): their service account manages
# pods, services and configmaps here, and nowhere else.
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: spark-role
  namespace: ${var.jupyterNamespace}
rules:
- apiGroups: [""]
  resources: ["pods", "services", "configmaps"]
  verbs: ["create", "get", "list", "watch", "delete", "deletecollection", "patch", "update"]
- apiGroups: [""]
  resources: ["persistentvolumeclaims"]
  verbs: ["create", "get", "list", "watch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: jupyter-spark-role-binding
  namespace: ${var.jupyterNamespace}
roleRef:
  kind: Role
  name: spark-role
  apiGroup: rbac.authorization.k8s.io
subjects:
- kind: ServiceAccount
  name: jupyter
  namespace: ${var.jupyterNamespace}
---
# What teehr runs Spark executors as (spark.kubernetes.authenticate.executor
# .serviceAccountName). Executors don't call the Kubernetes API: no role.
apiVersion: v1
kind: ServiceAccount
metadata:
  name: spark
  namespace: ${var.jupyterNamespace}
automountServiceAccountToken: false
