# The platform services notebooks use, by the short names their settings hold
# (http://polaris:8181, http://local-s3:9000, the S3 endpoint Polaris vends on
# KinD, ...): aliases onto the platform's namespace. What's reachable is still the
# network policies' call (garden.yaml, executor-network-policy).
apiVersion: v1
kind: Service
metadata:
  name: polaris
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: polaris.${environment.namespace}.svc.cluster.local
---
apiVersion: v1
kind: Service
metadata:
  name: keycloak-service
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: keycloak-service.${environment.namespace}.svc.cluster.local
---
apiVersion: v1
kind: Service
metadata:
  name: local-s3
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: local-s3.${environment.namespace}.svc.cluster.local
---
apiVersion: v1
kind: Service
metadata:
  name: teehr-api
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: teehr-api.${environment.namespace}.svc.cluster.local
---
apiVersion: v1
kind: Service
metadata:
  name: teehr-control-plane
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: teehr-control-plane.${environment.namespace}.svc.cluster.local
---
apiVersion: v1
kind: Service
metadata:
  name: trino
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: trino.${environment.namespace}.svc.cluster.local
---
apiVersion: v1
kind: Service
metadata:
  name: xpublish-api
  namespace: ${var.jupyterNamespace}
spec:
  type: ExternalName
  externalName: xpublish-api.${environment.namespace}.svc.cluster.local
