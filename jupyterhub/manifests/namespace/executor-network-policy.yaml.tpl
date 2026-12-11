# Spark executors run notebook code too: they reach what notebooks reach (the
# singleuser policy in garden.yaml) and nothing else in the cluster. Not the
# node's metadata server, whose credentials are the node's.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: spark-executors
  namespace: ${var.jupyterNamespace}
spec:
  podSelector:
    matchLabels:
      spark-role: executor
  policyTypes: ["Egress"]
  egress:
  # DNS
  - ports:
    - {port: 53, protocol: UDP}
    - {port: 53, protocol: TCP}
  # The internet and AWS (S3, STS)
  - to:
    - ipBlock:
        cidr: 0.0.0.0/0
        except: ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"]
  # Their driver: the notebook that started them, and each other (shuffles)
  - to:
    - podSelector:
        matchLabels:
          component: singleuser-server
    - podSelector:
        matchLabels:
          spark-role: executor
  # The platform's catalog, sign-in and token broker
  - to:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: ${environment.namespace}
      podSelector:
        matchExpressions:
        - {key: app, operator: In, values: [polaris, keycloak, teehr-api, local-s3]}
    # Their service ports only: not Polaris's management port (8182).
    ports:
    - {port: 8181, protocol: TCP}
    - {port: 8080, protocol: TCP}
    - {port: 8000, protocol: TCP}
    - {port: 9000, protocol: TCP}
