apiVersion: apps/v1
kind: Deployment
metadata:
  name: teehr-mcp
  labels:
    app: teehr-mcp
spec:
  # Stateless: replicas can restart or scale freely.
  replicas: 1
  selector:
    matchLabels:
      app: teehr-mcp
  template:
    metadata:
      labels:
        app: teehr-mcp
    spec:
      # It calls the API only, as each request's caller: no Kubernetes access.
      automountServiceAccountToken: false
      # The Service is named teehr-mcp: its injected TEEHR_MCP_PORT=tcp://... would be read as --port.
      enableServiceLinks: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        seccompProfile:
          type: RuntimeDefault
      containers:
      - name: mcp
        image: ${actions.build.teehr-mcp.outputs.deploymentImageId}
        imagePullPolicy: IfNotPresent
        ports:
        - containerPort: 8000
        env:
        # The control plane, in the cluster: tokens are checked and tools call it there.
        - name: TEEHR_API_URL
          value: http://teehr-control-plane:8000
        - name: TEEHR_MCP_PUBLIC_URL
          value: https://mcp.${var.hostname}/mcp
        # Where assistants sign in (the teehr-mcp client, keycloak-bootstrap).
        - name: TEEHR_MCP_ISSUER
          value: https://auth.${var.hostname}/realms/teehr
        - name: TEEHR_MCP_REQUIRED_ROLE
          value: "${var.mcp.requiredRole || ''}"
        readinessProbe:
          httpGet:
            path: /healthz
            port: 8000
          periodSeconds: 10
        livenessProbe:
          httpGet:
            path: /healthz
            port: 8000
          initialDelaySeconds: 10
          periodSeconds: 20
        resources:
          requests:
            cpu: 50m
            memory: 128Mi
          limits:
            memory: 512Mi
        securityContext:
          allowPrivilegeEscalation: false
          capabilities:
            drop: ["ALL"]
---
apiVersion: v1
kind: Service
metadata:
  name: teehr-mcp
spec:
  selector:
    app: teehr-mcp
  ports:
  - port: 8000
    targetPort: 8000
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: ${var.hostname}-mcp-cert
spec:
  commonName: mcp.${var.hostname}
  dnsNames:
  - mcp.${var.hostname}
  issuerRef:
    name: ${var.certificateIssuerName}
    kind: ClusterIssuer
  secretName: mcp.${var.hostname}-tls
---
apiVersion: projectcontour.io/v1
kind: HTTPProxy
metadata:
  name: mcp-httpproxy
spec:
  virtualhost:
    fqdn: mcp.${var.hostname}
    tls:
      secretName: mcp.${var.hostname}-tls
  routes:
  - conditions:
    - prefix: /
    services:
    - name: teehr-mcp
      port: 8000
    # A tool call can wait on a run (run_status waits up to 2 minutes).
    timeoutPolicy:
      response: 180s
      idle: 180s
