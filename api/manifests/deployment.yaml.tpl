apiVersion: apps/v1
kind: Deployment
metadata:
  name: teehr-api
  labels:
    app: teehr-api
    component: backend
spec:
  replicas: ${environment.name == 'local' ? 1 : 1}
  selector:
    matchLabels:
      app: teehr-api
  template:
    metadata:
      labels:
        app: teehr-api
        component: backend
      annotations:
        # The vars its ConfigMap uses: the ConfigMap is read at start, so a change to one
        # changes the pod spec and the next deploy rolls the pods onto it.
        teehr.io/config: '${var.hostname}|${var.allowedOrigins}'
    spec:
      # nodeSelector:
      #   teehr-hub/nodegroup-name: core-a
      containers:
      - name: teehr-api
        image: ${actions.build.teehr-api.outputs.deploymentImageId}
        imagePullPolicy: IfNotPresent
        ports:
        - containerPort: 8000
          name: http
        env:
        - name: TRINO_HOST
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: TRINO_HOST
        - name: TRINO_PORT
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: TRINO_PORT
        - name: TRINO_USER
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: TRINO_USER
        - name: TRINO_CATALOG
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: TRINO_CATALOG
        - name: TRINO_SCHEMA
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: TRINO_SCHEMA
        - name: CORS_ORIGINS
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: CORS_ORIGINS
        - name: KEYCLOAK_ISSUER_URL
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: KEYCLOAK_ISSUER_URL
        - name: KEYCLOAK_JWKS_URL
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: KEYCLOAK_JWKS_URL
        - name: KEYCLOAK_AUDIENCE
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: KEYCLOAK_AUDIENCE
        - name: KEYCLOAK_ALLOWED_AUDIENCES
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: KEYCLOAK_ALLOWED_AUDIENCES
        - name: BROKER_TOKEN_EXCHANGE_ENABLED
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_TOKEN_EXCHANGE_ENABLED
        - name: BROKER_TOKEN_ENDPOINT
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_TOKEN_ENDPOINT
        - name: BROKER_OAUTH_CLIENT_ID
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_OAUTH_CLIENT_ID
        - name: BROKER_OAUTH_CLIENT_SECRET
          valueFrom:
            secretKeyRef:
              name: teehr-api-secrets
              key: client-secret
        - name: BROKER_TARGET_AUDIENCE
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_TARGET_AUDIENCE
        - name: BROKER_DEFAULT_SCOPE
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_DEFAULT_SCOPE
        - name: BROKER_MIN_TTL_SECONDS
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_MIN_TTL_SECONDS
        - name: BROKER_MAX_TTL_SECONDS
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_MAX_TTL_SECONDS
        - name: BROKER_REQUEST_TIMEOUT_SECONDS
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_REQUEST_TIMEOUT_SECONDS
        - name: BROKER_SUBJECT_CLIENT_ID
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_SUBJECT_CLIENT_ID
        - name: BROKER_DELEGATED_SESSION_TTL_SECONDS
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: BROKER_DELEGATED_SESSION_TTL_SECONDS
        - name: BROKER_SUBJECT_CLIENT_SECRET
          valueFrom:
            secretKeyRef:
              name: jupyterhub
              key: OAUTH_CLIENT_SECRET
        - name: BROKER_SESSION_SIGNING_SECRET
          valueFrom:
            secretKeyRef:
              name: broker-secrets
              key: session-signing-secret
        - name: BROKER_REFRESH_TOKEN_ENCRYPTION_SECRET
          valueFrom:
            secretKeyRef:
              name: broker-secrets
              key: refresh-token-encryption-secret
        - name: API_KEYS_DB_HOST
          value: app-pg
        - name: API_KEYS_DB_PORT
          value: "5432"
        - name: API_KEYS_DB_NAME
          valueFrom:
            secretKeyRef:
              name: app-db-secrets
              key: database
        - name: API_KEYS_DB_USER
          valueFrom:
            secretKeyRef:
              name: app-db-secrets
              key: username
        - name: API_KEYS_DB_PASSWORD
          valueFrom:
            secretKeyRef:
              name: app-db-secrets
              key: password
        - name: API_KEYS_DB_DSN
          value: "postgresql://$(API_KEYS_DB_USER):$(API_KEYS_DB_PASSWORD)@$(API_KEYS_DB_HOST):$(API_KEYS_DB_PORT)/$(API_KEYS_DB_NAME)"
        - name: LEGACY_API_KEYS_DB_NAME
          valueFrom:
            secretKeyRef:
              name: keycloak-db-secrets
              key: database
        - name: LEGACY_API_KEYS_DB_USER
          valueFrom:
            secretKeyRef:
              name: keycloak-db-secrets
              key: username
        - name: LEGACY_API_KEYS_DB_PASSWORD
          valueFrom:
            secretKeyRef:
              name: keycloak-db-secrets
              key: password
        - name: LEGACY_API_KEYS_DB_DSN
          value: "postgresql://$(LEGACY_API_KEYS_DB_USER):$(LEGACY_API_KEYS_DB_PASSWORD)@keycloak-pg:5432/$(LEGACY_API_KEYS_DB_NAME)"
        - name: DELEGATED_SESSIONS_DB_HOST
          value: app-pg
        - name: DELEGATED_SESSIONS_DB_PORT
          value: "5432"
        - name: DELEGATED_SESSIONS_DB_NAME
          valueFrom:
            secretKeyRef:
              name: app-db-secrets
              key: database
        - name: DELEGATED_SESSIONS_DB_USER
          valueFrom:
            secretKeyRef:
              name: app-db-secrets
              key: username
        - name: DELEGATED_SESSIONS_DB_PASSWORD
          valueFrom:
            secretKeyRef:
              name: app-db-secrets
              key: password
        - name: DELEGATED_SESSIONS_DB_DSN
          value: "postgresql://$(DELEGATED_SESSIONS_DB_USER):$(DELEGATED_SESSIONS_DB_PASSWORD)@$(DELEGATED_SESSIONS_DB_HOST):$(DELEGATED_SESSIONS_DB_PORT)/$(DELEGATED_SESSIONS_DB_NAME)"
        - name: ANON_RATE_LIMIT_RPM
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: ANON_RATE_LIMIT_RPM
        - name: AUTH_RATE_LIMIT_RPM
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: AUTH_RATE_LIMIT_RPM
        - name: ROW_LIMIT_ANON
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: ROW_LIMIT_ANON
        - name: ROW_LIMIT_API_KEY
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: ROW_LIMIT_API_KEY
        - name: ROW_LIMIT_BASIC_USER
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: ROW_LIMIT_BASIC_USER
        - name: ROW_LIMIT_AUTH
          valueFrom:
            configMapKeyRef:
              name: teehr-api-config
              key: ROW_LIMIT_AUTH
        - name: API_KEY_HASH_SALT
          valueFrom:
            secretKeyRef:
              name: keycloak-secrets
              key: api-key-hash-salt
        livenessProbe:
          httpGet:
            path: /health
            port: 8000
          initialDelaySeconds: 30
          periodSeconds: 10
          timeoutSeconds: 5
          successThreshold: 1
          failureThreshold: 3
        readinessProbe:
          httpGet:
            path: /health
            port: 8000
          initialDelaySeconds: 5
          periodSeconds: 5
          timeoutSeconds: 3
          successThreshold: 1
          failureThreshold: 3
        # Sized from 47h of production metrics (2026-09): CPU p95 0.02 cores,
        # memory peak 1.06Gi. The request is deliberately well above p95 so the
        # user-facing API keeps a guaranteed floor under node contention; the
        # limit is left generous so it can still burst on a traffic spike.
        resources:
          requests:
            cpu: 200m
            memory: "${environment.name == 'local' ? '512Mi' : '1536Mi'}"
          limits:
            cpu: 2
            memory: 8Gi