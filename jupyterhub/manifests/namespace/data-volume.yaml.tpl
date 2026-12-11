# The shared /data volume, in the Jupyter namespace: a second PersistentVolume
# onto the same storage (EFS on remote, the node's /data on KinD) and a claim
# bound to it, named as in the platform's namespace (data-nfs).
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${var.jupyterNamespace}-data-nfs
spec:
${if environment.name == "remote"}
  capacity:
    storage: 1Mi
  accessModes:
    - ReadWriteMany
  persistentVolumeReclaimPolicy: Retain
  storageClassName: ""
  claimRef:
    namespace: ${var.jupyterNamespace}
    name: data-nfs
  nfs:
    server: ${var.nfsServerDns}
    path: "/teehr-hub"
  mountOptions:
    - rsize=1048576
    - wsize=1048576
    - timeo=600
    - soft  # as the platform's volume: NFS lockups don't hang processes
    - retrans=2
    - noresvport
${else}
  capacity:
    storage: 10Gi
  accessModes:
    - ReadWriteOnce
  persistentVolumeReclaimPolicy: Retain
  storageClassName: ""
  claimRef:
    namespace: ${var.jupyterNamespace}
    name: data-nfs
  hostPath:
    path: /data
    type: DirectoryOrCreate
  nodeAffinity:
    required:
      nodeSelectorTerms:
      - matchExpressions:
        - key: kubernetes.io/hostname
          operator: Exists
${endif}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data-nfs
  namespace: ${var.jupyterNamespace}
spec:
  accessModes:
    - ${environment.name == "remote" ? "ReadWriteMany" : "ReadWriteOnce"}
  resources:
    requests:
      storage: ${environment.name == "remote" ? "1Mi" : "10Gi"}
  storageClassName: ""
  volumeName: ${var.jupyterNamespace}-data-nfs
