# Kubernetes

Quick start guide for deploying brr on Kubernetes. For the full deployment reference, see [Deployment](/operations/deployment).

## Quick Start

```bash
helm install brr ./charts/brr \
  --set config.storage.manifestPath=s3://my-bucket/brr/manifests/ \
  --set aws.region=us-east-1 \
  --set shards=3 \
  --set replicas=2 \
  --set image.repository="<your-registry>/brr"
```

Connect with `redis-cli`:

```bash
kubectl run redis-cli --rm -it --image redis:7 -- \
  redis-cli -h brr.<namespace>.svc -c
```

The `-c` flag makes `redis-cli` follow `MOVED` redirects from the entry-point
service. Cluster client libraries typically discover topology using `CLUSTER
SLOTS` or `CLUSTER SHARDS` and route requests directly to shard endpoints.

## Next Steps

- [Deployment](/operations/deployment) — Full deployment reference including architecture, topology discovery, probes, RBAC, and scaling
- [Configuration](/getting-started/configuration) — Config reference
