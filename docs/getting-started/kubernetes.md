# Kubernetes

Quick start guide for deploying brr on Kubernetes. For the full deployment reference, see [Deployment](/operations/deployment).

## Quick Start

```bash
BRR_VERSION=1.2.3  # a published release, without the leading "v"
helm install brr oci://ghcr.io/nextdoor/charts/brr --version "$BRR_VERSION" \
  --set config.storage.manifestPath=s3://my-bucket/brr/manifests/ \
  --set aws.region=us-east-1 \
  --set shards=3 \
  --set replicas=2
```

Each brr release publishes the chart at the release's version (release
`v1.2.3` is chart version `1.2.3`), and the chart runs the
`ghcr.io/nextdoor/brr` image of that same release unless `image.repository`
or `image.tag` override it. Installing from a checkout (`./charts/brr`)
works too, but set `image.tag` to a published image, since the in-repo
chart's version is a placeholder.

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
