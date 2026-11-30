# AWS S3 to Ceph transfer

- [20-cluster Thanos transfer](cluster-transfer-full/README.md): the selected
  block paths, in-cluster rclone Jobs, validation results, and object-store
  switch and rollback steps from the November 6, 2026 run.
- [Reusable folder copy utility](s3-folder-copy-utility/README.md): a template
  for copying another S3 prefix into a separate Ceph prefix. For Thanos block
  data, use the staged data-then-`meta.json` sequence in the 20-cluster
  transfer instead.
- [ObjectBucketClaim manifest](thanos-ceph-obc.yaml): the storage claim used
  to provision the Ceph bucket. A new claim generates a new bucket name.
- [Thanos object-store example](cluster-transfer-full/thanos-ceph-object-store.example.yaml):
  the Ceph endpoint, bucket, prefix, and CA path with credential placeholders.

The checked-in files contain object paths and Kubernetes Secret names, but no
credential values or private backups. The transfer Jobs read credentials from
the existing cluster Secrets at runtime.
