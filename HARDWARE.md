# Hardware, OS, and pinned versions

Recorded on the measurement box, 3 December 2026, timezone Europe/Istanbul (UTC+3).

## Machine

- 8 vCPU, KVM guest
- CPU as reported by the guest: "Intel(R) Xeon(R) Processor", model 207
- Caches as reported: L1d 384 KiB (8 instances), L1i 256 KiB (8 instances), L2 16 MiB (8 instances), L3 320 MiB (1 instance)
- 15 GiB RAM, no swap
- OS: Debian GNU/Linux 13 (trixie), kernel 6.12.113+, x86_64
- Compiler: gcc (Debian 14.2.0-19) 14.2.0
- Disks: virtio (`vdb` for the workspace, `vdc` for `/` and `/tmp`). Data directories and the CSV lived under `/tmp/b1203` on the root volume. The guest reports these disks as rotational; that flag is not trustworthy for virtio, so media type is not claimed.

## PostgreSQL builds

Official source tarballs, configured `--without-icu --with-readline`, `CFLAGS="-O2"`.

| Version | Binary | Tarball SHA-256 |
| --- | --- | --- |
| 18.7 | `postgres (PostgreSQL) 18.7` | `441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd` |
| 19.0 | `postgres (PostgreSQL) 19.0` | `a89fd70efbad6a08c7dbed8d4872e3af30170d9e5ca9dc7906523be95b4e692d` |

Tarball names: `postgresql-18.7.tar.bz2`, `postgresql-19.0.tar.bz2`. `contrib/pg_stat_statements` was built; the runs used `pg_prewarm`, not `pg_stat_statements`.

## Cluster settings that were not initdb defaults

Appended to `postgresql.conf` on both clusters (ports differ):

```
port=54187          # 18.7; 19.0 used 54190
listen_addresses=''
unix_socket_directories='/tmp'
shared_buffers=1GB
max_wal_size=8GB
checkpoint_timeout=30min
autovacuum=off
shared_preload_libraries='pg_prewarm'
pg_prewarm.autoprewarm=off
```

`timezone` / `log_timezone` were `Europe/Istanbul`. Everything else was left at initdb default, including `fsync` and `synchronous_commit`.

Database name: `bench`. Extension: `pg_prewarm`.
