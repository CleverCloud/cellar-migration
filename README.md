# Cellar migration tool

## What's this?

A CLI tool to migrate your object storage buckets on Clever Cloud. This tool currently supports AWS-S3 and Cellar (Clever Cloud own Object Storage service) but it should
work with any service implementing the S3 API.

This is an `rsync` like tool that will synchronize your buckets. You can start it in a loop and it will only synchronize objects that are different between the two buckets.
It is best to run it on a machine with a high network bandwidth.

## Running this tool locally

### Installation

You can download pre-built binaries in the [Releases section](https://github.com/CleverCloud/cellar-migration/releases). Supported platforms are Linux, Mac OS and Windows.

If your platform isn't supported or you prefer to compile it yourself, you can install [Rust](https://www.rust-lang.org/) and run as your regular user:

```
cargo install --locked --git https://github.com/CleverCloud/cellar-migration
```

It should then install the binary in `$HOME/.cargo/bin`.

## Usage

To display the help:

```
./cellar-migration --help
./cellar-migration --bin migrate --help
```

To migrate a bucket, you'll want to use the `migrate` command. You'll have some required parameters to provide:
- `--source-access-key`
- `--source-secret-key`
- `--source-bucket`
- `--source-endpoint`
- `--source-provider`
- `--source-region`
- `--destination-access-key`
- `--destination-secret-key`
- `--destination-bucket`
- `--destination-endpoint`
- `--destination-bucket-prefix`

Each option can also be set with an environment variable (see `--help` and the table below). You also have an option to specify the number of objects synchronized in parallel (`--threads`, default to the number of cores available) and a `--execute` flag to actually synchronize. By default,
it will only run in a dry mode and list files that need to be synchronized.

You can also configure the multipart chunk size if needed, by default it is 100MB.

A `--delete` option exists to delete files on the remote bucket that are not on the source bucket. Be careful: if your bucket already had files before a first synchronization, then
those file will probably end up being deleted.

## 💡☁️ Running this tool on Clever Cloud

![Clever Cloud logo](/assets/logo.png)

Recommended for huge buckets, and to migrate from one Cellar zone to another (e.g. when a Cellar zone is decommissioned).
The tool runs as a Clever Cloud [task](https://www.clever.cloud/developers/doc/deploy/tasks/): an application that runs the migration
once and stops. It is only billed while it runs, and can be started again at any time to copy the latest changes.

### Guided migration (recommended)

Requirements: [clever-tools](https://github.com/CleverCloud/clever-tools) (logged in with `clever login`), `jq`, `git` and bash >= 4.
The `aws` CLI is optional (used to display the source buckets).

```shell
git clone https://github.com/CleverCloud/cellar-migration.git
cd cellar-migration
./scripts/clever-migrate.sh
```

The assistant:

1. lets you pick the source: a Cellar add-on of one of your organisations (its credentials are read from the add-on), or any other S3 service;
2. lets you pick (or create) the destination Cellar add-on;
3. asks whether to migrate all the buckets of the source or a single one, and an optional prefix for the destination bucket names;
4. creates a Rust task application, sized for the migration, in the region of your data (an HDS region when the data is in an HDS zone);
5. deploys it in **dry-run** mode and shows what will be copied;
6. after your confirmation, runs the migration and follows its logs until the end;
7. explains how to switch your applications to the new add-on without losing data.

Then, to run the synchronization again (only new or modified objects are copied), follow it, or clean up:

```shell
./scripts/clever-migrate.sh sync      # incremental migration, e.g. right before switching your applications
./scripts/clever-migrate.sh dry-run   # list what would be copied
./scripts/clever-migrate.sh logs      # follow the logs
./scripts/clever-migrate.sh status    # status and configuration (secrets hidden)
./scripts/clever-migrate.sh cleanup   # delete the migration application
```

To run the migration from your own machine instead of a task (small add-ons, tests), use the same assistant in local mode.
It builds the tool with `cargo` (or uses a `cellar-migration` binary from your `PATH`), runs a dry-run, the migration, then offers
to run incremental synchronizations. Everything goes through your connection: avoid it for data hosted in an HDS zone.

```shell
./scripts/clever-migrate.sh local
```

What is **not** migrated: bucket policies, CORS configuration, lifecycle rules, versioning, static website configuration and bucket ACLs.
Object metadata (content type, cache control, user metadata, ...) and public-read object ACLs are migrated.

### Manual setup

Every option of the `migrate` command can be given through an environment variable, which is how the task is configured:

| Option | Environment variable |
|---|---|
| `--source-provider` (`cellar` or `aws-s3`) | `MIGRATION_SOURCE_PROVIDER` |
| `--source-endpoint` | `MIGRATION_SOURCE_ENDPOINT` |
| `--source-region` | `MIGRATION_SOURCE_REGION` |
| `--source-access-key` / `--source-secret-key` | `MIGRATION_SOURCE_ACCESS_KEY` / `MIGRATION_SOURCE_SECRET_KEY` |
| `--source-bucket` (all buckets if omitted) | `MIGRATION_SOURCE_BUCKET` |
| `--destination-endpoint` | `MIGRATION_DESTINATION_ENDPOINT` |
| `--destination-access-key` / `--destination-secret-key` | `MIGRATION_DESTINATION_ACCESS_KEY` / `MIGRATION_DESTINATION_SECRET_KEY` |
| `--destination-bucket` | `MIGRATION_DESTINATION_BUCKET` |
| `--destination-bucket-prefix` | `MIGRATION_DESTINATION_BUCKET_PREFIX` |
| `--threads` | `MIGRATION_THREADS` |
| `--multipart-chunk-size-mb` | `MIGRATION_MULTIPART_CHUNK_SIZE_MB` |
| `--max-keys` | `MIGRATION_MAX_KEYS` |
| `--execute` (`true` / `false`) | `MIGRATION_EXECUTE` |

The Cellar credentials of an add-on are shown with `clever addon env <addon-id>` (`CELLAR_ADDON_HOST`, `CELLAR_ADDON_KEY_ID`, `CELLAR_ADDON_KEY_SECRET`).

```shell
clever create --type rust --task "./target/release/cellar-migration migrate" --region par --alias cellar-migration cellar-migration
clever scale --alias cellar-migration --flavor L --build-flavor XL
clever env set --alias cellar-migration CC_RUST_BIN cellar-migration
clever env set --alias cellar-migration MIGRATION_SOURCE_PROVIDER cellar
clever env set --alias cellar-migration MIGRATION_SOURCE_ENDPOINT https://<source CELLAR_ADDON_HOST>
# ... the other MIGRATION_* variables, then:
clever deploy --alias cellar-migration        # runs a dry-run
clever logs --alias cellar-migration
clever env set --alias cellar-migration MIGRATION_EXECUTE true
clever restart --alias cellar-migration       # runs the migration, run it again to copy the latest changes
```

Each run ends with `DRY RUN SUCCESSFUL`, `MIGRATION SUCCESSFUL` or `... FAILED` in the logs, and the process exits with a non-zero code on failure.
We recommend 4 parallel transfers (`MIGRATION_THREADS`) per vCPU of the instance, e.g. 24 for an `L` (6 vCPUs).

You can monitor the instance from the Clever Cloud integrated Grafana dashboard (**Home > Metrics in Grafana**).

![alerting option in Grafana menu](/assets/alerting.png)

## Cluster replicating

### My bucket already exists on the destination cluster

First make sure it is not in one of your other Cellar add-ons. If it is not, try to create it in your destination add-on. If the error persists, it means
the bucket name is already taken and that you will have to pick a different name for that bucket.

Then, to synchronize all your buckets, you will have to start a synchronization loop on your own. To do so, on Mac and Linux (should also work on Windows with WSL2), you can execute this script.

Replace the first `bucket1 bucket2 bucket3` with the buckets you want to synchronize and in the `if / elif` below, set the `destination_bucket` to the appropriate value
to override your unavailable bucket name.

Write this in a `synchronize.sh` file in your current directory (example below to migrate from S3 AWS to Cellar).

```bash
#!/usr/bin/env bash

main() {
  for bucket in bucket1 bucket2 bucket3; do
    local destination_bucket=""

    if [[ "${bucket}" == "bucket2" ]]; then
      destination_bucket="my-bucket2"
    elif [[ "${bucket}" == "bucket3" ]]; then
      destination_bucket="my-bucket3"
    else
      destination_bucket="${bucket}"
    fi

    cellar-migration migrate \
      --execute \
      --source-bucket "${bucket}" \
      --source-endpoint "https://s3.amazonaws.com" \
      --source-region "<eg: eu-west-1, etc>" \
      --source-provider "aws-s3" \
      --destination-bucket "${destination_bucket}" \
      --destination-endpoint "https://cellar-c2.services.clever-cloud.com" \
      --source-access-key "<source_key>" \
      --source-secret-key "<source_secret>" \
      --destination-access-key "<destination_key>" \
      --destination-secret-key "<destination_secret>"

  done
}

main "$@"
```

Once you wrote that into a file, `chmod +x ./synchronize.sh` and then execute it: `./synchronize.sh`