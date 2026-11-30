# Upgrade release checklist

An upgrade is a supported path from a deployed previous release, not just
the ability to create an empty database. Never tag a release or authorize
a staging or production cutover based solely on a fresh-install smoke test.

## Required evidence before tagging and deployment

- CI for the exact immutable candidate commit: ordinary tests, the VM smoke
  test, and both PostgreSQL previous-release upgrade jobs. Update the CI
  baseline tag and fixture when preparing subsequent releases. Retain
  representative prior migration histories, including partially applied
  squashes and previously encountered legacy data shapes.
- Django model consistency: `manage.py makemigrations --check --dry-run`
  must pass. Do not dismiss an unapplied-model warning merely because
  `migrate` and `check` pass.
- Review all migrations against existing rows, particularly before adding
  unique/check constraints, changing cardinality, or dropping fields.
  Synthetic upgrade tests must exercise historical models and actual old
  migration histories, including empty, duplicate, partially populated and
  ambiguous data. Test both success and safe failure. Verify row identities
  and relationships, not only row counts. Never delete data to make a
  constraint pass without an explicitly reviewed data-loss policy.
- Rehearse the exact candidate, using the ordinary `manage.py migrate` path,
  against a fresh, access-controlled copy of the target database. No
  external SQL repairs or migration faking. Preserve evidence of timing,
  migration plan, integrity checks, row preservation and cleanup. If the
  candidate changes, repeat the relevant rehearsal and rebuild/revalidate
  affected artifacts; a successful rehearsal of an older SHA is not evidence
  that the new release is ready.
- Rehearse the runtime and rollback path: Python and mod_wsgi ABI, static
  assets, worker environment, scheduled jobs, database backup restore,
  configuration and media preservation. Keep real database contents inside
  the authorized infrastructure; only sanitized diagnostics may leave it.
- Recheck live migration history, argument approval, backup health and
  queue immediately before activation. Drain clients and workers and stop
  writers. Preserve a verified pre-upgrade database backup and the prior
  runtime, code and assets. Do not roll back a database after clients have
  resumed writes without reconciling new records.
- After staging: verify authentication, existing datasets and run history,
  representative Slurm jobs, multi-inputs, directory outputs, reruns and
  MiCall integration. Observe staging before production; repeat preflight
  and rehearsal for production's own database and runtime.

The automated gate lives in `.github/workflows/build-and-test.yml`.
It installs v0.16.2 with its original dependencies on Python 3.7, migrates
PostgreSQL 14 from that release's own migration history, seeds synthetic
legacy rows, then switches to Python 3.10 and runs the candidate's actual
migrations. The second matrix case applies migration 0021 before seeding,
matching an observed deployed schema. The fixture contains no clinical data.

The separate `container.upgrade_migration_checks` Django test module runs
failure and constraint cases using the historical schema. Run it against a
disposable PostgreSQL instance (not an existing installation):

```sh
cd kive
python manage.py test container.upgrade_migration_checks --settings=kive.settings_test_pg
```

Keep the migration job separate from the general pytest run because its
transaction tests intentionally change database schema and flush test data.

## 0.17 compatibility decisions

Migration 0022 fills absent positions on legacy optional multiple inputs
and fixed directory outputs. It preserves existing explicit positions,
assigns the lowest available positive positions in name/primary-key order,
and never drops bindings or datasets. Identical legacy names do not reveal
the original submission order; primary-key order is a deterministic
reconstruction. The migration refuses duplicate single-valued bindings,
duplicate explicit positions and positions on single-valued bindings.
Migration 0023 continues to enforce the supported argument classifications.

The old parser also permitted positional multiple inputs, which 0.17 does
not support. Converting them to named multiple inputs changes the command
line. Migration 0022 refuses to convert these automatically. Only after
reviewing the container CLI and the history of each affected app, an operator
may set `KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS` to a comma-separated
list of the exact invalid argument IDs. It refuses a stale or incomplete
approval list, name conflicts, unsupported output definitions and any app
with a run that is not in the failed state. No app/run/data records are
deleted. The approval is per invocation, not a permanent configuration
setting. For example, for reviewed IDs 42 and 43 on a disposable database:

```sh
KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS=42,43 python manage.py migrate --noinput
```

Without such legacy definitions, simply run `manage.py migrate` without
this environment variable. Never reuse an approval list from another server.
The normalization and position backfill run in the same atomic PostgreSQL
migration as the new unique constraints. An error aborts that migration;
earlier successful migrations may still have committed. The data
transformation is not reversed by a schema downgrade: restore the verified
pre-upgrade backup instead. Do not edit migrations already deployed on
other installations; this amendment is for the unreleased 0.17 migration
chain. If a deployment has already applied 0022, inspect its actual data
and migration history before making a separate remedial migration.

The two permission-related follow-up migrations reconcile ORM
`related_name` metadata with the current model definitions. They should
not change permission memberships.

0.17 requires a runtime compatible with Django 4.0 and the application's
Python syntax. Use Python 3.10 for this release, as exercised by the upgrade
gate. Build mod_wsgi against that interpreter; retain the previous runtime
until rollback is no longer needed. Upgrade Python references for the
application, workers and purge services together, but do not blindly replace
the interpreter used by unrelated backup services. Verify frontend build
output before collecting static files and preserve the previous static root.
Django 4.0 and several frontend dependencies are obsolete; schedule
dependency modernization separately rather than assuming that a successful
migration establishes security support.
