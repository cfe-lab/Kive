"""Exercise the release upgrade against historical rows, not current models."""
import os
from unittest.mock import patch

from django.db import IntegrityError, connection, transaction
from django.db.migrations.executor import MigrationExecutor
from django.test import TransactionTestCase


class UpgradeMigrationTests(TransactionTestCase):
    predecessor = ('container', '0202_alter_containerrun_submit_time')
    target = ('container', '0022_containerdataset_unique_run_arg_multi_position')

    def setUp(self):
        approval = patch.dict(os.environ, {'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': ''})
        approval.start()
        self.addCleanup(approval.stop)
        executor = MigrationExecutor(connection)
        self.latest = executor.loader.graph.leaf_nodes()
        self.addCleanup(lambda: MigrationExecutor(connection).migrate(self.latest))
        executor.migrate([self.predecessor])
        apps = executor.loader.project_state([self.predecessor]).apps
        self.arguments = apps.get_model('container', 'ContainerArgument')
        self.bindings = apps.get_model('container', 'ContainerDataset')
        self.runs = apps.get_model('container', 'ContainerRun')
        self.user = apps.get_model('auth', 'User').objects.create(username='upgrade-test')
        family = apps.get_model('container', 'ContainerFamily').objects.create(user=self.user)
        container = apps.get_model('container', 'Container').objects.create(user=self.user, family=family)
        self.app = apps.get_model('container', 'ContainerApp').objects.create(container=container)
        self.dataset = apps.get_model('librarian', 'Dataset').objects.create(user=self.user, name='test')
        self.run = self.runs.objects.create(app=self.app, user=self.user, state='F')

    def tearDown(self):
        # Negative tests intentionally leave incompatible historical rows.
        self.bindings.objects.filter(run__app_id=self.app.pk).delete()
        self.arguments.objects.filter(app_id=self.app.pk).delete()

    def argument(self, **kwargs):
        fields = dict(app=self.app, name='inputs', type='I', allow_multiple=True, position=None)
        fields.update(kwargs)
        return self.arguments.objects.create(**fields)

    def binding(self, arg, name='', position=None):
        return self.bindings.objects.create(
            run=self.run, argument=arg, dataset=self.dataset, name=name, multi_position=position)

    def migrate(self):
        MigrationExecutor(connection).migrate(self.latest)

    def positions(self, arg):
        return dict(self.bindings.objects.filter(argument=arg).values_list('pk', 'multi_position'))

    def assert_unapplied(self):
        self.assertFalse(MigrationExecutor(connection).loader.applied_migrations.get(self.target))

    def test_backfill_and_constraints(self):
        arg = self.argument()
        late = self.binding(arg, 'z')
        explicit = self.binding(arg, 'existing', 2)
        early = self.binding(arg, 'a')
        tied = self.binding(arg, 'a')
        directory = self.argument(name='out', type='O', position=1)
        out = self.binding(directory, 'nested/x')
        single = self.argument(name='single', allow_multiple=False, position=1)
        one = self.binding(single)
        old = list(self.bindings.objects.order_by('pk').values_list(
            'pk', 'dataset_id', 'run_id', 'argument_id', 'name'))
        self.migrate()
        self.assertEqual(self.positions(arg), {late.pk: 4, explicit.pk: 2, early.pk: 1, tied.pk: 3})
        self.assertEqual(self.positions(directory), {out.pk: 1})
        self.assertEqual(self.positions(single), {one.pk: None})
        self.assertEqual(old, list(self.bindings.objects.order_by('pk').values_list(
            'pk', 'dataset_id', 'run_id', 'argument_id', 'name')))
        with self.assertRaises(IntegrityError), transaction.atomic():
            self.binding(arg, position=2)
        with self.assertRaises(IntegrityError), transaction.atomic():
            self.binding(single)
        with self.assertRaises(IntegrityError), transaction.atomic():
            self.argument(name='invalid', position=1)

    def test_bulbasaur_legacy_shape(self):
        arg = self.argument(name='run_outputs', position=1)
        rows = [self.binding(arg) for _ in range(23)]
        fixed = self.argument(name='metadata_csv', allow_multiple=False, position=2)
        self.binding(fixed)
        self.argument(name='collated_results_tar', type='O', allow_multiple=False, position=1)
        with patch.dict(os.environ, {'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': str(arg.pk)}):
            with self.assertWarnsRegex(RuntimeWarning, 'original CLI semantics may differ'):
                self.migrate()
        arg.refresh_from_db()
        self.assertIsNone(arg.position)
        self.assertEqual(self.positions(arg), {row.pk: i for i, row in enumerate(rows, 1)})
        self.assertEqual(self.bindings.objects.filter(run=self.run).count(), 24)

    def test_requires_explicit_approval(self):
        arg = self.argument(position=1)
        row = self.binding(arg)
        with patch.dict(os.environ, {'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': ''}):
            with self.assertRaisesRegex(RuntimeError, 'requires explicit review'):
                self.migrate()
        self.assert_unapplied()
        arg.refresh_from_db()
        row.refresh_from_db()
        self.assertEqual(arg.position, 1)
        self.assertIsNone(row.multi_position)

    def test_completed_or_active_apps_are_not_normalized(self):
        arg = self.argument(position=1)
        self.binding(arg)
        for state in ('C', 'R', 'N', 'L', 'S', 'X'):
            self.runs.objects.filter(pk=self.run.pk).update(state=state)
            with patch.dict(os.environ, {'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': str(arg.pk)}):
                with self.assertRaisesRegex(RuntimeError, 'Cannot safely normalize'):
                    self.migrate()
            self.assert_unapplied()

    def test_ambiguous_single_bindings_abort_without_deleting(self):
        multi = self.argument()
        row = self.binding(multi)
        single = self.argument(name='single', allow_multiple=False)
        self.binding(single)
        self.binding(single)
        with self.assertRaisesRegex(RuntimeError, 'Duplicate single-valued'):
            self.migrate()
        self.assert_unapplied()
        row.refresh_from_db()
        self.assertIsNone(row.multi_position)
        self.assertEqual(self.bindings.objects.filter(argument=single).count(), 2)

    def test_duplicate_explicit_positions_abort_atomically(self):
        arg = self.argument()
        self.binding(arg, position=1)
        self.binding(arg, position=1)
        row = self.binding(arg)
        with self.assertRaisesRegex(RuntimeError, 'Duplicate explicit positions'):
            self.migrate()
        self.assert_unapplied()
        row.refresh_from_db()
        self.assertIsNone(row.multi_position)

    def test_invalid_output_requires_review(self):
        self.argument(name='output', type='O', position=None)
        with self.assertRaisesRegex(RuntimeError, 'Cannot safely normalize'):
            self.migrate()
        self.assert_unapplied()

    def test_approval_must_match_exact_ids(self):
        arg = self.argument(position=1)
        self.binding(arg)
        with patch.dict(os.environ, {
                'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': str(arg.pk + 1)}):
            with self.assertRaisesRegex(RuntimeError, 'requires explicit review'):
                self.migrate()
        self.assert_unapplied()

    def test_normalization_and_backfill_rollback_together(self):
        arg = self.argument(position=1)
        row = self.binding(arg)
        single = self.argument(name='single', allow_multiple=False)
        self.binding(single, position=1)
        with patch.dict(os.environ, {
                'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': str(arg.pk)}):
            with self.assertWarns(RuntimeWarning):
                with self.assertRaisesRegex(RuntimeError, 'Unexpected positions on single'):
                    self.migrate()
        self.assert_unapplied()
        arg.refresh_from_db()
        row.refresh_from_db()
        self.assertEqual(arg.position, 1)
        self.assertIsNone(row.multi_position)

    def test_conflicting_named_input_requires_review(self):
        arg = self.argument(position=1)
        self.argument()
        with patch.dict(os.environ, {
                'KIVE_MIGRATE_NORMALIZE_LEGACY_POSITIONAL_INPUTS': str(arg.pk)}):
            with self.assertRaisesRegex(RuntimeError, 'Cannot safely normalize'):
                self.migrate()
        self.assert_unapplied()

    def test_duplicate_explicit_positions_without_nulls_abort(self):
        arg = self.argument()
        self.binding(arg, position=1)
        self.binding(arg, position=1)
        with self.assertRaisesRegex(RuntimeError, 'Duplicate multi-valued binding positions'):
            self.migrate()
        self.assert_unapplied()
