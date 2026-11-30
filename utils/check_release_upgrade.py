"""Synthetic previous-release fixture and verification for the PostgreSQL upgrade gate.

Run only against the disposable kive_release_upgrade_test database. The seed
command runs with the previous release's Python and Django; verify runs with
the candidate. No production data is used.
"""
import argparse
import json
import os
from pathlib import Path

import django
from django.db import connection
from django.db.migrations.executor import MigrationExecutor


def historical_models():
    apps = MigrationExecutor(connection).loader.project_state().apps
    return tuple(apps.get_model(app, model) for app, model in [
        ('auth', 'User'), ('auth', 'Group'), ('container', 'Batch'),
        ('container', 'ContainerFamily'),
        ('container', 'Container'), ('container', 'ContainerApp'),
        ('container', 'ContainerArgument'), ('container', 'ContainerRun'),
        ('librarian', 'Dataset'), ('container', 'ContainerDataset'),
    ])


def binding_identity(bindings):
    return list(bindings.order_by('pk').values_list(
        'pk', 'run_id', 'argument_id', 'dataset_id', 'name'))


def permission_memberships(models):
    return {
        model._meta.label: list(model.objects.order_by(
            'pk', 'groups_allowed', 'users_allowed').values_list(
                'pk', 'groups_allowed', 'users_allowed'))
        for model in models
    }


def seed(path):
    User, Group, Batch, Family, Container, App, Argument, Run, Dataset, Binding = historical_models()
    user = User.objects.create(username='release-upgrade-test')
    family = Family.objects.create(user=user, name='Synthetic upgrade fixture')
    container = Container.objects.create(family=family, user=user)
    other_user = User.objects.create(username='release-upgrade-permitted')
    group = Group.objects.create(name='release-upgrade-permitted')
    batch = Batch.objects.create(user=user, name='Synthetic upgrade batch')
    expected = {}
    normalized = []
    # Same shapes as the observed legacy database: 254 bindings across
    # 15 run/argument groups, including two failed positional-multiple apps.
    shapes = [
        ('run_outputs', None, [23]), ('run_outputs', 1, [23]),
        ('run_outputs', 1, [23]), ('inputs', None, [24]),
        ('inputs', None, [24]), ('inputs', None, [24, 1, 1, 1, 1, 1]),
        ('inputs', None, []), ('inputs', None, [24, 31, 30, 23]),
    ]
    for index, (name, position, counts) in enumerate(shapes):
        app = App.objects.create(container=container, name='app{}'.format(index))
        arg = Argument.objects.create(
            app=app, name=name, type='I', position=position, allow_multiple=True)
        if position is not None:
            normalized.append(arg.pk)
            Argument.objects.create(
                app=app, name='metadata_csv', type='I', position=2, allow_multiple=False)
            Argument.objects.create(
                app=app, name='collated_results_tar', type='O', position=1, allow_multiple=False)
        for count in counts:
            run = Run.objects.create(app=app, user=user, state='F', batch=batch)
            for i in range(1, count + 1):
                dataset = Dataset.objects.create(
                    user=user, name='synthetic-{}-{}'.format(run.pk, i),
                    dataset_file='synthetic/{}-{}'.format(run.pk, i))
                row = Binding.objects.create(run=run, argument=arg, dataset=dataset, name='')
                expected[str(row.pk)] = i
    for obj in (family, container, batch, Run.objects.order_by('pk').first(),
                Dataset.objects.order_by('pk').first()):
        obj.groups_allowed.add(group)
        obj.users_allowed.add(other_user)
    identities = binding_identity(Binding.objects.all())
    assert len(identities) == 254
    snapshot = dict(identities=identities, positions=expected, normalized=normalized,
                    arguments=list(Argument.objects.order_by('pk').values_list('pk', 'app_id', 'name')),
                    runs=list(Run.objects.order_by('pk').values_list('pk', 'app_id', 'state')),
                    datasets=list(Dataset.objects.order_by('pk').values_list('pk', 'name')),
                    permissions=permission_memberships((Batch, Family, Container, Run, Dataset)))
    path.write_text(json.dumps(snapshot))
    print('Seeded previous-release schema with 254 synthetic legacy bindings.')


def verify(path):
    _, _, Batch, Family, Container, _, Argument, Run, Dataset, Binding = historical_models()
    snapshot = json.loads(path.read_text())
    assert json.loads(json.dumps(binding_identity(Binding.objects.all()))) == snapshot['identities']
    assert {str(pk): position for pk, position in
            Binding.objects.values_list('pk', 'multi_position')} == snapshot['positions']
    assert sorted(Argument.objects.filter(pk__in=snapshot['normalized'], position__isnull=True)
                  .values_list('pk', flat=True)) == sorted(snapshot['normalized'])
    for model, fields, key in [(Argument, ('pk', 'app_id', 'name'), 'arguments'),
                               (Run, ('pk', 'app_id', 'state'), 'runs'),
                               (Dataset, ('pk', 'name'), 'datasets')]:
        assert json.loads(json.dumps(list(model.objects.order_by('pk').values_list(*fields)))) == snapshot[key]
    assert json.loads(json.dumps(permission_memberships(
        (Batch, Family, Container, Run, Dataset)))) == snapshot['permissions']
    executor = MigrationExecutor(connection)
    assert not executor.migration_plan(executor.loader.graph.leaf_nodes())
    print('PASS: previous-release upgrade preserved row identities, permission memberships '
          'and assigned expected positions.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('seed', 'verify'))
    parser.add_argument('snapshot', type=Path)
    args = parser.parse_args()
    if os.environ.get('KIVE_DB_NAME') != 'kive_release_upgrade_test':
        parser.error('Refusing to use anything except the disposable release-upgrade database')
    host = os.environ.get('KIVE_DB_HOST', '')
    if host not in ('localhost', '127.0.0.1') and not host.startswith('/tmp/'):
        parser.error('Refusing a non-local PostgreSQL endpoint')
    os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'kive.settings')
    django.setup()
    with connection.cursor() as cursor:
        cursor.execute('SELECT current_database()')
        assert cursor.fetchone()[0] == 'kive_release_upgrade_test'
    (seed if args.action == 'seed' else verify)(args.snapshot)


if __name__ == '__main__':
    main()
