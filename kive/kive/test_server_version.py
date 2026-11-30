import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from kive.server_version import discover_version


class VersionDiscoveryTests(SimpleTestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def git(self, *args):
        return subprocess.check_output(
            ['git', '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid',
             '-c', 'commit.gpgsign=false', *args],
            cwd=self.root, stderr=subprocess.DEVNULL, text=True).strip()

    def initialize_repo(self):
        self.git('init')
        self.git('commit', '--allow-empty', '-m', 'Initial')
        return self.git('rev-parse', 'HEAD')

    def test_tagged_release(self):
        commit = self.initialize_repo()
        self.git('tag', 'v0.17')
        self.assertEqual(discover_version(self.root),
                         {'version': '0.17', 'commit': commit})

    def test_development_checkout(self):
        self.initialize_repo()
        self.git('tag', 'v0.16.2')
        self.git('commit', '--allow-empty', '-m', 'Development')
        commit = self.git('rev-parse', 'HEAD')
        result = discover_version(self.root)
        self.assertEqual(result['commit'], commit)
        self.assertRegex(result['version'], r'^0\.16\.2-1-g[0-9a-f]+$')

    def test_repository_without_release_tag(self):
        commit = self.initialize_repo()
        self.git('tag', 'unrelated')
        self.assertEqual(discover_version(self.root),
                         {'version': None, 'commit': commit})

    def test_missing_metadata(self):
        with patch('kive.server_version.subprocess.check_output') as run:
            self.assertEqual(discover_version(self.root),
                             {'version': None, 'commit': None})
        run.assert_not_called()

    def test_git_unavailable(self):
        (self.root / '.git').mkdir()
        with patch('kive.server_version.subprocess.check_output',
                   side_effect=FileNotFoundError):
            self.assertEqual(discover_version(self.root),
                             {'version': None, 'commit': None})

    def test_git_timeout(self):
        (self.root / '.git').mkdir()
        with patch('kive.server_version.subprocess.check_output',
                   side_effect=subprocess.TimeoutExpired('git', 5)):
            self.assertEqual(discover_version(self.root),
                             {'version': None, 'commit': None})


@override_settings(KIVE_SERVER_VERSION={'version': '0.17', 'commit': 'a' * 40})
class VersionEndpointTests(SimpleTestCase):
    def test_unauthenticated_get_without_database_or_git(self):
        with patch('kive.server_version.subprocess.check_output') as run:
            for _ in range(2):
                response = self.client.get('/api/version/')
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json(),
                                 {'version': '0.17', 'commit': 'a' * 40})
                self.assertEqual(response['Cache-Control'], 'no-store')
            run.assert_not_called()

    def test_post_not_allowed(self):
        self.assertEqual(self.client.post('/api/version/').status_code, 405)

    @override_settings(KIVE_SERVER_VERSION={'version': None, 'commit': None})
    def test_unknown_version(self):
        self.assertEqual(self.client.get('/api/version/').json(),
                         {'version': None, 'commit': None})
