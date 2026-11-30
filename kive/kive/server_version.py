"""Discover the source revision once when Django loads its settings."""
import os
import re
import subprocess
from pathlib import Path

from django.conf import settings
from django.http import JsonResponse
from django.views.decorators.http import require_safe


def discover_version(root=None):
    root = Path(root or Path(__file__).resolve().parents[2]).resolve()
    result = {'version': None, 'commit': None}
    if not (root / '.git').exists():
        return result

    def git(*args):
        # Apache may run as a different user from the owner of the checkout.
        # Trust only the directory containing this application's source.
        command = ['git', '-c', 'safe.directory=' + str(root), *args]
        env = {key: value for key, value in os.environ.items()
               if not key.startswith('GIT_')}
        try:
            return subprocess.check_output(
                command, cwd=root, env=env, stderr=subprocess.DEVNULL,
                text=True, timeout=5).strip()
        except (OSError, subprocess.SubprocessError, UnicodeError):
            return None

    commit = git('rev-parse', '--verify', 'HEAD')
    if not commit or not re.fullmatch(r'[0-9a-f]{40}|[0-9a-f]{64}', commit):
        return result

    result['commit'] = commit
    description = git('describe', '--tags', '--match', 'v[0-9]*', commit)
    if description:
        result['version'] = description[1:]
    return result


@require_safe
def version_view(request):
    response = JsonResponse(settings.KIVE_SERVER_VERSION)
    response['Cache-Control'] = 'no-store'
    return response
