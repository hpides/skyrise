"""Regression checks for developer tooling; no Docker daemon or AWS account required."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

REPOSITORY = Path(__file__).resolve().parents[2]


class DockerScriptsTest(unittest.TestCase):

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='skyrise scripts ')
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.scripts = self.root / 'script/build/docker'
        shutil.copytree(REPOSITORY / 'script/build/docker', self.scripts)
        (self.root / 'cmake-build-debug').mkdir()
        fake_bin = self.root / 'tools'
        fake_bin.mkdir()
        docker = fake_bin / 'docker'
        docker.write_text('''#!/usr/bin/env python3
import json, os, sys
with open(os.environ['DOCKER_RECORD'], 'a') as output:
    output.write(json.dumps(sys.argv[1:]) + '\\n')
if os.environ.get('FAIL_CONFIGURE') and 'cmake' in sys.argv and '--build' not in sys.argv:
    sys.exit(17)
''')
        docker.chmod(0o755)
        self.record = self.root / 'docker.jsonl'
        self.environment = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(('AWS_', 'SKYRISE_', 'CMAKE_BUILD_PARALLEL_LEVEL'))
        }
        self.environment.update(PATH=f'{fake_bin}{os.pathsep}{os.environ["PATH"]}', DOCKER_RECORD=str(self.record))

    def run_script(self, name, *arguments):
        return subprocess.run([str(self.scripts / name), *arguments],
                              cwd=self.root,
                              env=self.environment,
                              text=True,
                              capture_output=True)

    def calls(self):
        return [json.loads(line) for line in self.record.read_text().splitlines()] if self.record.exists() else []

    def test_build_preserves_arguments_and_uses_separate_release_directory(self):
        literal = '-DVALUE=space;$(touch unexpected-file)'
        result = self.run_script('build_project.sh', '-t', 'Release', '-m', 'system-benchmark', '-m', 'skyriseTest',
                                 '-j', '2', '--', literal)
        self.assertEqual(result.returncode, 0, result.stderr)
        configure, build = self.calls()
        self.assertIn('/tmp/skyrise/cmake-build-release', configure)
        self.assertIn(literal, configure)
        self.assertIn('-DCMAKE_BUILD_TYPE=Release', configure)
        self.assertIn('system-benchmark', build)
        self.assertIn('skyriseTest', build)
        self.assertIn('2', build)
        self.assertNotIn('-it', build)
        self.assertFalse((self.root / 'unexpected-file').exists())

    def test_existing_cache_does_not_hide_new_options(self):
        (self.root / 'cmake-build-debug/CMakeCache.txt').touch()
        result = self.run_script('build_project.sh', '--', '-DSKYRISE_ENABLE_CLANG_TIDY=ON')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.calls()), 2)
        self.assertIn('-DSKYRISE_ENABLE_CLANG_TIDY=ON', self.calls()[0])
        self.assertIn('skyriseTest', self.calls()[1])

    def test_build_directory_with_spaces(self):
        result = self.run_script('build_project.sh', '-b', 'nested build/debug')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('/tmp/skyrise/nested build/debug', self.calls()[0])
        self.assertIn(f'{self.root}:/tmp/skyrise', self.calls()[0])

    def test_failed_configuration_stops_the_build(self):
        self.environment['FAIL_CONFIGURE'] = '1'
        result = self.run_script('build_project.sh')
        self.assertEqual(result.returncode, 17)
        self.assertEqual(len(self.calls()), 1)

    def test_invalid_build_options_fail_before_docker(self):
        for arguments in [('-j',), ('-j', '0'), ('-b', '../outside'), ('-t', 'Typo'), ('--unknown',)]:
            with self.subTest(arguments=arguments):
                self.assertNotEqual(self.run_script('build_project.sh', *arguments).returncode, 0)
        self.assertEqual(self.calls(), [])

    def test_default_tests_need_no_credentials(self):
        result = self.run_script('run_tests.sh')
        self.assertEqual(result.returncode, 0, result.stderr)
        call, = self.calls()
        self.assertIn('--gtest_filter=-Aws*', call)
        self.assertNotIn('AWS_ACCESS_KEY_ID', call)
        self.assertNotIn('AWS_SECRET_ACCESS_KEY', call)

    def test_filter_and_output_arguments_survive(self):
        result = self.run_script('run_tests.sh', '--gtest_filter=TypedTest/*.Case:*Other*',
                                 '--gtest_output=xml:test results.xml')
        self.assertEqual(result.returncode, 0, result.stderr)
        call, = self.calls()
        self.assertIn('--gtest_filter=TypedTest/*.Case:*Other*', call)
        self.assertIn('--gtest_output=xml:test results.xml', call)
        self.assertNotIn('--gtest_filter=-Aws*', call)

    def test_temporary_credentials_are_forwarded_by_name(self):
        self.environment.update(AWS_ACCESS_KEY_ID='example-key',
                                AWS_SECRET_ACCESS_KEY='example-secret',
                                AWS_SESSION_TOKEN='example-token')
        result = self.run_script('run_tests.sh', '--aws')
        self.assertEqual(result.returncode, 0, result.stderr)
        call, = self.calls()
        for name in ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN']:
            self.assertIn(name, call)
            self.assertNotIn(self.environment[name], json.dumps(call))
        self.assertNotIn('--gtest_filter=-Aws*', call)

    def test_host_profile_resolves_temporary_credentials(self):
        fake_bin = self.root / 'tools'
        aws = fake_bin / 'aws'
        aws.write_text(
            "#!/usr/bin/env python3\nimport json, sys\nassert sys.argv[1:] == ['configure', 'export-credentials', '--format', 'process']\nprint(json.dumps({'AccessKeyId': 'profile-key', 'SecretAccessKey': 'profile-secret', 'SessionToken': 'profile-token'}))\n"
        )
        aws.chmod(0o755)
        docker = fake_bin / 'docker'
        docker.write_text(
            docker.read_text() +
            "\nassert os.environ['AWS_ACCESS_KEY_ID'] == 'profile-key'\nassert os.environ['AWS_SECRET_ACCESS_KEY'] == 'profile-secret'\nassert os.environ['AWS_SESSION_TOKEN'] == 'profile-token'\n"
        )
        self.environment['AWS_PROFILE'] = 'example-profile'
        result = self.run_script('run_tests.sh', '--aws')
        self.assertEqual(result.returncode, 0, result.stderr)
        call, = self.calls()
        self.assertIn('AWS_SESSION_TOKEN', call)
        self.assertNotIn('profile-secret', json.dumps(call))

    def test_formatting_defaults_to_checking_the_repository_root(self):
        result = self.run_script('run_format.sh')
        self.assertEqual(result.returncode, 0, result.stderr)
        call, = self.calls()
        self.assertIn(f'{self.root}:/tmp/skyrise', call)
        self.assertNotIn('--fix', call)


class ParallelRunnerTest(unittest.TestCase):

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='skyrise runner ')
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.binary = self.root / 'fake-tests'
        self.binary.write_text('''#!/usr/bin/env python3
import os, sys
from pathlib import Path
mode = os.environ.get('FAKE_TEST_MODE', 'pass')
if '--gtest_list_tests' in sys.argv:
    if mode != 'empty':
        print('Suite.\\n  First\\nDISABLED_Suite.\\n  Never')
    sys.exit(0)
if mode == 'fail':
    sys.exit(1)
if mode == 'retry':
    marker = Path(os.environ['FAKE_TEST_MARKER'])
    if not marker.exists():
        marker.touch()
        sys.exit(1)
print('passed')
''')
        self.binary.chmod(0o755)
        self.environment = dict(os.environ, FAKE_TEST_MARKER=str(self.root / 'retried'))
        self.output = self.root / 'results'

    def run_runner(self, *arguments):
        return subprocess.run([
            'python3',
            str(REPOSITORY / 'script/test/run_tests_parallel.py'), '--binary',
            str(self.binary), '--output_dir',
            str(self.output), '--workers', '2', *arguments
        ],
                              env=self.environment,
                              text=True,
                              capture_output=True)

    def test_non_coverage_build_and_disabled_suite(self):
        result = self.run_runner()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('Running 1 tests', result.stdout)
        self.assertTrue((self.output / 'skyriseTest.log').exists())
        self.assertFalse((self.output / 'skyriseTest.profdata').exists())

    def test_retry_counts_and_failure_status(self):
        self.environment['FAKE_TEST_MODE'] = 'retry'
        result = self.run_runner('--retries', '2')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('[1/1]', result.stdout)
        self.environment['FAKE_TEST_MODE'] = 'fail'
        self.assertNotEqual(self.run_runner().returncode, 0)

    def test_worker_exception_cannot_report_success(self):
        (self.output / 'skyriseTest_Suite.First.profraw').mkdir(parents=True)
        result = self.run_runner()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Test runner error', result.stderr)

    def test_empty_selection_and_invalid_workers_fail(self):
        self.environment['FAKE_TEST_MODE'] = 'empty'
        self.assertNotEqual(self.run_runner().returncode, 0)
        self.assertNotEqual(self.run_runner('--workers', '0').returncode, 0)

    def test_required_coverage_cannot_silently_be_empty(self):
        result = self.run_runner('--require-coverage')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('did not write a profile', result.stderr)


@unittest.skipUnless(shutil.which('zip'), 'zip is required for package checks')
class PackagerTest(unittest.TestCase):

    def test_parallel_packages_preserve_binaries_and_existing_tmp_directory(self):
        with tempfile.TemporaryDirectory(prefix='skyrise packaging ') as directory:
            root = Path(directory)
            (root / 'tmp').mkdir()
            sentinel = root / 'tmp/keep'
            sentinel.write_text('existing user data')
            binaries = [root / name for name in ['first function', 'second function']]
            for binary in binaries:
                binary.write_text('#!/bin/sh\nexit 0\n')
                binary.chmod(0o755)
            processes = [
                subprocess.Popen([str(REPOSITORY / 'script/build/static_function_packager.sh'),
                                  str(binary)],
                                 cwd=root,
                                 stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE,
                                 text=True) for binary in binaries
            ]
            for process in processes:
                _, stderr = process.communicate()
                self.assertEqual(process.returncode, 0, stderr)
            for binary in binaries:
                with zipfile.ZipFile(f'{binary}.zip') as package:
                    self.assertEqual(package.namelist(), ['bootstrap'])
                    self.assertEqual(package.read('bootstrap'), binary.read_bytes())
            self.assertEqual(sentinel.read_text(), 'existing user data')
            self.assertEqual(list(root.glob('.lambda-package.*')), [])


class LocalFunctionTest(unittest.TestCase):

    def test_literal_json_payload_and_listener_cleanup(self):
        with tempfile.TemporaryDirectory(prefix='skyrise runtime ') as directory:
            root = Path(directory)
            tools = root / 'tools'
            tools.mkdir()
            nc = tools / 'nc'
            nc.write_text(
                "#!/usr/bin/env python3\nimport os, subprocess, time\nfrom pathlib import Path\nPath('listener.pid').write_text(str(os.getpid()))\nwith open('response.txt', 'w') as response:\n    subprocess.run(['bash', os.environ['SKYRISE_RESPONSE_SCRIPT']], stdout=response, check=True)\ntime.sleep(30)\n"
            )
            nc.chmod(0o755)
            sync = tools / 'sync'
            sync.write_text('#!/bin/sh\nexit 0\n')
            sync.chmod(0o755)
            binary = root / 'function'
            binary.write_text(
                "#!/usr/bin/env python3\nimport sys, time\nfrom pathlib import Path\nfor _ in range(200):\n    if Path('response.txt').exists() and Path('response.txt').stat().st_size:\n        sys.exit(7)\n    time.sleep(0.01)\nsys.exit(8)\n"
            )
            binary.chmod(0o755)
            payload = json.dumps({'text': "quote' and $(touch unexpected-file) and a newline\n"})
            environment = dict(os.environ, PATH=f'{tools}{os.pathsep}{os.environ["PATH"]}')
            result = subprocess.run([str(REPOSITORY / 'script/local_execute_function.sh'),
                                     str(binary), payload],
                                    cwd=root,
                                    env=environment,
                                    capture_output=True,
                                    text=True)
            self.assertEqual(result.returncode, 7, result.stderr)
            self.assertIn(payload, (root / 'response.txt').read_text())
            self.assertFalse((root / 'unexpected-file').exists())
            pid = int((root / 'listener.pid').read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)


if __name__ == '__main__':
    unittest.main()
