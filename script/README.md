# Scripts and development workflows

The supported entry points are in `build/docker/`. They work from any current directory, preserve arguments without shell evaluation, and run without a terminal in CI. Build directories are relative to the repository. Set `SKYRISE_BUILD_IMAGE` to override the pinned native-architecture image in `build/docker/image.conf`.

## Builds

| Task | Command from the repository root |
| --- | --- |
| Debug test binary | `./script/build/docker/build_project.sh` |
| Optimized query benchmark and its Lambda packages | `./script/build/docker/build_project.sh -t Release -m system-benchmark` |
| All executables and packages | `./script/build/docker/build_project.sh -m all` |
| A single target | `./script/build/docker/build_project.sh -m skyriseWorkerFunction` |
| A deployable function ZIP | `./script/build/docker/build_project.sh -t Release -m aws-lambda-package-skyriseWorkerFunction` |
| Static analysis | `./script/build/docker/build_project.sh -b cmake-build-tidy -- -DSKYRISE_ENABLE_CLANG_TIDY=ON` |
| Check C++ formatting | `./script/build/docker/run_format.sh --check` |
| Apply C++ formatting | `./script/build/docker/run_format.sh --fix` |
| More/less compilation parallelism | Add `--jobs N`, or set `CMAKE_BUILD_PARALLEL_LEVEL=N` |
| More/less link parallelism | Add `-- -DSKYRISE_LINK_JOBS=N` (default: 2) |

`--make-target` can be repeated. `--cmake` is retained for simple whitespace-separated legacy arguments; use separate arguments after `--` for values containing spaces. CMake configuration is refreshed on every invocation, so changed options take effect without deleting the build directory. `--cmake-force` remains accepted for compatibility.

For a Linux environment with the dependencies from the [Dockerfile](../Dockerfile) already installed, use the checked-in presets directly:

```sh
cmake --preset debug
cmake --build --preset debug --parallel 4
ctest --preset debug
cmake --preset release
cmake --build --preset release --parallel 4
```

These require CMake 3.22+, Ninja, and the supported compiler/dependencies; the Docker image supplies them. The Debug build preset builds `skyriseTest`; Release builds `system-benchmark`. Build `skyriseTest` explicitly before running the Release test preset. Native host and container build directories cannot be shared because their toolchains and paths differ: override `-B` or use a local `CMakeUserPresets.json` for native builds. Multi-configuration generators are currently unsupported.

The build keeps the existing Debug symbols, assertions, and backtraces, and the existing Release optimization and LTO flags. To reduce build work:

- Compile the common benchmark driver once and link it into each benchmark.
- Repackage Lambda functions only when the binary or packager changes; regenerate sized packages when their base package changes.
- Generate Git metadata inside each build directory so concurrent configurations do not write the same source file.
- Run formatting only when requested, through `run_format.sh` or the `clang-format-check` / `clang-format-edit` CMake targets.
- Use Ccache for both C and C++; native builds respect `CCACHE_DIR`. Docker builds share the repository's `ccache/` directory.
- Cache optimized ThinLTO objects across Release links when CMake detects Clang with ELF LLD. The cache lives in `thinlto-cache/` inside the build directory, with a pruning policy of 2 GiB or 10% of available disk space. Disable it with `-DSKYRISE_ENABLE_THINLTO_CACHE=OFF`; optimization flags remain the same. See [LLVM's ThinLTO documentation](https://clang.llvm.org/docs/ThinLTO.html#incremental).
- Limit simultaneous links independently of compilation to avoid memory pressure during LTO. Increase `SKYRISE_LINK_JOBS` on larger machines.

`RelWithDebInfo` is available for investigating optimized code, but CMake gives it different optimization flags from Release. Use Release consistently for comparable benchmark results. Only the packaged copy of a Release function is stripped; packaging leaves the original binary intact. Compiler caching and target selection do not change generated machine code.

`build/clang_format_hook.sh --install` installs an optional pre-commit check for hosts with Python 3 and the matching Clang-Format. It respects Git worktrees and refuses to overwrite an existing hook. It checks staged C++ files without rewriting or staging files, and asks you to resolve partially staged C++ files before checking. `build/run_clang_format.py` and `build/lintutils.py` are shared by the hook, Docker wrapper, CMake targets, and CI.

## Tests

`build/docker/run_tests.sh` defaults to `--gtest_filter=-Aws*`. Tests that contact AWS must use an `Aws` suite prefix so local runs and CI agree. Use `--aws` for cloud tests and pass Google Test arguments, such as `--gtest_filter=...` or `--gtest_output=xml:results.xml`, to narrow the selection or save results. CTest registers the local suite as `skyriseUnitTests` and uses the build directory for fixtures.

The local suite needs Docker's normal network interface for its host-information test; running with `--network none` removes that interface and fails its private-IP assertion. It does not need AWS access.

`build/docker/run.sh` runs arbitrary tools or benchmarks in a build directory. It forwards AWS credentials and region/bucket settings only with `--aws`. Skyrise's `BaseClient` requires environment credentials; the wrapper can resolve a host AWS CLI v2 profile, including temporary credentials, when environment credentials are absent. Credential files needed by other SDK clients are mounted read-only. Host-only credential processes and SSO login are handled by the host CLI.

`test/run_tests_parallel.py` remains the CI runner for isolated test processes and LLVM coverage. It creates its output directory, fails on empty test selection and worker errors, and merges profiles only when they exist. `--retries` is the maximum number of attempts including the first. Use `--require-coverage` in coverage jobs. Keep cloud concurrency modest; Pricing tests need serial execution and Lambda deployment tests use a separate small pool in CI.

```sh
./script/build/docker/run.sh -- python3 ../script/test/run_tests_parallel.py \
  --binary bin/skyriseTest --output_dir test-results --gtest_filter='StringTest.*' --workers 2
python3 -m unittest discover -s script/test -p '*_test.py'
```

## Benchmarks

The following scripts are retained because they implement benchmarks or preserve published experiment inputs. They are not all general-purpose experiment runners.

| Files | Status and use |
| --- | --- |
| `build/static_function_packager.sh` | Used by CMake for Amazon Linux Lambda packages. Uses private temporary directories and preserves the input binary. |
| `benchmark/build/sized_function_packager.sh` | Used by the Lambda startup latency benchmark. Produces approximately 10–100 MiB packages with random padding; CMake tracks each output. |
| `local_execute_function.sh`, `response_generator.sh` | Still uploaded and used by `Ec2StorageBenchmark`. The Amazon Linux/Ncat runtime shim writes `function_out.txt` in the working directory and uses port 8080; run one instance per working directory/host. It bootstraps Ncat when run as root on the benchmark VM. |
| `build/docker/clion_environment.sh` | Optional environment file for the CLion Docker toolchain; sets the compiler cache location without clearing credentials. |
| `benchmark/experiment/run_object_storage_warming.sh` | Historical fixed storage-warming/cooling experiment. Uses the current `lambdaStorageBenchmark`, assumes it is in the working directory, and runs a 36-hour cooling phase. Review its fixed concurrency and object settings before reuse. |
| `benchmark/experiment/calculate_variability.py` | Historical analysis of embedded regional measurements, using NumPy and pandas. Retained with its inputs for reproducibility. |
| `benchmark/plot/*.py` | Publication figure scripts, mostly with embedded measurements. `storage_latency.py` reads the checked-in JSON data under `resources/benchmark/measurement/`. Run from `script/benchmark/plot/` to resolve those historical relative paths. Requires Matplotlib, NumPy, pandas, seaborn, and, for `warming_time_and_cost.py`, SciPy. |
| `benchmark/notebook/network_throughput.ipynb` | Historical experiment notebook with its own Docker/credential setup. Requires adaptation to the current wrapper, temporary credentials, and image before rerunning cloud cells. It also uses `brokenaxes`. |
| `benchmark/notebook/btw2025_demo.ipynb` | Historical demonstration with a fixed Lambda function URL. Replace it with your own endpoint before executing requests; the recorded endpoint is not a supported public service. Requires requests and the plotting libraries. |

The notebooks and figures retain their original locations, data, and experiment parameters. Their Python dependencies are separate from those needed to build or test the C++ project. For new experiments, invoke the benchmark binaries through `build/docker/run.sh` and keep the command, Git revision, image tag, query configuration, and result JSON together.

Cloud-specific prerequisites beyond the query example are defined in [configuration.hpp](../src/lib/configuration.hpp), [constants.hpp](../src/lib/constants.hpp), and the corresponding files under [micro_benchmark](../src/benchmark/lib/micro_benchmark). In particular, EFS access points, VPC/subnet settings, S3 Express buckets, and EC2 setup are tied to the original research account and need adapting for another account.
