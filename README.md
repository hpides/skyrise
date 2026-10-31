# Welcome to Skyrise

Skyrise is an academic open-source project for researching data processing on elastic cloud resources. It combines an evaluation framework for measuring the performance, variability, and cost of cloud infrastructure with a serverless query engine built on cloud functions and shared cloud object storage. The C++ codebase includes infrastructure microbenchmarks, query operators, distributed execution, and end-to-end benchmarks, providing a foundation for reproducing experiments and exploring new approaches to serverless data management.

## Getting Started

**Clone.** Install Git and Docker, start Docker, and clone the repository with its submodules. The provided Amazon Linux 2023 toolchain images support Linux and macOS hosts with x86-64 or ARM64 processors; the scripts select the native architecture.

```sh
git clone --recurse-submodules https://github.com/hpides/skyrise.git
cd skyrise
```

For an existing checkout, run `git submodule update --init --recursive`. Docker downloads the pinned toolchain image on first use, so no host C++ dependencies are required.

**Build and test locally.** The default build compiles the Debug test binary, with full debug information and assertions. The default test run excludes AWS integration tests and needs no AWS account or credentials.

```sh
./script/build/docker/build_project.sh
./script/build/docker/run_tests.sh
```

Build output goes to `cmake-build-debug/`. To limit memory use, pass `--jobs 4` to the build script. Repeated builds reuse Ninja's dependency graph and Ccache. To run selected tests or use CTest:

```sh
./script/build/docker/run_tests.sh --gtest_filter='HashJoinOperatorTest.*'
./script/build/docker/run.sh -- ctest --output-on-failure
```

**Build for benchmarks.** Use Release for performance and cost measurements. It retains `-O3`, link-time optimization, and the existing architecture-specific optimizations. Debug and Release use separate directories and share the compiler cache.

```sh
./script/build/docker/build_project.sh --build-type Release --make-target system-benchmark
./script/build/docker/run.sh --build-dir cmake-build-release -- bin/systemBenchmark --help
```

The `system-benchmark` target builds the benchmark executable and both coordinator and worker Lambda packages. Executables are in `cmake-build-release/bin/`; deployable ZIP archives are in `cmake-build-release/pkg/`. To build every executable and package, including the microbenchmarks and their function packages:

```sh
./script/build/docker/build_project.sh --build-type Release --make-target all
```

**Run cloud benchmarks.** These experiments create AWS resources and incur charges. Use an AWS account with a Lambda execution role named `AWSLambda`, permission to pass that role and manage the required Lambda functions and SQS queues, and access to the benchmark S3 buckets. Metering also uses AWS Pricing and CloudWatch Logs. The role needs the corresponding S3, SQS, and logging permissions. The repository's default bucket names belong to the research environment; configure your own resources before running experiments.

Export `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and, for temporary credentials, `AWS_SESSION_TOKEN`. Alternatively, configure a profile with AWS CLI v2 on the host and export `AWS_PROFILE`; `--aws` resolves the profile into environment credentials, including its session token. For SSO profiles, log in on the host first.

```sh
export AWS_PROFILE=skyrise
export AWS_REGION=us-east-1
export SKYRISE_DATASET_BUCKET=your-dataset-bucket
export SKYRISE_BENCHMARK_BUCKET=your-benchmark-bucket
export SKYRISE_TEST_BUCKET=your-test-bucket
```

For the query example below, populate the dataset bucket with TPC-H Parquet data at `tpc-h/standard/parquet/sf1/<table>/`. See the [QueryId and ScaleFactor enums](src/lib/types.hpp) for query identifiers and scale factors. Run Q6 once and write the result JSON into the Release build directory:

```sh
./script/build/docker/run.sh --aws --build-dir cmake-build-release -- \
  bin/systemBenchmark --compiler_name kTpch --query_id kTpchQ6 --scale_factor kSf1 \
  --concurrent_instance_count 1 --repetition_count 1 --after_repetition_delays_min 0 \
  --worker_memory_size_mb 7076 q6-sf1.json
```

For an infrastructure microbenchmark without a query dataset, measure function warmup:

```sh
./script/build/docker/build_project.sh --build-type Release \
  --make-target lambdaWarmupBenchmark --make-target aws-lambda-package-skyriseSimpleFunction
./script/build/docker/run.sh --aws --build-dir cmake-build-release -- \
  bin/lambdaWarmupBenchmark --function_instance_sizes_mb 128 --concurrent_instance_counts 1 \
  --repetition_count 1 --provisioning_factors 1 --enable_provisioned_concurrency=false warmup.json
```

Every benchmark exposes its arguments through `--help`. EC2, EFS, VPC, and S3 Express experiments require additional infrastructure configured in the source; see the [script guide](script/README.md). To run the AWS integration tests, build all Debug packages first and opt in explicitly:

```sh
./script/build/docker/build_project.sh --make-target all
./script/build/docker/run_tests.sh --aws
```

**Development tools.** Formatting is explicit, so building does not rewrite source files:

```sh
./script/build/docker/run_format.sh --check
./script/build/docker/run_format.sh --fix
```

All Docker entry points support `--help`. The [script guide](script/README.md) explains build targets, native CMake presets, static analysis, the parallel test runner, and the status of the research scripts.

## Citation

For the evaluation framework and infrastructure experiments, cite the [EDBT 2025 paper](https://doi.org/10.48786/EDBT.2025.76):

```bibtex
@inproceedings{bodner2025evaluation,
  author    = {Thomas Bodner and Theo Radig and David Justen and Daniel Ritter and Tilmann Rabl},
  title     = {An Empirical Evaluation of Serverless Cloud Infrastructure for Large-Scale Data Processing},
  booktitle = {Proceedings of the 28th International Conference on Extending Database Technology (EDBT)},
  pages     = {935--948},
  publisher = {OpenProceedings.org},
  year      = {2025},
  doi       = {10.48786/EDBT.2025.76}
}
```

For the query engine and system experiments, cite the [Datenbank-Spektrum 2025 paper](https://doi.org/10.1007/s13222-025-00496-7):

```bibtex
@article{bodner2025skyrise,
  author  = {Thomas Bodner and Daniel Ritter and Martin Boissier and Tilmann Rabl},
  title   = {{Skyrise}: Exploiting Serverless Cloud Infrastructure for Elastic Data Processing},
  journal = {Datenbank-Spektrum},
  volume  = {25},
  pages   = {29--38},
  year    = {2025},
  doi     = {10.1007/s13222-025-00496-7}
}
```

## Team

Maintainers: [Thomas Bodner](https://hpi.de/plattner/people/phd-students/thomas-bodner.html)

Contributors:  [Lars Jonas Bollmeier](https://github.com/LJBollmeier), [Fabian Engel](https://github.com/engelfa), [Borbála Fazakas](https://github.com/bori00),
[David Justen](https://hpi.de/plattner/people/phd-students/david-justen.html), [Jakob Köhler](https://github.com/jkhlr),
[Fabian Mahling](https://github.com/Tratori), [Moritz Manner](https://github.com/manner), [Tobias Maltenberger](https://github.com/maltenbergert), [Jan Mensch](https://github.com/CAJan93),
[Julian Menzler](https://github.com/julianmenzler), [Timon Millich](https://github.com/tmillich), [
Michail Georgoulakis Misegiannis](https://github.com/mikegeo98), [Tobias Pietz](https://github.com/Tobias314), [Theo Radig](https://github.com/TheoRadig),
[Niklas Riekenbrauck](https://github.com/nikriek), [Paul Rößler](https://github.com/rothaarlappen), [Benedikt Schenkel](https://github.com/Scretch9), [Yannik Schröder](https://github.com/Yanikovic), [Pascal Schulze](https://github.com/pscls), [Jan Siebert](https://github.com/JanSiebert),
[Ben Wegener](https://github.com/bweengener)
