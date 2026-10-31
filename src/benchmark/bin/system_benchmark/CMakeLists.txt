add_executable(
    systemBenchmark

    benchmark_system.cpp
)

target_link_libraries(
    systemBenchmark

    skyriseBenchmarkExecutable
)

add_custom_target(system-benchmark DEPENDS systemBenchmark
    aws-lambda-package-skyriseCoordinatorFunction aws-lambda-package-skyriseWorkerFunction)
