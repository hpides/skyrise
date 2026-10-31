add_subdirectory(function)

add_executable(
    ec2StartupBenchmark

    benchmark_ec2_startup.cpp
)

target_link_libraries(
    ec2StartupBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    ec2StorageBenchmark

    benchmark_ec2_storage.cpp
)

target_link_libraries(
    ec2StorageBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaAvailabilityBenchmark

    benchmark_lambda_availability.cpp
)

target_link_libraries(
    lambdaAvailabilityBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaColocationBenchmark

    benchmark_lambda_colocation.cpp
)

target_link_libraries(
    lambdaColocationBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaIdletimeBenchmark

    benchmark_lambda_idletime.cpp
)

target_link_libraries(
    lambdaIdletimeBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaStartupLatencyBenchmark

    benchmark_lambda_startup_latency.cpp
)

target_link_libraries(
    lambdaStartupLatencyBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaStartupThroughputBenchmark

    benchmark_lambda_startup_throughput.cpp
)

target_link_libraries(
    lambdaStartupThroughputBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaStorageBenchmark

    benchmark_lambda_storage.cpp
)

target_link_libraries(
    lambdaStorageBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaWarmupBenchmark

    benchmark_lambda_warmup.cpp
)

target_link_libraries(
    lambdaWarmupBenchmark

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaWarmupBenchmarkContinuous

    benchmark_lambda_warmup_continuous.cpp
)

target_link_libraries(
    lambdaWarmupBenchmarkContinuous

    skyriseBenchmarkExecutable
)

add_executable(
    lambdaNetworkBenchmark

    benchmark_lambda_network.cpp
)

target_link_libraries(
    lambdaNetworkBenchmark

    skyriseBenchmarkExecutable
)
