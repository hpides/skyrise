add_executable(
    skyriseMinimalFunction

    minimal_function.cpp
)

target_link_libraries(
    skyriseMinimalFunction

    PRIVATE
    aws-lambda-runtime
)

aws_lambda_package_target(skyriseMinimalFunction)

set(SIZED_FUNCTION_PACKAGES)
foreach(size IN ITEMS 10 20 30 40 50 100)
    list(APPEND SIZED_FUNCTION_PACKAGES ${CMAKE_PACKAGE_OUTPUT_DIRECTORY}/skyriseSizedFunction${size}MB.zip)
endforeach()
add_custom_command(
    OUTPUT ${SIZED_FUNCTION_PACKAGES}
    COMMAND ${CMAKE_SOURCE_DIR}/script/benchmark/build/sized_function_packager.sh ${CMAKE_PACKAGE_OUTPUT_DIRECTORY}
    DEPENDS ${CMAKE_PACKAGE_OUTPUT_DIRECTORY}/skyriseMinimalFunction.zip
        ${CMAKE_SOURCE_DIR}/script/benchmark/build/sized_function_packager.sh
    COMMENT "Packaging sized Lambda functions"
    VERBATIM
)
add_custom_target(sized-functions ALL DEPENDS ${SIZED_FUNCTION_PACKAGES})

add_executable(
    skyriseNetworkIoFunction

    network_io_function.cpp
    network_io_function.hpp
)

target_link_libraries(
    skyriseNetworkIoFunction

    PRIVATE
    skyriseBenchmarkUtils
    skyriseWorker
)

aws_lambda_package_target(skyriseNetworkIoFunction)

add_executable(
    skyriseSimpleFunction

    simple_function.cpp
    simple_function.hpp
)

target_link_libraries(
    skyriseSimpleFunction

    PRIVATE
    skyriseWorker
)

aws_lambda_package_target(skyriseSimpleFunction)

add_executable(
    skyriseStorageIoFunction

    storage_io_function.cpp
    storage_io_function.hpp
)

target_link_libraries(
    skyriseStorageIoFunction

    PRIVATE
    skyriseBenchmarkUtils
    skyriseWorker
)

aws_lambda_package_target(skyriseStorageIoFunction)
