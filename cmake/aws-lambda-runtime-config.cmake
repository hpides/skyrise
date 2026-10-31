include(CMakeFindDependencyMacro)

find_dependency(CURL)

set(AWS_LAMBDA_PACKAGING_SCRIPT ${PROJECT_SOURCE_DIR}/third_party/aws-lambda-cpp/packaging/packager)
set(SKYRISE_STATIC_LAMBDA_PACKAGING_SCRIPT ${PROJECT_SOURCE_DIR}/script/build/static_function_packager.sh)

function(aws_lambda_package_target target)
    cmake_host_system_information(RESULT LINUX_DISTRIBUTION QUERY DISTRIB_NAME)
    set(package ${CMAKE_PACKAGE_OUTPUT_DIRECTORY}/${target}.zip)
    # The upstream non-Amazon-Linux packager uses a fixed tmp/ directory. Isolate it per target as well.
    set(package_work_dir ${CMAKE_CURRENT_BINARY_DIR}/package-${target})
    file(MAKE_DIRECTORY ${package_work_dir})

    if(LINUX_DISTRIBUTION STREQUAL "Amazon Linux")
        set(packager ${SKYRISE_STATIC_LAMBDA_PACKAGING_SCRIPT})
        set(packager_options)
        if(CMAKE_BUILD_TYPE STREQUAL "Release" OR CMAKE_BUILD_TYPE STREQUAL "MinSizeRel")
            set(packager_options -s)
        endif()
    else()
        set(packager ${AWS_LAMBDA_PACKAGING_SCRIPT})
        set(packager_options ${PACKAGER_NO_LIBC})
    endif()

    # A package is an output, not an always-running build step. Rebuild it only when its inputs change.
    add_custom_command(
        OUTPUT ${package}
        COMMAND ${packager} ${packager_options} $<TARGET_FILE:${target}>
        COMMAND ${CMAKE_COMMAND} -E rename ${package_work_dir}/${target}.zip ${package}
        DEPENDS ${target} ${packager}
        WORKING_DIRECTORY ${package_work_dir}
        COMMENT "Packaging ${target}"
        VERBATIM
    )
    add_custom_target(aws-lambda-package-${target} ALL DEPENDS ${package})
endfunction()
