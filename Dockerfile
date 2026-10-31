# Tool versions
ARG ARROW_VERSION=25.0.1
ARG AWS_SDK_VERSION=1.11.885
ARG BACKTRACE_VERSION=735c54d
ARG BOOST_VERSION=1.92.0
ARG CCACHE_VERSION=4.14
ARG CMAKE_MAJOR_MINOR=4.4
ARG CMAKE_PATCH=3
ARG CPPLINT_COMMIT=d03e546
ARG CURL_VERSION=8.22.0
ARG HEAPTRACK_VERSION=1.5.0
ARG IPERF_VERSION=3.21
ARG LLVM_CLANG_VERSION=23.1.0
ARG OPENSSL_VERSION=3.6.4
ARG SHELLCHECK_VERSION=0.11.0

# Tool locations
ARG ARROW_DIR=/opt/build/arrow-${ARROW_VERSION}
ARG AWS_SDK_DIR=/opt/build/aws-sdk-${AWS_SDK_VERSION}
ARG BACKTRACE_DIR=/opt/build/backtrace-${BACKTRACE_VERSION}
ARG BOOST_DIR=/opt/build/boost-${BOOST_VERSION}
ARG CCACHE_DIR=/opt/build/ccache-${CCACHE_VERSION}
ARG CMAKE_DIR=/opt/build/cmake-${CMAKE_MAJOR_MINOR}.${CMAKE_PATCH}
ARG CPPLINT_DIR=/opt/build/cpplint-${CPPLINT_COMMIT}
ARG CURL_DIR=/opt/build/curl-${CURL_VERSION}
ARG HEAPTRACK_DIR=/opt/run/heaptrack-${HEAPTRACK_VERSION}
ARG IPERF_DIR=/opt/build/iperf-${IPERF_VERSION}
ARG LLVM_CLANG_DIR=/opt/build/llvm-clang-${LLVM_CLANG_VERSION}
ARG OPENSSL_DIR=/opt/build/openssl-${OPENSSL_VERSION}
ARG SHELLCHECK_DIR=/opt/build/shellcheck-${SHELLCHECK_VERSION}

# The Docker images are based on the latest Amazon Linux 2023 (AL2023) Serverless Application Model (SAM) image.
# We set different environment variables based on the target processor architecture.
FROM public.ecr.aws/sam/build-provided.al2023:latest AS base-install-amd64
ENV CMAKE_ARCH=x86_64 \
    LLVM_TARGET=X86


FROM public.ecr.aws/sam/build-provided.al2023:latest AS base-install-arm64
ENV CMAKE_ARCH=aarch64 \
    LLVM_TARGET=AArch64


# Packages for building Docker images
FROM base-install-${TARGETARCH} AS base-install
ARG TARGETARCH

    # Update packages
RUN dnf update -y && \
    # Install packages
    dnf install -y \
    # General
    wget \
    xz \
    # AWS SDK dependency
    libcurl-devel \
    openssl-devel \
    # Boost
    boost-devel \
    # Heaptrack dependency
    libdwarf-devel \
    libunwind-devel \
    # LLVM & Clang
    clang-devel && \
    # Cleanup packages
    dnf clean all && \
    rm -rf /var/cache/yum


# Backtrace
FROM base-install AS base-backtrace
ARG BACKTRACE_VERSION
ARG BACKTRACE_DIR

WORKDIR ${BACKTRACE_DIR}
RUN git clone https://github.com/ianlancetaylor/libbacktrace.git src && \
    cd src && \
    git checkout ${BACKTRACE_VERSION} && \
    ./configure --prefix=${BACKTRACE_DIR} --with-pic && \
    make -j$(nproc) && \
    make install && \
    rm -rf ${BACKTRACE_DIR}/src


# Boost
FROM base-install AS base-boost
ARG BACKTRACE_DIR
ARG BOOST_VERSION
ARG BOOST_DIR

COPY --from=base-backtrace ${BACKTRACE_DIR} ${BACKTRACE_DIR}
RUN cp -r ${BACKTRACE_DIR}/{include,lib} /usr

WORKDIR ${BOOST_DIR}
RUN git clone --branch boost-${BOOST_VERSION} --depth 1 --recurse-submodules --shallow-submodules https://github.com/boostorg/boost src && \
    cd src && \
    ./bootstrap.sh --prefix=${BOOST_DIR} && \
    ./b2 \
        variant=release \
        link=static \
        cxxflags="-fPIC -std=c++23" \
        -j$(nproc) \
        --with-math \
        --with-serialization \
        --with-stacktrace \
        install && \
    rm -rf ${BOOST_DIR}/src


# CMake
FROM base-install AS base-cmake
ARG CMAKE_MAJOR_MINOR
ARG CMAKE_PATCH
ARG CMAKE_DIR
ARG CMAKE_ARCH

WORKDIR ${CMAKE_DIR}
RUN wget -nv https://cmake.org/files/v${CMAKE_MAJOR_MINOR}/cmake-${CMAKE_MAJOR_MINOR}.${CMAKE_PATCH}-linux-${CMAKE_ARCH}.tar.gz -O - \
        | tar -xz --strip-components=1 && \
    for file in ${CMAKE_DIR}/bin/*; \
        do \
            ln -s $file /usr/bin/$(basename $file); \
        done


# OpenSSL
FROM base-install AS base-openssl
ARG OPENSSL_VERSION
ARG OPENSSL_DIR

WORKDIR ${OPENSSL_DIR}/src
RUN dnf install -y perl-FindBin perl-IPC-Cmd perl-File-Compare perl-File-Copy perl-Time-Piece && \
    wget -nv https://github.com/openssl/openssl/releases/download/openssl-${OPENSSL_VERSION}/openssl-${OPENSSL_VERSION}.tar.gz -O - \
        | tar -xz --strip-components=1 && \
    ./Configure --prefix=${OPENSSL_DIR} --openssldir=${OPENSSL_DIR}/ssl no-shared -fPIC && \
    make -j$(nproc) && \
    make install_sw && \
    rm -rf ${OPENSSL_DIR}/src


# Curl
FROM base-cmake AS base-curl
ARG CURL_VERSION
ARG CURL_DIR
ARG OPENSSL_DIR

COPY --from=base-openssl ${OPENSSL_DIR} ${OPENSSL_DIR}

WORKDIR ${CURL_DIR}/src
RUN wget -nv https://curl.se/download/curl-${CURL_VERSION}.tar.gz -O - \
        | tar -xz --strip-components=1 && \
    mkdir build && \
    cd build && \
    cmake .. \
            -DCMAKE_BUILD_TYPE=Release \
            -DCMAKE_INSTALL_PREFIX=${CURL_DIR} \
            -DBUILD_SHARED_LIBS=OFF \
            -DBUILD_CURL_EXE=OFF \
            -DCURL_USE_OPENSSL=ON \
            -DOPENSSL_ROOT_DIR=${OPENSSL_DIR} \
            -DCURL_ZLIB=ON \
            -DHTTP_ONLY=ON \
            -DCURL_BROTLI=OFF \
            -DCURL_ZSTD=OFF \
            -DCURL_USE_LIBPSL=OFF \
            -DCURL_USE_LIBSSH2=OFF \
            -DUSE_LIBIDN2=OFF \
            -DCURL_USE_GSSAPI=OFF \
            -DCMAKE_POSITION_INDEPENDENT_CODE=ON && \
    make -j$(nproc) && \
    make install && \
    rm -rf ${CURL_DIR}/src


# AWS SDK
FROM base-cmake AS base-aws-sdk
ARG AWS_SDK_VERSION
ARG AWS_SDK_DIR
ARG OPENSSL_DIR
ARG CURL_DIR

COPY --from=base-openssl ${OPENSSL_DIR} ${OPENSSL_DIR}
COPY --from=base-curl ${CURL_DIR} ${CURL_DIR}

WORKDIR ${AWS_SDK_DIR}
RUN git clone --branch ${AWS_SDK_VERSION} --depth 1 --recurse-submodules --shallow-submodules https://github.com/aws/aws-sdk-cpp.git src && \
    mkdir -p src/build && \
    cd src/build && \
    cmake .. \
            -DCMAKE_BUILD_TYPE=Release \
            -DCMAKE_INSTALL_PREFIX=${AWS_SDK_DIR} \
            -DBUILD_ONLY="dynamodb;ec2;ecr;elasticfilesystem;events;glue;iam;lambda;logs;monitoring;pricing;s3;sqs;ssm;xray" \
            -DBUILD_SHARED_LIBS=OFF \
            -DCPP_STANDARD=23 \
            -DENABLE_TESTING=OFF \
            -DOPENSSL_ROOT_DIR=${OPENSSL_DIR} \
            -DOPENSSL_USE_STATIC_LIBS=ON \
            -DCURL_LIBRARY=$(find ${CURL_DIR} -name libcurl.a) \
            -DCURL_INCLUDE_DIR=${CURL_DIR}/include \
            -DTARGET_ARCH=LINUX && \
    make -j$(nproc) && \
    make install && \
    rm -rf ${AWS_SDK_DIR}/src


# Arrow
FROM base-cmake AS base-arrow
ARG ARROW_VERSION
ARG ARROW_DIR
ARG AWS_SDK_DIR
ARG BOOST_DIR

COPY --from=base-aws-sdk ${AWS_SDK_DIR} ${AWS_SDK_DIR}
COPY --from=base-boost ${BOOST_DIR} ${BOOST_DIR}
RUN cp -r ${AWS_SDK_DIR}/{include,lib64} /usr
RUN cp -r ${BOOST_DIR}/{include,lib} /usr

WORKDIR ${ARROW_DIR}/src
RUN wget -nv https://github.com/apache/arrow/archive/refs/tags/apache-arrow-${ARROW_VERSION}.tar.gz -O - \
    | tar -xz --strip-components=1 && \
    mkdir -p cpp/build && \
    cd cpp/build && \
    cmake .. \
            -DCMAKE_BUILD_TYPE=Release \
            -DCMAKE_INSTALL_PREFIX=${ARROW_DIR} \
            -DARROW_ACERO=ON \
            -DARROW_BUILD_SHARED=OFF \
            -DARROW_BUILD_STATIC=ON \
            -DARROW_COMPUTE=ON \
            -DARROW_DATASET=ON \
            -DARROW_DEPENDENCY_SOURCE=AUTO \
            -DARROW_DEPENDENCY_USE_SHARED=OFF \
            -DARROW_FILESYSTEM=ON \
            -DARROW_ORC=ON \
            -DARROW_PARQUET=ON \
            -DARROW_WITH_BROTLI=ON \
            -DARROW_WITH_BZ2=ON \
            -DARROW_WITH_LZ4=ON \
            -DARROW_WITH_RE2=ON \
            -DARROW_WITH_SNAPPY=ON \
            -DARROW_WITH_ZLIB=ON \
            -DARROW_WITH_ZSTD=ON \
            -DAWSSDK_SOURCE=SYSTEM \
            -DBoost_SOURCE=SYSTEM && \
    make -j$(nproc) && \
    make install && \
    # Arrow bundles Protobuf v31, which in turn depends on Abseil and utf8_range. Upstream only adds these
    # dependencies to libarrow_bundled_dependencies.a when cross-compiling, so we merge them in ourselves.
    # Otherwise, linking against the bundled ORC/Protobuf code fails with undefined Abseil symbols.
    mkdir -p /tmp/arrow-bundle && \
    cd /tmp/arrow-bundle && \
    find ${ARROW_DIR}/src/cpp/build \
        \( -name 'libabsl_*.a' -o -name 'libutf8_range.a' -o -name 'libutf8_validity.a' \) > libs.txt && \
    while read -r lib; do \
        rm -f ./*.o; \
        ar x "$lib"; \
        if ls ./*.o > /dev/null 2>&1; then \
            ar q ${ARROW_DIR}/lib64/libarrow_bundled_dependencies.a ./*.o; \
        fi; \
    done < libs.txt && \
    ranlib ${ARROW_DIR}/lib64/libarrow_bundled_dependencies.a && \
    cd / && \
    rm -rf /tmp/arrow-bundle ${ARROW_DIR}/src


# Ccache
FROM base-cmake AS base-ccache
ARG CCACHE_VERSION
ARG CCACHE_DIR

WORKDIR ${CCACHE_DIR}/src
RUN wget -nv https://github.com/ccache/ccache/releases/download/v${CCACHE_VERSION}/ccache-${CCACHE_VERSION}.tar.gz -O - \
        | tar -xz --strip-components=1 && \
    mkdir build && \
    cd build && \
    cmake .. \
            -DCMAKE_BUILD_TYPE=Release \
            -DCMAKE_INSTALL_PREFIX=${CCACHE_DIR} \
            -DREDIS_STORAGE_BACKEND=OFF && \
    make -j$(nproc) && \
    make install && \
    rm -rf ${CCACHE_DIR}/src


# Cpplint
FROM base-install AS base-cpplint
ARG CPPLINT_COMMIT
ARG CPPLINT_DIR

WORKDIR ${CPPLINT_DIR}/bin
RUN wget -nv  https://raw.githubusercontent.com/cpplint/cpplint/${CPPLINT_COMMIT}/cpplint.py && \
    chmod +x cpplint.py


# Heaptrack
FROM base-cmake AS base-heaptrack
ARG HEAPTRACK_VERSION
ARG HEAPTRACK_DIR

RUN dnf install -y elfutils-devel libunwind-devel && \
    dnf clean all && \
    rm -rf /var/cache/yum

WORKDIR ${HEAPTRACK_DIR}/src
RUN wget -nv https://github.com/KDE/heaptrack/archive/v${HEAPTRACK_VERSION}.tar.gz -O - \
        | tar -xz --strip-components=1 && \
    mkdir build && \
    cd build && \
    cmake .. \
            -DCMAKE_BUILD_TYPE=Release \
            -DCMAKE_INSTALL_PREFIX=${HEAPTRACK_DIR} \
            -DCMAKE_POLICY_VERSION_MINIMUM=3.5 && \
    make -j$(nproc) && \
    make install && \
    rm -rf ${HEAPTRACK_DIR}/src


# iPerf3
FROM base-install AS base-iperf
ARG IPERF_VERSION
ARG IPERF_DIR

WORKDIR ${IPERF_DIR}
RUN git clone --branch ${IPERF_VERSION} https://github.com/esnet/iperf.git src && \
    cd src && \
    ./configure --prefix=${IPERF_DIR} --enable-pic && \
    make -j$(nproc) && \
    make install && \
    rm -rf ${IPERF_DIR}/src


# LLVM & Clang
FROM base-cmake AS base-llvm-clang
ARG CMAKE_ARCH
ARG LLVM_CLANG_VERSION
ARG LLVM_CLANG_DIR
ARG LLVM_TARGET

WORKDIR ${LLVM_CLANG_DIR}/src
RUN wget -nv https://github.com/llvm/llvm-project/releases/download/llvmorg-${LLVM_CLANG_VERSION}/llvm-project-${LLVM_CLANG_VERSION}.src.tar.xz -O - \
        | tar -xJ --strip-components=1 && \
    mkdir build && \
    cd build && \
    cmake ../llvm \
                 -DCMAKE_BUILD_TYPE=Release \
                 -DCMAKE_INSTALL_PREFIX=${LLVM_CLANG_DIR} \
                 -DLLVM_DEFAULT_TARGET_TRIPLE=${CMAKE_ARCH}-amazon-linux \
                 # Each image builds and deploys for its host architecture. A second backend would not provide a
                 # usable cross-toolchain without that architecture's sysroot and would only increase the image size.
                 -DLLVM_TARGETS_TO_BUILD=${LLVM_TARGET} \
                 -DLLVM_ENABLE_PROJECTS="clang;clang-tools-extra;lld" \
                 # compiler-rt provides the sanitizer runtimes used by the SKYRISE_ENABLE_GOOGLE_*_SANITIZER options.
                 -DLLVM_ENABLE_RUNTIMES="compiler-rt" \
                 # Link the tools against shared libLLVM/libclang-cpp instead of statically embedding LLVM into each
                 # of them. This does not change the generated code, only how the toolchain itself is linked.
                 -DLLVM_BUILD_LLVM_DYLIB=ON \
                 -DLLVM_LINK_LLVM_DYLIB=ON \
                 -DCLANG_LINK_CLANG_DYLIB=ON \
                 # LLVM's own test utilities, tests, benchmarks, and examples are not needed.
                 -DLLVM_INSTALL_UTILS=OFF \
                 -DLLVM_INCLUDE_TESTS=OFF \
                 -DLLVM_INCLUDE_BENCHMARKS=OFF \
                 -DLLVM_INCLUDE_EXAMPLES=OFF && \
    make -j$(nproc) && \
    make install && \
    # Drop LLVM/Clang development files. These are only required to build software *against* LLVM, which we do not do.
    # The clang resource directory (${LLVM_CLANG_DIR}/lib/clang) must be preserved: it holds the builtin headers and
    # the compiler-rt sanitizer runtimes, hence the -maxdepth 1 when removing static libraries.
    rm -rf ${LLVM_CLANG_DIR}/include && \
    find ${LLVM_CLANG_DIR}/lib -maxdepth 1 -type f -name '*.a' -delete && \
    # Remove the toolchain's own symbol tables. This only affects LLVM binaries, never the binaries they produce.
    (find ${LLVM_CLANG_DIR}/bin -type f -exec strip --strip-all {} + 2>/dev/null || true) && \
    (find ${LLVM_CLANG_DIR}/lib -maxdepth 1 -type f -name '*.so*' -exec strip --strip-all {} + 2>/dev/null || true) && \
    rm -rf ${LLVM_CLANG_DIR}/src && \
    for file in ${LLVM_CLANG_DIR}/bin/*; \
        do \
            ln -sf $file /usr/bin/$(basename $file); \
        done
ENV CC=clang \
    CXX=clang++


# ShellCheck
FROM base-install AS base-shellcheck
ARG CMAKE_ARCH
ARG SHELLCHECK_VERSION
ARG SHELLCHECK_DIR

WORKDIR ${SHELLCHECK_DIR}/bin
RUN     wget -nv https://github.com/koalaman/shellcheck/releases/download/v${SHELLCHECK_VERSION}/shellcheck-v${SHELLCHECK_VERSION}.linux.${CMAKE_ARCH}.tar.xz -O - \
            | tar -xJ --strip-components=1


# Base stage combining all tools
FROM public.ecr.aws/sam/build-provided.al2023:latest AS base
ARG ARROW_DIR
ARG AWS_SDK_DIR
ARG BACKTRACE_DIR
ARG BOOST_DIR
ARG CCACHE_DIR
ARG CMAKE_DIR
ARG CPPLINT_DIR
ARG CURL_DIR
ARG HEAPTRACK_DIR
ARG IPERF_DIR
ARG LLVM_CLANG_DIR
ARG OPENSSL_DIR
ARG SHELLCHECK_DIR

COPY --from=base-arrow ${ARROW_DIR} ${ARROW_DIR}
COPY --from=base-aws-sdk ${AWS_SDK_DIR} ${AWS_SDK_DIR}
COPY --from=base-backtrace ${BACKTRACE_DIR} ${BACKTRACE_DIR}
COPY --from=base-boost ${BOOST_DIR} ${BOOST_DIR}
COPY --from=base-ccache ${CCACHE_DIR} ${CCACHE_DIR}
COPY --from=base-cmake ${CMAKE_DIR} ${CMAKE_DIR}
COPY --from=base-cpplint ${CPPLINT_DIR} ${CPPLINT_DIR}
COPY --from=base-curl ${CURL_DIR} ${CURL_DIR}
COPY --from=base-heaptrack ${HEAPTRACK_DIR} ${HEAPTRACK_DIR}
COPY --from=base-iperf ${IPERF_DIR} ${IPERF_DIR}
COPY --from=base-llvm-clang ${LLVM_CLANG_DIR} ${LLVM_CLANG_DIR}
COPY --from=base-openssl ${OPENSSL_DIR} ${OPENSSL_DIR}
COPY --from=base-shellcheck ${SHELLCHECK_DIR} ${SHELLCHECK_DIR}

# Keep only the LLVM tools used by the compiler, linker, format/tidy checks, coverage, sanitizers, and CMake's
# binutils-compatible tool detection. Also drop interactive/packaging CMake frontends unused by this project.
RUN find ${LLVM_CLANG_DIR}/bin -maxdepth 1 -type f \
        ! -name 'clang-[0-9]*' \
        ! -name clang-format \
        ! -name clang-scan-deps \
        ! -name clang-tidy \
        ! -name lld \
        ! -name llvm-ar \
        ! -name llvm-cov \
        ! -name llvm-nm \
        ! -name llvm-objcopy \
        ! -name llvm-objdump \
        ! -name llvm-profdata \
        ! -name llvm-readobj \
        ! -name llvm-symbolizer \
        -delete && \
    find ${LLVM_CLANG_DIR}/bin -maxdepth 1 -xtype l -delete && \
    rm -f ${LLVM_CLANG_DIR}/lib/libclang.so* && \
    rm -f ${CMAKE_DIR}/bin/ccmake ${CMAKE_DIR}/bin/cmake-gui ${CMAKE_DIR}/bin/cpack


# Amazon Linux 2023 Docker image for building Skyrise
FROM public.ecr.aws/sam/build-provided.al2023:latest AS al2023
ARG ARROW_DIR
ARG AWS_SDK_DIR
ARG BACKTRACE_DIR
ARG BOOST_DIR
ARG CURL_DIR
ARG HEAPTRACK_DIR
ARG IPERF_DIR
ARG OPENSSL_DIR

    # Update packages
RUN dnf update -y && \
    # Install packages
    dnf install -y \
    # AWS SDK dependency
    libcurl-devel \
    openssl-devel \
    # Build system
    ninja-build \
    # Cppcheck
    cppcheck \
    # Heaptrack runtime dependencies
    boost-filesystem \
    boost-iostreams \
    boost-program-options \
    boost-regex \
    boost-system \
    libunwind \
    # SSH
    libssh-devel \
    # Stack traces
    binutils-devel && \
    # Cleanup packages
    dnf clean all && \
    rm -rf /var/cache/yum && \
    # Python packages
    pip3 install --no-input --quiet \
    yapf

COPY --from=base /opt /opt

RUN for file in /opt/*/*/bin/*; \
    do \
        ln -sf $file /usr/bin/$(basename $file); \
    done && \
    # Clang, Clang-Tidy, LLD, and the other LLVM tools are provided by the toolchain built from source above, which
    # supersedes the LLVM version shipped by dnf. The alternatives are registered only after the symlinks to
    # /opt/build/llvm-clang-*/bin exist.
    /usr/sbin/alternatives --install /usr/bin/ld ld /usr/bin/ld.lld 2310 && \
    /usr/sbin/alternatives --set ld /usr/bin/ld.lld && \
    # Keep /opt as the single canonical dependency installation. Symlinking into the standard search paths preserves
    # the existing compiler and CMake behavior without duplicating hundreds of megabytes in another image layer.
    cp -rsf ${ARROW_DIR}/{include,lib64} /usr && \
    cp -rsf ${AWS_SDK_DIR}/{include,lib64} /usr && \
    cp -rsf ${BACKTRACE_DIR}/{include,lib} /usr && \
    cp -rsf ${BOOST_DIR}/{include,lib} /usr && \
    cp -rsf ${HEAPTRACK_DIR}/{include,lib} /usr && \
    cp -rsf ${IPERF_DIR}/{include,lib} /usr && \
    cp -rsf ${CURL_DIR}/include /usr && \
    (cp -rsf ${CURL_DIR}/lib64/* /usr/lib64/ 2>/dev/null || \
        cp -rsf ${CURL_DIR}/lib/* /usr/lib64/ 2>/dev/null || true) && \
    cp -rsf ${OPENSSL_DIR}/include /usr && \
    (cp -rsf ${OPENSSL_DIR}/lib64/* /usr/lib64/ 2>/dev/null || \
        cp -rsf ${OPENSSL_DIR}/lib/* /usr/lib64/ 2>/dev/null || true) && \
    mv /usr/bin/ccache /usr/local/bin/ccache && \
    ln -s /usr/local/bin/ccache /usr/local/bin/clang && \
    ln -s /usr/local/bin/ccache /usr/local/bin/clang++
ENV CC=clang \
    CXX=clang++ \
    OPENSSL_ROOT_DIR=${OPENSSL_DIR}
