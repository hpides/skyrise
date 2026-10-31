#!/bin/bash
# Source this inside the CLion Docker toolchain. Supply AWS credentials through the SDK's normal credential chain.
export CCACHE_DIR=${CCACHE_DIR:-/tmp/skyrise/ccache}
