#!/bin/bash
# Check staged C++ files without rewriting the worktree or staging unrelated changes.
set -euo pipefail

case "${1:-}" in
    --help|-h)
        echo "Usage: $0 [--install]"
        echo "Install a formatting pre-commit hook, or check staged C++ files."
        exit 0
        ;;
    --install)
        source_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
        cd "$source_dir"
        hook_path=$(git rev-parse --git-path hooks/pre-commit)
        if [[ -e $hook_path || -L $hook_path ]]; then
            echo "A pre-commit hook already exists at $hook_path; integrate this check into it manually." >&2
            exit 1
        fi
        mkdir -p "$(dirname "$hook_path")"
        cp "$source_dir/script/build/clang_format_hook.sh" "$hook_path"
        chmod +x "$hook_path"
        ;;
    '')
        cd "$(git rev-parse --show-toplevel)"
        exec python3 script/build/run_clang_format.py --clang_format_binary clang-format --source_dir src --as_git_hook
        ;;
    *) echo "Usage: $0 [--install]" >&2; exit 1 ;;
esac
