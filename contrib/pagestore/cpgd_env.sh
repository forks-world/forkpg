# Shared helper for locating external cpgd binaries (forks-world/cpgd).
# Search order:
#   1. $CPGD_BIN_DIR/<name>
#   2. $BUILD/../cpgd/build/<name>
#   3. <repo-root>/../cpgd/build/<name>
#   4. <name> on $PATH
#
# Returns absolute path on stdout, or exits non-zero with a clear hint.
cpgd_find_bin() {
	local name="$1"
	local script_dir
	script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

	if [ -n "${CPGD_BIN_DIR:-}" ] && [ -x "$CPGD_BIN_DIR/$name" ]; then
		printf '%s\n' "$CPGD_BIN_DIR/$name"
		return 0
	fi
	if [ -n "${BUILD:-}" ] && [ -x "$BUILD/../cpgd/build/$name" ]; then
		printf '%s\n' "$(cd "$BUILD/../cpgd/build" && pwd)/$name"
		return 0
	fi
	if [ -x "$script_dir/../../../cpgd/build/$name" ]; then
		printf '%s\n' "$(cd "$script_dir/../../../cpgd/build" && pwd)/$name"
		return 0
	fi
	if command -v "$name" >/dev/null 2>&1; then
		command -v "$name"
		return 0
	fi
	echo "ERROR: could not find $name binary; build forks-world/cpgd and set CPGD_BIN_DIR" >&2
	return 1
}

cpgd_cleanup_endpoint() {
	local ep="$1"
	local sock=""
	case "$ep" in
		tcp://*) return 0 ;;
		unix://*) sock="${ep#unix://}" ;;
		/*/*) sock="$ep" ;;
		/*) sock="/tmp/cpgd-sock-$(id -u)/${ep#/}.sock" ;;
		*) sock="$ep" ;;
	esac
	rm -f "$sock" "${sock}.lock"
}
