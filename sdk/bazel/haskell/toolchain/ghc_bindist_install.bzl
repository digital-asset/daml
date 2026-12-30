# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""GHC bindist `./configure && make install` as a Bazel action (not fetch), so
the C compiler is the registered hermetic LLVM cc toolchain at action time."""

load("@os_info//:os_info.bzl", "is_darwin_amd64")
load("@rules_cc//cc:find_cc_toolchain.bzl", "find_cc_toolchain", "use_cc_toolchain")
load("//bazel/native:hermetic_cc.bzl", "TOOLBIN_SNIPPET", "hermetic_cc_flags")

# Launchers exec the real binary under <install>/lib/bin: the post-install
# `bin/` scripts hard-code the install prefix and are not relocatable across
# sandboxes, so `ghc`/`ghc-pkg` get an explicit `-B`/`--global-package-db`.
_LAUNCHER_EXTRA_ARGS = {
    "ghc": '-B"$LIBDIR"',
    "ghci": '--interactive -B"$LIBDIR"',
    "ghc-pkg": '--global-package-db "$LIBDIR/package.conf.d"',
    "runghc": '--ghc-arg=-B"$LIBDIR"',
    "haddock": '-B"$LIBDIR" -l"$LIBDIR"',
    "hsc2hs": '--template="$LIBDIR/template-hsc.h"',
}

_LAUNCHER_TARGET_BIN = {
    "ghci": "ghc",
}

# hsc2hs's bundled include must follow the caller's args, matching the stock wrapper.
_LAUNCHER_SUFFIX_ARGS = {
    "hsc2hs": '-I"$LIBDIR/include/"',
}
_TOOLS = ["ghc", "ghci", "ghc-pkg", "hsc2hs", "haddock", "runghc", "hpc"]

def _linker_name_and_soname_bundle(lib):
    if not lib:
        return ""
    linker_name = lib.basename.split(".so")[0] + ".so"
    return """\
cp -L "$EXECROOT/{path}" "$LIBDIR/rts/{linker_name}"
cp -L "$EXECROOT/{path}" "$LIBDIR/rts/{soname}"
""".format(path = lib.path, linker_name = linker_name, soname = lib.basename)

def _is_shared_library(basename):
    return basename.endswith(".dylib") or basename.endswith(".so") or ".so." in basename

def _is_elf_shared_library(basename):
    return basename.endswith(".so") or ".so." in basename

def _llvm_backend_exports(llvm_backend_files):
    if not llvm_backend_files:
        return ""
    exports = ['export PATH="$ROOT/llvm-backend/bin:${PATH:-}"']
    if [f for f in llvm_backend_files if _is_elf_shared_library(f.basename)]:
        exports.append('export LD_LIBRARY_PATH="$ROOT/llvm-backend/lib:${LD_LIBRARY_PATH:-}"')
    return "\n".join(exports) + "\n"

def _make_launcher(ctx, install_tree, tool_name, llvm_exports):
    launcher = ctx.actions.declare_file("{}_bin/{}".format(ctx.label.name, tool_name))
    ctx.actions.write(
        output = launcher,
        is_executable = True,
        content = """#!/usr/bin/env bash
set -euo pipefail
SELF="${{BASH_SOURCE[0]}}"
while [ -h "$SELF" ]; do
  d="$(cd -P "$(dirname "$SELF")" && pwd)"
  SELF="$(readlink "$SELF")"
  case "$SELF" in /*) ;; *) SELF="$d/$SELF" ;; esac
done
SELF="$(cd -P "$(dirname "$SELF")" && pwd)/$(basename "$SELF")"
ROOT="$(cd "$(dirname "$SELF")/../{tree}" && pwd)"
if [ -f "$ROOT/lib/lib/settings" ]; then LIBDIR="$ROOT/lib/lib"; else LIBDIR="$ROOT/lib"; fi
{llvm_exports}exec "$ROOT/lib/bin/{tool}" {extra} "$@" {suffix}
""".format(
            tree = install_tree.basename,
            tool = _LAUNCHER_TARGET_BIN.get(tool_name, tool_name),
            extra = _LAUNCHER_EXTRA_ARGS.get(tool_name, ""),
            suffix = _LAUNCHER_SUFFIX_ARGS.get(tool_name, ""),
            llvm_exports = llvm_exports,
        ),
    )
    return launcher

_GHC_BIGNUM_GMP_SWAP = """\
GHC_BIGNUM_ARCHIVES="$(find "$PREFIX" -name 'libHSghc-bignum-*.a')"
if [ -z "$GHC_BIGNUM_ARCHIVES" ]; then
    echo "no libHSghc-bignum archives under $PREFIX" >&2
    exit 1
fi
for archive in $GHC_BIGNUM_ARCHIVES; do
    ghc_bignum_members="$(nm -A --defined-only --extern-only "$archive" 2>/dev/null | awk '$NF ~ /ghczmbignum|^_integer_gmp_/ {{n = split($1, p, ":"); print p[n - 1]}}' | sort -u)"
    if [ -z "$ghc_bignum_members" ]; then
        echo "no ghc-bignum members in $archive" >&2
        exit 1
    fi
    if [ -n "$(ar t "$archive" | grep -Fx "$ghc_bignum_members" | sort | uniq -d)" ]; then
        echo "duplicate ghc-bignum member names in $archive" >&2
        exit 1
    fi
    MEMBERS_DIR="$(mktemp -d)"
    (cd "$MEMBERS_DIR" && ar x "$archive" $ghc_bignum_members)
    for member in $ghc_bignum_members; do
        if [ ! -f "$MEMBERS_DIR/$member" ]; then
            echo "could not extract $member from $archive" >&2
            exit 1
        fi
    done
    rm -f "$archive"
    if ! (cd "$MEMBERS_DIR" && "$EXECROOT/{archiver}" -static -o "$archive" $ghc_bignum_members "$EXECROOT/{gmp_archive}") 2>"$MEMBERS_DIR.log"; then
        cat "$MEMBERS_DIR.log" >&2
        exit 1
    fi
    rm -rf "$MEMBERS_DIR" "$MEMBERS_DIR.log"
done
"""

def _ghc_bignum_gmp_swap(ghc_bignum_gmp_files, archiver):
    if not ghc_bignum_gmp_files:
        return ""
    archives = [f for f in ghc_bignum_gmp_files if f.basename.endswith(".a")]
    if len(archives) != 1:
        fail("ghc_bignum_gmp must provide exactly one static archive, got: {}".format(ghc_bignum_gmp_files))
    if "libtool" not in archiver:
        fail("ghc_bignum_gmp needs the toolchain archiver to be llvm-libtool-darwin, got: {}".format(archiver))
    return _GHC_BIGNUM_GMP_SWAP.format(gmp_archive = archives[0].path, archiver = archiver)

def _without_lld(flags):
    return " ".join([f for f in flags.split(" ") if f != "-fuse-ld=lld"])

def _sysroot_from_flags(cflags):
    toks = cflags.split(" ")
    for i in range(len(toks)):
        if toks[i] == "-isysroot" and i + 1 < len(toks):
            return toks[i + 1]
        if toks[i].startswith("--sysroot="):
            return toks[i][len("--sysroot="):]
    return None

def _ghc_bindist_install_impl(ctx):
    cc_toolchain = find_cc_toolchain(ctx)
    cc = hermetic_cc_flags(ctx, cc_toolchain)

    configure = ctx.file.configure
    install_tree = ctx.actions.declare_directory(ctx.label.name + "_install")

    # Sentinel so haskell_toolchain can infer a libdir_path; real libdir reaches
    # ghc via the launcher's `-B`.
    lib_settings = ctx.actions.declare_file("{}_layout/lib/settings".format(ctx.label.name))
    doc_marker = ctx.actions.declare_file(ctx.label.name + "_doc_marker")

    llvm_backend_files = ctx.files.llvm_backend
    has_llvm_backend = bool(llvm_backend_files)
    llvm_exports = _llvm_backend_exports(llvm_backend_files)
    launchers = [_make_launcher(ctx, install_tree, tool, llvm_exports) for tool in _TOOLS]

    llvm_backend_snippet = ""
    if has_llvm_backend:
        lines = ['mkdir -p "$PREFIX/llvm-backend/bin" "$PREFIX/llvm-backend/lib"']
        for f in llvm_backend_files:
            if _is_shared_library(f.basename):
                lines.append('cp -L "$EXECROOT/{}" "$PREFIX/llvm-backend/lib/{}"'.format(f.path, f.basename))
            else:
                lines.append('cp -L "$EXECROOT/{}" "$PREFIX/llvm-backend/bin/{}"'.format(f.path, f.basename))
                lines.append('chmod +x "$PREFIX/llvm-backend/bin/{}"'.format(f.basename))
        llvm_backend_snippet = "\n".join(lines) + "\n"

    tinfo = ctx.file.tinfo
    runtime_lib_dirs = []
    for f in ([tinfo] if tinfo else []) + ctx.files.numa + ctx.files.gmp + ctx.files.libz + ctx.files.bz2:
        d = "$EXECROOT/" + f.dirname
        if d not in runtime_lib_dirs:
            runtime_lib_dirs.append(d)

    tinfo_bundle = _linker_name_and_soname_bundle(tinfo)
    ghc_bignum_gmp_swap = _ghc_bignum_gmp_swap(ctx.files.ghc_bignum_gmp, cc.ar)

    rts_bundle = "".join([
        'cp -L "$EXECROOT/{}" "$LIBDIR/rts/"\n'.format(f.path)
        for f in ctx.files.numa + ctx.files.gmp + ctx.files.libz + ctx.files.bz2
    ])

    sysroot = _sysroot_from_flags(cc.cflags)
    ffi_fixup = "" if not sysroot else """\
FFI_SRC="{sysroot}/usr/include/ffi"
if [ -d "$FFI_SRC" ]; then
    find "$PREFIX" -name ffitarget.h | while read -r f; do
        d="$(dirname "$f")"
        for h in ffitarget_arm64.h ffitarget_armv7.h ffitarget_x86.h; do
            if [ -f "$FFI_SRC/$h" ] && [ ! -f "$d/$h" ]; then
                cp -f "$FFI_SRC/$h" "$d/"
            fi
        done
    done
fi
""".format(sysroot = sysroot)

    command = """\
set -euo pipefail

EXECROOT="$PWD"
SRC="$EXECROOT/$(dirname {configure})"
PREFIX="$EXECROOT/{prefix}"
CLANG="$EXECROOT/{compiler}"
MAKE_BIN="$EXECROOT/{make}"

TMP="$(mktemp -d)"
BUILD="$TMP/build"

cp -rpL "$SRC/." "$BUILD"
chmod -R u+w "$BUILD"
cd "$BUILD"

# Must enable RelocatableBuild before configure/make so the generated package
# db uses ${{pkgroot}}/$topdir-relative paths.
sed -e "s/RelocatableBuild = NO/RelocatableBuild = YES/" -i.bak mk/config.mk.in
rm -f mk/config.mk.in.bak

export PATH="$(dirname "$CLANG"):$(dirname "$MAKE_BIN"):/usr/bin:/bin:$PATH"
export CC="$CLANG {fuse_ld} {cflags} {ldflags}"
export CFLAGS="{cflags}"
export CPPFLAGS="{cflags}"
export CPP="$CLANG -E {cflags}"
export LDFLAGS="{ldflags}"
export LD_LIBRARY_PATH="{ld_library_path}${{LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}}"
{toolbin}
{mach_o_ld}
if [ ! -x "$TOOLBIN/ranlib" ]; then
    echo "llvm-ranlib is not an input of this action: $TOOLBIN/ranlib does not resolve" >&2
    exit 1
fi

./configure --prefix "$PREFIX" {configure_extra}
JOBS="$( (nproc 2>/dev/null) || sysctl -n hw.ncpu 2>/dev/null || echo 1 )"
"$MAKE_BIN" -j"$JOBS" install

if [ -f "$PREFIX/lib/lib/settings" ]; then LIBDIR="$PREFIX/lib/lib"; else LIBDIR="$PREFIX/lib"; fi

rm -rf "$PREFIX/bin"

GHC_PKG="$PREFIX/lib/bin/ghc-pkg"
PKGDB="$LIBDIR/package.conf.d"
PKGCONFS="$TMP/package-confs"
mkdir "$PKGCONFS"
mv "$PKGDB"/*.conf "$PKGCONFS"/
rm -rf "$PKGDB"
"$GHC_PKG" init "$PKGDB"
for conf in $(find "$PKGCONFS" -name '*.conf' | LC_ALL=C sort); do
    if ! "$GHC_PKG" --global-package-db "$PKGDB" --no-user-package-db register --force "$conf" >"$TMP/register.log" 2>&1; then
        cat "$TMP/register.log" >&2
        exit 1
    fi
done

{llvm_backend_snippet}
{ffi_fixup}
{rts_bundle}
{tinfo_bundle}{ghc_bignum_gmp_swap}
sed -i.bak \
    -e 's#("C compiler command", "[^"]*")#("C compiler command", "cc")#' \
    -e 's#("Haskell CPP command", "[^"]*")#("Haskell CPP command", "cc")#' \
    "$LIBDIR/settings"
rm -f "$LIBDIR/settings.bak"

if [ "$LIBDIR" = "$PREFIX/lib/lib" ]; then
    sed -i.bak -e 's#("ld is GNU ld", "YES")#("ld is GNU ld", "NO")#' "$LIBDIR/settings"
    rm -f "$LIBDIR/settings.bak"
fi

cp "$LIBDIR/settings" "$EXECROOT/{lib_settings}"
if [ -d "$PREFIX/doc" ]; then
    touch "$EXECROOT/{doc_marker}"
else
    echo "no-docs" > "$EXECROOT/{doc_marker}"
fi

rm -rf "$TMP"
""".format(
        configure = configure.path,
        prefix = install_tree.path,
        compiler = cc.compiler,
        fuse_ld = "" if is_darwin_amd64 else "-fuse-ld=lld",
        mach_o_ld = 'ln -sf /usr/bin/ld "$TOOLBIN/ld"' if is_darwin_amd64 else "",
        configure_extra = "--disable-ld-override" if is_darwin_amd64 else "",
        cflags = cc.cflags,
        ldflags = _without_lld(cc.ldflags) if is_darwin_amd64 else cc.ldflags,
        ld_library_path = ":".join(runtime_lib_dirs),
        toolbin = TOOLBIN_SNIPPET,
        make = ctx.file.make.path,
        lib_settings = lib_settings.path,
        doc_marker = doc_marker.path,
        rts_bundle = rts_bundle,
        tinfo_bundle = tinfo_bundle,
        ghc_bignum_gmp_swap = ghc_bignum_gmp_swap,
        ffi_fixup = ffi_fixup,
        llvm_backend_snippet = llvm_backend_snippet,
    )

    ctx.actions.run_shell(
        outputs = [install_tree, lib_settings, doc_marker],
        inputs = depset(
            direct = ctx.files.srcs + [configure, ctx.file.make, ctx.file._ranlib] + ([tinfo] if tinfo else []) + ctx.files.numa + ctx.files.gmp + ctx.files.ghc_bignum_gmp + ctx.files.libz + ctx.files.bz2 + llvm_backend_files,
            transitive = [cc_toolchain.all_files],
        ),
        command = command,
        mnemonic = "GhcBindistInstall",
        progress_message = "Installing GHC bindist (configure && make install) for {}".format(ctx.label),
        use_default_shell_env = False,
    )

    return [
        DefaultInfo(
            files = depset([install_tree, lib_settings, doc_marker] + launchers),
            # cabal-mode packages run Setup.hs via rules_haskell's runghc/
            # cabal_wrapper, which resolve GHC through runfiles; propagate the
            # install tree + launchers so those tools find lib/bin/ghc.
            runfiles = ctx.runfiles(files = [install_tree, lib_settings, doc_marker] + launchers),
        ),
        # Single-file handle on the tree dir so the lock generator can take it
        # as one input ($(rlocationpath) needs an unambiguous output).
        OutputGroupInfo(install_tree = depset([install_tree])),
    ]

ghc_bindist_install = rule(
    implementation = _ghc_bindist_install_impl,
    attrs = {
        "srcs": attr.label(
            mandatory = True,
            doc = "Raw bindist filegroup from @ghc_bindist.",
        ),
        "configure": attr.label(
            mandatory = True,
            allow_single_file = True,
            doc = "bindist_unpacked/configure file from @ghc_bindist.",
        ),
        "make": attr.label(
            mandatory = True,
            allow_single_file = True,
            doc = "Hermetic make binary (built as an action), e.g. @make//:make.",
        ),
        "gmp": attr.label(
            allow_files = True,
            doc = "Hermetic libgmp.so(s) bundled into the rts libdir, e.g. @gmp//:libs.",
        ),
        "ghc_bignum_gmp": attr.label(
            allow_files = True,
            doc = "darwin only: hermetic static GMP (e.g. @gmp//:gmp) whose objects replace the in-tree GMP 6.2.1 the bindist bakes into libHSghc-bignum*.a.",
        ),
        "libz": attr.label(
            allow_files = True,
            doc = "Hermetic libz.so bundled into the rts libdir, e.g. @libz//:libs.",
        ),
        "bz2": attr.label(
            allow_files = True,
            doc = "Hermetic libbz2.so bundled into the rts libdir, e.g. @bzip2//:libs.",
        ),
        "tinfo": attr.label(
            allow_single_file = True,
            doc = "Hermetic libtinfo.so bundled into rts as libtinfo.so + its own soname.",
        ),
        "numa": attr.label(
            allow_files = True,
            doc = "linux only: hermetic libnuma.a + libnuma.so.1 bundled into the rts libdir. The deb10 RTS records libnuma.so.1 as NEEDED, while -lnuma from the rts package links against the static archive so GHC-built executables gain no runtime dependency.",
        ),
        "llvm_backend": attr.label(
            allow_files = True,
            doc = "arm64 hosts only: LLVM 12 opt/llc + libLLVM copied into llvm-backend/ for GHC's -fllvm. See GHC_LLVM_BACKEND.",
        ),
        "_ranlib": attr.label(
            default = "@llvm//tools:llvm-ranlib",
            allow_single_file = True,
            cfg = "exec",
        ),
    },
    toolchains = use_cc_toolchain(),
    fragments = ["cpp"],
)
