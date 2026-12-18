"""Thin genrule macros wrapping the Nix-provided Ott/Coq toolchain (no
third-party rulesets; tools resolved from PATH, so run bazel inside `nix
develop`).  Coq wants a module and every `.vo` it `Require`s in one dir reachable
as `-Q . CEK`, so each action stages its inputs by basename into a fresh work
dir, runs the tool there, and copies the declared outputs back.
"""

# The spec, as LAYERS.  Each layer is a list of .ott files in the order Ott must
# read them: grammar rules are topologically sorted by Ott, but `embed` blocks
# are emitted in FILE order, so a layer's *_lib.ott (which carries embeds
# referencing generated list types) must follow its grammar.
#
# common.ott is shared vocabulary -- metavars, terminals, the Coq prelude and the
# formula grammar.  The formula grammar cannot be split: Ott rejects a second
# declaration of a nonterminal ("raw ident has multiple lexes"), so both layers
# get all of it, including productions naming the other layer's sorts.  That is
# harmless -- a production Ott never emits costs nothing -- and the compile of
# each layer's artifact is what actually holds the line.
SPEC_COMMON = ["spec/common.ott"]

# The typed layer: source syntax and the type system.  Self-contained -- it must
# generate AND COMPILE with no runtime sort in scope.
SPEC_TYPED = SPEC_COMMON + [
    "spec/typed.ott",
    "spec/typed_lib.ott",
    "spec/typed_helpers.ott",
    "spec/typing.ott",
]

# The untyped layer: the erased syntax and the machine over it.  Self-contained
# in the same sense as SPEC_TYPED -- it must generate AND COMPILE with no type,
# kind, context or table in scope.
SPEC_UNTYPED = SPEC_COMMON + [
    "spec/untyped.ott",
    "spec/untyped_lib.ott",
    "spec/untyped_helpers.ott",
    "spec/machine.ott",
]

# Everything, for the full artifact.  Grammars first, then each layer's library,
# then the relations -- mtyping spans both layers so it comes last.
SPEC_FILES = [
    "spec/common.ott",
    "spec/typed.ott",
    "spec/untyped.ott",
    "spec/typed_lib.ott",
    "spec/untyped_lib.ott",
    "spec/typed_helpers.ott",
    "spec/untyped_helpers.ott",
    "spec/typing.ott",
    "spec/erase.ott",
    "spec/machine.ott",
    "spec/mtyping.ott",
]

def ott_inputs(files = SPEC_FILES):
    """`-i a.ott -i b.ott ..` for a genrule cmd (paths are $(location)-expanded)."""
    return " ".join(["-i $(location %s)" % f for f in files])

# Ott's Coq backend hardcodes its preamble (Require Arith/Bool/List) and prints
# the metavar type definitions (`label := string`, `int64lit := Z`, ...) right
# after it -- ABOVE every `embed`.  So the String/ZArith requires those Definitions
# depend on cannot come from an embed (they land too late, and Ott has no Coq
# preamble hom -- `coq-preamble` is silently ignored).  Prepend them to the
# generated file instead.  Idempotent overlap with the same requires in common.ott.
_COQ_REQUIRES = "Require Import ZArith.\\nRequire Import Coq.Strings.String.\\nRequire Import PeanoNat.\\n"

def ott_coq_cmd(files = SPEC_FILES):
    """Ott -> Coq genrule cmd, with the metavar-type requires prepended so they
    precede the metavar type definitions Ott emits at the top of the file."""
    return ("ott -coq_expand_list_types true %s -o $@ && " +
            "printf '%s' | cat - $@ > $@.tmp && mv $@.tmp $@") % (ott_inputs(files), _COQ_REQUIRES)

COQWARN = "-deprecated-missing-stdlib"

# Rocq 9 deprecation notes the generated code cannot avoid.
PRINTWARN = "-deprecated-missing-stdlib,-deprecated-dirpath-Coq,-notation-incompatible-prefix"

# Stage every $(SRCS) entry, by basename, into a fresh work dir $$work.
_STAGE = r"""
set -eu
work="$$(mktemp -d)"
for f in $(SRCS); do cp "$$f" "$$work/$$(basename "$$f")"; done
"""

def _stem(path):
    return path.rsplit("/", 1)[-1].rsplit(".", 1)[0]

def coq_compile(name, src, deps = [], outs = None, warn = COQWARN, tags = []):
    """Run `coqc -Q . CEK` on `src` after staging `src` + `deps` (.vo) together.

    `deps` are other coq_compile targets whose `.vo` this module `Require`s.
    `outs` defaults to the single `<stem>.vo`.
    """
    stem = _stem(src)
    outs = outs if outs != None else [stem + ".vo"]
    copies = "\n".join(['cp "$$work/%s" "$(RULEDIR)/%s"' % (o, o) for o in outs])

    # Bazel scrubs $HOME and passes COQPATH (which Rocq 9 deprecates in favour of
    # ROCQPATH), so a bare coqc warns "Cannot determine user home directory" +
    # "Deprecated environment variable COQPATH" on every compile.  Give it a
    # writable HOME and translate COQPATH->ROCQPATH so the action stays silent on
    # success -- and, unlike a blanket output filter, a *genuine* new coqc warning
    # then shows through Bazel's own action-output display.
    env = 'export ROCQPATH="$$COQPATH" HOME="$$work" && unset COQPATH && '
    coqc = '(cd "$$work" && %scoqc -Q . CEK -w %s %s.v)' % (env, warn, stem)
    native.genrule(
        name = name,
        srcs = [src] + deps,
        outs = outs,
        cmd = _STAGE + coqc + "\n" + copies + "\n",
        message = "Coqc %s" % src,
        tags = tags,
    )

def coq_print(name, src, deps = [], out = None, tags = []):
    """Compile a `Print`/`Check` driver `.v` and capture coqc's stdout to a text
    file -- a human-readable artifact of theorem statements (rendered with our
    notations).  Strips the `cek_generated.`/`cek_step.` module prefixes
    the printer inserts, for legibility.  `deps` are the `.vo` targets the driver
    Requires.
    """
    stem = _stem(src)
    out = out if out != None else name + ".txt"
    env = 'export ROCQPATH="$$COQPATH" HOME="$$work" && unset COQPATH && '
    run = (
        "set -o pipefail\n" +
        '(cd "$$work" && %scoqc -Q . CEK -w %s %s.v) ' +
        '| sed -E "s/cek_(generated|step|notations|statements)\\.//g" ' +
        '> "$(RULEDIR)/%s"'
    ) % (env, PRINTWARN, stem, out)
    native.genrule(
        name = name,
        srcs = [src] + deps,
        outs = [out],
        cmd = _STAGE + run + "\n",
        message = "Coq print %s" % src,
        tags = tags,
    )
