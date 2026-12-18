{
  description = "Ott spec of a typed language, its erasure, and a CEK machine, with Coq proofs";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};

        # Ott's Coq support library (Ott.ott_list_core, etc.).  The `ott` binary
        # package does not install it, so build it from the same source revision
        # under the `Ott` namespace (mkCoqDerivation sets COQPATH via addCoqPath).
        coq-ott = pkgs.coqPackages.mkCoqDerivation {
          pname = "ott";
          version = pkgs.ott.version;
          src = pkgs.ott.src;

          # Rocq 9.x split the standard library (List, etc.) into a
          # separate package; the Ott library needs it.
          propagatedBuildInputs = [ pkgs.coqPackages.stdlib ];

          # The library lives in the coq/ subdirectory of the Ott source.
          buildPhase = ''
            runHook preBuild
            make -C coq -j$NIX_BUILD_CORES
            runHook postBuild
          '';
          installPhase = ''
            runHook preInstall
            make -C coq install \
              COQLIBINSTALL=$out/lib/coq/${pkgs.coqPackages.coq.coq-version}/user-contrib
            runHook postInstall
          '';
        };

        # Patched Ott.  nix/ott-spine.patch makes the Coq backend render a dot-form
        # (`..`) list rule as a nil/cons spine instead of List.map / list_all, so
        # the generated relations can be inverted in proofs.  nix/ott-bounds.patch
        # fixes Ott aborting with "inconsistent bounds" on a production with two
        # independent dot-forms whose elements share a root.
        ott-spine = pkgs.ott.overrideAttrs (old: {
          patches = (old.patches or [ ]) ++ [
            ./nix/ott-spine.patch
            ./nix/ott-bounds.patch
          ];
        });

        # ott exits 0 even when it fails to parse a rule: it prints `N good M
        # bad`, DROPS the bad rule, and still writes (silently-wrong) output, so
        # no build tool can catch a typo'd spec.  Two flags make it exit 1;
        # wrapping the binary once applies them to every call:
        #   -signal_parse_errors : a rule that FAILED to parse counts as bad.
        #   -picky_multiple_parses : an AMBIGUOUS rule (>1 parse -- e.g. a bare
        #     `Any` matching the al/T/I phantom metavars at once) counts as bad
        #     too.  The Coq backend rejects ambiguity on its own, but the LaTeX
        #     backend merely colours it (-tex_colour) and renders on, so without
        #     this flag `spec_pdf` stays green over a genuinely broken rule.
        ott-signal = pkgs.symlinkJoin {
          name = "ott-signal";
          paths = [ ott-spine ];
          nativeBuildInputs = [ pkgs.makeWrapper ];
          postBuild = ''
            wrapProgram $out/bin/ott \
              --add-flags "-signal_parse_errors true" \
              --add-flags "-picky_multiple_parses true"
          '';
        };

        # LaTeX toolchain for the Ott-generated spec PDF.  `ott -o x.tex` emits a
        # self-contained article using amsmath/amssymb/geometry/color/alltt/ifthen
        # (all in scheme-small) plus supertabular for its grammar tables, marvosym,
        # and stmaryrd (\llbracket etc.) -- packages scheme-small lacks, added here.
        # Provides `pdflatex` on PATH.
        texPdf = pkgs.texlive.combine {
          inherit (pkgs.texlive) scheme-small supertabular marvosym stmaryrd;
        };
      in
      {
        packages.coq-ott = coq-ott;
        packages.ott-spine = ott-spine;
        packages.texPdf = texPdf;

        devShells.default = pkgs.mkShell {
          buildInputs = with pkgs; [
            ott-signal         # patched Ott, wrapped to exit 1 on a dropped rule
            coq                # Rocq 9
            coqPackages.stdlib # Rocq 9 standard library (List, Arith, ...)
            coq-ott            # Ott's Coq support library (Ott.* namespace)
            bazel_7            # build driver: genrules over the tools above
            texPdf             # pdflatex, for the typeset spec
            nodejs             # runs tools/spec_html.js
            katex              # math typesetting + fonts for the HTML spec
          ];

          shellHook = ''
            echo "Available: ott, coqc, bazel, pdflatex, node.  Run: bazel test //..."
          '';
        };
      }
    );
}
