{
  description = "leios-mempool-health: development shell for reviewing and packaging the local-mempool diagnostic";

  inputs = {
    # Stable channel. flake.lock (generated on the host by gen-dev-env.sh) pins the exact revision.
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    { nixpkgs, flake-utils, ... }:
    flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" ] (
      system:
      let
        pkgs = import nixpkgs { inherit system; };

        python = pkgs.python3.withPackages (
          ps: with ps; [
            # Scientific core and current renderer
            numpy
            matplotlib
            # Decoding Leios/ledger CBOR in node trace payloads and identity bridges
            cbor2
            # Read-only access to cardano-db-sync; possible application store
            psycopg
            # Configuration and compact-contract validation
            pyyaml
            jsonschema
            # Tests (including property-based tests for classifier boundaries and packing)
            pytest
            pytest-xdist
            hypothesis
            # Static type checking
            mypy
          ]
        );
      in
      {
        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            python
            ruff # Python lint/format

            # Databases: SQLite CLI for the current hourly store; a local PostgreSQL server
            # (initdb/pg_ctl run unprivileged in the project mount) for db-sync query tests.
            # Match the major version to the deployed db-sync baseline once it is chosen.
            sqlite
            postgresql_17

            # Container and deployment authoring (images are built and run on the host)
            skopeo # inspect registry images and resolve digests for pinning, no daemon needed
            hadolint # Containerfile lint
            yamllint # kube YAML and config lint
            yq-go # YAML querying/rewriting
            jq

            # Shell and Nix hygiene (only text-level Nix checks are possible in-container)
            shellcheck
            shfmt
            statix
            deadnix
            nixfmt-rfc-style

            # License/attribution inventory for vendored code and images
            reuse

            # Diagrams for architecture/dataflow documentation
            graphviz

            # General utilities
            git
            gh
            curl
            ripgrep
            fd
            file
            gnumake
          ];

          shellHook = ''
            export PYTHONDONTWRITEBYTECODE=1
            PS1=$(printf '\n\001\033[1;32m\002[leios-mempool-health:\\w]\\$\001\033[0m\002 ')
            export PS1
          '';
        };
      }
    );
}
