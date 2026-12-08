{
  description = "leios-mempool-health: development shell, and the patched relay node with its tests, for the local-mempool diagnostic";

  # The patched node reuses upstream's haskell.nix project; without the IOG
  # cache its dependencies (and GHC) would be compiled from source.
  nixConfig = {
    extra-substituters = [ "https://cache.iog.io" ];
    extra-trusted-public-keys = [ "hydra.iohk.io:f/Ea+s+dFdN+3Y/G+FDgSq+a5NEWhJGzdjvKNGv0/EQ=" ];
  };

  inputs = {
    # Stable channel. flake.lock (generated on the host by gen-dev-env.sh) pins the exact revision.
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    flake-utils.url = "github:numtide/flake-utils";

    # The relay node the transaction-logging patches (node/patches) apply to:
    # the cardano-node commit pinned by ouroboros-leios rc-2026w49a (branch
    # leios-main). Keep it equal to CARDANO_NODE_SHA in node/pins.env (asserted
    # in nix/patched-node.nix). Deliberately no `follows`: upstream's own
    # nixpkgs and haskell.nix are what cache.iog.io has built.
    cardano-node.url = "github:IntersectMBO/cardano-node/e03416909feecf583004640c7b914b40f780f95c";

    # cardano-db-sync for the w49 chain: tag leios-w49 (2026-12-06), whose
    # cabal.project pins the w49 node 2d43d1c5, consensus d6856cd1, ledger
    # 7e72138b and network 7732e7ec (decision of 2026-12-07). No `follows`,
    # for the same cache reason as cardano-node.
    cardano-db-sync.url = "github:IntersectMBO/cardano-db-sync/c4ddd67bdd67b20e1992bb20a57fdc25d7bded3b";
  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
      cardano-node,
      cardano-db-sync,
      ...
    }:
    flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" ] (
      system:
      let
        pkgs = import nixpkgs { inherit system; };

        # Patched relay node, tracer and test-suite runs (built on the host only).
        node = pkgs.callPackage ./nix/patched-node.nix {
          inherit cardano-node system;
          patchDir = ./node/patches;
          pinsEnv = ./node/pins.env;
        };

        # The relay pod's images (deploy/relay.yaml).
        images = pkgs.callPackage ./nix/images.nix {
          # The analyzer's runtime: the core's dependencies plus the PostgreSQL client.
          analyzerPython = pkgs.python3.withPackages (
            ps: with ps; [
              numpy
              matplotlib
              cbor2
              psycopg
            ]
          );
          analyzerSrc = ./src;
          inherit (node) cardano-node cardano-cli cardano-tracer;
          nodeRev = cardano-node.rev;
          cardano-db-sync = cardano-db-sync.packages.${system}.default;
          dbSyncSchema = "${cardano-db-sync}/schema";
          dbSyncRev = cardano-db-sync.rev;
          revision = self.rev or self.dirtyRev or "unknown";
        };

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
        # `nix build .#node-verify -L` builds the patched node and tracer and runs
        # both transaction-logging test suites; the others are its parts.
        packages = {
          inherit (node)
            cardano-node
            cardano-tracer
            cardano-cli
            transaction-logging-test
            transaction-logging-integration
            node-verify
            ;
          cardano-node-src = node.src;
          # Streamed: `$(nix build --print-out-paths .#image-relay-node) | podman load`.
          image-relay-node = images.relay-node;
          image-relay-tracer = images.relay-tracer;
          image-relay-dbsync = images.relay-dbsync;
          image-relay-analyzer = images.relay-analyzer;
          default = node.node-verify;
        };

        # `nix flake check -L` runs the same on the host's system.
        checks = {
          inherit (node) cardano-node transaction-logging-test transaction-logging-integration;
        };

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
