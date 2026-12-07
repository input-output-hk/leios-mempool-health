# The relay node with the transaction-logging patches, built from source by
# upstream's own haskell.nix project with only its source swapped for the patched
# tree. Everything else (GHC, CHaP, haskell.nix, nixpkgs) is upstream's, so the
# dependencies come from cache.iog.io and only cardano-node itself is rebuilt.
#
# Unlike txgen's nix/cardano-node-leios.nix, this cannot use upstream's prebuilt
# release tarball, because the patches change the node.
#
# The pin is the flake input `cardano-node`; node/pins.env must name the same
# commit (asserted below), because node/apply.sh still uses it for patching a
# checkout by hand.
{
  lib,
  applyPatches,
  linkFarm,
  cardano-node, # the flake input
  system,
  patchDir, # ../node/patches
  pinsEnv, # ../node/pins.env
}:
let
  # CARDANO_NODE_SHA from node/pins.env.
  pinnedSha =
    let
      line =
        lib.findFirst (lib.hasPrefix "CARDANO_NODE_SHA=") (throw "node/pins.env has no CARDANO_NODE_SHA")
          (lib.splitString "\n" (builtins.readFile pinsEnv));
    in
    lib.removePrefix "CARDANO_NODE_SHA=" line;

  # 0002-…, 0003-…, 0004-… in order, as node/apply.sh applies them.
  patches = map (n: patchDir + "/${n}") (
    lib.sort lib.lessThan (
      lib.filter (lib.hasSuffix ".patch") (lib.attrNames (builtins.readDir patchDir))
    )
  );

  src = applyPatches {
    name = "cardano-node-${lib.substring 0 8 cardano-node.rev}-transaction-logging-src";
    src = cardano-node;
    inherit patches;
  };

  upstream = cardano-node.project.${system};
  project = upstream.appendModule { src = lib.mkForce src; };
  node = project.hsPkgs.cardano-node;

  # Upstream's stamping, so `cardano-node --version` reports the base commit.
  setGitRev = import "${cardano-node}/nix/set-git-rev.nix" { inherit (project) pkgs; };

  cardano-node-patched = setGitRev node.components.exes.cardano-node;
  cardano-tracer = project.hsPkgs.cardano-tracer.components.exes.cardano-tracer;
  # Unpatched, from the same build plan: for `query tip` inside the pod.
  cardano-cli = setGitRev project.hsPkgs.cardano-cli.components.exes.cardano-cli;

  # Running the test suites (`checks` run them; `components.tests` only build them).
  transaction-logging-test = node.checks.transaction-logging-test;
  transaction-logging-integration = node.checks.transaction-logging-integration;
in
assert lib.assertMsg (cardano-node.rev == pinnedSha) ''
  flake input cardano-node is at ${cardano-node.rev}, but node/pins.env says ${pinnedSha}.
  Update both together.'';
{
  inherit
    src
    cardano-tracer
    cardano-cli
    transaction-logging-test
    transaction-logging-integration
    ;
  cardano-node = cardano-node-patched;

  # One target for the whole host-side qualification: the patched node, the
  # tracer, and both test-suite runs (a failing test fails the build).
  node-verify = linkFarm "node-verify" {
    cardano-node = cardano-node-patched;
    inherit cardano-tracer transaction-logging-test transaction-logging-integration;
  };
}
