# The relay pod's four OCI images (deploy/relay.yaml), built with
# dockerTools.streamLayeredImage as in input-output-hk/txgen nix/images.nix.
# Load with:
#
#   $(nix build --print-out-paths .#image-relay-node) | podman load
#   $(nix build --print-out-paths .#image-relay-tracer) | podman load
#   $(nix build --print-out-paths .#image-relay-dbsync) | podman load
#   $(nix build --print-out-paths .#image-relay-analyzer) | podman load
#
# PostgreSQL is upstream's image, pinned by digest in deploy/relay.yaml.
#
# All are stateless: the chain database, the PostgreSQL cluster, db-sync's
# snapshots, the shared sockets, the captured logs and the figures are volumes.
{
  dockerTools,
  buildEnv,
  runCommand,
  writeTextDir,
  writeShellApplication,
  bashInteractive,
  coreutils,
  findutils,
  gnugrep,
  gnused,
  gawk,
  less,
  procps,
  jq,
  cacert,
  postgresql_17,
  cardano-node, # patched (nix/patched-node.nix)
  cardano-cli,
  cardano-tracer,
  cardano-db-sync, # executable, from the cardano-db-sync flake input
  dbSyncSchema, # that input's schema/ directory (migrations)
  dbSyncRev,
  nodeRev, # the cardano-node commit the patches apply to
  analyzerPython, # Python with the analyzer's runtime dependencies
  analyzerSrc, # this repository's src/ (the local_mempool_health package)
  revision,
}:
let
  # Root in the container is the invoking user on the host (rootless Podman).
  etcFiles = [
    (writeTextDir "etc/passwd" "root:x:0:0:root:/root:${bashInteractive}/bin/bash\n")
    (writeTextDir "etc/group" "root:x:0:\n")
    # Placeholders: Podman bind-mounts the real files over these.
    (writeTextDir "etc/resolv.conf" "")
    (writeTextDir "etc/hosts" "")
    (writeTextDir "etc/hostname" "")
  ];

  baseTools = [
    bashInteractive
    coreutils
    findutils
    gnugrep
    gnused
    gawk
    less
    procps
    jq
  ];

  baseEnv = [
    "PATH=/bin"
    "LANG=C.UTF-8"
    "SSL_CERT_FILE=${cacert}/etc/ssl/certs/ca-bundle.crt"
  ];

  labels =
    extra:
    {
      "org.opencontainers.image.revision" = revision;
    }
    // extra;

  # Musashi's network files (nix/musashi, checked against SOURCES) at /config,
  # with config.json deep-merged with relay/node-config-overlay.json: the
  # transaction-logging switches, the forwarder queue (262,144, as on the live
  # relays; the book's 128 drops events under load), the node name the tracer
  # files logs under, and Debug severity for exactly the namespaces the parser
  # reads, forwarded but kept off stdout.
  relayConfig = runCommand "musashi-relay-config" { nativeBuildInputs = [ jq ]; } ''
    mkdir -p $out/config
    cp ${./musashi}/*.json $out/config/
    # Store files are copied read-only; config.json is replaced below.
    chmod -R u+w $out/config
    (cd ${./musashi} && grep -v '^#' SOURCES | sha256sum -c --quiet)
    jq -s '.[0] * .[1]' ${./musashi}/config.json ${./relay/node-config-overlay.json} \
      > $out/config/config.json
    # db-sync: the book's config with tx_cbor enabled (decision of 2026-12-07:
    # EB references name transactions by their original bytes, W1). Its
    # NodeConfigFile, config.json, resolves next to it.
    jq -s '.[0] * .[1]' ${./musashi}/db-sync-config.json ${./relay/db-sync-config-overlay.json} \
      > $out/config/db-sync-config.json
  '';

  tracerConfig = runCommand "relay-tracer-config" { } ''
    mkdir -p $out/etc/cardano-tracer
    cp ${./relay/tracer-config.json} $out/etc/cardano-tracer/config.json
  '';

  # The node's command. The chain database goes under /state, the node socket
  # and the tracer socket under /ipc; extra arguments go to `cardano-node run`.
  relayNodeRun = writeShellApplication {
    name = "relay-node-run";
    runtimeInputs = [
      coreutils
      cardano-node
    ];
    text = ''
      config_dir="''${CONFIG_DIR:-/config}"
      state_dir="''${STATE_DIR:-/state}"
      socket="''${CARDANO_NODE_SOCKET_PATH:-/ipc/node.socket}"
      tracer_socket="''${TRACER_SOCKET_PATH:-/ipc/tracer.socket}"
      mkdir -p "$state_dir/db" "$(dirname "$socket")"
      # A socket left by an unclean stop would make the node fail to bind.
      rm -f "$socket"
      exec cardano-node run \
        --config "$config_dir/config.json" \
        --topology "$config_dir/topology.json" \
        --database-path "$state_dir/db" \
        --socket-path "$socket" \
        --tracer-socket-path-connect "$tracer_socket" \
        --host-addr "''${NODE_HOST_ADDR:-0.0.0.0}" \
        --port "''${NODE_PORT:-3001}" \
        "$@"
    '';
  };

  relayTracerRun = writeShellApplication {
    name = "relay-tracer-run";
    runtimeInputs = [
      coreutils
      cardano-tracer
    ];
    text = ''
      config="''${TRACER_CONFIG:-/etc/cardano-tracer/config.json}"
      mkdir -p /ipc /logs
      rm -f /ipc/tracer.socket
      exec cardano-tracer --config "$config" "$@"
    '';
  };

  # db-sync's command. It reaches PostgreSQL over the pod's loopback; the
  # password comes from the Podman secret mounted at /secrets and goes into a
  # pgpass file in /tmp, never into the environment or an image layer.
  relayDbSyncRun = writeShellApplication {
    name = "relay-dbsync-run";
    runtimeInputs = [
      coreutils
      cardano-db-sync
      # db-sync applies its schema migrations by running `psql` (cardano-db
      # Cardano.Db.Migration); without it the first migration fails with a
      # misleading "withFile: does not exist" on its log file. Major version
      # matches the server (PostgreSQL 17).
      postgresql_17
    ];
    text = ''
      password="$(cat "''${PG_PASSWORD_FILE:-/secrets/password}")"
      umask 077
      printf '%s:%s:%s:%s:%s\n' "''${PGHOST:-127.0.0.1}" "''${PGPORT:-5432}" \
        "''${PGDATABASE:-dbsync}" "''${PGUSER:-postgres}" "$password" > /tmp/pgpass
      export PGPASSFILE=/tmp/pgpass
      mkdir -p "''${STATE_DIR:-/state}/ledger-state"
      exec cardano-db-sync \
        --config "''${CONFIG_DIR:-/config}/db-sync-config.json" \
        --socket-path "''${CARDANO_NODE_SOCKET_PATH:-/ipc/node.socket}" \
        --state-dir "''${STATE_DIR:-/state}/ledger-state" \
        --schema-dir /schema \
        "$@"
    '';
  };

  # The analyzer's package, importable from /app/src.
  analyzerApp = runCommand "lmh-analyzer-app" { } ''
    mkdir -p $out/app
    cp -r ${analyzerSrc} $out/app/src
  '';

  dbSyncSchemaDir = runCommand "db-sync-schema" { } ''
    mkdir -p $out/schema
    cp ${dbSyncSchema}/*.sql $out/schema/
  '';
in
{
  relay-node = dockerTools.streamLayeredImage {
    name = "lmh-relay-node";
    tag = "latest";
    contents = [
      (buildEnv {
        name = "relay-node-env";
        paths = baseTools ++ [
          cardano-node
          cardano-cli
          relayNodeRun
          relayConfig
        ];
      })
    ]
    ++ etcFiles;
    extraCommands = ''
      mkdir -p state ipc tmp root
      chmod 1777 tmp
    '';
    config = {
      User = "0";
      # The network files name each other relatively (genesis files, the peer snapshot).
      WorkingDir = "/config";
      Env = baseEnv ++ [
        "HOME=/root"
        "CARDANO_NODE_SOCKET_PATH=/ipc/node.socket"
        "CARDANO_NODE_NETWORK_ID=164"
      ];
      Cmd = [ "/bin/relay-node-run" ];
      # cardano-node closes its database cleanly on SIGINT.
      StopSignal = "SIGINT";
      ExposedPorts."3001/tcp" = { };
      Volumes = {
        "/state" = { };
        "/ipc" = { };
      };
      Labels = labels {
        "org.opencontainers.image.title" = "lmh-relay-node";
        "org.opencontainers.image.description" =
          "Musashi relay: cardano-node with the local-mempool-health transaction-logging patches";
        "io.local-mempool-health.node-rev" = nodeRev;
      };
    };
  };

  relay-tracer = dockerTools.streamLayeredImage {
    name = "lmh-relay-tracer";
    tag = "latest";
    contents = [
      (buildEnv {
        name = "relay-tracer-env";
        paths = baseTools ++ [
          cardano-tracer
          relayTracerRun
          tracerConfig
        ];
      })
    ]
    ++ etcFiles;
    extraCommands = ''
      mkdir -p ipc logs tmp root
      chmod 1777 tmp
    '';
    config = {
      User = "0";
      WorkingDir = "/logs";
      Env = baseEnv ++ [ "HOME=/root" ];
      Cmd = [ "/bin/relay-tracer-run" ];
      StopSignal = "SIGINT";
      Volumes = {
        "/ipc" = { };
        "/logs" = { };
      };
      Labels = labels {
        "org.opencontainers.image.title" = "lmh-relay-tracer";
        "org.opencontainers.image.description" =
          "cardano-tracer writing the relay's machine-format trace files to /logs";
      };
    };
  };

  relay-dbsync = dockerTools.streamLayeredImage {
    name = "lmh-relay-dbsync";
    tag = "latest";
    contents = [
      (buildEnv {
        name = "relay-dbsync-env";
        paths = baseTools ++ [
          cardano-db-sync
          postgresql_17
          relayDbSyncRun
          relayConfig
          dbSyncSchemaDir
        ];
      })
    ]
    ++ etcFiles;
    extraCommands = ''
      mkdir -p state ipc secrets tmp root
      chmod 1777 tmp
    '';
    config = {
      User = "0";
      WorkingDir = "/config";
      Env = baseEnv ++ [
        "HOME=/root"
        "CARDANO_NODE_SOCKET_PATH=/ipc/node.socket"
      ];
      Cmd = [ "/bin/relay-dbsync-run" ];
      StopSignal = "SIGINT";
      Volumes = {
        "/state" = { };
        "/ipc" = { };
      };
      Labels = labels {
        "org.opencontainers.image.title" = "lmh-relay-dbsync";
        "org.opencontainers.image.description" =
          "cardano-db-sync leios-w49 following the relay, with tx_cbor enabled";
        "io.local-mempool-health.db-sync-rev" = dbSyncRev;
      };
    };
  };

  # The analyzer (ingest, hourly calculation, publication to /www) and, with
  # another command, the static web server for /www. See deploy/relay.yaml.
  relay-analyzer = dockerTools.streamLayeredImage {
    name = "lmh-relay-analyzer";
    tag = "latest";
    contents = [
      (buildEnv {
        name = "relay-analyzer-env";
        paths = baseTools ++ [
          analyzerPython
          analyzerApp
          relayConfig
        ];
      })
    ]
    ++ etcFiles;
    extraCommands = ''
      mkdir -p logs www secrets tmp root
      chmod 1777 tmp
    '';
    config = {
      User = "0";
      WorkingDir = "/app";
      Env = baseEnv ++ [
        "HOME=/root"
        "PYTHONPATH=/app/src"
        "PYTHONDONTWRITEBYTECODE=1"
        "PYTHONUNBUFFERED=1"
        "MPLCONFIGDIR=/tmp/matplotlib"
        "LMH_SHELLEY_GENESIS=/config/shelley-genesis.json"
      ];
      Cmd = [
        "/bin/python3"
        "-m"
        "local_mempool_health.service"
      ];
      StopSignal = "SIGTERM";
      Volumes = {
        "/logs" = { };
        "/www" = { };
      };
      Labels = labels {
        "org.opencontainers.image.title" = "lmh-relay-analyzer";
        "org.opencontainers.image.description" =
          "local-mempool-health analyzer: trace ingest, hourly calculation and figures";
      };
    };
  };
}
