{
  description = "PostgreSQL dev shell for pgnotify testing";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
      in
      {
        devShells.default = pkgs.mkShell {
          packages = [ pkgs.go ];
          buildInputs = [ pkgs.postgresql_17 ];

          shellHook = ''
            export PGDATA="$PWD/.pg_data"
            # Ensure psql and Go drivers know where the socket is
            export PGHOST="$PGDATA"
            
            if [ ! -d "$PGDATA" ]; then
              initdb "$PGDATA" --no-locale --encoding=UTF8
            fi

            # Check if postgres is already running to avoid port conflicts
            if ! pg_ctl status > /dev/null 2>&1; then
              pg_ctl start -l "$PGDATA/server.log" \
                -o "-c unix_socket_directories='$PGDATA' -c listen_addresses='localhost'"
            fi

            echo "🐘 Postgres 17 is active!"
            echo "Socket directory: $PGHOST"
            
            # Stop the database when you exit the shell
            trap "pg_ctl stop" EXIT
          '';
        };
      });
}