{
  description = "SHTechCraft Scheduler and game host runtime";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

  outputs = { self, nixpkgs, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
      packagesFor = system:
        let
          pkgs = import nixpkgs { inherit system; };
          java21 = pkgs.temurin-jre-bin-21;
          java25 = pkgs.temurin-jre-bin-25;
          postgres = pkgs.postgresql_18;
          scheduler = pkgs.rustPlatform.buildRustPackage {
            pname = "server-scheduler";
            version = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).package.version;
            src = ./.;
            cargoLock.lockFile = ./Cargo.lock;
            meta.mainProgram = "server-scheduler";
            # The Linux CI tests the full binary; packaging verifies its installed entry points.
            doCheck = false;
          };
          runtimeInputs = with pkgs; [ bash coreutils gnugrep jq curl git git-lfs openssh python3 zstd postgres java21 java25 ];
          runtime = ''
            export SHTECHCRAFT_ROOT="''${SHTECHCRAFT_ROOT:-$PWD}"
            export SHTECHCRAFT_RUNTIME_READY=1
            export SHTECHCRAFT_POSTGRES_HOME="${postgres}"
            export SHTECHCRAFT_JAVA21_HOME="${java21.home or java21}"
            export SHTECHCRAFT_JAVA25_HOME="${java25.home or java25}"
            export SHTECHCRAFT_SCHEDULER_BINARY="${scheduler}/bin/server-scheduler"
          '';
          nameFor = command: if command == "scheduler" then "scheduler" else "minigames-${command}";
          commands = pkgs.lib.genAttrs [ "start" "stop" "update" "check" "scheduler" ] (command:
            pkgs.writeShellApplication {
              name = nameFor command;
              inherit runtimeInputs;
              text = runtime + ''
                exec bash "$SHTECHCRAFT_ROOT/scripts/operator.sh" ${command} "$@"
              '';
            });
          schedulerWithRuntime = pkgs.writeShellApplication {
            name = "server-scheduler";
            inherit runtimeInputs;
            text = runtime + ''
              exec "$SHTECHCRAFT_SCHEDULER_BINARY" "$@"
            '';
          };
          minigames = pkgs.symlinkJoin {
            name = "minigames-${scheduler.version}";
            paths = [ schedulerWithRuntime ] ++ builtins.attrValues commands;
            meta.mainProgram = "minigames-start";
          };
        in commands // {
          inherit minigames;
          server-scheduler = scheduler;
          default = minigames;
        };
      nameFor = command: if command == "scheduler" then "scheduler" else "minigames-${command}";
    in {
      nixosModules.postgresTunnel = import ./nix/postgres-tunnel.nix;
      packages = forAllSystems packagesFor;
      apps = forAllSystems (system:
        builtins.mapAttrs (command: package: {
          type = "app";
          program = "${package}/bin/${nameFor command}";
        }) (nixpkgs.lib.getAttrs [ "start" "stop" "update" "check" "scheduler" ] self.packages.${system}));
    };
}
