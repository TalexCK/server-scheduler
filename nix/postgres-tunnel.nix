{ config, lib, pkgs, ... }:

let
  cfg = config.services.minigames.postgresTunnel;
  forward = "127.0.0.1:${toString cfg.localPort}:127.0.0.1:${toString cfg.remotePort}";
  tunnel = pkgs.writeShellScript "minigames-postgres-tunnel" ''
    exec ${pkgs.openssh}/bin/ssh -NT -F /dev/null \
      -o BatchMode=yes -o IdentitiesOnly=yes -o IdentityAgent=none \
      -o PreferredAuthentications=publickey -o StrictHostKeyChecking=yes \
      -o GlobalKnownHostsFile=/dev/null -o "UserKnownHostsFile=$CREDENTIALS_DIRECTORY/known-hosts" \
      -o ConnectTimeout=8 -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
      -i "$CREDENTIALS_DIRECTORY/identity" -L ${lib.escapeShellArg forward} \
      -p ${toString cfg.sshPort} -l ${lib.escapeShellArg cfg.sshUser} -- ${lib.escapeShellArg cfg.sshHost}
  '';
in
{
  options.services.minigames.postgresTunnel = {
    enable = lib.mkEnableOption "the loopback SSH tunnel to the managed PostgreSQL host";
    sshHost = lib.mkOption {
      type = lib.types.strMatching "[A-Za-z0-9:.][A-Za-z0-9:.-]*";
      description = "DNS name or IP address of the PostgreSQL server's SSH host.";
    };
    sshPort = lib.mkOption {
      type = lib.types.ints.between 1 65535;
      default = 22;
      description = "Port of the remote OpenSSH server.";
    };
    sshUser = lib.mkOption {
      type = lib.types.strMatching "[a-zA-Z_][a-zA-Z0-9_.-]*";
      description = "Dedicated remote account allowed to forward to PostgreSQL.";
    };
    identityFile = lib.mkOption {
      type = lib.types.str;
      description = "Absolute runtime path to the SSH private key, outside the Nix store.";
    };
    knownHostsFile = lib.mkOption {
      type = lib.types.str;
      description = "Absolute runtime path to a known_hosts file with the verified SSH host key.";
    };
    localPort = lib.mkOption {
      type = lib.types.ints.between 1024 65535;
      default = 15432;
      description = "Port to listen on 127.0.0.1 on this host.";
    };
    remotePort = lib.mkOption {
      type = lib.types.ints.between 1 65535;
      default = 10864;
      description = "PostgreSQL port on 127.0.0.1 from the SSH server.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = lib.hasPrefix "/" cfg.identityFile && !lib.hasPrefix "/nix/store/" cfg.identityFile;
        message = "services.minigames.postgresTunnel.identityFile must be an absolute path outside the Nix store.";
      }
      {
        assertion = lib.hasPrefix "/" cfg.knownHostsFile;
        message = "services.minigames.postgresTunnel.knownHostsFile must be an absolute path.";
      }
    ];
    systemd.services.minigames-postgres-tunnel = {
      description = "SHTechCraft PostgreSQL SSH tunnel";
      wantedBy = [ "multi-user.target" ];
      wants = [ "network-online.target" ];
      after = [ "network-online.target" ];
      serviceConfig = {
        DynamicUser = true;
        LoadCredential = [ "identity:${cfg.identityFile}" "known-hosts:${cfg.knownHostsFile}" ];
        ExecStart = tunnel;
        Restart = "always";
        RestartSec = "5s";
      };
    };
  };
}
