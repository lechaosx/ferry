self:
{ config, lib, pkgs, ... }:
{
  options.programs.ferry.enable = lib.mkEnableOption "Ferry, which copies files between two PCs";

  config = lib.mkIf config.programs.ferry.enable {
    environment.systemPackages = [ self.packages.${pkgs.stdenv.hostPlatform.system}.default ];
    services.avahi = {
      enable = true;
      openFirewall = true;
      settings = {
        # Finds PCs over a cable, where nothing assigns IPv4 addresses.
        server.use-ipv6 = true;
        publish = {
          disable-publishing = false;
          disable-user-service-publishing = false;
          publish-addresses = true;
        };
      };
    };
    networking.firewall.allowedTCPPorts = [ 47474 ];
    # An ordinary program can only choose BBR once this is loaded.
    boot.kernelModules = [ "tcp_bbr" ];
  };
}
