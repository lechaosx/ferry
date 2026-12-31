self:
{ config, lib, pkgs, ... }:
{
  options.programs.ferry.enable = lib.mkEnableOption "Ferry, which copies files between two PCs";

  config = lib.mkIf config.programs.ferry.enable {
    environment.systemPackages = [ self.packages.${pkgs.stdenv.hostPlatform.system}.default ];
    networking.firewall = {
      allowedTCPPorts = [ 47474 ];
      # Multicast DNS, which finds the other PCs.
      allowedUDPPorts = [ 5353 ];
    };
    # An ordinary program can only choose BBR once this is loaded.
    boot.kernelModules = [ "tcp_bbr" ];
  };
}
