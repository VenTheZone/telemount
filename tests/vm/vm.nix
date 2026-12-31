# Throwaway test machine: only the read-only Nix store and /tmp/tdvm/share come from the host.
{ pkgs, modulesPath, ... }: {
  imports = [ "${modulesPath}/virtualisation/qemu-vm.nix" ];
  virtualisation = {
    memorySize = 3072; cores = 4; graphics = false; diskImage = null;
    sharedDirectories.share = { source = "/tmp/tdvm/share"; target = "/share"; };
    forwardPorts = [ { from = "host"; host.address = "127.0.0.1"; host.port = 2299; guest.port = 22; } ];
  };
  boot.kernelPackages = pkgs.linuxPackages_latest;
  networking.hostName = "tdvm";
  services.openssh.enable = true;
  users.users.jt = { isNormalUser = true; linger = true; extraGroups = [ "wheel" ]; openssh.authorizedKeys.keyFiles = [ ./key.pub ]; };
  programs.fuse.enable = true;
  security.sudo.wheelNeedsPassword = false;
  environment.systemPackages = with pkgs; [ yazi vim tmux python3 file rsync ];
  system.stateVersion = "26.05";
}
